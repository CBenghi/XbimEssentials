using Microsoft.Data.Sqlite;
using System;
using System.Collections.Generic;

namespace Xbim.IO.Sqlite
{
    /// <summary>
    /// A connection to an .xbimp database, with its prepared commands. It is used by one thread at a time.
    /// </summary>
    internal sealed class SqliteDatabaseConnection : IDisposable
    {
        private const int MaxCachedCommands = 256;
        private readonly Dictionary<string, SqliteCommand> _commands = new Dictionary<string, SqliteCommand>();

        private SqliteDatabaseConnection(SqliteConnection connection)
        {
            Connection = connection;
        }

        internal SqliteConnection Connection { get; }

        /// <summary>
        /// Opens a connection and applies the per-connection settings
        /// </summary>
        internal static SqliteDatabaseConnection Open(string path, SqliteOpenMode mode, SqliteEngineOptions options)
        {
            var builder = new SqliteConnectionStringBuilder
            {
                DataSource = path,
                Mode = mode,
                Cache = SqliteCacheMode.Private,
                // pooled connections would keep the file and its -wal and -shm files open after the model closes
                Pooling = false,
                DefaultTimeout = Math.Max(1, options.BusyTimeoutMs / 1000)
            };
            var connection = new SqliteConnection(builder.ToString());
            try
            {
                connection.Open();
                var result = new SqliteDatabaseConnection(connection);
                result.Execute($"PRAGMA busy_timeout = {options.BusyTimeoutMs}");
                result.Execute($"PRAGMA cache_size = {-Math.Max(1, options.CacheSizeKiB)}");
                if (options.MemoryMapSizeMiB > 0)
                    result.Execute($"PRAGMA mmap_size = {(long)options.MemoryMapSizeMiB * 1024 * 1024}");
                if (mode != SqliteOpenMode.ReadOnly)
                    result.Execute($"PRAGMA synchronous = {(int)options.Synchronous}");
                return result;
            }
            catch
            {
                connection.Dispose();
                throw;
            }
        }

        /// <summary>
        /// Returns a prepared command for the statement, creating it on first use. Parameters are named $p0, $p1...
        /// in the statement and set by position.
        /// </summary>
        internal SqliteCommand Command(string sql, int parameterCount = 0)
        {
            if (_commands.TryGetValue(sql, out var command))
                return command;
            if (_commands.Count >= MaxCachedCommands)
                ClearCommands();
            command = Connection.CreateCommand();
            command.CommandText = sql;
            for (var i = 0; i < parameterCount; i++)
                command.Parameters.Add(new SqliteParameter("$p" + i, null));
            _commands.Add(sql, command);
            return command;
        }

        internal int Execute(string sql)
        {
            using (var command = Connection.CreateCommand())
            {
                command.CommandText = sql;
                return command.ExecuteNonQuery();
            }
        }

        private void ClearCommands()
        {
            foreach (var command in _commands.Values)
                command.Dispose();
            _commands.Clear();
        }

        public void Dispose()
        {
            ClearCommands();
            Connection.Dispose();
        }
    }
}
