using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;
using SQLitePCL;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Runtime.InteropServices;
using System.Threading;
using Xbim.Common.Exceptions;
using Xbim.Common.Step21;
using Xbim.IO.Persistence;
using Xbim.IO.Persistence.Cache;

namespace Xbim.IO.Sqlite
{
    /// <summary>
    /// The SQLite adapter of the entity cache: an <see cref="IEntityStore"/> over an .xbimp file, or over an
    /// in-memory database.
    /// </summary>
    /// <remarks>
    /// <para>All database access goes through this class. Reads use a pool of connections, one per concurrent
    /// reader, so they see the committed state of the database, as Esent's pooled cursors do. Writes go through a
    /// single writer connection.</para>
    /// <para>A file uses SQLite's write-ahead log, so readers carry on during a write. An in-memory database
    /// (SQLite's memdb VFS, shared by name between the connections of the store) can't use the log: a reader
    /// holding a statement open would block every commit. In memory, enumerations therefore read in chunks, and no
    /// statement stays open while their rows are returned.</para>
    /// </remarks>
    internal sealed class SqliteEntityStore : IEntityStore
    {
        private const int MaxIdleConnections = 32;

        /// <summary>
        /// Rows read per statement by enumerations of an in-memory database
        /// </summary>
        private const int ChunkSize = 1000;

        private readonly string _path;
        private readonly bool _readOnly;
        private readonly bool _inMemory;
        private readonly SqliteEngineOptions _options;
        private readonly ILogger _logger;
        private readonly ConcurrentBag<SqliteDatabaseConnection> _idle = new ConcurrentBag<SqliteDatabaseConnection>();
        private readonly ConcurrentDictionary<SqliteDatabaseConnection, bool> _all = new ConcurrentDictionary<SqliteDatabaseConnection, bool>();
        private SqliteDatabaseConnection _writer;
        // keeps an in-memory database alive: memdb frees it when its last connection closes
        private SqliteDatabaseConnection _keeper;
        private int _writerInUse;
        // set once a writable connection has asked for the write-ahead log: the file is switched back on dispose
        private bool _usesWriteAheadLog;
        private bool _disposed;

        private SqliteEntityStore(string path, bool readOnly, bool inMemory, SqliteEngineOptions options, ILogger logger)
        {
            _path = path;
            _readOnly = readOnly;
            _inMemory = inMemory;
            _options = options;
            _logger = logger;
        }

        /// <summary>
        /// The full path of the database file, or null for an in-memory database
        /// </summary>
        internal string Path => _inMemory ? null : _path;

        internal bool IsInMemory => _inMemory;

        internal SqliteEngineOptions Options => _options;

        #region Create and open

        /// <summary>
        /// Creates an empty database, overwriting any existing file
        /// </summary>
        internal static void Create(string path, SqliteEngineOptions options)
        {
            DeleteDatabaseFiles(path);
            // created with a rollback journal, the mode of a file at rest: a store switches it to the write-ahead log
            // while it writes
            using (var connection = SqliteDatabaseConnection.Open(path, SqliteOpenMode.ReadWriteCreate, options))
                CreateSchema(connection, options);
        }

        private static void CreateSchema(SqliteDatabaseConnection connection, SqliteEngineOptions options)
        {
            // the page size must be set before the first table is created
            connection.Execute($"PRAGMA page_size = {options.PageSize}");
            using (var transaction = connection.Connection.BeginTransaction())
            using (var command = connection.Connection.CreateCommand())
            {
                command.Transaction = transaction;
                command.CommandText = SqliteSchema.CreateTables;
                command.ExecuteNonQuery();
                command.CommandText = "INSERT INTO metadata (name, value) VALUES ($name, $value)";
                command.Parameters.AddWithValue("$name", SqliteSchema.SchemaVersionKey);
                command.Parameters.AddWithValue("$value", SqliteSchema.SchemaVersion);
                command.ExecuteNonQuery();
                transaction.Commit();
            }
        }

        /// <summary>
        /// Opens an existing database file
        /// </summary>
        internal static SqliteEntityStore Open(string path, XbimDBAccess accessMode, SqliteEngineOptions options, ILogger logger)
        {
            CheckFile(path);
            var store = new SqliteEntityStore(path, accessMode == XbimDBAccess.Read, false, options, logger);
            if (accessMode != XbimDBAccess.Read)
            {
                // switched now, before any read is in progress; a store opened for reading switches when it first writes
                try
                {
                    using (var connection = SqliteDatabaseConnection.Open(path, SqliteOpenMode.ReadWrite, options))
                        store.EnsureWriteAheadLog(connection);
                }
                catch
                {
                    store.Dispose();
                    throw;
                }
            }
            return store.Checked(path);
        }

        /// <summary>
        /// Creates an empty in-memory database
        /// </summary>
        internal static SqliteEntityStore CreateInMemory(SqliteEngineOptions options, ILogger logger)
        {
            var store = NewInMemory(options, logger);
            try
            {
                CreateSchema(store._keeper, options);
                return store;
            }
            catch
            {
                store.Dispose();
                throw;
            }
        }

        /// <summary>
        /// Copies a database file into a new in-memory database; the file is only read
        /// </summary>
        internal static SqliteEntityStore LoadIntoMemory(string path, SqliteEngineOptions options, ILogger logger)
        {
            CheckFile(path);
            // a backup would copy the file's write-ahead log flag, which an in-memory database can't open:
            // the image goes through Deserialize, which clears it
            byte[] image;
            using (var source = SqliteDatabaseConnection.Open(path, SqliteOpenMode.ReadOnly, options))
                image = SerializeConnection(source);
            return Deserialize(image, options, logger);
        }

        /// <summary>
        /// Creates an in-memory database from the bytes of a database file, with no file involved
        /// </summary>
        /// <param name="image">The bytes of the database; the buffer may be changed</param>
        /// <param name="options">Settings of the connections</param>
        /// <param name="logger">Logger of the store</param>
        internal static SqliteEntityStore Deserialize(byte[] image, SqliteEngineOptions options, ILogger logger)
        {
            if (!SqliteFileSignature.IsSqlite(image))
                throw new XbimException("The data is not a SQLite (.xbimp) database. Esent .xbim data must be opened with the Esent model, " +
                    "or converted to .xbimp");
            // an image of a file in write-ahead log mode: memory databases use a rollback journal
            SetWalFlag(image, false);
            var store = NewInMemory(options, logger);
            try
            {
                // sqlite3_deserialize gives a database private to its connection: copy it into the shared one
                using (var loader = new SqliteConnection("Data Source=:memory:;Pooling=False"))
                {
                    loader.Open();
                    var buffer = raw.sqlite3_malloc64(image.Length);
                    if (buffer == IntPtr.Zero)
                        throw new OutOfMemoryException("SQLite could not allocate the database buffer");
                    Marshal.Copy(image, 0, buffer, image.Length);
                    // with FREEONCLOSE SQLite owns the buffer, also when the call fails
                    var rc = raw.sqlite3_deserialize(loader.Handle, "main", buffer, image.Length, image.Length,
                        raw.SQLITE_DESERIALIZE_FREEONCLOSE | raw.SQLITE_DESERIALIZE_RESIZEABLE);
                    if (rc != raw.SQLITE_OK)
                        throw new XbimException($"SQLite could not load the database (error {rc})");
                    loader.BackupDatabase(store._keeper.Connection);
                }
                return store.Checked("the data");
            }
            catch
            {
                store.Dispose();
                throw;
            }
        }

        /// <summary>
        /// The bytes of the database as a file holds them: a consistent copy of the committed data, flagged for
        /// a rollback journal, as .xbimp files are while closed
        /// </summary>
        internal byte[] Serialize()
        {
            var connection = Rent();
            try
            {
                var image = SerializeConnection(connection);
                SetWalFlag(image, false);
                return image;
            }
            finally
            {
                Return(connection);
            }
        }

        /// <summary>
        /// The message for a database that can't be held in one array: streams and memory copies are limited to
        /// 2 GB in the first release
        /// </summary>
        internal const string TooLargeForMemory = "Databases larger than 2 GB can't be copied through memory or a stream yet; use file mode";

        /// <summary>
        /// A copy of the database of a connection, as the bytes of a file
        /// </summary>
        private static byte[] SerializeConnection(SqliteDatabaseConnection connection)
        {
            var data = raw.sqlite3_serialize(connection.Connection.Handle, "main", out long size, 0);
            if (data == IntPtr.Zero)
                throw new XbimException("SQLite could not serialize the database");
            try
            {
                if (size > int.MaxValue)
                    throw new NotSupportedException(TooLargeForMemory);
                var image = new byte[size];
                Marshal.Copy(data, image, 0, (int)size);
                return image;
            }
            finally
            {
                raw.sqlite3_free(data);
            }
        }

        /// <summary>
        /// Sets the file format bytes of the header (offsets 18 and 19): 2 for the write-ahead log, 1 for a
        /// rollback journal
        /// </summary>
        private static void SetWalFlag(byte[] image, bool wal)
        {
            if (image.Length < 20)
                return;
            image[18] = image[19] = (byte)(wal ? 2 : 1);
        }

        private static SqliteEntityStore NewInMemory(SqliteEngineOptions options, ILogger logger)
        {
            var name = "file:/xbim-" + Guid.NewGuid().ToString("N") + "?vfs=memdb";
            var store = new SqliteEntityStore(name, false, true, options, logger);
            store._keeper = SqliteDatabaseConnection.Open(name, SqliteOpenMode.ReadWriteCreate, options);
            return store;
        }

        private static void CheckFile(string path)
        {
            if (!File.Exists(path))
                throw new FileNotFoundException("The .xbimp file was not found", path);
            if (!SqliteFileSignature.IsSqliteFile(path))
                throw new XbimException($"'{path}' is not a SQLite (.xbimp) file. Esent .xbim files must be opened with the Esent model, " +
                    "or converted to .xbimp");
        }

        /// <summary>
        /// Checks that the database is an xbim model; disposes the store if not
        /// </summary>
        private SqliteEntityStore Checked(string source)
        {
            try
            {
                var connection = Rent();
                try
                {
                    var command = connection.Command("SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name IN ('entities', 'metadata', 'entity_index')");
                    if (Convert.ToInt32(command.ExecuteScalar()) != 3)
                        throw new XbimException($"'{source}' is a SQLite database but not an xbim model");
                }
                finally
                {
                    Return(connection);
                }
                return this;
            }
            catch
            {
                Dispose();
                throw;
            }
        }

        /// <summary>
        /// Deletes a database file and the write-ahead log files next to it
        /// </summary>
        internal static void DeleteDatabaseFiles(string path)
        {
            foreach (var file in new[] { path, path + "-wal", path + "-shm", path + "-journal" })
                if (File.Exists(file))
                    File.Delete(file);
        }

        #endregion

        #region Connections

        /// <summary>
        /// Takes a connection for reading. It must be given back with <see cref="Return"/>.
        /// </summary>
        internal SqliteDatabaseConnection Rent()
        {
            if (_disposed)
                throw new ObjectDisposedException(nameof(SqliteEntityStore));
            if (_idle.TryTake(out var connection))
                return connection;
            connection = SqliteDatabaseConnection.Open(_path, _readOnly && !_inMemory ? SqliteOpenMode.ReadOnly : SqliteOpenMode.ReadWrite, _options);
            _all.TryAdd(connection, true);
            return connection;
        }

        internal void Return(SqliteDatabaseConnection connection)
        {
            if (!_disposed && _idle.Count < MaxIdleConnections)
            {
                _idle.Add(connection);
                return;
            }
            _all.TryRemove(connection, out _);
            connection.Dispose();
        }

        /// <summary>
        /// Opens a separate connection for writing, owned by the caller. Used by the geometry store, whose writes
        /// don't share the entity transaction.
        /// </summary>
        internal SqliteDatabaseConnection OpenWriteConnection()
        {
            var connection = SqliteDatabaseConnection.Open(_path, SqliteOpenMode.ReadWrite, _options);
            EnsureWriteAheadLog(connection);
            return connection;
        }

        /// <summary>
        /// Files are kept with a rollback journal while closed, so that opening one to read creates no -wal and -shm
        /// files beside it; while a store writes, the file uses the write-ahead log, so that readers aren't blocked
        /// by a write. The first writable connection of a store switches it; <see cref="Dispose"/> switches back.
        /// </summary>
        private void EnsureWriteAheadLog(SqliteDatabaseConnection connection)
        {
            if (_inMemory || _usesWriteAheadLog)
                return;
            _usesWriteAheadLog = true;
            var switched = TrySetJournalMode(connection, "WAL");
            connection.Execute($"PRAGMA busy_timeout = {_options.BusyTimeoutMs}");
            if (!switched)
                _logger.LogWarning("{path} could not be switched to the write-ahead log, as a read is in progress: " +
                    "writes use the rollback journal, and may wait for readers", _path);
        }

        /// <summary>
        /// Sets the journal mode without waiting: the change needs the only lock on the database, and fails if any
        /// other connection, in this process or another, is reading it (or, for the write-ahead log, has it open)
        /// </summary>
        private static bool TrySetJournalMode(SqliteDatabaseConnection connection, string mode)
        {
            try
            {
                // through the native API: Microsoft.Data.Sqlite retries a busy statement until its command timeout
                connection.Execute("PRAGMA busy_timeout = 0");
                if (raw.sqlite3_exec(connection.Connection.Handle, $"PRAGMA journal_mode = {mode}") != raw.SQLITE_OK)
                    return false;
                var result = connection.Command("PRAGMA journal_mode").ExecuteScalar() as string;
                return string.Equals(result, mode, StringComparison.OrdinalIgnoreCase);
            }
            catch (SqliteException)
            {
                return false;
            }
        }

        /// <summary>
        /// Switches a file back to the rollback journal, which removes its -wal and -shm files. It does nothing if
        /// another connection has the file open; the last writer to close switches it.
        /// </summary>
        internal static bool TryRestoreRollbackJournal(string path, SqliteEngineOptions options)
        {
            try
            {
                using (var connection = SqliteDatabaseConnection.Open(path, SqliteOpenMode.ReadWrite, options))
                    return TrySetJournalMode(connection, "DELETE");
            }
            catch (SqliteException)
            {
                return false;
            }
        }

        private SqliteDatabaseConnection AcquireWriter()
        {
            if (_disposed)
                throw new ObjectDisposedException(nameof(SqliteEntityStore));
            if (Interlocked.CompareExchange(ref _writerInUse, 1, 0) != 0)
                throw new XbimException("Another write transaction is already running on this model");
            try
            {
                // the writer is opened writable even when the model was opened for reading, as Esent does
                if (_writer == null)
                {
                    _writer = SqliteDatabaseConnection.Open(_path, SqliteOpenMode.ReadWrite, _options);
                    EnsureWriteAheadLog(_writer);
                }
                return _writer;
            }
            catch
            {
                Interlocked.Exchange(ref _writerInUse, 0);
                throw;
            }
        }

        private void ReleaseWriter()
        {
            Interlocked.Exchange(ref _writerInUse, 0);
        }

        #endregion

        #region IEntityStore reads

        public byte[] ReadHeader()
        {
            var connection = Rent();
            try
            {
                var command = connection.Command("SELECT value FROM metadata WHERE name = $p0", 1);
                command.Parameters[0].Value = SqliteSchema.HeaderKey;
                return command.ExecuteScalar() as byte[];
            }
            finally
            {
                Return(connection);
            }
        }

        public bool Contains(int label)
        {
            var connection = Rent();
            try
            {
                var command = connection.Command("SELECT 1 FROM entities WHERE label = $p0", 1);
                command.Parameters[0].Value = label;
                return command.ExecuteScalar() != null;
            }
            finally
            {
                Return(connection);
            }
        }

        public bool TryGet(int label, out StoredEntity entity)
        {
            var connection = Rent();
            try
            {
                var command = connection.Command("SELECT type_id, data FROM entities WHERE label = $p0", 1);
                command.Parameters[0].Value = label;
                using (var reader = command.ExecuteReader())
                {
                    if (reader.Read())
                    {
                        entity = new StoredEntity(label, (short)reader.GetInt32(0), reader.IsDBNull(1) ? null : (byte[])reader.GetValue(1));
                        return true;
                    }
                }
            }
            finally
            {
                Return(connection);
            }
            entity = default;
            return false;
        }

        public bool TryGetTypeId(int label, out short typeId)
        {
            var connection = Rent();
            try
            {
                var command = connection.Command("SELECT type_id FROM entities WHERE label = $p0", 1);
                command.Parameters[0].Value = label;
                var value = command.ExecuteScalar();
                typeId = value == null ? (short)0 : Convert.ToInt16(value);
                return value != null;
            }
            finally
            {
                Return(connection);
            }
        }

        public IEnumerable<StoredEntity> Scan(IReadOnlyCollection<short> typeIds, bool withData)
        {
            if (typeIds != null && typeIds.Count == 0)
                return Enumerable.Empty<StoredEntity>();
            var columns = withData ? "label, type_id, data" : "label, type_id";
            string filter;
            if (typeIds == null)
                filter = "1 = 1";
            else if (typeIds.Count == 1)
                filter = $"type_id = {typeIds.First()}";
            else
                filter = $"type_id IN ({string.Join(",", typeIds.OrderBy(t => t))})";
            return Query($"SELECT {columns} FROM entities WHERE {filter}", "label", null, withData);
        }

        public IEnumerable<StoredEntity> Lookup(short typeId, int key, bool withData)
        {
            var columns = withData ? "e.label, e.type_id, e.data" : "e.label, e.type_id";
            return Query($"SELECT {columns} FROM entity_index i JOIN entities e ON e.label = i.label WHERE i.type_id = $p0 AND i.key = $p1",
                "i.label", new object[] { typeId, key }, withData);
        }

        /// <summary>
        /// Runs a query whose rows come in label order
        /// </summary>
        /// <param name="select">The statement without its ORDER BY; parameters are $p0, $p1...</param>
        /// <param name="labelColumn">The label column, to order by</param>
        /// <param name="parameters">Values of $p0, $p1..., or null</param>
        /// <param name="withData">True if the third column holds the properties</param>
        private IEnumerable<StoredEntity> Query(string select, string labelColumn, object[] parameters, bool withData)
        {
            parameters = parameters ?? new object[0];
            return _inMemory
                ? QueryInChunks(select, labelColumn, parameters, withData)
                : QueryStreaming($"{select} ORDER BY {labelColumn}", parameters, withData);
        }

        private IEnumerable<StoredEntity> QueryStreaming(string sql, object[] parameters, bool withData)
        {
            var connection = Rent();
            try
            {
                var command = connection.Command(sql, parameters.Length);
                for (var i = 0; i < parameters.Length; i++)
                    command.Parameters[i].Value = parameters[i];
                using (var reader = command.ExecuteReader())
                {
                    while (reader.Read())
                        yield return ReadRow(reader, withData);
                }
            }
            finally
            {
                Return(connection);
            }
        }

        /// <summary>
        /// Reads the rows a chunk at a time, by label range, and returns each chunk once its statement is done, so
        /// that no lock is held while the caller works on the rows
        /// </summary>
        private IEnumerable<StoredEntity> QueryInChunks(string select, string labelColumn, object[] parameters, bool withData)
        {
            var sql = $"{select} AND {labelColumn} > $p{parameters.Length} ORDER BY {labelColumn} LIMIT {ChunkSize}";
            var chunk = new List<StoredEntity>(ChunkSize);
            var last = int.MinValue;
            while (true)
            {
                chunk.Clear();
                var connection = Rent();
                try
                {
                    var command = connection.Command(sql, parameters.Length + 1);
                    for (var i = 0; i < parameters.Length; i++)
                        command.Parameters[i].Value = parameters[i];
                    command.Parameters[parameters.Length].Value = last;
                    using (var reader = command.ExecuteReader())
                        while (reader.Read())
                            chunk.Add(ReadRow(reader, withData));
                }
                finally
                {
                    Return(connection);
                }
                foreach (var row in chunk)
                    yield return row;
                if (chunk.Count < ChunkSize)
                    yield break;
                last = chunk[chunk.Count - 1].Label;
            }
        }

        private static StoredEntity ReadRow(SqliteDataReader reader, bool withData)
        {
            var data = withData && !reader.IsDBNull(2) ? (byte[])reader.GetValue(2) : null;
            return new StoredEntity(reader.GetInt32(0), (short)reader.GetInt32(1), data);
        }

        public long Count(IReadOnlyCollection<short> typeIds)
        {
            if (typeIds != null && typeIds.Count == 0)
                return 0;
            var sql = typeIds == null
                ? "SELECT count(*) FROM entities"
                : $"SELECT count(*) FROM entities WHERE type_id IN ({string.Join(",", typeIds.OrderBy(t => t))})";
            var connection = Rent();
            try
            {
                return Convert.ToInt64(connection.Command(sql).ExecuteScalar());
            }
            finally
            {
                Return(connection);
            }
        }

        public int HighestLabel()
        {
            var connection = Rent();
            try
            {
                return HighestLabel(connection);
            }
            finally
            {
                Return(connection);
            }
        }

        private static int HighestLabel(SqliteDatabaseConnection connection)
        {
            return Convert.ToInt32(connection.Command("SELECT coalesce(max(label), 0) FROM entities").ExecuteScalar());
        }

        #endregion

        #region Writes

        public IEntityStoreWriter BeginWrite()
        {
            return new Writer(this, AcquireWriter());
        }

        public IEntitySink BeginImport()
        {
            return new ImportSink(this, AcquireWriter());
        }

        /// <summary>
        /// Adds an entity on the given connection, which has a transaction open
        /// </summary>
        /// <returns>False if the label is in use</returns>
        private bool InsertEntity(SqliteDatabaseConnection connection, int label, short typeId, byte[] data, IEnumerable<int> indexKeys)
        {
            var insert = connection.Command("INSERT OR IGNORE INTO entities (label, type_id, data) VALUES ($p0, $p1, $p2)", 3);
            insert.Parameters[0].Value = label;
            insert.Parameters[1].Value = typeId;
            insert.Parameters[2].Value = (object)data ?? DBNull.Value;
            if (insert.ExecuteNonQuery() == 0)
            {
                _logger.LogError("Failed to add entity #{label}: the label is in use", label);
                return false;
            }
            InsertIndexKeys(connection, label, typeId, indexKeys);
            return true;
        }

        private static void InsertIndexKeys(SqliteDatabaseConnection connection, int label, short typeId, IEnumerable<int> indexKeys)
        {
            if (indexKeys == null)
                return;
            var command = connection.Command("INSERT OR IGNORE INTO entity_index (type_id, key, label) VALUES ($p0, $p1, $p2)", 3);
            command.Parameters[0].Value = typeId;
            command.Parameters[2].Value = label;
            foreach (var key in indexKeys.Distinct())
            {
                command.Parameters[1].Value = key;
                command.ExecuteNonQuery();
            }
        }

        private static void WriteHeader(SqliteDatabaseConnection connection, byte[] header)
        {
            var command = connection.Command("INSERT OR REPLACE INTO metadata (name, value) VALUES ($p0, $p1)", 2);
            command.Parameters[0].Value = SqliteSchema.HeaderKey;
            command.Parameters[1].Value = header;
            command.ExecuteNonQuery();
        }

        /// <summary>
        /// The write transaction of a model transaction
        /// </summary>
        private sealed class Writer : IEntityStoreWriter
        {
            private readonly SqliteEntityStore _store;
            private readonly SqliteDatabaseConnection _connection;

            // In memory, an open write transaction would stop every other connection from reading (memdb locks
            // readers out while a writer holds its reserved lock). The writes are therefore queued and applied in
            // one short transaction on commit; other connections keep seeing the committed state, as with a file.
            private readonly bool _deferred;
            private readonly List<Action<SqliteDatabaseConnection>> _queue = new List<Action<SqliteDatabaseConnection>>();
            private readonly HashSet<int> _queuedLabels = new HashSet<int>();
            private int _queuedHighest;
            private bool _disposed;

            internal Writer(SqliteEntityStore store, SqliteDatabaseConnection connection)
            {
                _store = store;
                _connection = connection;
                _deferred = store._inMemory;
                try
                {
                    Begin();
                }
                catch
                {
                    store.ReleaseWriter();
                    throw;
                }
            }

            public bool IsActive { get; private set; }

            public bool Insert(int label, short typeId, byte[] data, IEnumerable<int> indexKeys)
            {
                if (!_deferred)
                    return _store.InsertEntity(_connection, label, typeId, data, indexKeys);
                if (_queuedLabels.Contains(label) || _store.Contains(label))
                {
                    _store._logger.LogError("Failed to add entity #{label}: the label is in use", label);
                    return false;
                }
                var keys = indexKeys?.ToList();
                _queue.Add(c => _store.InsertEntity(c, label, typeId, data, keys));
                _queuedLabels.Add(label);
                _queuedHighest = Math.Max(_queuedHighest, label);
                return true;
            }

            public void Update(int label, short typeId, byte[] data, IEnumerable<int> indexKeys)
            {
                if (!_deferred)
                {
                    UpdateNow(_connection, label, typeId, data, indexKeys);
                    return;
                }
                if (!_queuedLabels.Contains(label) && !_store.Contains(label))
                    throw new XbimException("Error updating an entity in the database",
                        new XbimException("Attempt to update an entity that does not exist in the model"));
                var keys = indexKeys?.ToList();
                _queue.Add(c => UpdateNow(c, label, typeId, data, keys));
            }

            private static void UpdateNow(SqliteDatabaseConnection connection, int label, short typeId, byte[] data, IEnumerable<int> indexKeys)
            {
                try
                {
                    var update = connection.Command("UPDATE entities SET type_id = $p1, data = $p2 WHERE label = $p0", 3);
                    update.Parameters[0].Value = label;
                    update.Parameters[1].Value = typeId;
                    update.Parameters[2].Value = (object)data ?? DBNull.Value;
                    if (update.ExecuteNonQuery() == 0)
                        throw new XbimException("Attempt to update an entity that does not exist in the model");
                    // as in Esent, keys the entity no longer has are left in the index: lookups re-check their condition
                    InsertIndexKeys(connection, label, typeId, indexKeys);
                }
                catch (Exception e)
                {
                    throw new XbimException("Error updating an entity in the database", e);
                }
            }

            public int HighestLabel() => _deferred
                ? Math.Max(_store.HighestLabel(), _queuedHighest)
                : SqliteEntityStore.HighestLabel(_connection);

            public void WriteHeader(byte[] header)
            {
                if (_deferred)
                    _queue.Add(c => SqliteEntityStore.WriteHeader(c, header));
                else
                    SqliteEntityStore.WriteHeader(_connection, header);
            }

            public void Begin()
            {
                if (!_deferred)
                    _connection.Execute("BEGIN IMMEDIATE");
                IsActive = true;
            }

            public void Commit()
            {
                if (_deferred)
                    ApplyQueue();
                else
                    _connection.Execute("COMMIT");
                IsActive = false;
            }

            private void ApplyQueue()
            {
                try
                {
                    if (_queue.Count == 0)
                        return;
                    _connection.Execute("BEGIN IMMEDIATE");
                    try
                    {
                        foreach (var write in _queue)
                            write(_connection);
                        _connection.Execute("COMMIT");
                    }
                    catch
                    {
                        _connection.Execute("ROLLBACK");
                        throw;
                    }
                }
                finally
                {
                    ClearQueue();
                }
            }

            private void ClearQueue()
            {
                _queue.Clear();
                _queuedLabels.Clear();
                _queuedHighest = 0;
            }

            public void Rollback()
            {
                if (!IsActive)
                    return;
                if (_deferred)
                    ClearQueue();
                else
                    _connection.Execute("ROLLBACK");
                IsActive = false;
            }

            public void Dispose()
            {
                if (_disposed)
                    return;
                _disposed = true;
                try
                {
                    Rollback();
                }
                finally
                {
                    _store.ReleaseWriter();
                }
            }
        }

        /// <summary>
        /// The destination of a STEP import. The indexer commits every few entities; this commits only every
        /// <see cref="SqliteEngineOptions.ImportCommitInterval"/> entities, as each SQLite commit has a cost.
        /// </summary>
        private sealed class ImportSink : IEntitySink, IDisposable
        {
            private readonly SqliteEntityStore _store;
            private readonly SqliteDatabaseConnection _connection;
            private int _sinceCommit;
            private bool _disposed;

            internal ImportSink(SqliteEntityStore store, SqliteDatabaseConnection connection)
            {
                _store = store;
                _connection = connection;
            }

            public IEntitySinkTransaction BeginTransaction() => new ImportTransaction(this);

            public void AddEntity(int label, short typeId, IEnumerable<int> indexKeys, byte[] data, bool? indexed, IEntitySinkTransaction transaction)
            {
                if (_store.InsertEntity(_connection, label, typeId, data, indexKeys))
                    _sinceCommit++;
            }

            public void WriteHeader(IStepFileHeader header)
            {
                SqliteEntityStore.WriteHeader(_connection, EntityInstanceCache.HeaderToBinary(header));
            }

            public void Dispose()
            {
                if (_disposed)
                    return;
                _disposed = true;
                _store.ReleaseWriter();
            }

            private enum State { Active, Deferred, Committed, Closed }

            private sealed class ImportTransaction : IEntitySinkTransaction
            {
                private readonly ImportSink _sink;
                private State _state;

                internal ImportTransaction(ImportSink sink)
                {
                    _sink = sink;
                    _sink._connection.Execute("BEGIN IMMEDIATE");
                    _state = State.Active;
                }

                public void Commit()
                {
                    if (_state != State.Active)
                        return;
                    if (_sink._sinceCommit >= _sink._store._options.ImportCommitInterval)
                    {
                        CommitNow();
                        _state = State.Committed;
                    }
                    else
                        _state = State.Deferred; // committed when the batch is full, or on dispose
                }

                public void Begin()
                {
                    if (_state == State.Committed)
                        _sink._connection.Execute("BEGIN IMMEDIATE");
                    if (_state == State.Committed || _state == State.Deferred)
                        _state = State.Active;
                }

                public void Dispose()
                {
                    if (_state == State.Deferred)
                        CommitNow();
                    else if (_state == State.Active)
                        _sink._connection.Execute("ROLLBACK");
                    _state = State.Closed;
                }

                private void CommitNow()
                {
                    _sink._connection.Execute("COMMIT");
                    _sink._sinceCommit = 0;
                }
            }
        }

        #endregion

        public void Dispose()
        {
            if (_disposed)
                return;
            _disposed = true;
            while (_idle.TryTake(out _)) { }
            foreach (var connection in _all.Keys)
                SafeDispose(connection);
            _all.Clear();
            if (_writer != null)
                SafeDispose(_writer);
            _writer = null;
            // last: closing it frees an in-memory database
            if (_keeper != null)
                SafeDispose(_keeper);
            _keeper = null;
            // a file at rest keeps a rollback journal, so that read-only opens leave no -wal and -shm files
            if (_usesWriteAheadLog && !_inMemory && !TryRestoreRollbackJournal(_path, _options))
                _logger.LogDebug("{path} is still open elsewhere: it keeps the write-ahead log until its last writer closes", _path);
        }

        private void SafeDispose(SqliteDatabaseConnection connection)
        {
            try
            {
                connection.Dispose();
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Failed to close a connection to {path}", _path);
            }
        }
    }
}
