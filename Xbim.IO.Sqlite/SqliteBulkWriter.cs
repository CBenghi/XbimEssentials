using Microsoft.Data.Sqlite;
using System;

namespace Xbim.IO.Sqlite
{
    /// <summary>
    /// Writes a new .xbimp file from rows that are copied as they are stored elsewhere, keeping their labels. It is
    /// the destination of the Esent converter: entity blobs and geometry rows are written byte for byte, and nothing
    /// is parsed.
    /// </summary>
    /// <remarks>
    /// Rows are committed every <see cref="SqliteEngineOptions.ImportCommitInterval"/> rows. If the writer is
    /// disposed before <see cref="Complete"/>, the file is deleted.
    /// </remarks>
    internal sealed class SqliteBulkWriter : IDisposable
    {
        private const string InsertEntity = "INSERT INTO entities (label, type_id, data) VALUES ($p0, $p1, $p2)";
        private const string InsertIndexKey = "INSERT OR IGNORE INTO entity_index (type_id, key, label) VALUES ($p0, $p1, $p2)";
        private const string InsertGeometry =
            "INSERT INTO shape_geometry (label, ifc_shape_label, geometry_hash, cost, reference_count, lod, format, bounding_box, shape_data) " +
            "VALUES ($p0, $p1, $p2, $p3, $p4, $p5, $p6, $p7, $p8)";
        private const string InsertInstance =
            "INSERT INTO shape_instances (label, ifc_type_id, product_label, style_label, shape_label, context, representation_type, transformation, bounding_box) " +
            "VALUES ($p0, $p1, $p2, $p3, $p4, $p5, $p6, $p7, $p8)";

        private readonly string _path;
        private readonly int _commitInterval;
        private readonly SqliteDatabaseConnection _connection;
        private int _sinceCommit;
        private bool _completed;
        private bool _disposed;

        /// <summary>
        /// Creates the file, overwriting any existing one, and starts the first transaction
        /// </summary>
        internal SqliteBulkWriter(string path, SqliteEngineOptions options)
        {
            options = options ?? new SqliteEngineOptions();
            _path = path;
            _commitInterval = Math.Max(1, options.ImportCommitInterval);
            SqliteEntityStore.Create(path, options);
            try
            {
                _connection = SqliteDatabaseConnection.Open(path, SqliteOpenMode.ReadWrite, options);
                // the write-ahead log while writing; Complete leaves the file with a rollback journal, as files at rest are
                _connection.Execute("PRAGMA journal_mode = WAL");
                _connection.Execute("BEGIN IMMEDIATE");
            }
            catch
            {
                _connection?.Dispose();
                SqliteEntityStore.DeleteDatabaseFiles(path);
                throw;
            }
        }

        /// <summary>
        /// Stores the STEP header, in the binary form written by <c>IStepFileHeader.Write</c>
        /// </summary>
        internal void WriteHeader(byte[] header)
        {
            WriteMetadata(SqliteSchema.HeaderKey, header);
        }

        /// <summary>
        /// Stores a value in the metadata table, replacing any value of the same name
        /// </summary>
        internal void WriteMetadata(string name, object value)
        {
            Execute("INSERT OR REPLACE INTO metadata (name, value) VALUES ($p0, $p1)", name, value);
        }

        /// <summary>
        /// A value of the metadata table of an existing file, or null if it has none; the file is only read
        /// </summary>
        internal static object ReadMetadata(string path, string name, SqliteEngineOptions options)
        {
            using (var connection = SqliteDatabaseConnection.Open(path, SqliteOpenMode.ReadOnly, options ?? new SqliteEngineOptions()))
            {
                var command = connection.Command("SELECT value FROM metadata WHERE name = $p0", 1);
                command.Parameters[0].Value = name;
                var value = command.ExecuteScalar();
                return value == DBNull.Value ? null : value;
            }
        }

        internal void AddEntity(int label, short typeId, byte[] data)
        {
            Execute(InsertEntity, label, typeId, data);
            Counted();
        }

        internal void AddIndexKey(short typeId, int key, int label)
        {
            Execute(InsertIndexKey, typeId, key, label);
            Counted();
        }

        internal void AddShapeGeometry(int label, int ifcShapeLabel, int geometryHash, int cost, int referenceCount, byte lod,
            byte format, byte[] boundingBox, byte[] shapeData)
        {
            Execute(InsertGeometry, label, ifcShapeLabel, geometryHash, cost, referenceCount, lod, format, boundingBox, shapeData);
            Counted();
        }

        internal void AddShapeInstance(int label, short ifcTypeId, int productLabel, int styleLabel, int shapeLabel, int context,
            byte representationType, byte[] transformation, byte[] boundingBox)
        {
            Execute(InsertInstance, label, ifcTypeId, productLabel, styleLabel, shapeLabel, context, representationType,
                transformation, boundingBox);
            Counted();
        }

        /// <summary>
        /// Commits the last rows and keeps the file
        /// </summary>
        internal void Complete()
        {
            if (_completed)
                return;
            _connection.Execute("COMMIT");
            // the file is new and only this connection has it open
            _connection.Execute("PRAGMA journal_mode = DELETE");
            _completed = true;
        }

        private void Execute(string sql, params object[] values)
        {
            var command = _connection.Command(sql, values.Length);
            for (var i = 0; i < values.Length; i++)
                command.Parameters[i].Value = values[i] ?? DBNull.Value;
            command.ExecuteNonQuery();
        }

        private void Counted()
        {
            if (++_sinceCommit < _commitInterval)
                return;
            _connection.Execute("COMMIT");
            _connection.Execute("BEGIN IMMEDIATE");
            _sinceCommit = 0;
        }

        public void Dispose()
        {
            if (_disposed)
                return;
            _disposed = true;
            if (!_completed)
            {
                try { _connection.Execute("ROLLBACK"); }
                catch (SqliteException) { /* no transaction left to roll back */ }
            }
            _connection.Dispose();
            if (!_completed)
                SqliteEntityStore.DeleteDatabaseFiles(_path);
        }
    }
}
