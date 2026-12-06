using Microsoft.Extensions.Logging;
using System;
using Xbim.Common.Geometry;

namespace Xbim.IO.Sqlite.Geometry
{
    /// <summary>
    /// <see cref="IGeometryStore"/> over the shape_geometry and shape_instances tables of an .xbimp file.
    /// Same behaviour as the Esent geometry store: <see cref="BeginInit"/> replaces all the geometry, and the
    /// reference counts are updated when the initialiser commits.
    /// </summary>
    internal sealed class SqliteGeometryStore : IGeometryStore
    {
        private readonly SqliteModel _model;
        private readonly ILogger _logger;
        private SqliteGeometryInitialiser _currentTransaction;
        private bool _disposed;

        internal SqliteGeometryStore(SqliteModel model, ILoggerFactory loggerFactory)
        {
            _model = model;
            _logger = loggerFactory.CreateLogger<SqliteGeometryStore>();
        }

        internal SqliteEntityStore Store => _model.EntityStore ?? throw new InvalidOperationException("The model is not open");

        public IGeometryStoreInitialiser BeginInit()
        {
            if (_currentTransaction != null)
                throw new Exception("A transaction is in operation on the geometry store");
            try
            {
                _currentTransaction = new SqliteGeometryInitialiser(this, Store.OpenWriteConnection(), Store.IsInMemory);
                return _currentTransaction;
            }
            catch (Exception e)
            {
                _currentTransaction = null;
                throw new Exception("Begin initialisation failed on Geometry Store", e);
            }
        }

        internal void EndInit(SqliteGeometryInitialiser transaction)
        {
            if (transaction != _currentTransaction)
                throw new ArgumentException("The transaction is not the one that is currently running", nameof(transaction));
            try
            {
                _currentTransaction.UpdateReferenceCounts();
                _currentTransaction.CommitWork();
            }
            finally
            {
                _currentTransaction.Dispose();
                _currentTransaction = null;
            }
        }

        internal void Abandon(SqliteGeometryInitialiser transaction)
        {
            if (transaction == _currentTransaction)
                _currentTransaction = null;
        }

        public IGeometryStoreReader BeginRead()
        {
            return new SqliteGeometryStoreReader(Store);
        }

        public bool IsEmpty
        {
            get
            {
                try
                {
                    var connection = Store.Rent();
                    try
                    {
                        return connection.Command("SELECT 1 FROM shape_geometry LIMIT 1").ExecuteScalar() == null;
                    }
                    finally
                    {
                        Store.Return(connection);
                    }
                }
                catch (Exception ex)
                {
                    _logger.LogWarning(ex, "SQLite model {path} has no readable geometry tables", _model.DatabaseName);
                    return true;
                }
            }
        }

        public void Dispose()
        {
            if (_disposed)
                return;
            _disposed = true;
            // an initialiser still open here was not committed: its work is rolled back
            _currentTransaction?.Dispose();
            _currentTransaction = null;
        }
    }
}
