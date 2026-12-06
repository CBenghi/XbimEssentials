using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using Xbim.Common;
using Xbim.Common.Exceptions;
using Xbim.IO.Persistence.Cache;

namespace Xbim.IO.Sqlite
{
    /// <summary>
    /// A read and write transaction on a <see cref="SqliteModel"/>. Same rules as the Esent model's
    /// XbimReadWriteTransaction: changes are written to the database on commit, a rollback undoes them in memory
    /// and in the database, and <see cref="Pulse"/> commits and restarts the transaction every
    /// <see cref="TransactionBatchSize"/> operations.
    /// </summary>
    public class SqliteModelTransaction : ITransaction, IPulsedTransaction
    {
        private readonly SqliteModel _model;
        private readonly IEntityStoreWriter _writer;
        private readonly List<Action> _undoActions = new List<Action>();
        private int _pulseCount;
        private bool _inTransaction;
        private bool _disposed;

        internal SqliteModelTransaction(SqliteModel model, IEntityStoreWriter writer, string name)
        {
            _model = model;
            _writer = writer;
            Name = name;
            _inTransaction = true;
        }

        /// <summary>
        /// The maximum number of pulse actions before a transaction is automatically committed, default is 100
        /// </summary>
        public int TransactionBatchSize { get; set; } = 100;

        /// <summary>
        /// The name of the transaction
        /// </summary>
        public string Name { get; }

        /// <summary>
        /// Increments the pulse count for the transaction, if the pulse count exceeds the batch size the transaction
        /// is committed and restarted
        /// </summary>
        public int Pulse()
        {
            var count = Interlocked.Increment(ref _pulseCount);
            if (count % TransactionBatchSize == TransactionBatchSize - 1)
            {
                Commit();
                Begin();
            }
            return count;
        }

        /// <summary>
        /// Writes the changes to the database and commits them
        /// </summary>
        public void Commit()
        {
            try
            {
                _model.Flush();
                _writer.Commit();
                _model.CurrentTransaction = null;
            }
            finally
            {
                _inTransaction = false;
            }
        }

        /// <summary>
        /// Starts the transaction again after a commit
        /// </summary>
        public void Begin()
        {
            try
            {
                _writer.Begin();
                _model.CurrentTransaction = this;
            }
            finally
            {
                _inTransaction = true;
            }
        }

        /// <summary>
        /// The entities changed in this transaction
        /// </summary>
        public IEnumerable<IInstantiableEntity> Modified()
        {
            return _model.Cache.Modified().OfType<IInstantiableEntity>();
        }

        /// <summary>
        /// Undoes the changes, in memory and in the database
        /// </summary>
        public void RollBack()
        {
            try
            {
                // roll the transaction back to front
                for (var i = _undoActions.Count - 1; i >= 0; i--)
                    _undoActions[i]();

                if (_inTransaction)
                {
                    _writer.Rollback();
                    // entities added since the last commit are gone from the store
                    _model.Cache.InvalidateTypeIndex();
                }
                _inTransaction = false;
                _model.CurrentTransaction = null;
            }
            catch (Exception e)
            {
                throw new XbimException("It wasn't possible to roll back transaction '" + Name + "'. Model is inconsistent now.", e);
            }
        }

        void ITransaction.DoReversibleAction(Action doAction, Action undoAction, IPersistEntity entity, ChangeType changeType, int property)
        {
            OnEntityChanging(entity, changeType, property);

            doAction();
            _undoActions.Add(undoAction);

            OnEntityChanged(entity, changeType, property);
            _model.HandleEntityChange(changeType, entity, property);
        }

        public event EntityChangedHandler EntityChanged;
        public event EntityChangingHandler EntityChanging;

        protected virtual void OnEntityChanged(IPersistEntity entity, ChangeType change, int property)
        {
            EntityChanged?.Invoke(entity, change, property);
        }

        protected virtual void OnEntityChanging(IPersistEntity entity, ChangeType change, int property)
        {
            EntityChanging?.Invoke(entity, change, property);
        }

        /// <summary>
        /// Rolls back the transaction if it was not committed, and ends it
        /// </summary>
        public void Dispose()
        {
            Dispose(true);
            GC.SuppressFinalize(this);
        }

        protected virtual void Dispose(bool disposing)
        {
            if (_disposed) return;
            _disposed = true;
            if (!disposing) return;
            try
            {
                if (_inTransaction)
                    RollBack();
                _undoActions.Clear();
            }
            finally
            {
                _inTransaction = false;
                _model.EndTransaction();
            }
        }
    }
}
