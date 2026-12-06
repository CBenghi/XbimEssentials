using Xbim.IO.Persistence;

namespace Xbim.IO.Esent
{
    /// <summary>
    /// Adapts an <see cref="EsentLazyDBTransaction"/> to <see cref="IEntitySinkTransaction"/>.
    /// </summary>
    /// <remarks>The transaction is a mutable struct held in a field, so Commit, Begin and Dispose act on the same
    /// state, as they did on the local variable this replaces</remarks>
    internal sealed class EsentEntitySinkTransaction : IEntitySinkTransaction
    {
        private EsentLazyDBTransaction _transaction;

        internal EsentEntitySinkTransaction(EsentLazyDBTransaction transaction)
        {
            _transaction = transaction;
        }

        /// <summary>
        /// The wrapped transaction, as a copy, which is how it was passed to the cursor before
        /// </summary>
        internal EsentLazyDBTransaction Transaction => _transaction;

        public void Commit() => _transaction.Commit();

        public void Begin() => _transaction.Begin();

        public void Dispose() => _transaction.Dispose();
    }
}
