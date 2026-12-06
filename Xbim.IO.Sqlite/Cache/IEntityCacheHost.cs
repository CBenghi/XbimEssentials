using Xbim.Common;
using Xbim.Common.Step21;

namespace Xbim.IO.Persistence.Cache
{
    /// <summary>
    /// The services of the model that owns an <see cref="EntityInstanceCache"/>, used by the cache's imports and
    /// queries
    /// </summary>
    internal interface IEntityCacheHost
    {
        /// <summary>
        /// The model's file header. Setting it also stores it, as the model's own setter does.
        /// </summary>
        IStepFileHeader Header { get; set; }

        /// <summary>
        /// The inverse cache in use, or null
        /// </summary>
        InverseCache InverseCache { get; }

        /// <summary>
        /// Starts a model transaction, which an import fills and pulses
        /// </summary>
        IPulsedTransaction BeginTransaction(string name);
    }

    /// <summary>
    /// A model transaction that commits and restarts itself every few operations
    /// </summary>
    internal interface IPulsedTransaction : ITransaction
    {
        /// <summary>
        /// Counts an operation, and commits and restarts the transaction when a batch is complete
        /// </summary>
        int Pulse();
    }
}
