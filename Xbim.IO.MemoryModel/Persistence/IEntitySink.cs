using System;
using System.Collections.Generic;
using Xbim.Common.Step21;

namespace Xbim.IO.Persistence
{
    /// <summary>
    /// Destination of the entities produced by an import, such as the entity table of a persistent model
    /// </summary>
    internal interface IEntitySink
    {
        /// <summary>
        /// Starts a transaction for a batch of <see cref="AddEntity"/> calls
        /// </summary>
        IEntitySinkTransaction BeginTransaction();

        /// <summary>
        /// Stores an entity in its binary form
        /// </summary>
        /// <param name="label">Entity label</param>
        /// <param name="typeId">Express type id</param>
        /// <param name="indexKeys">Labels of the entities this entity references through indexed attributes, or null</param>
        /// <param name="data">Entity properties in the binary entity format</param>
        /// <param name="indexed">True if the entity's class is indexed</param>
        /// <param name="transaction">The transaction the entity is added in</param>
        void AddEntity(int label, short typeId, IEnumerable<int> indexKeys, byte[] data, bool? indexed, IEntitySinkTransaction transaction);

        /// <summary>
        /// Stores the file header
        /// </summary>
        void WriteHeader(IStepFileHeader header);
    }

    /// <summary>
    /// A transaction of an <see cref="IEntitySink"/>. Disposing it without committing rolls it back.
    /// </summary>
    internal interface IEntitySinkTransaction : IDisposable
    {
        /// <summary>
        /// Commits the work done so far
        /// </summary>
        void Commit();

        /// <summary>
        /// Starts a new transaction after a <see cref="Commit"/>
        /// </summary>
        void Begin();
    }
}
