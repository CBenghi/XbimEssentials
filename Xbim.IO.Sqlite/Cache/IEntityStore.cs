using System;
using System.Collections.Generic;
using Xbim.IO.Persistence;

namespace Xbim.IO.Persistence.Cache
{
    /// <summary>
    /// An entity as kept by an <see cref="IEntityStore"/>: its label, its express type id and its properties in the
    /// binary entity format
    /// </summary>
    internal readonly struct StoredEntity
    {
        internal StoredEntity(int label, short typeId, byte[] data)
        {
            Label = label;
            TypeId = typeId;
            Data = data;
        }

        internal int Label { get; }

        internal short TypeId { get; }

        /// <summary>
        /// The properties in the binary entity format. Null when they were not requested, or for an entity that was
        /// created in a transaction and has no properties written yet
        /// </summary>
        internal byte[] Data { get; }
    }

    /// <summary>
    /// The storage that <see cref="EntityInstanceCache"/> works on. It is database-neutral and set-based: an
    /// implementation answers whole queries, with no cursor operations, so that a database can run each as a single
    /// statement.
    /// </summary>
    /// <remarks>
    /// <para>Reads see the committed state of the store, as Esent's pooled cursors do: the changes of an open write
    /// transaction are visible only through its <see cref="IEntityStoreWriter"/>. The cache keeps the entities it
    /// created or changed, so it doesn't need to read them back.</para>
    /// <para>Enumerations hold database resources until they are disposed, and return rows in label order unless
    /// stated otherwise.</para>
    /// <para>This file and <see cref="EntityInstanceCache"/> must not depend on any database library, so that they
    /// can move to the shared core (Xbim.IO.MemoryModel, namespace Xbim.IO.Persistence) if another engine uses
    /// them.</para>
    /// </remarks>
    internal interface IEntityStore : IDisposable
    {
        /// <summary>
        /// The file header in its binary form, or null if none has been written
        /// </summary>
        byte[] ReadHeader();

        /// <summary>
        /// True if an entity with this label is stored
        /// </summary>
        bool Contains(int label);

        /// <summary>
        /// Gets one entity, with its properties
        /// </summary>
        /// <returns>False if no entity has this label</returns>
        bool TryGet(int label, out StoredEntity entity);

        /// <summary>
        /// Gets the express type id of one entity, without its properties
        /// </summary>
        /// <returns>False if no entity has this label</returns>
        bool TryGetTypeId(int label, out short typeId);

        /// <summary>
        /// Enumerates the entities of the given types, or of all types if <paramref name="typeIds"/> is null
        /// </summary>
        /// <param name="typeIds">Express type ids to return, or null for all</param>
        /// <param name="withData">False to leave out the properties, which is faster</param>
        IEnumerable<StoredEntity> Scan(IReadOnlyCollection<short> typeIds, bool withData);

        /// <summary>
        /// Enumerates the entities of one type that reference the entity labelled <paramref name="key"/> through
        /// an indexed attribute. The result may include entities that no longer reference it: callers re-check
        /// the condition they search for.
        /// </summary>
        IEnumerable<StoredEntity> Lookup(short typeId, int key, bool withData);

        /// <summary>
        /// The number of entities, of the given types or of all types if <paramref name="typeIds"/> is null
        /// </summary>
        long Count(IReadOnlyCollection<short> typeIds);

        /// <summary>
        /// The highest label in use, or 0 if the store is empty
        /// </summary>
        int HighestLabel();

        /// <summary>
        /// Starts the write transaction. There is at most one at a time.
        /// </summary>
        IEntityStoreWriter BeginWrite();

        /// <summary>
        /// Starts a write transaction for an import, which stores entities in batches through
        /// <see cref="IEntitySink"/>. It commits less often than the importer asks, for speed.
        /// </summary>
        IEntitySink BeginImport();
    }

    /// <summary>
    /// The write transaction of an <see cref="IEntityStore"/>. Disposing it without committing rolls it back.
    /// </summary>
    internal interface IEntityStoreWriter : IDisposable
    {
        /// <summary>
        /// Adds an entity. An entity with the same label is not replaced: the clash is logged and the call ignored,
        /// as Esent does.
        /// </summary>
        /// <param name="label">Entity label</param>
        /// <param name="typeId">Express type id</param>
        /// <param name="data">The properties, or null for a new entity whose properties are written later</param>
        /// <param name="indexKeys">Labels the entity references through indexed attributes, or null</param>
        /// <returns>False if the label was in use and nothing was added</returns>
        bool Insert(int label, short typeId, byte[] data, IEnumerable<int> indexKeys);

        /// <summary>
        /// Replaces the properties and the index keys of a stored entity
        /// </summary>
        void Update(int label, short typeId, byte[] data, IEnumerable<int> indexKeys);

        /// <summary>
        /// The highest label in use, including the entities added in this transaction
        /// </summary>
        int HighestLabel();

        /// <summary>
        /// Stores the file header in its binary form
        /// </summary>
        void WriteHeader(byte[] header);

        /// <summary>
        /// True while the transaction is open, between <see cref="Begin"/> and <see cref="Commit"/> or
        /// <see cref="Rollback"/>
        /// </summary>
        bool IsActive { get; }

        /// <summary>
        /// Commits the work done so far. <see cref="Begin"/> starts the next transaction.
        /// </summary>
        void Commit();

        /// <summary>
        /// Discards the work done since the last commit
        /// </summary>
        void Rollback();

        /// <summary>
        /// Starts a new transaction after <see cref="Commit"/> or <see cref="Rollback"/>
        /// </summary>
        void Begin();
    }
}
