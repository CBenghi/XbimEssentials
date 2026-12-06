using System;
using System.Collections.Concurrent;
using Xbim.Common;
using Xbim.IO.Step21.Parser;

namespace Xbim.IO.Persistence
{
    /// <summary>
    /// The services of a persistent model's entity cache that the import and the binary entity format use
    /// </summary>
    internal interface IPersistedEntityCache
    {
        /// <summary>
        /// The model the cache belongs to
        /// </summary>
        IModel Model { get; }

        /// <summary>
        /// True if entities are kept in <see cref="Read"/> once they have been loaded
        /// </summary>
        bool IsCaching { get; }

        /// <summary>
        /// The entities loaded so far, by label
        /// </summary>
        ConcurrentDictionary<int, IPersistEntity> Read { get; }

        /// <summary>
        /// References to entities that had not been loaded when they were read
        /// </summary>
        BlockingCollection<StepForwardReference> ForwardReferences { get; }

        /// <summary>
        /// Records a reference to an entity that has not been loaded yet
        /// </summary>
        void AddForwardReference(StepForwardReference forwardReference);

        /// <summary>
        /// Gets an entity by label, loading it from the store if needed
        /// </summary>
        IPersistEntity GetInstance(int label, bool loadProperties, bool unCached);

        /// <summary>
        /// Gets an entity from the cache, or creates it from its binary properties and adds it to the cache
        /// </summary>
        IPersistEntity GetOrCreateInstanceFromCache(int label, Type type, byte[] properties);
    }
}
