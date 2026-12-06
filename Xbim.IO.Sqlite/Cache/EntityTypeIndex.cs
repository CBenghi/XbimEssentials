using System.Threading;

namespace Xbim.IO.Persistence.Cache
{
    /// <summary>
    /// The express type id of every stored entity, by label, in memory: 2 bytes per label up to the highest one.
    /// </summary>
    /// <remarks>
    /// Resolving the references of an entity needs the type of each entity it references. A store whose point
    /// reads cost more than Esent's cursor seeks answers them from here instead. The index only gives positive
    /// answers: an entity's type never changes, and a label it doesn't know is looked up in the store, so entities
    /// added after it was built are still found.
    /// </remarks>
    internal sealed class EntityTypeIndex
    {
        /// <summary>
        /// The index is not built for labels above this, to bound its memory (2 bytes per label)
        /// </summary>
        internal const int MaxLabel = 32 * 1024 * 1024;

        private readonly short[] _types;

        private EntityTypeIndex(short[] types)
        {
            _types = types;
        }

        /// <summary>
        /// Builds the index from the labels and types of all the stored entities, or returns null if the labels are
        /// too high
        /// </summary>
        internal static EntityTypeIndex Build(IEntityStore store)
        {
            var highest = store.HighestLabel();
            if (highest > MaxLabel)
                return null;
            var types = new short[highest + 1];
            foreach (var e in store.Scan(null, false))
            {
                if (e.Label < 0 || e.Label >= types.Length)
                    return null; // inserted since the highest label was read: try again later
                types[e.Label] = e.TypeId;
            }
            return new EntityTypeIndex(types);
        }

        /// <summary>
        /// Gets the type of a stored entity
        /// </summary>
        /// <returns>False if the label is not known here; it may still be stored</returns>
        internal bool TryGet(int label, out short typeId)
        {
            if (label > 0 && label < _types.Length)
            {
                typeId = Volatile.Read(ref _types[label]);
                return typeId != 0;
            }
            typeId = 0;
            return false;
        }

        /// <summary>
        /// Records the type of an entity added to the store
        /// </summary>
        internal void Add(int label, short typeId)
        {
            if (label > 0 && label < _types.Length)
                Volatile.Write(ref _types[label], typeId);
        }
    }
}
