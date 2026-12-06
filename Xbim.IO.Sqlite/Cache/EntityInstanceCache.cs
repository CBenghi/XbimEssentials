using Microsoft.Extensions.Logging;
using System;
using System.Collections;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.IO.Compression;
using System.Linq;
using System.Threading;
using System.Xml;
using Xbim.Common;
using Xbim.Common.Exceptions;
using Xbim.Common.Metadata;
using Xbim.Common.Step21;
using Xbim.IO.Esent; // namespace of the shared STEP indexer (Xbim.IO.MemoryModel), kept for type forwarding
using Xbim.IO.Step21;
using Xbim.IO.Step21.Parser;
using Xbim.IO.Xml;

namespace Xbim.IO.Persistence.Cache
{
    /// <summary>
    /// The database-neutral entity cache of a persistent model: activation, caching, change tracking, queries,
    /// imports and exports, on top of an <see cref="IEntityStore"/>.
    /// </summary>
    /// <remarks>
    /// A port of the Esent model's PersistedEntityInstanceCache, with the same caching, identity and transaction
    /// rules, so that a model behaves the same on either engine. Known Esent quirks are kept on purpose (see the
    /// comments) and are to be fixed in both engines together.
    /// This class must not depend on any database library (see <see cref="IEntityStore"/>).
    /// </remarks>
    internal class EntityInstanceCache : IPersistedEntityCache, IDisposable
    {
        /// <summary>
        /// Number of operations in a model transaction between two automatic commits during an import
        /// </summary>
        private const int ImportBatchSize = 100;

        private readonly IModel _model;
        private readonly IEntityCacheHost _host;
        private readonly IEntityFactory _factory;
        private readonly ILoggerFactory _loggerFactory;
        private readonly ILogger _logger;

        private IEntityStore _store;
        private IEntityStoreWriter _editWriter;
        private XbimDBAccess _accessMode;

        private readonly ConcurrentDictionary<int, IPersistEntity> _read = new ConcurrentDictionary<int, IPersistEntity>();
        // entities are added to _modified only through the model's change handler, the single point of access
        private readonly ConcurrentDictionary<int, IPersistEntity> _modified = new ConcurrentDictionary<int, IPersistEntity>();
        private readonly ConcurrentDictionary<int, IPersistEntity> _createdNew = new ConcurrentDictionary<int, IPersistEntity>();
        private BlockingCollection<StepForwardReference> _forwardReferences = new BlockingCollection<StepForwardReference>();

        private bool _caching;
        private bool _previousCaching;
        private bool _disposed;

        internal EntityInstanceCache(IModel model, IEntityCacheHost host, IEntityFactory factory, ILoggerFactory loggerFactory)
        {
            _model = model;
            _host = host;
            _factory = factory;
            _loggerFactory = loggerFactory;
            _logger = loggerFactory.CreateLogger<EntityInstanceCache>();
        }

        #region Store

        internal IEntityStore Store => _store;

        internal bool IsOpen => _store != null;

        internal XbimDBAccess AccessMode => _accessMode;

        /// <summary>
        /// Starts using a store; any previous one is closed
        /// </summary>
        internal void Attach(IEntityStore store, XbimDBAccess accessMode)
        {
            Close();
            _store = store;
            _accessMode = accessMode;
            _caching = false;
        }

        /// <summary>
        /// Clears all contents from the cache and closes the store
        /// </summary>
        internal void Close()
        {
            EndEdit();
            EndCaching();
            InvalidateTypeIndex();
            _store?.Dispose();
            _store = null;
        }

        #endregion

        #region Type index

        /// <summary>
        /// Number of type lookups that reach the store before the <see cref="EntityTypeIndex"/> is built: below
        /// it, the scan that builds the index would cost more than it saves
        /// </summary>
        internal int TypeIndexThreshold { get; set; } = 100_000;

        private volatile EntityTypeIndex _typeIndex;
        private int _typeLookups;
        private int _typeIndexUnavailable;

        /// <summary>
        /// Gets the type of a stored entity, from the type index once enough lookups have justified building it
        /// </summary>
        /// <returns>False if no entity has this label</returns>
        private bool TryGetTypeId(int label, out short typeId)
        {
            var index = _typeIndex;
            if (index != null && index.TryGet(label, out typeId))
                return true;
            if (index == null && _typeIndexUnavailable == 0 && Interlocked.Increment(ref _typeLookups) >= TypeIndexThreshold)
            {
                index = EntityTypeIndex.Build(OpenStore);
                if (index == null)
                    Interlocked.Exchange(ref _typeIndexUnavailable, 1); // labels too high: don't try again
                _typeIndex = index;
                if (index != null && index.TryGet(label, out typeId))
                    return true;
            }
            return OpenStore.TryGetTypeId(label, out typeId);
        }

        /// <summary>
        /// Builds the type index now, if it isn't built yet, instead of waiting for enough lookups to justify it
        /// (used by the benchmarks to time the build on its own)
        /// </summary>
        /// <returns>True if the index is available</returns>
        internal bool BuildTypeIndex()
        {
            if (_typeIndex == null && _typeIndexUnavailable == 0)
            {
                var index = EntityTypeIndex.Build(OpenStore);
                if (index == null)
                    Interlocked.Exchange(ref _typeIndexUnavailable, 1);
                _typeIndex = index;
            }
            return _typeIndex != null;
        }

        /// <summary>
        /// Drops the type index, after entities it may list were rolled back; it is built again when needed
        /// </summary>
        internal void InvalidateTypeIndex()
        {
            _typeIndex = null;
            Interlocked.Exchange(ref _typeLookups, 0);
            Interlocked.Exchange(ref _typeIndexUnavailable, 0);
        }

        /// <summary>
        /// Adds an entity through a writer, and records its type in the type index
        /// </summary>
        private void InsertStored(IEntityStoreWriter writer, int label, short typeId, byte[] data, IEnumerable<int> indexKeys)
        {
            if (writer.Insert(label, typeId, data, indexKeys))
                _typeIndex?.Add(label, typeId);
        }

        private IEntityStore OpenStore
        {
            get
            {
                if (_store == null)
                    throw new XbimException("The model is not open");
                return _store;
            }
        }

        #endregion

        #region Edit transaction

        internal bool IsEditing => _editWriter != null;

        /// <summary>
        /// Starts the write transaction of a model transaction, and caching
        /// </summary>
        internal void BeginEdit()
        {
            if (_editWriter != null)
                throw new XbimException("Attempt to begin another transaction whilst one is already running");
            _editWriter = OpenStore.BeginWrite();
            BeginCaching();
        }

        /// <summary>
        /// Ends the write transaction of a model transaction; uncommitted work is rolled back
        /// </summary>
        internal void EndEdit()
        {
            if (_editWriter == null)
                return;
            EndCaching();
            if (_editWriter.IsActive)
                InvalidateTypeIndex(); // disposing rolls back what was added since the last commit
            _editWriter.Dispose();
            _editWriter = null;
        }

        internal IEntityStoreWriter EditWriter
        {
            get
            {
                Debug.Assert(_editWriter != null);
                return _editWriter ?? throw new XbimException("XbimModel.BeginTransaction must be called before editing a model");
            }
        }

        /// <summary>
        /// Writes the modified entities to the store; the modified and created caches are cleared
        /// </summary>
        internal void Flush()
        {
            foreach (var entity in _modified.Values)
                UpdateEntity(_editWriter, entity);
            _modified.Clear();
            _createdNew.Clear();
        }

        internal void AddModified(IPersistEntity entity)
        {
            _modified.TryAdd(entity.EntityLabel, entity);
        }

        internal IEnumerable<IPersistEntity> Modified() => _modified.Values;

        private void UpdateEntity(IEntityStoreWriter writer, IPersistEntity entity)
        {
            var expressType = _model.Metadata.ExpressType(entity);
            writer.Update(entity.EntityLabel, expressType.TypeId, ToBinary(entity), expressType.GetIndexedValues(entity));
        }

        /// <summary>
        /// Adds a complete entity, with its properties and index keys, in the current transaction
        /// </summary>
        internal void InsertEntity(IPersistEntity entity)
        {
            var expressType = _model.Metadata.ExpressType(entity);
            InsertStored(EditWriter, entity.EntityLabel, expressType.TypeId, ToBinary(entity), expressType.GetIndexedValues(entity));
        }

        private byte[] ToBinary(IPersistEntity entity)
        {
            using (var ms = new MemoryStream())
            using (var bw = new BinaryWriter(ms))
            {
                entity.WriteEntity(bw, _model.Metadata);
                bw.Flush();
                return ms.ToArray();
            }
        }

        /// <summary>
        /// Writes the header through the current transaction
        /// </summary>
        internal void WriteHeader(IStepFileHeader header)
        {
            EditWriter.WriteHeader(HeaderToBinary(header));
        }

        internal static byte[] HeaderToBinary(IStepFileHeader header)
        {
            using (var ms = new MemoryStream(4096))
            using (var bw = new BinaryWriter(ms))
            {
                header.Write(bw);
                bw.Flush();
                return ms.ToArray();
            }
        }

        /// <summary>
        /// Reads the stored header, or returns null if there is none
        /// </summary>
        internal IStepFileHeader ReadHeader()
        {
            return HeaderFromBinary(OpenStore.ReadHeader(), _model);
        }

        internal static IStepFileHeader HeaderFromBinary(byte[] data, IModel model)
        {
            if (data == null)
                return null;
            var header = new StepFileHeader(StepFileHeader.HeaderCreationMode.LeaveEmpty, model);
            header.Read(new BinaryReader(new MemoryStream(data)));
            return header;
        }

        #endregion

        #region Caching

        internal bool IsCaching => _caching;

        internal ConcurrentDictionary<int, IPersistEntity> Read => _read;

        internal BlockingCollection<StepForwardReference> ForwardReferences => _forwardReferences;

        /// <summary>
        /// Clears any cached objects and starts a new caching session
        /// </summary>
        internal void BeginCaching()
        {
            if (!_caching) _read.Clear();
            _modified.Clear();
            _createdNew.Clear();
            _previousCaching = _caching;
            _caching = true;
        }

        /// <summary>
        /// Clears any cached objects and terminates further caching
        /// </summary>
        internal void EndCaching()
        {
            if (!_previousCaching) _read.Clear();
            _modified.Clear();
            _createdNew.Clear();
            _caching = _previousCaching;
        }

        /// <summary>
        /// Starts a read cache
        /// </summary>
        internal void CacheStart()
        {
            _caching = true;
        }

        /// <summary>
        /// Clears a read cache, do not call when a transaction is active
        /// </summary>
        internal void CacheClear()
        {
            Debug.Assert(_modified.Count == 0 && _createdNew.Count == 0);
            _read.Clear();
        }

        /// <summary>
        /// Clears a read cache, and ends further caching, do not call when a transaction is active
        /// </summary>
        internal void CacheStop()
        {
            Debug.Assert(_modified.Count == 0 && _createdNew.Count == 0);
            _read.Clear();
            _caching = false;
        }

        internal void AddForwardReference(StepForwardReference forwardReference)
        {
            _forwardReferences.Add(forwardReference);
        }

        #endregion

        #region Imports

        /// <summary>
        /// Imports a STEP file into the attached store, which must be empty
        /// </summary>
        /// <param name="stream">The STEP data</param>
        /// <param name="streamSize">Its length, for progress reports</param>
        /// <param name="progressHandler">Receives progress reports, or null</param>
        /// <param name="cacheEntities">True to keep the imported entities in the cache</param>
        /// <param name="codePageOverride">Code page of files that don't follow the standard encoding, or -1</param>
        /// <param name="synchronous">True to store entities on the calling thread, for hosts without threads</param>
        internal void ImportStep(Stream stream, long streamSize, ReportProgressDelegate progressHandler, bool cacheEntities, int codePageOverride, bool synchronous)
        {
            if (cacheEntities) CacheStart();
            _forwardReferences = new BlockingCollection<StepForwardReference>();
            IStepFileHeader header;
            var sink = OpenStore.BeginImport();
            using ((IDisposable)sink)
            {
                using (var parser = new P21ToIndexParser(stream, streamSize, sink, this, codePageOverride, _loggerFactory, synchronous))
                {
                    if (progressHandler != null) parser.ProgressStatus += progressHandler;
                    parser.Parse();
                    if (progressHandler != null) parser.ProgressStatus -= progressHandler;
                    header = parser.Header;
                }
            }
            // as in Esent, the model's setter stores the parsed header and keeps storing its later changes
            _host.Header = header;
        }

        /// <summary>
        /// Imports the first IFC, STEP or IfcXml file of a zip archive into the attached store
        /// </summary>
        /// <returns>False if the archive holds no supported file</returns>
        internal bool ImportZip(Stream fileStream, ReportProgressDelegate progressHandler, bool cacheEntities, int codePageOverride, bool synchronous)
        {
            // ZipArchive reads unseekable streams, such as a download
            using (var zipStream = new ZipArchive(fileStream))
            {
                foreach (var entry in zipStream.Entries)
                {
                    var extension = Path.GetExtension(entry.Name);
                    if (extension == null)
                        continue;

                    var ext = extension.ToLowerInvariant();
                    if (ext == ".ifc" || ext == ".step21" || ext == ".stp")
                    {
                        using (var reader = entry.Open())
                            ImportStep(reader, entry.Length, progressHandler, cacheEntities, codePageOverride, synchronous);
                        return true; // only the first file
                    }
                    if (ext == ".ifcxml" || ext == ".stpxml" || ext == ".xml")
                    {
                        using (var xmlInStream = entry.Open())
                            ImportIfcXml(xmlInStream, entry.Length, progressHandler, cacheEntities);
                        return true;
                    }
                }
            }
            return false;
        }

        /// <summary>
        /// Imports an IfcXml file into the attached store, which must be empty
        /// </summary>
        internal void ImportIfcXml(Stream inputStream, long streamSize, ReportProgressDelegate progressHandler, bool cacheEntities)
        {
            if (cacheEntities) CacheStart();
            using (var transaction = _host.BeginTransaction("IfcXml import"))
            {
                IStepFileHeader header;
                var schema = _factory.SchemasIds.First();
                if (schema == "IFC2X3")
                {
                    var reader3 = new XbimXmlReader3(GetOrCreateEntity, e =>
                    {
                        _modified.TryAdd(e.EntityLabel, e);
                        transaction.Pulse();
                    }, _model.Metadata);
                    if (progressHandler != null) reader3.ProgressStatus += progressHandler;
                    header = reader3.Read(inputStream, _model, streamSize);
                    if (progressHandler != null) reader3.ProgressStatus -= progressHandler;
                }
                else
                {
                    var reader4 = new XbimXmlReader4(GetOrCreateEntity, e =>
                    {
                        _modified.TryAdd(e.EntityLabel, e);
                        transaction.Pulse();
                    }, _model.Metadata, _loggerFactory);
                    if (progressHandler != null) reader4.ProgressStatus += progressHandler;
                    header = reader4.Read(inputStream, _model);
                    if (progressHandler != null) reader4.ProgressStatus -= progressHandler;
                }
                _host.Header = header;
                transaction.Commit();
            }
        }

        private IPersistEntity GetOrCreateEntity(int label, Type type)
        {
            // return the existing entity
            if (Contains(label))
                return GetInstance(label, false, true);

            // create a new entity and add it to the cache
            var expressType = _model.Metadata.ExpressType(type);
            InsertStored(EditWriter, label, expressType.TypeId, null, null);
            IPersistEntity entity = _factory.New(_model, type, label, true);
            entity = _read.GetOrAdd(label, entity);
            _createdNew.TryAdd(label, entity);
            return entity;
        }

        #endregion

        #region Queries

        /// <summary>
        /// Performs a set of actions on a collection of entities
        /// </summary>
        internal void ForEach<TSource>(IEnumerable<TSource> source, Action<TSource> body) where TSource : IPersistEntity
        {
            foreach (var item in source)
                body(item);
        }

        internal bool Contains(IPersistEntity instance)
        {
            return Contains(instance.EntityLabel);
        }

        internal bool Contains(int entityLabel)
        {
            if (_caching && _read.ContainsKey(entityLabel))
                return true;
            var index = _typeIndex;
            if (index != null && index.TryGet(entityLabel, out _))
                return true;
            return OpenStore.Contains(entityLabel);
        }

        /// <summary>
        /// Returns the number of instances of the specified type and its sub types
        /// </summary>
        internal long CountOf<TIfcType>() where TIfcType : IPersistEntity
        {
            return CountOf(typeof(TIfcType));
        }

        private long CountOf(Type theType)
        {
            var expressType = _model.Metadata.ExpressType(theType);
            var typesToSearch = expressType != null ?
                expressType.NonAbstractSubTypes :
                _model.Metadata.TypesImplementing(theType);
            var typeIds = new HashSet<short>(typesToSearch.Select(t => t.TypeId));
            if (typeIds.Count == 0)
                return 0;

            // IsAssignableFrom is used instead of type equality to count new instances of sub types too
            var createdNew = _caching
                ? _createdNew.Where(m => theType.IsAssignableFrom(m.Value.GetType())).Select(m => m.Key).ToList()
                : new List<int>();
            if (createdNew.Count == 0)
                return OpenStore.Count(typeIds);

            // new entities may already be stored after a pulse: count each label once
            var labels = new HashSet<int>(OpenStore.Scan(typeIds, false).Select(e => e.Label));
            labels.UnionWith(createdNew);
            return labels.Count;
        }

        /// <summary>
        /// Returns the number of instances in the model
        /// </summary>
        internal long Count
        {
            get
            {
                long count = OpenStore.Count(null);
                if (_caching) count += _createdNew.Count;
                return count;
            }
        }

        /// <summary>
        /// Returns the highest committed entity label
        /// </summary>
        internal int HighestLabel => OpenStore.HighestLabel();

        /// <summary>
        /// Returns handles to all the stored instances
        /// </summary>
        internal IEnumerable<XbimInstanceHandle> InstanceHandles
        {
            get
            {
                foreach (var e in OpenStore.Scan(null, false))
                    yield return new XbimInstanceHandle(_model, e.Label, e.TypeId);
            }
        }

        /// <summary>
        /// Returns handles to all the stored instances of a type and its sub types
        /// </summary>
        /// <remarks>Esent returns only the instances of indexed classes here; this returns all of them</remarks>
        internal IEnumerable<XbimInstanceHandle> InstanceHandlesOfType<TIfcType>()
        {
            var reqType = typeof(TIfcType);
            var expressType = _model.Metadata.ExpressType(reqType);
            var types = expressType != null ? expressType.NonAbstractSubTypes : _model.Metadata.TypesImplementing(reqType);
            foreach (var t in types)
                foreach (var e in OpenStore.Scan(new[] { t.TypeId }, false))
                    yield return new XbimInstanceHandle(_model, e.Label, e.TypeId);
        }

        /// <summary>
        /// Returns all the stored labels
        /// </summary>
        internal IEnumerable<int> InstanceLabels => OpenStore.Scan(null, false).Select(e => e.Label);

        /// <summary>
        /// Number of entities in a prefetch generation: the data of an entity stays available for activation until
        /// the enumeration has moved one to two generations past it
        /// </summary>
        private const int PrefetchGeneration = 1024;

        /// <summary>
        /// Properties read ahead by <see cref="EnumerateInstances"/>, taken by <see cref="GetEntityBinaryData"/>
        /// </summary>
        private readonly ConcurrentDictionary<int, byte[]> _prefetched = new ConcurrentDictionary<int, byte[]>();

        /// <summary>
        /// Enumerates all the stored instances, as Esent's enumerator does with <see cref="GetInstance"/> for each
        /// label: instances are not activated, and are cached if caching is on. The store is read in one scan, and
        /// the properties of the instances returned recently are kept for their activation, which then needs no
        /// read of its own. Instances that are not activated soon fall back to a normal read.
        /// </summary>
        internal IEnumerable<IPersistEntity> EnumerateInstances()
        {
            var current = new List<int>(PrefetchGeneration);
            var previous = new List<int>(PrefetchGeneration);
            try
            {
                foreach (var stored in OpenStore.Scan(null, true))
                {
                    if (!_caching || !_read.TryGetValue(stored.Label, out var entity))
                    {
                        if (stored.TypeId == 0)
                        {
                            yield return null; // as GetInstance does for an invalid entry
                            continue;
                        }
                        entity = _factory.New(_model, stored.TypeId, stored.Label, false);
                        if (_caching && entity != null)
                            entity = _read.GetOrAdd(stored.Label, entity);
                    }
                    if (entity != null && !entity.Activated && stored.Data != null)
                    {
                        _prefetched[stored.Label] = stored.Data;
                        current.Add(stored.Label);
                        if (current.Count >= PrefetchGeneration)
                        {
                            foreach (var label in previous)
                                _prefetched.TryRemove(label, out _);
                            var swap = previous;
                            previous = current;
                            current = swap;
                            current.Clear();
                        }
                    }
                    yield return entity;
                }
            }
            finally
            {
                foreach (var label in previous.Concat(current))
                    _prefetched.TryRemove(label, out _);
            }
        }

        /// <summary>
        /// Returns an instance of the entity with the specified label.
        /// If the instance has already been loaded it is returned from the cache,
        /// otherwise a blank (not activated) instance is created unless <paramref name="loadProperties"/> is true
        /// </summary>
        internal IPersistEntity GetInstance(int label, bool loadProperties = false, bool unCached = false)
        {
            if (_caching && _read.TryGetValue(label, out var entity))
                return entity;
            return GetInstanceFromStore(label, loadProperties, unCached);
        }

        /// <summary>
        /// Looks for this instance in the cache and returns it, if not found it creates a new instance and adds it to the cache
        /// </summary>
        internal IPersistEntity GetOrCreateInstanceFromCache(int label, Type type, byte[] properties)
        {
            Debug.Assert(_caching); //must be caching to call this

            if (_read.TryGetValue(label, out var entity)) return entity;

            if (type.IsAbstract)
            {
                _logger.LogError("Illegal Entity in the model #{label}, Type {type} is defined as Abstract and cannot be created", label, type.Name);
                return null;
            }

            return _read.GetOrAdd(label, l =>
            {
                var instance = _factory.New(_model, type, label, true);
                instance.ReadEntityProperties(this, new BinaryReader(new MemoryStream(properties)), false, true);
                return instance;
            }); //might have been done by another
        }

        private IPersistEntity GetInstanceFromStore(int entityLabel, bool loadProperties, bool unCached)
        {
            IPersistEntity entity;
            if (!loadProperties)
            {
                // only the type is needed: this is the path of every reference resolved during an activation
                if (!TryGetTypeId(entityLabel, out var typeId) || typeId == 0)
                    return null;
                entity = _factory.New(_model, typeId, entityLabel, false);
                if (_caching && !unCached && entity != null)
                    entity = _read.GetOrAdd(entityLabel, entity);
                return entity;
            }

            if (!OpenStore.TryGet(entityLabel, out var stored))
                return null;
            if (stored.TypeId == 0) // this should never happen
                return null;
            {
                entity = _factory.New(_model, stored.TypeId, entityLabel, true);
                if (entity == null)
                    // this has been seen to happen when files attempt to instantiate abstract classes
                    return null;
                if (stored.Data != null)
                    entity.ReadEntityProperties(this, new BinaryReader(new MemoryStream(stored.Data)), unCached);
            }
            if (_caching && !unCached)
                entity = _read.GetOrAdd(entityLabel, entity);
            return entity;
        }

        /// <summary>
        /// Creates a new instance in the current transaction
        /// </summary>
        internal IPersistEntity CreateNew(Type t)
        {
            if (!_caching)
                throw new XbimException("XbimModel.BeginTransaction must be called before editing a model");
            var writer = EditWriter;
            var expressType = _model.Metadata.ExpressType(t);
            var label = writer.HighestLabel() + 1;
            InsertStored(writer, label, expressType.TypeId, null, null);
            IPersistEntity entity = _factory.New(_model, t, label, true);
            entity = _read.GetOrAdd(label, entity);
            _modified.TryAdd(label, entity);
            _createdNew.TryAdd(label, entity);
            return entity;
        }

        private IEnumerable<TIfcType> InstancesOf<TIfcType>(IEnumerable<ExpressType> expressTypes, bool activate, HashSet<int> read) where TIfcType : IPersistEntity
        {
            var types = expressTypes as ExpressType[] ?? expressTypes.ToArray();
            if (!types.Any())
                yield break;

            var entityLabels = read ?? new HashSet<int>();
            var typeIds = new HashSet<short>(types.Select(t => t.TypeId));
            foreach (var stored in OpenStore.Scan(typeIds, activate))
            {
                if (_caching && _read.TryGetValue(stored.Label, out var entity))
                {
                    if (activate && !entity.Activated && stored.Data != null)
                    {
                        // activate the cached instance if required and not already done
                        entity.ReadEntityProperties(this, new BinaryReader(new MemoryStream(stored.Data)));
                        FlagSetter.SetActivationFlag(entity, true);
                    }
                    entityLabels.Add(entity.EntityLabel);
                    yield return (TIfcType)entity;
                }
                else
                {
                    entity = NewFromStored(stored, activate);
                    if (_caching) entity = _read.GetOrAdd(stored.Label, entity);
                    entityLabels.Add(entity.EntityLabel);
                    yield return (TIfcType)entity;
                }
            }
            if (_caching) // the new instances, not stored yet
            {
                foreach (var item in _createdNew.Where(e => e.Value is TIfcType))
                {
                    if (entityLabels.Add(item.Key))
                        yield return (TIfcType)item.Value;
                }
            }
        }

        private IPersistEntity NewFromStored(StoredEntity stored, bool activate)
        {
            if (!activate)
                // the attributes of this entity have not been loaded yet
                return _factory.New(_model, stored.TypeId, stored.Label, false);
            IPersistEntity entity = _factory.New(_model, stored.TypeId, stored.Label, true);
            if (entity != null && stored.Data != null)
                entity.ReadEntityProperties(this, new BinaryReader(new MemoryStream(stored.Data)));
            return entity;
        }

        /// <summary>
        /// Enumerates all instances of the specified type. The values are cached, if activate is true all the properties of the entity are loaded
        /// </summary>
        /// <param name="activate">if true loads the properties of the entity</param>
        /// <param name="indexKey">if the entity has a key object, optimises to search for this handle</param>
        /// <param name="overrideType">if specified this parameter overrides the expressType used internally (but not TIfcType) for filtering purposes</param>
        internal IEnumerable<TOType> OfType<TOType>(bool activate = false, int? indexKey = null, ExpressType overrideType = null) where TOType : IPersistEntity
        {
            var eType = overrideType ?? _model.Metadata.ExpressType(typeof(TOType));

            // when searching for interface types expressType is null
            var typesToSearch = eType != null ?
                eType.NonAbstractSubTypes :
                _model.Metadata.TypesImplementing(typeof(TOType));

            var unindexedTypes = new HashSet<ExpressType>();
            var entityLabels = new HashSet<int>();
            foreach (var expressType in typesToSearch)
            {
                // indexed classes are read type by type, the others together in a single pass below, as Esent does
                if (!expressType.IndexedClass)
                {
                    unindexedTypes.Add(expressType);
                    continue;
                }

                var rows = indexKey.HasValue
                    ? OpenStore.Lookup(expressType.TypeId, indexKey.Value, activate)
                    : OpenStore.Scan(new[] { expressType.TypeId }, activate);
                foreach (var stored in rows)
                {
                    if (_caching && _read.TryGetValue(stored.Label, out var entity))
                    {
                        if (activate && !entity.Activated)
                        {
                            // Esent quirk, kept for parity: a cached instance that isn't activated is replaced by
                            // a new, activated object here, which is not the cached one
                            entity = NewFromStored(stored, true);
                        }
                        entityLabels.Add(entity.EntityLabel);
                        yield return (TOType)entity;
                    }
                    else
                    {
                        entity = NewFromStored(stored, activate);
                        if (entity is null)
                        {
                            _logger.LogError("Could not get #{label}={type}", stored.Label, stored.TypeId);
                        }
                        else
                        {
                            if (_caching)
                                entity = _read.GetOrAdd(stored.Label, entity);
                            entityLabels.Add(stored.Label);
                            yield return (TOType)entity;
                        }
                    }
                }
            }

            // the objects in the cache that have not been written to the store yet
            if (_caching)
            {
                foreach (var item in _createdNew.Where(e => e.Value is TOType))
                {
                    if (entityLabels.Add(item.Key))
                        yield return (TOType)item.Value;
                }
            }

            foreach (var item in InstancesOf<TOType>(unindexedTypes, activate, entityLabels))
                yield return item;
        }

        internal IEnumerable<IPersistEntity> OfType(string stringType, bool activate)
        {
            var ot = _model.Metadata.ExpressType(stringType.ToUpper());
            if (ot == null)
            {
                // it could be that we're searching for an interface
                foreach (var implementingType in _model.Metadata.TypesImplementing(stringType))
                    foreach (var item in OfType<IPersistEntity>(activate: activate, overrideType: implementingType))
                        yield return item;
            }
            else
            {
                foreach (var item in OfType<IPersistEntity>(activate: activate, overrideType: ot))
                    yield return item;
            }
        }

        internal IEnumerable<T> Where<T>(Func<T, bool> condition) where T : IPersistEntity
        {
            return Where(condition, null, null);
        }

        internal IEnumerable<T> Where<T>(Func<T, bool> condition, string inverseProperty, IPersistEntity inverseArgument) where T : IPersistEntity
        {
            var type = typeof(T);
            var et = _model.Metadata.ExpressType(type);
            List<ExpressType> expressTypes;
            if (et != null)
                expressTypes = new List<ExpressType> { et };
            else
            {
                //get specific interface implementations and make sure it doesn't overlap
                var implementations = _model.Metadata.ExpressTypesImplementing(type).Where(t => !t.Type.IsAbstract).ToList();
                expressTypes = implementations.Where(implementation => !implementations.Any(i => i != implementation && i.NonAbstractSubTypes.Contains(implementation))).ToList();
            }

            var canUseSecondaryIndex = inverseProperty != null && inverseArgument != null &&
                                       expressTypes.All(e => e.HasIndexedAttribute &&
                                                             e.IndexedProperties.Any(p => p.Name == inverseProperty));
            if (!canUseSecondaryIndex)
                return expressTypes.SelectMany(expressType => OfType<T>(true, null, expressType).Where(condition));

            //we can use a secondary index to look up
            var cache = _host.InverseCache;
            if (cache != null && cache.TryGet(inverseProperty, inverseArgument, out IEnumerable<T> result))
                return result;
            result = expressTypes.SelectMany(t => OfType<T>(true, inverseArgument.EntityLabel, t).Where(condition));
            var entities = result as IList<T> ?? result.ToList();
            if (cache != null)
                cache.Add(inverseProperty, inverseArgument, entities);
            return entities;
        }

        #endregion

        #region Activation

        internal void Activate(IPersistEntity entity)
        {
            var bytes = GetEntityBinaryData(entity);
            if (bytes != null)
                entity.ReadEntityProperties(this, new BinaryReader(new MemoryStream(bytes)));
        }

        /// <summary>
        /// Gets the stored properties of an entity in the binary entity format
        /// </summary>
        internal byte[] GetEntityBinaryData(IPersistEntity entity)
        {
            if (_prefetched.TryRemove(entity.EntityLabel, out var data))
                return data;
            return OpenStore.TryGet(entity.EntityLabel, out var stored) ? stored.Data : null;
        }

        #endregion

        #region Exports

        internal void SaveAs(StorageType storageType, string storageFileName, IDictionary<int, int> map = null)
        {
            switch (storageType)
            {
                case StorageType.IfcXml:
                    SaveAsIfcXml(storageFileName);
                    break;
                case StorageType.Ifc:
                case StorageType.Stp:
                    SaveAsIfc(storageFileName, map);
                    break;
                case StorageType.IfcZip:
                case StorageType.StpZip:
                case StorageType.Zip:
                    SaveAsIfcZip(storageFileName);
                    break;
                default:
                    throw new XbimException($"Saving as {storageType} is not supported by the entity cache");
            }
        }

        private void SaveAsIfcZip(string storageFileName)
        {
            if (string.IsNullOrWhiteSpace(Path.GetExtension(storageFileName))) //make sure we have an extension
                storageFileName = Path.ChangeExtension(storageFileName, "IfcZip");

            var ext = Path.GetExtension(storageFileName).ToLowerInvariant();
            var fileBody = ext.Contains("ifc") ?
                Path.ChangeExtension(Path.GetFileName(storageFileName), "ifc") :
                Path.ChangeExtension(Path.GetFileName(storageFileName), "stp");
            try
            {
                using (var fs = new FileStream(storageFileName, FileMode.Create, FileAccess.Write))
                using (var archive = new ZipArchive(fs, ZipArchiveMode.Create))
                {
                    var newEntry = archive.CreateEntry(fileBody);
                    using (var stream = newEntry.Open())
                    using (TextWriter tw = new StreamWriter(stream))
                    {
                        Part21Writer.Write(_model, tw, _model.Metadata);
                        tw.Flush();
                    }
                }
            }
            catch (Exception e)
            {
                throw new XbimException("Failed to write IfcZip file " + storageFileName, e);
            }
        }

        private void SaveAsIfc(string storageFileName, IDictionary<int, int> map = null)
        {
            if (string.IsNullOrWhiteSpace(Path.GetExtension(storageFileName))) //make sure we have an extension
                storageFileName = Path.ChangeExtension(storageFileName, "Ifc");
            try
            {
                using (TextWriter tw = new StreamWriter(storageFileName))
                {
                    Part21Writer.Write(_model, tw, _model.Metadata, map);
                    tw.Flush();
                }
            }
            catch (Exception e)
            {
                throw new XbimException("Failed to write Ifc file " + storageFileName, e);
            }
        }

        private void SaveAsIfcXml(string storageFileName)
        {
            if (string.IsNullOrWhiteSpace(Path.GetExtension(storageFileName))) //make sure we have an extension
                storageFileName = Path.ChangeExtension(storageFileName, "IfcXml");
            try
            {
                using (var stream = new FileStream(storageFileName, FileMode.Create, FileAccess.ReadWrite))
                {
                    var settings = new XmlWriterSettings { Indent = true };
                    using (var xmlWriter = XmlWriter.Create(stream, settings))
                    {
                        var instances = InstanceHandles.Select(i => GetInstance(i.EntityLabel, true, true));
                        switch (_model.SchemaVersion)
                        {
                            case XbimSchemaVersion.Ifc2X3:
                                new IfcXmlWriter3().Write(_model, xmlWriter, instances);
                                break;
                            default:
                                new XbimXmlWriter4(XbimXmlSettings.IFC4Add2).Write(_model, xmlWriter, instances);
                                break;
                        }
                    }
                }
            }
            catch (Exception e)
            {
                throw new XbimException("Failed to write IfcXml file " + storageFileName, e);
            }
        }

        #endregion

        #region InsertCopy

        internal T InsertCopy<T>(T toCopy, XbimInstanceHandleMap mappings, IPulsedTransaction txn, bool includeInverses, PropertyTranformDelegate propTransform = null, bool keepLabels = true) where T : IPersistEntity
        {
            var toCopyHandle = toCopy.GetHandle();

            if (mappings.TryGetValue(toCopyHandle, out var copyHandle))
            {
                var v = GetInstance(copyHandle.EntityLabel);
                Debug.Assert(v != null);
                return (T)v;
            }
            txn?.Pulse();
            var expressType = _model.Metadata.ExpressType(toCopy);
            var writer = EditWriter;
            var copyLabel = keepLabels ? toCopy.EntityLabel : writer.HighestLabel() + 1;
            InsertStored(writer, copyLabel, expressType.TypeId, null, null);
            copyHandle = new XbimInstanceHandle(_model, copyLabel, expressType.TypeId);
            mappings.Add(toCopyHandle, copyHandle);

            IPersistEntity theCopy = _factory.New(_model, copyHandle.EntityType, copyHandle.EntityLabel, true);
            _read.TryAdd(copyHandle.EntityLabel, theCopy);
            _createdNew.TryAdd(copyHandle.EntityLabel, theCopy);
            _modified.TryAdd(copyHandle.EntityLabel, theCopy);

            var props = expressType.Properties.Values.Where(p => !p.EntityAttribute.IsDerived);
            if (includeInverses)
                props = props.Union(expressType.Inverses);

            foreach (var prop in props)
            {
                var value = propTransform != null ?
                    propTransform(prop, toCopy) :
                    prop.PropertyInfo.GetValue(toCopy, null);
                if (value == null) continue;

                var isInverse = (prop.EntityAttribute.Order == -1); //don't try and set the values for inverses
                var theType = value.GetType();
                //if it is an express type or a value type, set the value
                if (theType.IsValueType || typeof(ExpressType).IsAssignableFrom(theType))
                {
                    prop.PropertyInfo.SetValue(theCopy, value, null);
                }
                else if (!isInverse && typeof(IPersistEntity).IsAssignableFrom(theType))
                {
                    prop.PropertyInfo.SetValue(theCopy, InsertCopy((IPersistEntity)value, mappings, txn, includeInverses, propTransform, keepLabels), null);
                }
                else if (!isInverse && typeof(IList).IsAssignableFrom(theType))
                {
                    var itemType = theType.GetItemTypeFromGenericType();

                    var copyColl = prop.PropertyInfo.GetValue(theCopy, null) as IList;
                    if (copyColl == null)
                        throw new XbimException(string.Format("Unexpected collection type ({0}) found", itemType.Name));

                    foreach (var item in (IExpressEnumerable)value)
                    {
                        var actualItemType = item.GetType();
                        if (actualItemType.IsValueType || typeof(ExpressType).IsAssignableFrom(actualItemType))
                            copyColl.Add(item);
                        else if (typeof(IPersistEntity).IsAssignableFrom(actualItemType))
                        {
                            var cpy = InsertCopy((IPersistEntity)item, mappings, txn, includeInverses, propTransform, keepLabels);
                            copyColl.Add(cpy);
                        }
                        else if (typeof(IList).IsAssignableFrom(actualItemType)) //list of lists
                        {
                            var listColl = (IList)item;
                            var getAt = copyColl.GetType().GetMethod("GetAt");
                            if (getAt == null) throw new Exception(string.Format("GetAt Method not found on ({0}) found", copyColl.GetType().Name));
                            var copyListColl = getAt.Invoke(copyColl, new object[] { copyColl.Count }) as IList;
                            foreach (var listItem in listColl)
                            {
                                var actualListItemType = listItem.GetType();
                                if (actualListItemType.IsValueType ||
                                    typeof(ExpressType).IsAssignableFrom(actualListItemType))
                                    copyListColl.Add(listItem);
                                else if (typeof(IPersistEntity).IsAssignableFrom(actualListItemType))
                                {
                                    var cpy = InsertCopy((IPersistEntity)listItem, mappings, txn, includeInverses, propTransform, keepLabels);
                                    copyListColl.Add(cpy);
                                }
                                else
                                    throw new Exception(string.Format("Unexpected collection item type ({0}) found",
                                        itemType.Name));
                            }
                        }
                        else
                            throw new XbimException(string.Format("Unexpected collection item type ({0}) found", itemType.Name));
                    }
                }
                else if (isInverse && value is IEnumerable<IPersistEntity> inverseEntities) //just an enumeration of IPersistEntity
                {
                    foreach (var ent in inverseEntities)
                    {
                        if (!mappings.TryGetValue(ent.GetHandle(), out _))
                            InsertCopy(ent, mappings, txn, includeInverses, propTransform, keepLabels);
                    }
                }
                else if (isInverse && value is IPersistEntity inverseEntity) //it is an inverse and has a single value
                {
                    if (!mappings.TryGetValue(inverseEntity.GetHandle(), out _))
                        InsertCopy(inverseEntity, mappings, txn, includeInverses, propTransform, keepLabels);
                }
                else
                    throw new XbimException(string.Format("Unexpected item type ({0})  found", theType.Name));
            }
            return (T)theCopy;
        }

        #endregion

        public void Dispose()
        {
            if (_disposed)
                return;
            _disposed = true;
            try
            {
                Close();
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Failed to close the entity cache");
            }
        }

        #region IPersistedEntityCache

        IModel IPersistedEntityCache.Model => _model;

        bool IPersistedEntityCache.IsCaching => IsCaching;

        ConcurrentDictionary<int, IPersistEntity> IPersistedEntityCache.Read => Read;

        BlockingCollection<StepForwardReference> IPersistedEntityCache.ForwardReferences => ForwardReferences;

        void IPersistedEntityCache.AddForwardReference(StepForwardReference forwardReference) => AddForwardReference(forwardReference);

        IPersistEntity IPersistedEntityCache.GetInstance(int label, bool loadProperties, bool unCached) => GetInstance(label, loadProperties, unCached);

        IPersistEntity IPersistedEntityCache.GetOrCreateInstanceFromCache(int label, Type type, byte[] properties) => GetOrCreateInstanceFromCache(label, type, properties);

        #endregion
    }
}
