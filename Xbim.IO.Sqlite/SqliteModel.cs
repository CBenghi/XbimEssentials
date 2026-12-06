using Microsoft.Extensions.Logging;
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using Xbim.Common;
using Xbim.Common.Configuration;
using Xbim.Common.Exceptions;
using Xbim.Common.Federation;
using Xbim.Common.Geometry;
using Xbim.Common.Metadata;
using Xbim.Common.Step21;
using Xbim.IO.Persistence.Cache;
using Xbim.IO.Sqlite.Geometry;

namespace Xbim.IO.Sqlite
{
    /// <summary>
    /// <see cref="IModel"/> backed by a SQLite database (an .xbimp file). It runs on any operating system.
    /// </summary>
    /// <remarks>
    /// The model behaves like the Esent model: entities are stored as binary blobs and activated on first access,
    /// edits happen in transactions, and imports stream STEP files into the database without building every
    /// object. It is an opt-in alternative to Esent, registered with <c>AddSqliteModel()</c>.
    /// </remarks>
    public class SqliteModel : IModel, IFederatedModel, IDisposable, IEntityCacheHost, IModelWriteAccess
    {
        private readonly ILoggerFactory _loggerFactory;
        private readonly SqliteEngineOptions _options;
        private readonly ReferencedModelCollection _referencedModels = new ReferencedModelCollection();
        private readonly SqliteInstanceCollection _instances;
        private SqliteGeometryStore _geometryStore;
        private IStepFileHeader _header;
        private bool _deleteOnClose;
        private bool _disposed;
        private WeakReference _transactionReference;
        private WeakReference _inverseCacheReference;

        /// <summary>
        /// Constructs a new <see cref="SqliteModel"/>; call <see cref="Open(string, XbimDBAccess, ReportProgressDelegate)"/> or one of the create methods next
        /// </summary>
        public SqliteModel(IEntityFactory factory) : this(factory, default, null)
        {
        }

        /// <summary>
        /// Constructs a new <see cref="SqliteModel"/>; call <see cref="Open(string, XbimDBAccess, ReportProgressDelegate)"/> or one of the create methods next
        /// </summary>
        public SqliteModel(IEntityFactory factory, ILoggerFactory loggerFactory) : this(factory, loggerFactory, null)
        {
        }

        /// <summary>
        /// Constructs a new <see cref="SqliteModel"/>; call <see cref="Open(string, XbimDBAccess, ReportProgressDelegate)"/> or one of the create methods next
        /// </summary>
        public SqliteModel(IEntityFactory factory, ILoggerFactory loggerFactory, SqliteEngineOptions options)
        {
            Factory = factory ?? throw new ArgumentNullException(nameof(factory));
            _loggerFactory = loggerFactory ?? XbimServices.Current.GetLoggerFactory();
            Logger = _loggerFactory.CreateLogger<SqliteModel>();
            _options = (options ?? new SqliteEngineOptions()).Clone();
            Metadata = ExpressMetaData.GetMetadata(factory);
            ModelFactors = new XbimModelFactors(Math.PI / 180, 1e-3, 1e-5);
            Cache = new EntityInstanceCache(this, this, factory, _loggerFactory);
            _instances = new SqliteInstanceCollection(this);
            // a random initial value reduces the chance of duplicates
            UserDefinedId = (short)new Random().Next(short.MaxValue);
        }

        internal EntityInstanceCache Cache { get; }

        internal SqliteEntityStore EntityStore => Cache.Store as SqliteEntityStore;

        protected ILogger Logger { get; }

        /// <summary>
        /// The settings of this model
        /// </summary>
        public SqliteEngineOptions Options => _options.Clone();

        public IEntityFactory Factory { get; }

        public ExpressMetaData Metadata { get; }

        public IModelFactors ModelFactors { get; protected set; }

        public XbimSchemaVersion SchemaVersion => Factory.SchemaVersion;

        public int UserDefinedId { get; set; }

        public object Tag { get; set; }

        /// <summary>
        /// Sets or gets the geometry manager of this model
        /// </summary>
        public IGeometryManager GeometryManager { get; set; }

        /// <summary>
        /// Overrides the character encoding of STEP files that don't follow the standard. -1, the default, follows it.
        /// </summary>
        public int CodePageOverride { get; set; } = -1;

        /// <summary>
        /// The full path of the .xbimp file, or null if the model is not open
        /// </summary>
        public string DatabaseName => EntityStore?.Path;

        /// <summary>
        /// True to delete the .xbimp file when the model closes, for databases created on the caller's behalf
        /// </summary>
        internal bool DeleteOnClose
        {
            get => _deleteOnClose;
            set => _deleteOnClose = value;
        }

        public bool CanEdit => Cache.IsOpen && (Cache.AccessMode == XbimDBAccess.ReadWrite || Cache.AccessMode == XbimDBAccess.Exclusive);

        /// <summary>
        /// True if the model is open, in memory or in a file without the read-only attribute: writes open a writable
        /// connection when needed, also on a model opened with <see cref="XbimDBAccess.Read"/>
        /// </summary>
        bool IModelWriteAccess.CanWrite => Cache.IsOpen && (IsInMemory ||
            (EntityStore?.Path is string path && (System.IO.File.GetAttributes(path) & System.IO.FileAttributes.ReadOnly) == 0));

        public IEntityCollection Instances => _instances;

        public IList<XbimInstanceHandle> InstanceHandles => Cache.InstanceHandles.ToList();

        public bool IsTransactional => true;

        #region Header

        public IStepFileHeader Header
        {
            get => _header;
            set
            {
                _header = value;
                if (value == null) return;
                WriteHeader();
                _header.PropertyChanged += (sender, args) => WriteHeader();
            }
        }

        private void WriteHeader()
        {
            if (CurrentTransaction != null)
            {
                Cache.WriteHeader(_header);
                return;
            }
            using (var txn = BeginTransaction("Header changed"))
            {
                Cache.WriteHeader(_header);
                txn.Commit();
            }
        }

        internal void InitialiseHeader(IStepFileHeader header)
        {
            _header = header;
        }

        #endregion

        #region Create and open

        /// <summary>
        /// Creates and opens a new, empty .xbimp database
        /// </summary>
        public static SqliteModel CreateModel(IEntityFactory factory, string dbFileName, XbimDBAccess access = XbimDBAccess.ReadWrite)
        {
            return CreateModel(factory, dbFileName, null, access);
        }

        /// <summary>
        /// Creates and opens a new, empty .xbimp database. A model created at a path is always kept in that file,
        /// whatever <see cref="SqliteEngineOptions.StorageMode"/> says.
        /// </summary>
        public static SqliteModel CreateModel(IEntityFactory factory, string dbFileName, SqliteEngineOptions options, XbimDBAccess access = XbimDBAccess.ReadWrite)
        {
            try
            {
                if (string.IsNullOrWhiteSpace(Path.GetExtension(dbFileName)))
                    dbFileName += ".xbimp";
                var fileOptions = (options ?? new SqliteEngineOptions()).Clone();
                fileOptions.StorageMode = SqliteStorageMode.File;
                var model = new SqliteModel(factory, XbimServices.Current.GetLoggerFactory(), fileOptions);
                model.CreateDatabase(dbFileName);
                model.Open(dbFileName, access);
                model.Header = new StepFileHeader(StepFileHeader.HeaderCreationMode.InitWithXbimDefaults, model) { FileName = { Name = dbFileName } };
                foreach (var schemasId in factory.SchemasIds)
                    model.Header.FileSchema.Schemas.Add(schemasId);
                return model;
            }
            catch (Exception e)
            {
                throw new XbimException("Failed to create and open xbimp file '" + dbFileName + "'\n" + e.Message, e);
            }
        }

        /// <summary>
        /// Creates an empty model, open for reading and writing, in memory if <see cref="SqliteEngineOptions.StorageMode"/>
        /// is <see cref="SqliteStorageMode.Memory"/>, otherwise in a temporary file. The temporary file is deleted on
        /// close; save the model with SaveAs to keep it.
        /// </summary>
        public static SqliteModel CreateTemporaryModel(IEntityFactory factory, SqliteEngineOptions options = null)
        {
            var tmpFileName = TemporaryFileName();
            try
            {
                var model = new SqliteModel(factory, XbimServices.Current.GetLoggerFactory(), options);
                model.CreateAndAttach(tmpFileName, XbimDBAccess.ReadWrite);
                model._deleteOnClose = !model.IsInMemory;
                model.Header = new StepFileHeader(StepFileHeader.HeaderCreationMode.InitWithXbimDefaults, model);
                foreach (var schemasId in factory.SchemasIds)
                    model.Header.FileSchema.Schemas.Add(schemasId);
                return model;
            }
            catch (Exception e)
            {
                throw new XbimException("Failed to create and open temporary xbimp file '" + tmpFileName + "'\n" + e.Message, e);
            }
        }

        internal static string TemporaryFileName()
        {
            return Path.Combine(Path.GetTempPath(), "xbim-" + Guid.NewGuid().ToString("N") + ".xbimp");
        }

        protected void CreateDatabase(string fileName)
        {
            SqliteEntityStore.Create(Path.GetFullPath(fileName), _options);
        }

        /// <summary>
        /// True if the database is held in memory, false if it is a file
        /// </summary>
        public bool IsInMemory => EntityStore?.IsInMemory == true;

        /// <summary>
        /// Creates an empty database and opens it: in memory, or at <paramref name="fileName"/> in file mode
        /// </summary>
        private void CreateAndAttach(string fileName, XbimDBAccess accessMode)
        {
            if (_options.StorageMode != SqliteStorageMode.Memory)
            {
                CreateDatabase(fileName);
                Open(fileName, accessMode);
                return;
            }
            Close();
            Cache.Attach(SqliteEntityStore.CreateInMemory(_options, Logger), accessMode);
            InitialiseHeader(null);
        }

        /// <summary>
        /// Opens an .xbimp file. In <see cref="SqliteStorageMode.Memory"/> its content is copied into memory and the
        /// file is only read. To open IFC, IfcZip and IfcXml files use <see cref="CreateFrom(string, string, ReportProgressDelegate, bool, bool, StorageType?, bool)"/>
        /// </summary>
        /// <returns>True if successful</returns>
        public virtual bool Open(string fileName, XbimDBAccess accessMode = XbimDBAccess.Read, ReportProgressDelegate progDelegate = null)
        {
            Close();
            try
            {
                var path = Path.GetFullPath(fileName);
                var store = _options.StorageMode == SqliteStorageMode.Memory
                    ? SqliteEntityStore.LoadIntoMemory(path, _options, Logger)
                    : SqliteEntityStore.Open(path, accessMode, _options, Logger);
                Attach(store, accessMode);
                return true;
            }
            catch (Exception e)
            {
                Cache.Close();
                throw new XbimException(string.Format("Error opening file {0}\n{1}", fileName, e.Message), e);
            }
        }

        /// <summary>
        /// Opens an .xbimp database from a stream, in memory: no file is written. The stream is read to its end and
        /// left open.
        /// </summary>
        /// <returns>True if successful</returns>
        public virtual bool Open(Stream stream, XbimDBAccess accessMode = XbimDBAccess.Read)
        {
            if (stream == null)
                throw new ArgumentNullException(nameof(stream));
            if (stream.CanSeek && stream.Length - stream.Position > int.MaxValue)
                throw new NotSupportedException(SqliteEntityStore.TooLargeForMemory);
            Close();
            try
            {
                byte[] image;
                using (var buffer = new MemoryStream())
                {
                    stream.CopyTo(buffer);
                    image = buffer.ToArray();
                }
                Attach(SqliteEntityStore.Deserialize(image, _options, Logger), accessMode);
                return true;
            }
            catch (Exception e)
            {
                Cache.Close();
                throw new XbimException("Error opening the .xbimp stream\n" + e.Message, e);
            }
        }

        private void Attach(SqliteEntityStore store, XbimDBAccess accessMode)
        {
            Cache.Attach(store, accessMode);
            InitialiseHeader(Cache.ReadHeader());
        }

        /// <summary>
        /// Reads the header of an .xbimp file without opening a model
        /// </summary>
        public static IStepFileHeader GetStepFileHeader(string fileName)
        {
            try
            {
                using (var store = SqliteEntityStore.Open(Path.GetFullPath(fileName), XbimDBAccess.Read, new SqliteEngineOptions(),
                    XbimServices.Current.GetLoggerFactory().CreateLogger<SqliteModel>()))
                {
                    return EntityInstanceCache.HeaderFromBinary(store.ReadHeader(), null);
                }
            }
            catch (Exception e)
            {
                throw new XbimException("Failed to open " + fileName, e);
            }
        }

        /// <summary>
        /// Creates a new .xbimp database and fills it with the instances of an IFC, IfcXml or IfcZip file
        /// </summary>
        /// <param name="importFrom">Name of the file containing the instances to import</param>
        /// <param name="xbimDbName">Name of the .xbimp file that will be created; by default the import file name with the .xbimp extension</param>
        /// <param name="progDelegate"></param>
        /// <param name="keepOpen">True to keep the model open after the import, otherwise it is closed</param>
        /// <param name="cacheEntities">True to keep the imported entities in the cache</param>
        /// <param name="storageType">The format of the file; inferred from the extension when null</param>
        /// <param name="deleteOnClose">True to delete the .xbimp file when the model is closed</param>
        /// <returns>False if the format is not supported</returns>
        public virtual bool CreateFrom(string importFrom, string xbimDbName = null, ReportProgressDelegate progDelegate = null,
            bool keepOpen = false, bool cacheEntities = false, StorageType? storageType = null, bool deleteOnClose = false)
        {
            Close();
            var importFilePath = Path.GetFullPath(importFrom);
            if (!Directory.Exists(Path.GetDirectoryName(importFilePath) ?? ""))
                throw new DirectoryNotFoundException(Path.GetDirectoryName(importFrom) + " directory was not found");
            if (!File.Exists(importFilePath))
                throw new FileNotFoundException(importFilePath + " file was not found");
            if (string.IsNullOrWhiteSpace(xbimDbName))
                xbimDbName = Path.ChangeExtension(importFrom, "xbimp");

            var toImportStorageType = storageType ?? importFrom.StorageType();
            if (toImportStorageType == StorageType.Xbimp || toImportStorageType == StorageType.Xbim)
                throw new NotSupportedException("Use SaveAs() or CreateFrom(IModel) to copy a database");
            if (!IsImportable(toImportStorageType))
                return false;

            using (var stream = File.OpenRead(importFilePath))
                Import(stream, stream.Length, toImportStorageType, xbimDbName, progDelegate, keepOpen, cacheEntities);
            _deleteOnClose = deleteOnClose;
            return true;
        }

        /// <summary>
        /// Creates a new .xbimp database and fills it with the instances read from a stream of IFC, IfcXml or IfcZip data
        /// </summary>
        public virtual bool CreateFrom(Stream inputStream, long streamSize, StorageType streamType, string xbimDbName, ReportProgressDelegate progDelegate = null,
            bool keepOpen = false, bool cacheEntities = false)
        {
            Close();
            if (!IsImportable(streamType))
                return false;
            Import(inputStream, streamSize, streamType, xbimDbName, progDelegate, keepOpen, cacheEntities);
            return true;
        }

        private static bool IsImportable(StorageType type)
        {
            return type.HasFlag(StorageType.IfcZip) || type.HasFlag(StorageType.StpZip) || type.HasFlag(StorageType.Zip) ||
                   type.HasFlag(StorageType.Ifc) || type.HasFlag(StorageType.Stp) || type.HasFlag(StorageType.IfcXml);
        }

        private void Import(Stream stream, long streamSize, StorageType type, string xbimDbName, ReportProgressDelegate progDelegate, bool keepOpen, bool cacheEntities)
        {
            // in memory mode xbimDbName is not used
            CreateAndAttach(xbimDbName, XbimDBAccess.Exclusive);
            try
            {
                if (type.HasFlag(StorageType.IfcZip) || type.HasFlag(StorageType.StpZip) || type.HasFlag(StorageType.Zip))
                {
                    if (!Cache.ImportZip(stream, progDelegate, cacheEntities, CodePageOverride, _options.SynchronousImport))
                        throw new XbimException("The zip file contains no supported model file");
                }
                else if (type.HasFlag(StorageType.Ifc) || type.HasFlag(StorageType.Stp))
                    Cache.ImportStep(stream, streamSize, progDelegate, cacheEntities, CodePageOverride, _options.SynchronousImport);
                else
                    Cache.ImportIfcXml(stream, streamSize, progDelegate, cacheEntities);
                if (!keepOpen) Close();
            }
            catch (Exception ex)
            {
                Logger.LogError(ex, "Failed to import into {xbimpFile}", xbimDbName);
                var dbName = DatabaseName;
                var inMemory = _options.StorageMode == SqliteStorageMode.Memory;
                Close();
                if (!inMemory)
                    TryDelete(dbName ?? Path.GetFullPath(xbimDbName));
                throw;
            }
        }

        /// <summary>
        /// Creates a new .xbimp file holding a copy of another model, with its geometry. The file is written in
        /// every storage mode, and the model is closed afterwards.
        /// </summary>
        public void CreateFrom(IModel model, string fileName, ReportProgressDelegate progDelegate = null)
        {
            Close();
            var dbName = Path.ChangeExtension(fileName, "xbimp");
            CreateDatabase(dbName);
            Attach(SqliteEntityStore.Open(Path.GetFullPath(dbName), XbimDBAccess.Exclusive, _options, Logger), XbimDBAccess.Exclusive);
            try
            {
                using (var transaction = BeginTransaction("Copy model"))
                {
                    foreach (var instance in model.Instances)
                    {
                        Cache.InsertEntity(instance);
                        transaction.Pulse();
                    }
                    Header = model.Header;
                    transaction.Commit();
                }
                CopyGeometry(model.GeometryStore, GeometryStore);
                Close();
            }
            catch (Exception ex)
            {
                Logger.LogError(ex, "Failed to copy a model to {xbimpFile}", dbName);
                Close();
                TryDelete(Path.GetFullPath(dbName));
                throw;
            }
        }

        private static void CopyGeometry(IGeometryStore source, IGeometryStore target)
        {
            if (source == null || source.IsEmpty)
                return;
            using (var writer = target.BeginInit())
            {
                using (var reader = source.BeginRead())
                {
                    // the target numbers geometries itself, in a sequence shared with region collections, so each
                    // instance is linked to the label its geometry got in the target
                    var labels = new Dictionary<int, int>();
                    foreach (var shapeGeom in reader.ShapeGeometries)
                    {
                        var sourceLabel = shapeGeom.ShapeLabel;
                        labels[sourceLabel] = writer.AddShapeGeometry(shapeGeom);
                    }
                    foreach (var shapeInstance in reader.ShapeInstances)
                        writer.AddShapeInstance(shapeInstance,
                            labels.TryGetValue(shapeInstance.ShapeGeometryLabel, out var label) ? label : shapeInstance.ShapeGeometryLabel);
                    foreach (var regions in reader.ContextRegions)
                        writer.AddRegions(regions);
                }
                writer.Commit();
            }
        }

        private void TryDelete(string path)
        {
            try
            {
                SqliteEntityStore.DeleteDatabaseFiles(path);
            }
            catch (Exception ex)
            {
                Logger.LogWarning(ex, "Failed to delete {file}", path);
            }
        }

        #endregion

        #region Save

        /// <summary>
        /// Saves the model as IFC, IfcXml, IfcZip or .xbimp. Saving as .xbimp copies the database, including its
        /// geometry, while the model stays open.
        /// </summary>
        public bool SaveAs(string outputFileName, StorageType? storageType = null, ReportProgressDelegate progress = null, IDictionary<int, int> map = null)
        {
            try
            {
                if (!storageType.HasValue)
                    storageType = outputFileName.StorageType();
                if (storageType.Value == StorageType.Invalid)
                {
                    var ext = Path.GetExtension(outputFileName);
                    if (string.IsNullOrWhiteSpace(ext))
                        throw new XbimException("Invalid file type, no extension specified in file " + outputFileName);
                    throw new XbimException("Invalid file extension " + ext.ToUpper() + " in file " + outputFileName);
                }
                if (storageType.Value == StorageType.Xbim)
                    throw new XbimException("A SQLite model can't be saved in the Esent .xbim format. Save it as .xbimp, " +
                        "or open the .xbimp file and copy it into an Esent model");
                if (storageType.Value == StorageType.Xbimp)
                {
                    CopyDatabase(outputFileName);
                    return true;
                }
                Cache.SaveAs(storageType.Value, outputFileName, map);
                return true;
            }
            catch (Exception e)
            {
                throw new XbimException(string.Format("Failed to Save file as {0}\n{1}", outputFileName, e.Message), e);
            }
        }

        private void CopyDatabase(string outputFileName)
        {
            var store = EntityStore ?? throw new XbimException("The model is not open");
            var target = Path.GetFullPath(outputFileName);
            if (string.Equals(target, store.Path, StringComparison.OrdinalIgnoreCase))
                throw new XbimException("Cannot save file to the same name, " + outputFileName);
            SqliteEntityStore.DeleteDatabaseFiles(target);
            var source = store.Rent();
            try
            {
                using (var destination = SqliteDatabaseConnection.Open(target, Microsoft.Data.Sqlite.SqliteOpenMode.ReadWriteCreate, _options))
                {
                    // the backup API copies a consistent snapshot of the committed data
                    source.Connection.BackupDatabase(destination.Connection);
                    // files at rest keep a rollback journal (a copy of a file store may carry its write-ahead log flag)
                    destination.Execute("PRAGMA journal_mode = DELETE");
                }
            }
            finally
            {
                store.Return(source);
            }
        }

        /// <summary>
        /// Writes the database, with its geometry, to a stream as the bytes of an .xbimp file: a consistent copy of
        /// the committed data, with no temporary file. The stream is left open.
        /// </summary>
        public void SaveAs(Stream stream)
        {
            if (stream == null)
                throw new ArgumentNullException(nameof(stream));
            var store = EntityStore ?? throw new XbimException("The model is not open");
            var image = store.Serialize();
            stream.Write(image, 0, image.Length);
        }

        #endregion

        #region Close and dispose

        /// <summary>
        /// Closes the model and releases its resources; the file is deleted if the model is temporary
        /// </summary>
        public virtual void Close()
        {
            try
            {
                var dbName = DatabaseName;
                ModelFactors = new XbimModelFactors(Math.PI / 180, 1e-3, 1e-5);
                _header = null;
                if (Cache.IsEditing)
                    EndTransaction();
                _geometryStore?.Dispose();
                _geometryStore = null;
                Cache.Close();

                // dispose any referenced models
                foreach (var refModel in _referencedModels.Select(r => r.Model).OfType<IDisposable>())
                    refModel.Dispose();
                _referencedModels.Clear();

                if (_deleteOnClose && dbName != null)
                    SqliteEntityStore.DeleteDatabaseFiles(dbName);
            }
            catch (Exception ex)
            {
                Logger.LogWarning(ex, "Failed to close SqliteModel");
            }
            _deleteOnClose = false;
        }

        ~SqliteModel()
        {
            Dispose(false);
        }

        public void Dispose()
        {
            Dispose(true);
            GC.SuppressFinalize(this);
        }

        protected virtual void Dispose(bool disposing)
        {
            if (_disposed)
                return;
            _disposed = true;
            if (!disposing)
                return;
            try
            {
                Close();
                Cache.Dispose();
            }
            catch
            {
                // ignored
            }
        }

        #endregion

        #region Transactions and caching

        public SqliteModelTransaction BeginTransaction()
        {
            return BeginTransaction(null);
        }

        public bool IsTransacting => Cache.IsEditing;

        public SqliteModelTransaction BeginTransaction(string operationName)
        {
            if (InverseCache != null)
                throw new XbimException("Transaction can't be open when cache is in operation.");
            if (Cache.IsEditing)
                throw new XbimException("Attempt to begin another transaction whilst one is already running");
            try
            {
                Cache.BeginEdit();
                var txn = new SqliteModelTransaction(this, Cache.EditWriter, operationName);
                CurrentTransaction = txn;
                return txn;
            }
            catch (Exception e)
            {
                throw new XbimException("Failed to create ReadWrite transaction", e);
            }
        }

        ITransaction IModel.BeginTransaction(string name) => BeginTransaction(name);

        IPulsedTransaction IEntityCacheHost.BeginTransaction(string name) => BeginTransaction(name);

        /// <summary>
        /// The open transaction. It is held weakly, so that a transaction neither committed nor rolled back can be
        /// collected once it is out of scope.
        /// </summary>
        public ITransaction CurrentTransaction
        {
            get
            {
                if (_transactionReference == null || !_transactionReference.IsAlive)
                    return null;
                return _transactionReference.Target as ITransaction;
            }
            internal set
            {
                if (value == null)
                {
                    _transactionReference = null;
                    return;
                }
                if (_transactionReference == null)
                    _transactionReference = new WeakReference(value);
                else
                    _transactionReference.Target = value;
            }
        }

        internal void EndTransaction()
        {
            Cache.EndEdit();
        }

        internal void Flush()
        {
            Cache.Flush();
        }

        internal void HandleEntityChange(ChangeType changeType, IPersistEntity entity, int property)
        {
            switch (changeType)
            {
                case ChangeType.New:
                    EntityNew?.Invoke(entity);
                    break;
                case ChangeType.Deleted:
                    EntityDeleted?.Invoke(entity);
                    break;
                case ChangeType.Modified:
                    EntityModified?.Invoke(entity, property);
                    if (entity != null)
                        // all changes go through this point, which makes it the reliable place to track them
                        Cache.AddModified(entity);
                    break;
                default:
                    throw new ArgumentOutOfRangeException(nameof(changeType), changeType, null);
            }
        }

        public event NewEntityHandler EntityNew;

        public event ModifiedEntityHandler EntityModified;

        public event DeletedEntityHandler EntityDeleted;

        /// <summary>
        /// Begins a cache of all data read from the model, improves performance where data is read many times
        /// </summary>
        public void CacheStart()
        {
            if (!Cache.IsEditing) // in a transaction caching is on anyway
                Cache.CacheStart();
        }

        /// <summary>
        /// Clears all read data in the cache
        /// </summary>
        public void CacheClear()
        {
            if (!Cache.IsEditing)
                Cache.CacheClear();
        }

        /// <summary>
        /// Stops further caching of data and clears the current cache
        /// </summary>
        public void CacheStop()
        {
            if (!Cache.IsEditing)
                Cache.CacheStop();
        }

        public IInverseCache BeginInverseCaching()
        {
            if (CurrentTransaction != null)
                throw new XbimException("Caching is not allowed within active transaction.");
            var c = InverseCacheInternal;
            if (c != null)
                return c;
            c = new InverseCache();
            _inverseCacheReference = new WeakReference(c);
            return c;
        }

        public void StopCaching()
        {
            var c = InverseCacheInternal;
            if (c == null)
                return;
            c.Dispose();
            _inverseCacheReference = null;
        }

        private InverseCache InverseCacheInternal
        {
            get
            {
                if (_inverseCacheReference == null || !_inverseCacheReference.IsAlive)
                    return null;
                var cache = _inverseCacheReference.Target as InverseCache;
                return cache == null || cache.IsDisposed ? null : cache;
            }
        }

        public IInverseCache InverseCache => InverseCacheInternal;

        InverseCache IEntityCacheHost.InverseCache => InverseCacheInternal;

        public IEntityCache BeginEntityCaching()
        {
            return new DummyCache();
        }

        public IEntityCache EntityCache => null;

        private sealed class DummyCache : IEntityCache
        {
            public int Size => 0;
            public bool IsActive => false;
            public void Clear() { }
            public void Dispose() { }
            public void Start() { }
            public void Stop() { }
        }

        #endregion

        #region IModel operations

        bool IModel.Activate(IPersistEntity entity)
        {
            if (entity.Activated)
                return true;
            try
            {
                lock (entity)
                {
                    // check again in the lock
                    if (entity.Activated)
                        return true;
                    Cache.Activate(entity);
                    FlagSetter.SetActivationFlag(entity, true);
                    return true;
                }
            }
            catch (Exception e)
            {
                throw new XbimInitializationFailedException(string.Format("Failed to activate #{0}={1}", entity.EntityLabel, entity.ExpressType.ExpressNameUpper), e);
            }
        }

        /// <summary>
        /// Deleting entities is not supported, as in the Esent model
        /// </summary>
        public void Delete(IPersistEntity instance)
        {
            throw new NotImplementedException();
        }

        /// <summary>
        /// The binary properties of an entity: from memory if it has not been activated, otherwise from the database
        /// </summary>
        public byte[] GetEntityBinaryData(IInstantiableEntity entity)
        {
            if (!entity.Activated)
            {
                using (var ms = new MemoryStream(4096))
                using (var bw = new BinaryWriter(ms))
                {
                    entity.WriteEntity(bw, Metadata);
                    bw.Flush();
                    return ms.ToArray();
                }
            }
            return Cache.GetEntityBinaryData(entity);
        }

        public void ForEach<TSource>(IEnumerable<TSource> source, Action<TSource> body) where TSource : IPersistEntity
        {
            Cache.ForEach(source, body);
        }

        /// <summary>
        /// Inserts a deep copy of an entity, see <see cref="IModel.InsertCopy{T}"/>
        /// </summary>
        public T InsertCopy<T>(T toCopy, XbimInstanceHandleMap mappings, PropertyTranformDelegate propTransform, bool includeInverses, bool keepLabels) where T : IPersistEntity
        {
            var txn = CurrentTransaction as SqliteModelTransaction;
            return Cache.InsertCopy(toCopy, mappings, txn, includeInverses, propTransform, keepLabels);
        }

        /// <summary>
        /// Inserts a deep copy of an entity, keeping its labels
        /// </summary>
        public T InsertCopy<T>(T toCopy, XbimInstanceHandleMap mappings, SqliteModelTransaction txn, bool includeInverses = false) where T : IPersistEntity
        {
            return Cache.InsertCopy(toCopy, mappings, txn, includeInverses);
        }

        /// <summary>
        /// Inserts a deep copy of an entity, keeping its labels, with a transform of its properties
        /// </summary>
        public T InsertCopy<T>(T toCopy, XbimInstanceHandleMap mappings, SqliteModelTransaction txn, PropertyTranformDelegate propTransform, bool includeInverses = false) where T : IPersistEntity
        {
            return Cache.InsertCopy(toCopy, mappings, txn, includeInverses, propTransform);
        }

        public IGeometryStore GeometryStore
        {
            get
            {
                if (_geometryStore == null)
                    _geometryStore = new SqliteGeometryStore(this, _loggerFactory);
                return _geometryStore;
            }
        }

        #endregion

        #region Federation

        public IEnumerable<IReferencedModel> ReferencedModels => _referencedModels.AsEnumerable();

        public void AddModelReference(IReferencedModel model)
        {
            _referencedModels.Add(model);
        }

        /// <summary>
        /// True if the model references other models
        /// </summary>
        public virtual bool IsFederation => _referencedModels.Any();

        public IModel ReferencingModel => this;

        public IReadOnlyEntityCollection FederatedInstances => new FederatedModelInstances(this);

        public IList<XbimInstanceHandle> FederatedInstanceHandles
        {
            get
            {
                var allModels = ReferencedModels.Select(r => r.Model).Concat(new[] { this });
                return allModels.SelectMany(m => m.InstanceHandles).ToList();
            }
        }

        #endregion
    }
}
