using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using System;
using System.IO;
using System.Runtime.InteropServices;
using Xbim.Common;
using Xbim.Common.Configuration;
using Xbim.Common.Step21;
using Xbim.Ifc;
using Xbim.IO.Esent;
using Xbim.IO.Persistence;
using Xbim.IO.Sqlite;

namespace Xbim.IO.MultiStore
{
    /// <summary>
    /// One model provider for both database formats: Esent .xbim files open with Esent, SQLite .xbimp files with
    /// SQLite, and <see cref="MultiStoreOptions.PreferredDatabaseEngine"/> decides the rest (new databases, large IFC
    /// files). It lets an application adopt SQLite while its existing .xbim files keep opening.
    /// </summary>
    /// <remarks>
    /// Register it with <c>AddMultiStoreModel()</c> <b>in place of</b> the existing provider registration
    /// (<c>AddHeuristicModel()</c>, <c>AddEsentModel()</c> or <c>AddSqliteModel()</c>), not next to it: only the
    /// first provider registered takes effect.
    /// <para>
    /// Each call is handed to a <see cref="SqliteModelProvider"/> or a <see cref="HeuristicModelProvider"/>, which do
    /// the work as they do on their own. By default (<see cref="DatabaseEngine.Sqlite"/>) IFC files above the size
    /// threshold are imported into SQLite, where the heuristic provider imported them into Esent.
    /// </para>
    /// <para>
    /// A file named .xbim that is a SQLite database (a renamed .xbimp) opens with SQLite, with a warning: it is never
    /// given to Esent, which would write to it. Esent works on Windows only; elsewhere this provider works as the
    /// SQLite provider, and .xbim files fail with a <see cref="NotSupportedException"/>.
    /// </para>
    /// </remarks>
    public class MultiStoreModelProvider : BaseModelProvider
    {
        private readonly IOptionsMonitor<MultiStoreOptions> _options;
        private readonly ILogger _logger;
        private readonly SqliteModelProvider _sqlite;
        private readonly Lazy<HeuristicModelProvider> _esent;
        private bool _esentFallbackReported;

        /// <summary>
        /// Creates the provider with the default options and the logger factory of <see cref="XbimServices"/>.
        /// Prefer <c>AddMultiStoreModel()</c>, which replaces the existing provider registration.
        /// </summary>
        public MultiStoreModelProvider() : this(null, null, null, null)
        {
        }

        /// <summary>
        /// Creates the provider. <c>AddMultiStoreModel()</c> registers it, in place of the existing provider
        /// registration; any argument may be null for the defaults.
        /// </summary>
        public MultiStoreModelProvider(ILoggerFactory loggerFactory, IOptionsMonitor<SqliteEngineOptions> sqliteOptions,
            IOptionsMonitor<EsentEngineOptions> esentOptions, IOptionsMonitor<MultiStoreOptions> options)
        {
            loggerFactory = loggerFactory ?? XbimServices.Current.GetLoggerFactory();
            _options = options;
            _logger = loggerFactory.CreateLogger<MultiStoreModelProvider>();
            // the inner providers resolve entity factories through this provider's EntityFactoryResolver, which
            // isn't virtual and so can't forward its value; a null answer falls back to the default factories
            _sqlite = new SqliteModelProvider(loggerFactory, sqliteOptions) { EntityFactoryResolver = ResolveFactory };
            // built on first use only, so that it isn't built (nor logs its platform warning) where Esent isn't used
            _esent = new Lazy<HeuristicModelProvider>(() =>
            {
                var esent = esentOptions == null ? new HeuristicModelProvider(loggerFactory) : new HeuristicModelProvider(loggerFactory, esentOptions);
                esent.EntityFactoryResolver = ResolveFactory;
                return esent;
            });
        }

        private IEntityFactory ResolveFactory(XbimSchemaVersion schema) => EntityFactoryResolver?.Invoke(schema);

        private MultiStoreOptions Options => _options?.CurrentValue ?? new MultiStoreOptions();

        private static bool IsEsentSupported => RuntimeInformation.IsOSPlatform(OSPlatform.Windows);

        /// <summary>
        /// The provider of the preferred engine, for what the file format doesn't decide
        /// </summary>
        private BaseModelProvider Preferred
        {
            get
            {
                if (Options.PreferredDatabaseEngine != DatabaseEngine.Esent)
                    return _sqlite;
                if (IsEsentSupported)
                    return _esent.Value;
                if (!_esentFallbackReported)
                {
                    _esentFallbackReported = true;
                    _logger.LogWarning("Esent is the preferred database engine, but it is only available on Windows: SQLite is used instead");
                }
                return _sqlite;
            }
        }

        /// <summary>
        /// The Esent provider, or a clear error where Esent isn't available
        /// </summary>
        private HeuristicModelProvider Esent(string what)
        {
            if (!IsEsentSupported)
                throw new NotSupportedException($"{what} needs the Esent engine, which is only available on Windows. " +
                    "Convert .xbim files to .xbimp on Windows (EsentToSqliteConverter, or the xbim-multistore tool)");
            return _esent.Value;
        }

        /// <inheritdoc/>
        public override StoreCapabilities Capabilities => new StoreCapabilities(isTransient: false, supportsTransactions: true);

        /// <summary>
        /// Closes a model with the engine that holds it. Memory models need no closing.
        /// </summary>
        public override void Close(IModel model)
        {
            if (model is EsentModel)
                _esent.Value.Close(model);
            else if (model is SqliteModel)
                _sqlite.Close(model);
        }

        /// <summary>
        /// Creates a database at a path: .xbim with Esent, .xbimp with SQLite, any other path with the preferred
        /// engine. A path without extension gets the extension of that engine.
        /// </summary>
        public override IModel Create(XbimSchemaVersion ifcVersion, string dbPath)
        {
            switch (dbPath.StorageType())
            {
                case StorageType.Xbim:
                    return Esent($"Creating '{dbPath}'").Create(ifcVersion, dbPath);
                case StorageType.Xbimp:
                    return _sqlite.Create(ifcVersion, dbPath);
                default:
                    return Preferred.Create(ifcVersion, dbPath);
            }
        }

        /// <summary>
        /// Creates a model: <see cref="XbimStoreType.EsentDatabase"/> with Esent, <see cref="XbimStoreType.SqliteDatabase"/>
        /// with SQLite, and <see cref="XbimStoreType.InMemoryModel"/> with the preferred engine's provider (a memory
        /// model either way).
        /// </summary>
        public override IModel Create(XbimSchemaVersion ifcVersion, XbimStoreType storageType)
        {
            switch (storageType)
            {
                case XbimStoreType.EsentDatabase:
                    return Esent("An Esent database").Create(ifcVersion, storageType);
                case XbimStoreType.SqliteDatabase:
                    return _sqlite.Create(ifcVersion, storageType);
                default:
                    return Preferred.Create(ifcVersion, storageType);
            }
        }

        /// <summary>
        /// The file of a database model, an empty string for a memory model and null for no model
        /// </summary>
        public override string GetLocation(IModel model)
        {
            if (model is EsentModel)
                return _esent.Value.GetLocation(model);
            if (model is SqliteModel)
                return _sqlite.GetLocation(model);
            return model == null ? null : string.Empty;
        }

        /// <summary>
        /// The schema version of a model file, read by the engine that opens it
        /// </summary>
        public override XbimSchemaVersion GetXbimSchemaVersion(string modelPath)
        {
            switch (modelPath.StorageType())
            {
                case StorageType.Xbimp:
                    return _sqlite.GetXbimSchemaVersion(modelPath);
                case StorageType.Xbim:
                    if (SqliteFileSignature.IsSqliteFile(modelPath))
                    {
                        // a renamed .xbimp: the SQLite provider refuses the extension, so its header is read here
                        var header = SqliteModel.GetStepFileHeader(modelPath);
                        return header == null ? XbimSchemaVersion.Unsupported : SqliteModelProvider.SchemaVersionOf(header);
                    }
                    return Esent($"Reading '{modelPath}'").GetXbimSchemaVersion(modelPath);
                default:
                    // IFC files are read the same way by both providers
                    return _sqlite.GetXbimSchemaVersion(modelPath);
            }
        }

        /// <summary>
        /// Opens a model from a stream: .xbim data with Esent, .xbimp data with SQLite. IFC data goes to the engine
        /// that <paramref name="modelType"/> asks for, and a <see cref="XbimModelType.MemoryModel"/> to the preferred
        /// engine's provider. Unlike the SQLite provider, <see cref="XbimModelType.EsentModel"/> gives an Esent model
        /// (off Windows a SQLite model, with a warning).
        /// </summary>
        public override IModel Open(Stream stream, StorageType dataType, XbimSchemaVersion schema, XbimModelType modelType,
            XbimDBAccess accessMode = XbimDBAccess.Read, ReportProgressDelegate progDelegate = null, int codePageOverride = -1)
        {
            BaseModelProvider provider;
            switch (dataType)
            {
                case StorageType.Xbimp:
                    provider = _sqlite;
                    break;
                case StorageType.Xbim:
                    provider = Esent("An .xbim stream");
                    break;
                default:
                    switch (modelType)
                    {
                        case XbimModelType.SqliteModel:
                            provider = _sqlite;
                            break;
                        case XbimModelType.EsentModel:
                            if (IsEsentSupported)
                                provider = _esent.Value;
                            else
                            {
                                _logger.LogWarning("EsentModel requested, but Esent is only available on Windows: using SqliteModel");
                                provider = _sqlite;
                                modelType = XbimModelType.SqliteModel;
                            }
                            break;
                        default:
                            provider = Preferred;
                            break;
                    }
                    break;
            }
            return provider.Open(stream, dataType, schema, modelType, accessMode, progDelegate, codePageOverride);
        }

        /// <summary>
        /// Opens a model file: .xbimp with SQLite, .xbim with Esent (or with SQLite if it is a renamed .xbimp), and IFC
        /// files with the preferred engine's provider, which loads small files in memory and imports larger ones into
        /// a temporary database.
        /// </summary>
        public override IModel Open(string path, XbimSchemaVersion schemaVersion, double? ifcDatabaseSizeThreshHold = null,
            ReportProgressDelegate progDelegate = null, XbimDBAccess accessMode = XbimDBAccess.Read, int codePageOverride = -1)
        {
            switch (path.StorageType())
            {
                case StorageType.Xbimp:
                    return _sqlite.Open(path, schemaVersion, ifcDatabaseSizeThreshHold, progDelegate, accessMode, codePageOverride);
                case StorageType.Xbim:
                    if (SqliteFileSignature.IsSqliteFile(path))
                    {
                        _logger.LogWarning("'{file}' is named .xbim but is a SQLite database (.xbimp format): it is opened with the SQLite model", path);
                        // the SQLite provider refuses the .xbim extension for paths; a file stream of the .xbimp
                        // format is opened in place, by its name
                        var stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite);
                        try
                        {
                            return _sqlite.Open(stream, StorageType.Xbimp, schemaVersion, XbimModelType.SqliteModel, accessMode, progDelegate, codePageOverride);
                        }
                        finally
                        {
                            stream.Dispose();
                        }
                    }
                    return Esent($"Opening '{path}'").Open(path, schemaVersion, ifcDatabaseSizeThreshHold, progDelegate, accessMode, codePageOverride);
                default:
                    return Preferred.Open(path, schemaVersion, ifcDatabaseSizeThreshHold, progDelegate, accessMode, codePageOverride);
            }
        }

        /// <summary>
        /// Saves a model as a database file: .xbim with Esent, .xbimp with SQLite, from a model of either engine or a
        /// memory model. Any other target goes to the engine of the model, or to the preferred engine for a memory
        /// model.
        /// </summary>
        public override void Persist(IModel model, string fileName, ReportProgressDelegate progDelegate = null)
        {
            switch (fileName.StorageType())
            {
                case StorageType.Xbim:
                    Esent($"Saving '{fileName}'").Persist(model, fileName, progDelegate);
                    break;
                case StorageType.Xbimp:
                    _sqlite.Persist(model, fileName, progDelegate);
                    break;
                default:
                    if (model is EsentModel)
                        _esent.Value.Persist(model, fileName, progDelegate);
                    else if (model is SqliteModel)
                        _sqlite.Persist(model, fileName, progDelegate);
                    else
                        Preferred.Persist(model, fileName, progDelegate);
                    break;
            }
        }
    }
}
