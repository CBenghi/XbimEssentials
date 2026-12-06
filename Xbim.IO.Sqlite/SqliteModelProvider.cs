using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using System;
using System.IO;
using Xbim.Common;
using Xbim.Common.Configuration;
using Xbim.Common.Exceptions;
using Xbim.Common.Step21;
using Xbim.IO.Memory;

namespace Xbim.IO.Sqlite
{
    /// <summary>
    /// Provides <see cref="SqliteModel"/>s, and <see cref="MemoryModel"/>s for small files, on any operating system.
    /// </summary>
    /// <remarks>
    /// It mirrors the Esent HeuristicModelProvider, with SQLite in place of Esent: IFC files above
    /// <see cref="DefaultIfcDatabaseSizeThreshHoldMb"/> are imported into a temporary .xbimp database, smaller ones
    /// are loaded in memory, and .xbimp files are opened directly. Register it with <c>AddSqliteModel()</c>.
    /// Esent .xbim files are not supported: convert them to .xbimp on Windows.
    /// </remarks>
    public class SqliteModelProvider : BaseModelProvider
    {
        private readonly ILoggerFactory _loggerFactory;
        private readonly IOptionsMonitor<SqliteEngineOptions> _options;
        private readonly ILogger _logger;

        /// <summary>
        /// The default largest size in MB of an IFC file loaded in memory; larger files are imported into a database
        /// </summary>
        public static double DefaultIfcDatabaseSizeThreshHoldMb = 100;

        public SqliteModelProvider() : this(default, null)
        {
        }

        public SqliteModelProvider(ILoggerFactory loggerFactory) : this(loggerFactory, null)
        {
        }

        public SqliteModelProvider(ILoggerFactory loggerFactory, IOptionsMonitor<SqliteEngineOptions> options)
        {
            _loggerFactory = loggerFactory ?? XbimServices.Current.GetLoggerFactory();
            _options = options;
            _logger = _loggerFactory.CreateLogger<SqliteModelProvider>();
        }

        private SqliteEngineOptions Options => _options?.CurrentValue ?? new SqliteEngineOptions();

        public override StoreCapabilities Capabilities => new StoreCapabilities(isTransient: false, supportsTransactions: true);

        public override void Close(IModel model)
        {
            if (model is SqliteModel sqliteModel)
                sqliteModel.Close();
            // memory models don't need closing
        }

        public override IModel Create(XbimSchemaVersion ifcVersion, string dbPath)
        {
            return SqliteModel.CreateModel(GetFactory(ifcVersion), dbPath, Options);
        }

        public override IModel Create(XbimSchemaVersion ifcVersion, XbimStoreType storageType)
        {
            var factory = GetFactory(ifcVersion);
            switch (storageType)
            {
                case XbimStoreType.SqliteDatabase:
                    return SqliteModel.CreateTemporaryModel(factory, Options);
                case XbimStoreType.InMemoryModel:
                    return new MemoryModel(factory, _loggerFactory);
                default:
                    throw new NotSupportedException($"{nameof(SqliteModelProvider)} does not support {storageType}. Register the Esent model provider for Esent databases");
            }
        }

        public override string GetLocation(IModel model)
        {
            if (model is SqliteModel sqliteModel)
                return sqliteModel.DatabaseName;
            return model == null ? null : string.Empty;
        }

        public override XbimSchemaVersion GetXbimSchemaVersion(string modelPath)
        {
            var storageType = modelPath.StorageType();
            if (storageType == StorageType.Invalid)
                return XbimSchemaVersion.Unsupported;
            if (storageType == StorageType.Xbim)
                throw EsentFileNotSupported(modelPath);
            if (storageType != StorageType.Xbimp)
                return MemoryModel.GetSchemaVersion(modelPath);

            var header = SqliteModel.GetStepFileHeader(modelPath);
            return header == null ? XbimSchemaVersion.Unsupported : SchemaVersionOf(header);
        }

        // internal for the multi-store provider (Xbim.IO.MultiStore), which reads SQLite files saved as .xbim
        internal static XbimSchemaVersion SchemaVersionOf(IStepFileHeader header)
        {
            foreach (var schema in header.FileSchema.Schemas)
            {
                if (schema.StartsWith("Ifc4x3", StringComparison.OrdinalIgnoreCase))
                    return XbimSchemaVersion.Ifc4x3;
                if (string.Compare(schema, "Ifc4", StringComparison.OrdinalIgnoreCase) == 0 ||
                    schema.StartsWith("Ifc4RC", StringComparison.OrdinalIgnoreCase))
                    return XbimSchemaVersion.Ifc4;
                if (string.Compare(schema, "Ifc4x1", StringComparison.OrdinalIgnoreCase) == 0)
                    return XbimSchemaVersion.Ifc4x1;
                if (schema.StartsWith("Ifc2x", StringComparison.OrdinalIgnoreCase)) // Ifc2x3 and older 2x are read as 2x3
                    return XbimSchemaVersion.Ifc2X3;
            }
            return XbimSchemaVersion.Unsupported;
        }

        private static NotSupportedException EsentFileNotSupported(string path)
        {
            return new NotSupportedException($"'{path}' is an Esent .xbim file, which the SQLite model can't open. " +
                "Convert it to .xbimp on Windows, or register the Esent model provider");
        }

        public override IModel Open(Stream stream, StorageType dataType, XbimSchemaVersion schema, XbimModelType modelType,
            XbimDBAccess accessMode = XbimDBAccess.Read, ReportProgressDelegate progDelegate = null, int codePageOverride = -1)
        {
            if (modelType == XbimModelType.EsentModel)
            {
                // applications written for the Esent providers ask for EsentModel: SQLite is the database model here
                _logger.LogDebug("EsentModel requested from the SQLite provider, using SqliteModel");
                modelType = XbimModelType.SqliteModel;
            }

            switch (dataType)
            {
                case StorageType.Xbim:
                    throw new NotSupportedException("Esent .xbim streams can't be opened by the SQLite model. Convert them to .xbimp on Windows");

                case StorageType.Xbimp:
                    {
                        if (modelType == XbimModelType.MemoryModel)
                            throw new NotSupportedException("Cannot open an .xbimp file with a Memory Model");
                        // an existing local file is opened in place
                        if (stream is FileStream fileStream && File.Exists(fileStream.Name))
                        {
                            var name = fileStream.Name;
                            stream.Close();
                            var model = CreateSqliteModel(schema, codePageOverride);
                            model.Open(name, accessMode, progDelegate);
                            return model;
                        }
                        // other streams are opened in memory, with no temporary file
                        var streamModel = CreateSqliteModel(schema, codePageOverride);
                        streamModel.Open(stream, accessMode);
                        return streamModel;
                    }

                case StorageType.IfcXml:
                case StorageType.Stp:
                case StorageType.Ifc:
                case StorageType.IfcZip:
                case StorageType.StpZip:
                case StorageType.Zip:
                    if (modelType == XbimModelType.SqliteModel)
                    {
                        var model = CreateSqliteModel(schema, codePageOverride);
                        if (model.CreateFrom(stream, stream.Length, dataType, SqliteModel.TemporaryFileName(), progDelegate, keepOpen: true, cacheEntities: true))
                        {
                            model.DeleteOnClose = true;
                            return model;
                        }
                        throw new XbimException("Failed to create SQLite model");
                    }
                    if (modelType == XbimModelType.MemoryModel)
                    {
                        var model = CreateMemoryModel(schema);
                        if (dataType == StorageType.IfcXml)
                            model.LoadXml(stream, stream.Length, progDelegate);
                        else if (dataType == StorageType.Ifc || dataType == StorageType.Stp)
                            model.LoadStep21(stream, stream.Length, progDelegate);
                        else
                            model.LoadZip(stream, progDelegate);
                        return model;
                    }
                    throw new ArgumentOutOfRangeException(nameof(modelType), $"{nameof(SqliteModelProvider)} only supports SqliteModel and MemoryModel");

                default:
                    throw new ArgumentOutOfRangeException(nameof(dataType));
            }
        }

        public override IModel Open(string path, XbimSchemaVersion schemaVersion, double? ifcDatabaseSizeThreshHold = null,
            ReportProgressDelegate progDelegate = null, XbimDBAccess accessMode = XbimDBAccess.Read, int codePageOverride = -1)
        {
            var storageType = path.StorageType();
            if (storageType == StorageType.Xbim)
                throw EsentFileNotSupported(path);
            if (storageType == StorageType.Xbimp)
            {
                var model = CreateSqliteModel(schemaVersion, codePageOverride);
                model.Open(path, accessMode, progDelegate);
                return model;
            }

            var file = new FileInfo(path);
            var ifcMaxFileLength = (ifcDatabaseSizeThreshHold ?? DefaultIfcDatabaseSizeThreshHoldMb) * 1024 * 1024;
            if (ifcMaxFileLength >= 0 && file.Length > ifcMaxFileLength)
            {
                var model = CreateSqliteModel(schemaVersion, codePageOverride);
                // the database is deleted on close, as the caller doesn't control its creation
                if (model.CreateFrom(path, SqliteModel.TemporaryFileName(), progDelegate, keepOpen: true, deleteOnClose: true))
                    return model;
                throw new FileLoadException(path + " file was not a valid IFC format");
            }

            var memoryModel = CreateMemoryModel(schemaVersion);
            if (storageType.HasFlag(StorageType.IfcZip) || storageType.HasFlag(StorageType.Zip) || storageType.HasFlag(StorageType.StpZip))
                memoryModel.LoadZip(path, progDelegate);
            else if (storageType.HasFlag(StorageType.Ifc) || storageType.HasFlag(StorageType.Stp))
                memoryModel.LoadStep21(path, progDelegate);
            else if (storageType.HasFlag(StorageType.IfcXml))
                memoryModel.LoadXml(path, progDelegate);
            return memoryModel;
        }

        /// <summary>
        /// Saves a model as an .xbimp file
        /// </summary>
        public override void Persist(IModel model, string fileName, ReportProgressDelegate progDelegate = null)
        {
            if (fileName.StorageType() == StorageType.Xbim)
                throw new NotSupportedException($"{nameof(SqliteModelProvider)} writes .xbimp files only, not the Esent .xbim format");
            if (model is SqliteModel sqliteModel)
            {
                if (sqliteModel.DatabaseName != null &&
                    string.Compare(Path.GetFullPath(sqliteModel.DatabaseName), Path.GetFullPath(fileName), StringComparison.OrdinalIgnoreCase) == 0)
                    return; // don't save on top of itself
                sqliteModel.SaveAs(fileName, StorageType.Xbimp, progDelegate);
                return;
            }
            using (var target = new SqliteModel(GetFactory(model.SchemaVersion), _loggerFactory, Options))
            {
                target.CreateFrom(model, fileName, progDelegate);
                target.Close();
            }
        }

        private SqliteModel CreateSqliteModel(XbimSchemaVersion schema, int codePageOverride)
        {
            return new SqliteModel(GetFactory(schema), _loggerFactory, Options)
            {
                CodePageOverride = codePageOverride
            };
        }

        private MemoryModel CreateMemoryModel(XbimSchemaVersion schema)
        {
            return new MemoryModel(GetFactory(schema), _loggerFactory);
        }
    }
}
