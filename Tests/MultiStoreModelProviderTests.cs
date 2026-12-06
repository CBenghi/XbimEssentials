using FluentAssertions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Reflection;
using Xbim.Common;
using Xbim.Common.Configuration;
using Xbim.Common.Step21;
using Xbim.Ifc;
using Xbim.IO;
using Xbim.IO.Esent;
using Xbim.IO.Memory;
using Xbim.IO.MultiStore;
using Xbim.IO.Sqlite;

namespace Xbim.Essentials.Tests
{
    /// <summary>
    /// The provider for both database formats (<c>AddMultiStoreModel()</c>): each call goes to the engine of the
    /// file's format, or to the preferred engine; models of both engines live side by side and save as each other.
    /// See docs/design/multistore-model-provider.md.
    /// </summary>
    [TestClass]
    public class MultiStoreModelProviderTests
    {
        private const string OneWall = @"TestFiles\OneWall.xBIM";
        private const string ShortRebar = @"TestFiles\ShortRebar.xBIM";
        private const string IfcFile = @"TestFiles\4walls1floorSite.ifc";

        private string _folder;

        [TestInitialize]
        public void Init()
        {
            // the Esent files are copied, as opening one can leave log files beside it
            _folder = Path.Combine(Path.GetTempPath(), "multistore-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(_folder);
        }

        [TestCleanup]
        public void Cleanup()
        {
            Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
            try { Directory.Delete(_folder, true); } catch (IOException) { } catch (UnauthorizedAccessException) { }
        }

        private static MultiStoreModelProvider Provider(DatabaseEngine preferred = DatabaseEngine.Sqlite) =>
            new MultiStoreModelProvider(null, null, null, new FixedOptions<MultiStoreOptions>(new MultiStoreOptions { PreferredDatabaseEngine = preferred }));

        /// <summary>
        /// A copy of a test file in its own folder
        /// </summary>
        private string Copy(string testFile, string name = null)
        {
            var folder = Path.Combine(_folder, Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(folder);
            var path = Path.Combine(folder, name ?? Path.GetFileName(testFile));
            File.Copy(testFile, path);
            return path;
        }

        /// <summary>
        /// The .xbimp conversion of an Esent test file, in its own folder
        /// </summary>
        private string Converted(string testFile)
        {
            var source = Copy(testFile);
            var target = Path.Combine(Path.GetDirectoryName(source), Path.GetFileNameWithoutExtension(source) + ".xbimp");
            EsentToSqliteConverter.Convert(source, target);
            File.Delete(source);
            return target;
        }

        private static IModel Open(IModelProvider provider, string path, double? threshold = null, XbimDBAccess access = XbimDBAccess.Read)
        {
            var schema = provider.GetXbimSchemaVersion(path);
            return provider.Open(path, schema, threshold, null, access);
        }

        // ---- Open(path) and GetXbimSchemaVersion

        [TestMethod]
        public void OpensXbimpWithSqlite()
        {
            var provider = Provider();
            var path = Converted(OneWall);
            var model = Open(provider, path);
            try
            {
                model.Should().BeOfType<SqliteModel>();
                model.Instances.Count.Should().BeGreaterThan(0);
                provider.GetLocation(model).Should().Be(((SqliteModel)model).DatabaseName);
            }
            finally
            {
                provider.Close(model);
            }
        }

        [TestMethod]
        public void OpensXbimWithEsent()
        {
            var provider = Provider();
            var path = Copy(OneWall);
            provider.GetXbimSchemaVersion(path).Should().Be(XbimSchemaVersion.Ifc2X3);
            var model = Open(provider, path);
            try
            {
                model.Should().BeOfType<EsentModel>();
                model.Instances.Count.Should().BeGreaterThan(0);
                provider.GetLocation(model).Should().Be(((EsentModel)model).DatabaseName);
            }
            finally
            {
                provider.Close(model);
            }
        }

        [TestMethod]
        public void OpensSmallIfcInMemoryWithEitherPreference()
        {
            foreach (var preferred in new[] { DatabaseEngine.Sqlite, DatabaseEngine.Esent })
            {
                var provider = Provider(preferred);
                using (var model = Open(provider, IfcFile))
                {
                    model.Should().BeOfType<MemoryModel>();
                    provider.GetLocation(model).Should().BeEmpty();
                    provider.Close(model);
                }
            }
        }

        [TestMethod]
        public void ImportsLargeIfcIntoThePreferredEngine()
        {
            var sqlite = Provider();
            var model = Open(sqlite, IfcFile, 0);
            try
            {
                model.Should().BeOfType<SqliteModel>("SQLite is preferred by default");
            }
            finally
            {
                sqlite.Close(model);
            }

            var esent = Provider(DatabaseEngine.Esent);
            model = Open(esent, IfcFile, 0);
            try
            {
                model.Should().BeOfType<EsentModel>("Esent keeps the heuristic provider's behaviour");
            }
            finally
            {
                esent.Close(model);
            }
        }

        [TestMethod]
        public void OpensARenamedXbimpWithSqliteAndLeavesItUnchanged()
        {
            var provider = Provider();
            var xbimp = Converted(OneWall);
            var renamed = Copy(xbimp, "renamed.xbim");
            var bytes = File.ReadAllBytes(renamed);

            provider.GetXbimSchemaVersion(renamed).Should().Be(XbimSchemaVersion.Ifc2X3);
            long count;
            var model = Open(provider, renamed);
            try
            {
                model.Should().BeOfType<SqliteModel>();
                count = model.Instances.Count;
                count.Should().BeGreaterThan(0);
            }
            finally
            {
                provider.Close(model);
            }
            Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();

            File.ReadAllBytes(renamed).Should().Equal(bytes, "the file is opened for reading");
            Directory.GetFiles(Path.GetDirectoryName(renamed), "*.jfm").Should().BeEmpty("Esent never touches it");
        }

        // ---- Open(Stream)

        [TestMethod]
        public void OpensStreamsByDataAndModelType()
        {
            var provider = Provider();
            var xbimp = Converted(OneWall);
            var xbim = Copy(OneWall);
            var schema = XbimSchemaVersion.Ifc2X3;

            Check(provider.Open(File.OpenRead(xbimp), StorageType.Xbimp, schema, XbimModelType.SqliteModel), typeof(SqliteModel));
            Check(provider.Open(File.OpenRead(xbim), StorageType.Xbim, schema, XbimModelType.EsentModel), typeof(EsentModel));
            using (var ifc = File.OpenRead(IfcFile))
                Check(provider.Open(ifc, StorageType.Ifc, schema, XbimModelType.SqliteModel), typeof(SqliteModel));
            using (var ifc = File.OpenRead(IfcFile))
                Check(provider.Open(ifc, StorageType.Ifc, schema, XbimModelType.EsentModel), typeof(EsentModel),
                    "EsentModel is honoured, where the SQLite provider maps it to SQLite");
            using (var ifc = File.OpenRead(IfcFile))
                Check(provider.Open(ifc, StorageType.Ifc, schema, XbimModelType.MemoryModel), typeof(MemoryModel));

            void Check(IModel model, Type expected, string because = "")
            {
                try
                {
                    model.Should().BeOfType(expected, because);
                    model.Instances.Count.Should().BeGreaterThan(0);
                }
                finally
                {
                    provider.Close(model);
                    model.Dispose();
                }
            }
        }

        // ---- Create

        [TestMethod]
        public void CreatesByExtension()
        {
            foreach (var preferred in new[] { DatabaseEngine.Sqlite, DatabaseEngine.Esent })
            {
                var provider = Provider(preferred);
                var folder = Path.Combine(_folder, preferred.ToString());
                Directory.CreateDirectory(folder);

                CheckCreated(provider, Path.Combine(folder, "a.xbim"), typeof(EsentModel), "a.xbim");
                CheckCreated(provider, Path.Combine(folder, "b.xbimp"), typeof(SqliteModel), "b.xbimp");
                // without extension the preferred engine adds its own
                CheckCreated(provider, Path.Combine(folder, "c"),
                    preferred == DatabaseEngine.Sqlite ? typeof(SqliteModel) : typeof(EsentModel),
                    preferred == DatabaseEngine.Sqlite ? "c.xbimp" : "c.xBIM");
            }
        }

        private static void CheckCreated(IModelProvider provider, string path, Type expected, string fileName)
        {
            var model = provider.Create(XbimSchemaVersion.Ifc4, path);
            try
            {
                model.Should().BeOfType(expected);
                Path.GetFileName(provider.GetLocation(model)).Should().BeEquivalentTo(fileName);
            }
            finally
            {
                provider.Close(model);
                model.Dispose();
            }
            File.Exists(Path.Combine(Path.GetDirectoryName(path), fileName)).Should().BeTrue();
        }

        [TestMethod]
        public void CreatesByStoreType()
        {
            foreach (var preferred in new[] { DatabaseEngine.Sqlite, DatabaseEngine.Esent })
            {
                var provider = Provider(preferred);
                foreach (var (storeType, expected) in new[]
                {
                    (XbimStoreType.EsentDatabase, typeof(EsentModel)),
                    (XbimStoreType.SqliteDatabase, typeof(SqliteModel)),
                    (XbimStoreType.InMemoryModel, typeof(MemoryModel))
                })
                {
                    var model = provider.Create(XbimSchemaVersion.Ifc4, storeType);
                    model.Should().BeOfType(expected);
                    provider.Close(model);
                    model.Dispose();
                }
            }
        }

        // ---- both engines side by side, and saved as each other

        [TestMethod]
        [DataRow(OneWall)]
        [DataRow(ShortRebar)]
        public void OpensBothFormatsSideBySide(string testFile)
        {
            var provider = Provider();
            var xbim = Copy(testFile);
            var xbimp = Converted(testFile);
            var esent = Open(provider, xbim);
            var sqlite = Open(provider, xbimp);
            try
            {
                esent.Should().BeOfType<EsentModel>();
                sqlite.Should().BeOfType<SqliteModel>();
                sqlite.Instances.Count.Should().Be(esent.Instances.Count);
                Geometry(sqlite).Should().BeEquivalentTo(Geometry(esent));
            }
            finally
            {
                provider.Close(esent);
                provider.Close(sqlite);
            }
        }

        [TestMethod]
        [DataRow(OneWall)]
        [DataRow(ShortRebar)]
        public void SavesEsentAsXbimpAndBack(string testFile)
        {
            var provider = Provider();
            var xbim = Copy(testFile);
            var xbimp = Path.Combine(_folder, "saved.xbimp");
            var xbimAgain = Path.Combine(_folder, "saved-again.xbim");

            var source = Open(provider, xbim);
            long count;
            List<string> geometry;
            try
            {
                count = source.Instances.Count;
                geometry = Geometry(source);
                geometry.Should().NotBeEmpty("the test file has shape geometry");
                provider.Persist(source, xbimp);
            }
            finally
            {
                provider.Close(source);
            }

            var sqlite = Open(provider, xbimp);
            try
            {
                sqlite.Should().BeOfType<SqliteModel>();
                sqlite.Instances.Count.Should().Be(count);
                Geometry(sqlite).Should().BeEquivalentTo(geometry);
                provider.Persist(sqlite, xbimAgain);
            }
            finally
            {
                provider.Close(sqlite);
            }

            var esent = Open(provider, xbimAgain);
            try
            {
                esent.Should().BeOfType<EsentModel>();
                esent.Instances.Count.Should().Be(count);
                Geometry(esent).Should().BeEquivalentTo(geometry);
            }
            finally
            {
                provider.Close(esent);
            }
        }

        [TestMethod]
        public void SavesAMemoryModelInBothFormats()
        {
            var provider = Provider();
            using (var model = Open(provider, IfcFile))
            {
                model.Should().BeOfType<MemoryModel>();
                var count = model.Instances.Count;
                foreach (var target in new[] { Path.Combine(_folder, "memory.xbim"), Path.Combine(_folder, "memory.xbimp") })
                {
                    provider.Persist(model, target);
                    var saved = Open(provider, target);
                    try
                    {
                        saved.Should().BeOfType(target.EndsWith("p") ? typeof(SqliteModel) : typeof(EsentModel));
                        saved.Instances.Count.Should().Be(count);
                    }
                    finally
                    {
                        provider.Close(saved);
                    }
                }
            }
        }

        /// <summary>
        /// Each shape instance with the geometry it points at, as text: the product, its context and the geometry's
        /// IFC shape label and hash. Labels of the stores themselves are left out, as a copy may renumber them.
        /// </summary>
        private static List<string> Geometry(IModel model)
        {
            using (var reader = model.GeometryStore.BeginRead())
                return reader.ShapeInstances.Select(i =>
                {
                    var g = reader.ShapeGeometry(i.ShapeGeometryLabel);
                    return $"{i.IfcProductLabel}/{i.RepresentationContext}/{i.RepresentationType} -> {g.IfcShapeLabel}/{g.GeometryHash}/{g.ShapeData?.Length}";
                }).ToList();
        }

        // ---- read-only opens

        /// <summary>
        /// .xbimp files keep a rollback journal while closed, so a read-only open leaves the folder and the file as
        /// they were: no -wal and -shm files, the same bytes and last write time
        /// </summary>
        [TestMethod]
        public void ReadOnlyOpenLeavesTheFileAndFolderUnchanged()
        {
            var provider = Provider();
            var xbimp = Converted(OneWall);
            var bytes = File.ReadAllBytes(xbimp);
            var lastWrite = File.GetLastWriteTimeUtc(xbimp);
            var model = Open(provider, xbimp, access: XbimDBAccess.Read);
            model.Instances.Count.Should().BeGreaterThan(0);
            File.Exists(xbimp + "-wal").Should().BeFalse("no -wal even while the model is open");
            provider.Close(model);

            File.ReadAllBytes(xbimp).Should().Equal(bytes);
            File.GetLastWriteTimeUtc(xbimp).Should().Be(lastWrite);
            File.Exists(xbimp + "-wal").Should().BeFalse();
            File.Exists(xbimp + "-shm").Should().BeFalse();
        }

        /// <summary>
        /// EsentEngineOptions.StrictReadOnly, set through AddMultiStoreModel, reaches the .xbim files the provider
        /// opens: a read open leaves the file unchanged and refuses writes
        /// </summary>
        [TestMethod]
        public void StrictReadOnlyReachesEsentThroughAddMultiStoreModel()
        {
            var services = XbimServices.CreateInstanceInternal();
            services.ConfigureServices(s => s.AddXbimToolkit(opt => opt.AddMultiStoreModel(configureEsent: esent => esent.SetStrictReadOnly())));
            var provider = services.ServiceProvider.GetRequiredService<IModelProvider>();
            provider.Should().BeOfType<MultiStoreModelProvider>();
            var xbim = Copy(OneWall);
            var bytes = File.ReadAllBytes(xbim);
            var lastWrite = File.GetLastWriteTimeUtc(xbim);

            var model = Open(provider, xbim);
            model.Should().BeOfType<EsentModel>();
            model.Instances.Count.Should().BeGreaterThan(0);
            model.CanWrite().Should().BeFalse();
            provider.Close(model);

            File.GetLastWriteTimeUtc(xbim).Should().Be(lastWrite);
            File.ReadAllBytes(xbim).Should().Equal(bytes);
        }

        /// <summary>
        /// An .xbimp that can't be written opens for reading, unchanged, and reports that it can't be written
        /// </summary>
        [TestMethod]
        public void ReadOnlyFileOpensForReading()
        {
            var provider = Provider();
            var xbimp = Converted(OneWall);
            var bytes = File.ReadAllBytes(xbimp);
            File.SetAttributes(xbimp, FileAttributes.ReadOnly);
            try
            {
                var model = Open(provider, xbimp, access: XbimDBAccess.Read);
                model.Instances.Count.Should().BeGreaterThan(0);
                model.CanWrite().Should().BeFalse();
                provider.Close(model);
                File.ReadAllBytes(xbimp).Should().Equal(bytes);
                File.Exists(xbimp + "-wal").Should().BeFalse();
                File.Exists(xbimp + "-shm").Should().BeFalse();
            }
            finally
            {
                File.SetAttributes(xbimp, FileAttributes.Normal);
            }
        }

        /// <summary>
        /// A writable open uses the write-ahead log while open, so that readers aren't blocked, and leaves the file
        /// with a rollback journal on close
        /// </summary>
        [TestMethod]
        public void WritableOpenUsesTheWriteAheadLogOnlyWhileOpen()
        {
            var provider = Provider();
            var xbimp = Converted(OneWall);
            var model = Open(provider, xbimp, access: XbimDBAccess.ReadWrite);
            using (var txn = model.BeginTransaction("edit"))
            {
                model.Instances.New<Xbim.Ifc2x3.Kernel.IfcProject>(p => p.Name = "Added");
                txn.Commit();
            }
            JournalMode(xbimp).Should().Be("wal");
            // a reader in the meantime sees the commit, and isn't blocked
            var reader = Open(provider, xbimp, access: XbimDBAccess.Read);
            reader.Instances.OfType<Xbim.Ifc2x3.Kernel.IfcProject>().Should().Contain(p => p.Name == "Added");
            provider.Close(reader);
            provider.Close(model);

            File.Exists(xbimp + "-wal").Should().BeFalse();
            File.Exists(xbimp + "-shm").Should().BeFalse();
            JournalMode(xbimp).Should().Be("delete");
        }

        /// <summary>
        /// While another connection has the file open, closing a writer leaves the write-ahead log in place: the
        /// last writer to close switches the file back
        /// </summary>
        [TestMethod]
        public void TheLastWriterToCloseRestoresTheRollbackJournal()
        {
            var provider = Provider();
            var xbimp = Converted(OneWall);
            var first = Open(provider, xbimp, access: XbimDBAccess.ReadWrite);
            var second = Open(provider, xbimp, access: XbimDBAccess.ReadWrite);
            second.Instances.Count.Should().BeGreaterThan(0);
            provider.Close(first);
            JournalMode(xbimp).Should().Be("wal", "the second writer still has the file open");
            provider.Close(second);
            JournalMode(xbimp).Should().Be("delete");
            File.Exists(xbimp + "-wal").Should().BeFalse();
        }

        /// <summary>
        /// The journal mode recorded in the file header (offset 18): 1 for a rollback journal, 2 for the write-ahead log
        /// </summary>
        private static string JournalMode(string path)
        {
            using (var stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete))
            {
                stream.Position = 18;
                return stream.ReadByte() == 2 ? "wal" : "delete";
            }
        }

        // ---- entity factories

        [TestMethod]
        public void UsesItsEntityFactoryResolverForBothEngines()
        {
            var provider = Provider();
            var asked = new List<XbimSchemaVersion>();
            provider.EntityFactoryResolver = schema =>
            {
                asked.Add(schema);
                return null; // the default factories
            };

            var sqlite = provider.Create(XbimSchemaVersion.Ifc4, XbimStoreType.SqliteDatabase);
            var esent = provider.Create(XbimSchemaVersion.Ifc2X3, XbimStoreType.EsentDatabase);
            provider.Close(sqlite);
            provider.Close(esent);
            sqlite.Dispose();
            esent.Dispose();

            asked.Should().Equal(XbimSchemaVersion.Ifc4, XbimSchemaVersion.Ifc2X3);
        }

        // ---- registration

        [TestMethod]
        public void IsRegisteredWithItsOptions()
        {
            var services = XbimServices.CreateInstanceInternal();
            var esentConfigured = false;
            services.ConfigureServices(s => s.AddXbimToolkit(opt => opt
                .AddMultiStoreModel(
                    o => o.PreferredDatabaseEngine = DatabaseEngine.Esent,
                    o => o.StorageMode = SqliteStorageMode.Memory,
                    b => esentConfigured = b.Services != null)
                .AddSqliteModel()));

            var provider = services.ServiceProvider.GetRequiredService<IModelProvider>();
            provider.Should().BeOfType<MultiStoreModelProvider>("the first registration wins");
            esentConfigured.Should().BeTrue();

            var created = provider.Create(XbimSchemaVersion.Ifc4, Path.Combine(_folder, "preferred"));
            created.Should().BeOfType<EsentModel>("the options reach the provider");
            provider.Close(created);
            created.Dispose();

            var xbimp = Converted(OneWall);
            var opened = Open(provider, xbimp);
            try
            {
                ((SqliteModel)opened).IsInMemory.Should().BeTrue("the SQLite options reach the SQLite models");
            }
            finally
            {
                provider.Close(opened);
            }
        }

        // ---- the SQLite-only path stays free of Esent

        /// <summary>
        /// An application that uses only the SQLite provider must be able to drop Esent once Xbim.Ifc's dependencies
        /// are refactored (long-term roadmap). Nothing may add a new coupling meanwhile: Xbim.Ifc's reference to
        /// Xbim.IO.Esent, for IfcStore's default provider, is today's only one.
        /// </summary>
        [TestMethod]
        public void SqliteOnlyAssembliesDontReferenceEsent()
        {
            var forbidden = new[] { "Xbim.IO.Esent", "Esent.Interop", "Xbim.IO.MultiStore" };
            foreach (var assembly in new[] { typeof(IModel).Assembly, typeof(MemoryModel).Assembly, typeof(SqliteModel).Assembly })
                References(assembly).Intersect(forbidden).Should().BeEmpty($"{assembly.GetName().Name} is on the SQLite-only path");

            References(typeof(IfcStore).Assembly).Intersect(forbidden).Should().Equal(new[] { "Xbim.IO.Esent" },
                "Xbim.Ifc references Esent only for IfcStore's default provider");
        }

        private static IEnumerable<string> References(Assembly assembly) =>
            assembly.GetReferencedAssemblies().Select(a => a.Name);

        private sealed class FixedOptions<T> : Microsoft.Extensions.Options.IOptionsMonitor<T>
        {
            public FixedOptions(T value) => CurrentValue = value;
            public T CurrentValue { get; }
            public T Get(string name) => CurrentValue;
            public IDisposable OnChange(Action<T, string> listener) => null;
        }
    }
}
