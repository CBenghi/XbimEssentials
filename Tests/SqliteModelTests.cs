using FluentAssertions;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using Xbim.Common;
using Xbim.Common.Exceptions;
using Xbim.Common.Geometry;
using Xbim.Common.Step21;
using Xbim.Ifc4.Interfaces;
using Xbim.IO;
using Xbim.IO.Esent;
using Xbim.IO.Memory;
using Xbim.IO.Sqlite;

namespace Xbim.Essentials.Tests
{
    /// <summary>
    /// The SQLite model, checked against the memory model, which holds the reference content of each file
    /// </summary>
    [TestClass]
    public class SqliteModelTests
    {
        private readonly List<string> _files = new List<string>();

        [TestCleanup]
        public void Cleanup()
        {
            foreach (var file in _files)
            {
                try
                {
                    SqliteEntityStoreFiles(file).ToList().ForEach(File.Delete);
                }
                catch (IOException)
                {
                    // left for the temporary folder clean up
                }
            }
        }

        private static IEnumerable<string> SqliteEntityStoreFiles(string path) =>
            new[] { path, path + "-wal", path + "-shm" }.Where(File.Exists);

        private string NewDatabasePath()
        {
            var path = Path.Combine(Path.GetTempPath(), "sqlite-test-" + Guid.NewGuid().ToString("N") + ".xbimp");
            _files.Add(path);
            return path;
        }

        private SqliteModel Import(string file, IEntityFactory factory, SqliteStorageMode mode, bool cacheEntities = false)
        {
            var model = new SqliteModel(factory, null, new SqliteEngineOptions { StorageMode = mode });
            model.CreateFrom(file, NewDatabasePath(), keepOpen: true, cacheEntities: cacheEntities).Should().BeTrue();
            return model;
        }

        /// <summary>
        /// The DATA section of a model written as STEP, one line per entity, in label order
        /// </summary>
        private static List<string> DataLines(IModel model)
        {
            var path = Path.GetTempFileName() + ".ifc";
            try
            {
                if (model is MemoryModel memory)
                    using (var stream = File.Create(path))
                        memory.SaveAsStep21(stream);
                else
                    ((SqliteModel)model).SaveAs(path, StorageType.Ifc);
                // the memory model writes entities in file order, the databases in label order
                return File.ReadAllLines(path).Where(l => l.StartsWith("#"))
                    .OrderBy(l => int.Parse(l.Substring(1, l.IndexOf('=') - 1))).ToList();
            }
            finally
            {
                File.Delete(path);
            }
        }

        /// <summary>
        /// Compares the entity lines and reports the first difference only, as the full lists are long
        /// </summary>
        private static void ShouldMatch(List<string> actual, List<string> expected)
        {
            var count = Math.Min(actual.Count, expected.Count);
            for (var i = 0; i < count; i++)
                actual[i].Should().Be(expected[i], "entity line {0} must match", i);
            actual.Count.Should().Be(expected.Count);
        }

        [TestMethod]
        [DataRow("TestFiles\\SampleHouse4.ifc", false, SqliteStorageMode.File)]
        [DataRow("TestFiles\\SampleHouse4.ifc", true, SqliteStorageMode.File)]
        [DataRow("TestFiles\\SmallModelIfc2x3.ifc", false, SqliteStorageMode.File)]
        [DataRow("TestFiles\\4walls1floorSite.ifczip", false, SqliteStorageMode.File)]
        [DataRow("TestFiles\\4walls1floorSite.ifcxml", false, SqliteStorageMode.File)]
        [DataRow("TestFiles\\SampleHouse4.ifc", false, SqliteStorageMode.Memory)]
        [DataRow("TestFiles\\SampleHouse4.ifc", true, SqliteStorageMode.Memory)]
        [DataRow("TestFiles\\SmallModelIfc2x3.ifc", false, SqliteStorageMode.Memory)]
        [DataRow("TestFiles\\4walls1floorSite.ifczip", false, SqliteStorageMode.Memory)]
        [DataRow("TestFiles\\4walls1floorSite.ifcxml", false, SqliteStorageMode.Memory)]
        public void ImportedModelMatchesMemoryModel(string file, bool cacheEntities, SqliteStorageMode mode)
        {
            using (var reference = MemoryModel.OpenRead(file))
            using (var model = Import(file, reference.EntityFactory, mode, cacheEntities))
            {
                model.Instances.Count.Should().Be(reference.Instances.Count);
                model.Header.FileSchema.Schemas.Should().Equal(reference.Header.FileSchema.Schemas);
                model.Instances.CountOf<IIfcProduct>().Should().Be(reference.Instances.CountOf<IIfcProduct>());
                model.Instances.OfType<IIfcCartesianPoint>().Count().Should().Be(reference.Instances.OfType<IIfcCartesianPoint>().Count());
                ShouldMatch(DataLines(model), DataLines(reference));
            }
        }

        [TestMethod]
        [DataRow(false, SqliteStorageMode.File)]
        [DataRow(true, SqliteStorageMode.File)]
        [DataRow(false, SqliteStorageMode.Memory)]
        [DataRow(true, SqliteStorageMode.Memory)]
        public void ImportCommitsInBatches(bool synchronousImport, SqliteStorageMode mode)
        {
            const string file = "TestFiles\\SampleHouse4.ifc";
            var options = new SqliteEngineOptions { ImportCommitInterval = 7, SynchronousImport = synchronousImport, StorageMode = mode };
            using (var reference = MemoryModel.OpenRead(file))
            using (var model = new SqliteModel(reference.EntityFactory, null, options))
            {
                model.CreateFrom(file, NewDatabasePath(), keepOpen: true).Should().BeTrue();
                ShouldMatch(DataLines(model), DataLines(reference));
            }
        }

        /// <summary>
        /// Files written with the old Microsoft C runtime spell NaN and infinity as -1.#IND, 1.#INF and -1.#INF.
        /// The memory model reads them; the database import used to throw on them.
        /// </summary>
        [TestMethod]
        [DataRow("Esent")]
        [DataRow("Sqlite")]
        [DataRow("SqliteMemory")]
        public void ImportReadsCRuntimeSpecialFloats(string engine)
        {
            var ifc = Path.Combine(Path.GetTempPath(), Guid.NewGuid() + ".ifc");
            _files.Add(ifc);
            File.WriteAllText(ifc, "ISO-10303-21;\nHEADER;\nFILE_DESCRIPTION((''),'2;1');\nFILE_NAME('','',(''),(''),'','','');\n" +
                "FILE_SCHEMA(('IFC2X3'));\nENDSEC;\nDATA;\n#1=IFCCARTESIANPOINT((-1.#IND,1.#INF,-1.#INF));\nENDSEC;\nEND-ISO-10303-21;\n");
            var factory = new Ifc2x3.EntityFactoryIfc2x3();
            var db = NewDatabasePath();
            var options = new SqliteEngineOptions { StorageMode = engine == "SqliteMemory" ? SqliteStorageMode.Memory : SqliteStorageMode.File };
            using (IModel model = engine == "Esent" ? (IModel)new EsentModel(factory) : new SqliteModel(factory, null, options))
            {
                if (model is EsentModel esent)
                {
                    db = Path.ChangeExtension(db, ".xbim");
                    _files.Add(db);
                    esent.CreateFrom(ifc, db, keepOpen: true).Should().BeTrue();
                }
                else
                    ((SqliteModel)model).CreateFrom(ifc, db, keepOpen: true).Should().BeTrue();

                var point = model.Instances.OfType<IIfcCartesianPoint>().Single();
                double.IsNaN(point.X).Should().BeTrue();
                double.IsPositiveInfinity(point.Y).Should().BeTrue();
                double.IsNegativeInfinity(point.Z).Should().BeTrue();
            }
        }

        [TestMethod]
        public void ReopenedModelKeepsItsContent()
        {
            const string file = "TestFiles\\SampleHouse4.ifc";
            string path;
            List<string> expected;
            using (var model = Import(file, new Ifc4.EntityFactoryIfc4(), SqliteStorageMode.File))
            {
                path = model.DatabaseName;
                expected = DataLines(model);
                model.Close();
            }
            // a closed model leaves a single file
            File.Exists(path + "-wal").Should().BeFalse();

            using (var model = new SqliteModel(new Ifc4.EntityFactoryIfc4()))
            {
                model.Open(path).Should().BeTrue();
                model.Header.FileSchema.Schemas.Should().Contain("IFC4");
                ShouldMatch(DataLines(model), expected);
                SqliteModel.GetStepFileHeader(path).FileSchema.Schemas.Should().Contain("IFC4");
            }
        }

        /// <summary>
        /// Same scenario as EsentHeaderPersistenceTests: header changes are stored as they happen
        /// </summary>
        [TestMethod]
        public void HeaderChangesArePersisted()
        {
            var path = NewDatabasePath();
            using (var model = SqliteModel.CreateModel(new Ifc2x3.EntityFactoryIfc2x3(), path))
            {
                var called = 0;
                model.Header.PropertyChanged += (sender, args) => called++;
                model.Header.FileName.Name = "Testing model";
                model.Header.FileSchema.Schemas.Clear();
                model.Header.FileSchema.Schemas.Add("TEST");
                called.Should().Be(3);
            }
            using (var model = new SqliteModel(new Ifc2x3.EntityFactoryIfc2x3()))
            {
                model.Open(path);
                model.Header.FileName.Name.Should().Be("Testing model");
                model.Header.FileSchema.Schemas.First().Should().Be("TEST");
            }
        }

        [TestMethod]
        [DataRow(SqliteStorageMode.File)]
        [DataRow(SqliteStorageMode.Memory)]
        public void InverseLookupsMatchMemoryModel(SqliteStorageMode mode)
        {
            const string file = "TestFiles\\SampleHouse4.ifc";
            using (var reference = MemoryModel.OpenRead(file))
            using (var model = Import(file, reference.EntityFactory, mode))
            {
                foreach (var product in reference.Instances.OfType<IIfcProduct>())
                {
                    var same = (IIfcProduct)model.Instances[product.EntityLabel];
                    same.IsDefinedBy.Select(r => r.EntityLabel).OrderBy(l => l)
                        .Should().Equal(product.IsDefinedBy.Select(r => r.EntityLabel).OrderBy(l => l));
                    same.Representation?.EntityLabel.Should().Be(product.Representation?.EntityLabel);
                }
                using (model.BeginInverseCaching())
                {
                    foreach (var wall in model.Instances.OfType<IIfcWall>())
                    {
                        var expected = ((IIfcWall)reference.Instances[wall.EntityLabel]).IsDefinedBy.Count();
                        wall.IsDefinedBy.Count().Should().Be(expected);
                        wall.IsDefinedBy.Count().Should().Be(expected); // second time from the inverse cache
                    }
                    model.InverseCache.Size.Should().BeGreaterThan(0);
                }
            }
        }

        [TestMethod]
        [DataRow(SqliteStorageMode.File)]
        [DataRow(SqliteStorageMode.Memory)]
        public void EnumeratedInstancesAreLazyAndActivateFromPrefetchedData(SqliteStorageMode mode)
        {
            const string file = "TestFiles\\SampleHouse4.ifc";
            using (var reference = MemoryModel.OpenRead(file))
            using (var model = Import(file, reference.EntityFactory, mode))
            {
                var count = 0;
                foreach (var entity in model.Instances)
                {
                    entity.Activated.Should().BeFalse("instances are returned lazily, as in Esent");
                    ((IModel)model).Activate(entity);
                    var expected = reference.Instances[entity.EntityLabel];
                    entity.ExpressType.Should().BeSameAs(expected.ExpressType);
                    if (entity is IIfcRoot root)
                        root.GlobalId.ToString().Should().Be(((IIfcRoot)expected).GlobalId.ToString());
                    count++;
                }
                count.Should().Be((int)reference.Instances.Count);
                // an enumeration abandoned half way leaves no prefetched data behind to be used later
                model.Instances.Take(10).ToList().Should().HaveCount(10);
                ShouldMatch(DataLines(model), DataLines(reference));
            }
        }

        [TestMethod]
        [DataRow(SqliteStorageMode.File)]
        [DataRow(SqliteStorageMode.Memory)]
        public void TypeIndexAnswersLikeTheStoreAndFollowsTransactions(SqliteStorageMode mode)
        {
            const string file = "TestFiles\\4walls1floorSite.ifc";
            using (var reference = MemoryModel.OpenRead(file))
            using (var model = Import(file, reference.EntityFactory, mode))
            {
                // build the index on the first lookup
                model.Cache.TypeIndexThreshold = 1;
                foreach (var handle in reference.InstanceHandles)
                {
                    model.Cache.Contains(handle.EntityLabel).Should().BeTrue();
                    model.Cache.GetInstance(handle.EntityLabel).ExpressType.Should().BeSameAs(reference.Instances[handle.EntityLabel].ExpressType);
                }
                var missing = model.Instances.LastLabel + 1000;
                model.Cache.Contains(missing).Should().BeFalse();
                model.Cache.GetInstance(missing).Should().BeNull();

                // the model's own inserts are found; rolled back ones are not
                int committed, rolledBack;
                using (var txn = model.BeginTransaction("commit"))
                {
                    committed = model.Instances.New<Ifc2x3.SharedBldgElements.IfcWall>().EntityLabel;
                    txn.Commit();
                }
                using (var txn = model.BeginTransaction("roll back"))
                {
                    rolledBack = model.Instances.New<Ifc2x3.SharedBldgElements.IfcDoor>().EntityLabel;
                    txn.RollBack();
                }
                model.Cache.GetInstance(committed).Should().BeAssignableTo<IIfcWall>();
                model.Cache.Contains(rolledBack).Should().Be(rolledBack == committed, "a rolled back label exists only if it was reused");
                model.Instances.CountOf<IIfcDoor>().Should().Be(reference.Instances.CountOf<IIfcDoor>());
            }
        }

        [TestMethod]
        public void TransactionsCommitAndRollBack()
        {
            var path = NewDatabasePath();
            int committedLabel;
            using (var model = SqliteModel.CreateModel(new Ifc4.EntityFactoryIfc4(), path))
            {
                using (var txn = model.BeginTransaction("create"))
                {
                    var wall = model.Instances.New<Ifc4.SharedBldgElements.IfcWall>(w => w.Name = "Committed");
                    committedLabel = wall.EntityLabel;
                    txn.Commit();
                }
                using (var txn = model.BeginTransaction("discard"))
                {
                    model.Instances.New<Ifc4.SharedBldgElements.IfcWall>(w => w.Name = "Discarded");
                    var wall = model.Instances.OfType<Ifc4.SharedBldgElements.IfcWall>().First(w => w.EntityLabel == committedLabel);
                    // read first: the undo of a change keeps the value the entity had in memory (shared entity code)
                    ((string)wall.Name).Should().Be("Committed");
                    wall.Name = "Changed";
                    txn.RollBack();
                    ((string)wall.Name).Should().Be("Committed");
                }
                model.Instances.CountOf<IIfcWall>().Should().Be(1);
                model.Close();
            }
            using (var model = new SqliteModel(new Ifc4.EntityFactoryIfc4()))
            {
                model.Open(path);
                var walls = model.Instances.OfType<IIfcWall>().ToList();
                walls.Should().ContainSingle();
                walls[0].EntityLabel.Should().Be(committedLabel);
                ((string)walls[0].Name).Should().Be("Committed");
            }
        }

        [TestMethod]
        [DataRow(SqliteStorageMode.File)]
        [DataRow(SqliteStorageMode.Memory)]
        public void PulsedTransactionCommitsInBatches(SqliteStorageMode mode)
        {
            using (var model = SqliteModel.CreateTemporaryModel(new Ifc4.EntityFactoryIfc4(), new SqliteEngineOptions { StorageMode = mode }))
            {
                using (var txn = model.BeginTransaction("many"))
                {
                    for (var i = 0; i < 1000; i++)
                    {
                        model.Instances.New<Ifc4.GeometryResource.IfcCartesianPoint>(p => p.SetXYZ(i, i, i));
                        txn.Pulse();
                    }
                    txn.Commit();
                }
                model.Instances.CountOf<IIfcCartesianPoint>().Should().Be(1000);
                model.Instances.OfType<IIfcCartesianPoint>().Select(p => p.X).Should().BeEquivalentTo(Enumerable.Range(0, 1000).Select(i => (double)i));
            }
        }

        [TestMethod]
        [DataRow(SqliteStorageMode.File)]
        [DataRow(SqliteStorageMode.Memory)]
        public void SaveAsXbimpCopiesAnOpenModel(SqliteStorageMode mode)
        {
            const string file = "TestFiles\\4walls1floorSite.ifc";
            var copy = NewDatabasePath();
            using (var model = Import(file, new Ifc2x3.EntityFactoryIfc2x3(), mode))
            {
                model.SaveAs(copy).Should().BeTrue();
                var expected = DataLines(model);
                using (var copied = new SqliteModel(new Ifc2x3.EntityFactoryIfc2x3()))
                {
                    copied.Open(copy);
                    ShouldMatch(DataLines(copied), expected);
                }
                var saveAsEsent = () => model.SaveAs(Path.ChangeExtension(copy, ".xbim"));
                saveAsEsent.Should().Throw<XbimException>();
            }
        }

        [TestMethod]
        [DataRow(SqliteStorageMode.File)]
        [DataRow(SqliteStorageMode.Memory)]
        public void GeometryStoreRoundTrip(SqliteStorageMode mode)
        {
            using (var model = SqliteModel.CreateTemporaryModel(new Ifc4.EntityFactoryIfc4(), new SqliteEngineOptions { StorageMode = mode }))
            {
                model.GeometryStore.IsEmpty.Should().BeTrue();
                using (var init = model.GeometryStore.BeginInit())
                {
                    var geometry = new XbimShapeGeometry { IfcShapeLabel = 10, GeometryHash = 99, LOD = XbimLOD.LOD100, Format = XbimGeometryType.PolyhedronBinary, ShapeData = "abc", BoundingBox = new XbimRect3D(0, 0, 0, 1, 1, 1) };
                    var geometryId = init.AddShapeGeometry(geometry);
                    for (var i = 0; i < 3; i++)
                        init.AddShapeInstance(new XbimShapeInstance { IfcProductLabel = 20 + i, IfcTypeId = 5, RepresentationContext = 7, StyleLabel = 3, Transformation = XbimMatrix3D.Identity, BoundingBox = new XbimRect3D(i, 0, 0, 1, 1, 1) }, geometryId);
                    var regions = new XbimRegionCollection { ContextLabel = 7 };
                    regions.Add(new XbimRegion("region", new XbimRect3D(0, 0, 0, 3, 1, 1), 3, XbimMatrix3D.Identity));
                    init.AddRegions(regions);
                    init.Commit();
                }
                model.GeometryStore.IsEmpty.Should().BeFalse();
                using (var reader = model.GeometryStore.BeginRead())
                {
                    reader.ContextIds.Should().Equal(7);
                    reader.ShapeGeometries.Should().ContainSingle();
                    var geometry = reader.ShapeGeometries.Single();
                    geometry.ShapeData.Should().Be("abc");
                    geometry.ReferenceCount.Should().Be(3);
                    reader.ShapeInstances.Should().HaveCount(3);
                    reader.ShapeInstancesOfEntity(21).Should().ContainSingle();
                    reader.ShapeInstancesOfGeometry(geometry.ShapeLabel).Should().HaveCount(3);
                    reader.ShapeInstancesOfStyle(3).Should().HaveCount(3);
                    reader.StyleIds.Should().BeEquivalentTo(new[] { 3 });
                    reader.ShapeGeometryOfInstance(reader.ShapeInstances.First()).ShapeLabel.Should().Be(geometry.ShapeLabel);
                }
                // an initialiser disposed without commit leaves the stored geometry unchanged
                using (var init = model.GeometryStore.BeginInit())
                    init.AddShapeGeometry(new XbimShapeGeometry { ShapeData = "lost" });
                using (var reader = model.GeometryStore.BeginRead())
                    reader.ShapeGeometries.Single().ShapeData.Should().Be("abc");
            }
        }

        [TestMethod]
        public void ProviderOpensXbimpAndPersistsOtherModels()
        {
            var provider = new SqliteModelProvider();
            var path = NewDatabasePath();
            using (var memory = MemoryModel.OpenRead("TestFiles\\SampleHouse4.ifc"))
            {
                provider.Persist(memory, path);
                provider.GetXbimSchemaVersion(path).Should().Be(XbimSchemaVersion.Ifc4);
                using (var model = provider.Open(path, XbimSchemaVersion.Ifc4))
                {
                    model.Should().BeOfType<SqliteModel>();
                    ShouldMatch(DataLines(model), DataLines(memory));
                    provider.GetLocation(model).Should().Be(Path.GetFullPath(path));
                }
            }
            // above the threshold a database is used, and deleted on close
            string temporary;
            using (var model = provider.Open("TestFiles\\SampleHouse4.ifc", XbimSchemaVersion.Ifc4, 0))
            {
                model.Should().BeOfType<SqliteModel>();
                temporary = provider.GetLocation(model);
                File.Exists(temporary).Should().BeTrue();
            }
            File.Exists(temporary).Should().BeFalse();
            provider.Open("TestFiles\\SampleHouse4.ifc", XbimSchemaVersion.Ifc4).Should().BeOfType<MemoryModel>();

            var esentFile = () => provider.Open("TestFiles\\OneWall.xBIM", XbimSchemaVersion.Ifc2X3);
            esentFile.Should().Throw<NotSupportedException>().WithMessage("*Esent*");
            var esentCreate = () => provider.Create(XbimSchemaVersion.Ifc4, XbimStoreType.EsentDatabase);
            esentCreate.Should().Throw<NotSupportedException>();
        }

        [TestMethod]
        public void EsentRefusesARealXbimpFile()
        {
            var path = NewDatabasePath();
            using (var model = SqliteModel.CreateModel(new Ifc4.EntityFactoryIfc4(), path))
                model.Close();
            var renamed = Path.ChangeExtension(path, ".xbim");
            _files.Add(renamed);
            File.Copy(path, renamed);
            using (var esent = new EsentModel(new Ifc4.EntityFactoryIfc4()))
            {
                var open = () => esent.Open(renamed);
                open.Should().Throw<XbimException>().WithMessage("*SQLite*");
            }
        }

        [TestMethod]
        public void SqliteRefusesAnEsentFile()
        {
            var renamed = Path.ChangeExtension(NewDatabasePath(), ".xbimp");
            File.Copy("TestFiles\\OneWall.xBIM", renamed);
            using (var model = new SqliteModel(new Ifc2x3.EntityFactoryIfc2x3()))
            {
                var open = () => model.Open(renamed);
                open.Should().Throw<XbimException>().WithMessage("*not a SQLite*");
            }
        }
    }
}
