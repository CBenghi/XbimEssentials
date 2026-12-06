using FluentAssertions;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using System;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using Xbim.Common;
using Xbim.Common.Geometry;
using Xbim.IO;
using Xbim.IO.Esent;
using Xbim.IO.Sqlite;

namespace Xbim.Essentials.Tests
{
    /// <summary>
    /// The scenarios of <see cref="GeometryStoreTests"/>, run against each persistent engine so that both behave
    /// the same: label numbering, clearing, threads, regions and reopening
    /// </summary>
    [TestClass]
    public class GeometryStoreEngineTests
    {
        private static readonly IEntityFactory Ef4 = new Ifc4.EntityFactoryIfc4();

        public const string Esent = "Esent";
        public const string Sqlite = "Sqlite";
        public const string SqliteMemory = "SqliteMemory";

        private static IModel CreateTemporary(string engine)
        {
            switch (engine)
            {
                case Esent: return EsentModel.CreateTemporaryModel(Ef4);
                case SqliteMemory: return SqliteModel.CreateTemporaryModel(Ef4, new SqliteEngineOptions { StorageMode = SqliteStorageMode.Memory });
                default: return SqliteModel.CreateTemporaryModel(Ef4, new SqliteEngineOptions { StorageMode = SqliteStorageMode.File });
            }
        }

        private static XbimShapeGeometry Geometry(XbimLOD lod = XbimLOD.LOD100) => new XbimShapeGeometry
        {
            IfcShapeLabel = 1,
            Format = XbimGeometryType.BoundingBox,
            GeometryHash = 0,
            LOD = lod,
            ReferenceCount = 1,
            ShapeData = "2123",
            BoundingBox = XbimRect3D.Empty
        };

        private static XbimRegionCollection Regions(int context)
        {
            var regions = new XbimRegionCollection { ContextLabel = context };
            regions.Add(new XbimRegion("region" + context, XbimRect3D.Empty, 100, XbimMatrix3D.Identity));
            return regions;
        }

        [TestMethod]
        [DataRow(Esent)]
        [DataRow(Sqlite)]
        [DataRow(SqliteMemory)]
        public void LabelsAreNumberedFromOne(string engine)
        {
            using (var model = CreateTemporary(engine))
            {
                using (var txn = model.GeometryStore.BeginInit())
                {
                    for (var i = 0; i < 100; i++)
                        txn.AddShapeGeometry(Geometry()).Should().Be(i + 1);
                    for (var i = 0; i < 300; i++)
                        txn.AddShapeInstance(new XbimShapeInstance(), i % 100 + 1).Should().Be(i + 1);
                    txn.AddRegions(Regions(50));
                    txn.Commit();
                }
                using (var reader = model.GeometryStore.BeginRead())
                {
                    reader.ShapeGeometries.Should().HaveCount(100);
                    reader.ShapeGeometries.All(g => g.ReferenceCount == 3).Should().BeTrue();
                    reader.ShapeInstances.Should().HaveCount(300);
                    reader.ShapeInstancesOfGeometry(1).Should().BeEmpty("instances of context 0 are filtered out by the region contexts");
                }
            }
        }

        [TestMethod]
        [DataRow(Esent)]
        [DataRow(Sqlite)]
        [DataRow(SqliteMemory)]
        public void ThreadsCanAddGeometry(string engine)
        {
            using (var model = CreateTemporary(engine))
            {
                using (var txn = model.GeometryStore.BeginInit())
                {
                    Parallel.For(0, 100, i =>
                    {
                        var label = txn.AddShapeGeometry(Geometry());
                        txn.AddShapeInstance(new XbimShapeInstance { RepresentationContext = 50 }, label);
                    });
                    txn.AddRegions(Regions(50));
                    txn.Commit();
                }
                using (var reader = model.GeometryStore.BeginRead())
                {
                    reader.ShapeGeometries.Select(g => g.ShapeLabel).Should().BeEquivalentTo(Enumerable.Range(1, 100));
                    reader.ShapeInstancesOfContext(50).Should().HaveCount(100);
                }
            }
        }

        [TestMethod]
        [DataRow(Esent)]
        [DataRow(Sqlite)]
        [DataRow(SqliteMemory)]
        public void BeginInitClearsTheGeometry(string engine)
        {
            using (var model = CreateTemporary(engine))
            {
                for (var round = 0; round < 2; round++)
                {
                    using (var txn = model.GeometryStore.BeginInit())
                    {
                        var label = txn.AddShapeGeometry(Geometry());
                        label.Should().Be(1);
                        txn.AddShapeInstance(new XbimShapeInstance(), label).Should().Be(1, "the previous geometry is cleared");
                        txn.AddRegions(Regions(50));
                        txn.Commit();
                    }
                }
                using (var reader = model.GeometryStore.BeginRead())
                {
                    reader.ShapeGeometries.Should().ContainSingle();
                    reader.ContextRegions.Should().ContainSingle();
                }
            }
        }

        [TestMethod]
        [DataRow(Esent)]
        [DataRow(Sqlite)]
        [DataRow(SqliteMemory)]
        public void ReaderReturnsRegionsAndShapes(string engine)
        {
            using (var model = CreateTemporary(engine))
            {
                using (var txn = model.GeometryStore.BeginInit())
                {
                    var label = txn.AddShapeGeometry(Geometry(XbimLOD.LOD300));
                    txn.AddShapeInstance(new XbimShapeInstance { RepresentationContext = 50, StyleLabel = 5, IfcProductLabel = 7, IfcTypeId = 3 }, label).Should().Be(1);
                    txn.AddRegions(Regions(50));
                    txn.AddRegions(Regions(51));
                    txn.Commit();
                }
                using (var reader = model.GeometryStore.BeginRead())
                {
                    reader.ContextRegions.Select(r => r.ContextLabel).Should().Equal(50, 51);
                    reader.ContextIds.Should().Equal(50, 51);
                    reader.ShapeGeometries.Should().ContainSingle().Which.LOD.Should().Be(XbimLOD.LOD300);
                    reader.ShapeInstancesOfEntity(7).Should().ContainSingle();
                    reader.ShapeInstancesOfEntityType(3).Should().ContainSingle();
                    reader.ShapeInstancesOfStyle(5).Should().ContainSingle();
                    reader.StyleIds.Should().BeEquivalentTo(new[] { 5 });
                    reader.ShapeGeometry(1).ShapeData.Should().Be("2123");
                }
            }
        }

        [TestMethod]
        [DataRow(Esent)]
        [DataRow(Sqlite)]
        public void GeometrySurvivesReopen(string engine)
        {
            var path = Path.Combine(Path.GetTempPath(), Guid.NewGuid() + (engine == Esent ? ".xbim" : ".xbimp"));
            try
            {
                if (engine == Esent)
                {
                    using (var model = EsentModel.CreateModel(Ef4, path))
                    {
                        model.GeometryStore.IsEmpty.Should().BeTrue();
                        AddOneShape(model);
                        model.Close();
                    }
                    using (var model = new EsentModel(Ef4))
                    {
                        model.Open(path);
                        CheckOneShape(model);
                    }
                }
                else
                {
                    using (var model = SqliteModel.CreateModel(Ef4, path))
                    {
                        model.GeometryStore.IsEmpty.Should().BeTrue();
                        AddOneShape(model);
                        model.Close();
                    }
                    using (var model = new SqliteModel(Ef4))
                    {
                        model.Open(path);
                        CheckOneShape(model);
                    }
                }
            }
            finally
            {
                foreach (var file in new[] { path, path + "-wal", path + "-shm", Path.ChangeExtension(path, ".jfm") })
                    if (File.Exists(file))
                        File.Delete(file);
            }
        }

        /// <summary>
        /// A copy into another model (<c>CreateFrom(IModel)</c>, used by <c>SaveAs</c> across engines) keeps each
        /// shape instance on the geometry it had in the source. The target store numbers geometries itself, in a
        /// sequence shared with region collections, so the source's labels can differ from the target's: here a
        /// region collection is written first, and the source's shape geometries start at label 2.
        /// </summary>
        [TestMethod]
        [DataRow(Esent, Sqlite)]
        [DataRow(Sqlite, Esent)]
        [DataRow(SqliteMemory, Esent)]
        [DataRow(Esent, Esent)]
        [DataRow(Sqlite, Sqlite)]
        public void CopyKeepsEachInstanceOnItsGeometry(string sourceEngine, string targetEngine)
        {
            var folder = Path.Combine(Path.GetTempPath(), "geometry-copy-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(folder);
            try
            {
                // product label -> IFC shape label of its geometry in the source
                var expected = new System.Collections.Generic.Dictionary<int, int>();
                var target = Path.Combine(folder, "copy" + (targetEngine == Esent ? ".xbim" : ".xbimp"));
                using (var source = CreateTemporary(sourceEngine))
                {
                    using (var txn = source.GeometryStore.BeginInit())
                    {
                        txn.AddRegions(Regions(50));
                        for (var i = 1; i <= 3; i++)
                        {
                            var geometry = Geometry();
                            geometry.IfcShapeLabel = 100 + i;
                            geometry.GeometryHash = 1000 + i;
                            var label = txn.AddShapeGeometry(geometry);
                            label.Should().Be(i + 1, "the region collection took the first label");
                            txn.AddShapeInstance(new XbimShapeInstance { IfcProductLabel = 10 + i, RepresentationContext = 50 }, label);
                            expected[10 + i] = 100 + i;
                        }
                        txn.Commit();
                    }
                    using (var reader = source.GeometryStore.BeginRead())
                        reader.ContextRegions.Should().ContainSingle("the source has its regions");

                    if (targetEngine == Esent)
                        using (var copy = new EsentModel(Ef4))
                            copy.CreateFrom(source, target);
                    else
                        using (var copy = new SqliteModel(Ef4))
                            copy.CreateFrom(source, target);
                }

                using (var copy = targetEngine == Esent ? (IModel)new EsentModel(Ef4) : new SqliteModel(Ef4))
                {
                    if (copy is EsentModel esent)
                        esent.Open(target, XbimDBAccess.Read);
                    else
                        ((SqliteModel)copy).Open(target, XbimDBAccess.Read);
                    using (var reader = copy.GeometryStore.BeginRead())
                    {
                        reader.ShapeGeometries.Should().HaveCount(3);
                        var instances = reader.ShapeInstances.ToList();
                        instances.Should().HaveCount(3);
                        reader.ContextRegions.Should().ContainSingle();
                        foreach (var instance in instances)
                        {
                            var geometry = reader.ShapeGeometry(instance.ShapeGeometryLabel);
                            geometry.IfcShapeLabel.Should().Be(expected[instance.IfcProductLabel],
                                $"product #{instance.IfcProductLabel} keeps its geometry");
                            geometry.GeometryHash.Should().Be(1000 + expected[instance.IfcProductLabel] - 100);
                        }
                    }
                    if (copy is EsentModel opened)
                        opened.Close();
                    else
                        ((SqliteModel)copy).Close();
                }
            }
            finally
            {
                Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
                try { Directory.Delete(folder, true); } catch (IOException) { } catch (UnauthorizedAccessException) { }
            }
        }

        private static void AddOneShape(IModel model)
        {
            using (var txn = model.GeometryStore.BeginInit())
            {
                var label = txn.AddShapeGeometry(Geometry());
                txn.AddShapeInstance(new XbimShapeInstance { RepresentationContext = 50, StyleLabel = 5 }, label);
                txn.AddRegions(Regions(50));
                txn.Commit();
            }
        }

        private static void CheckOneShape(IModel model)
        {
            model.GeometryStore.IsEmpty.Should().BeFalse();
            using (var reader = model.GeometryStore.BeginRead())
            {
                reader.ContextRegions.Single().ContextLabel.Should().Be(50);
                reader.ShapeGeometries.Should().ContainSingle();
                reader.ShapeInstances.Should().ContainSingle();
                reader.StyleIds.Should().HaveCount(1);
            }
        }
    }
}
