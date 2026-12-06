using Microsoft.VisualStudio.TestTools.UnitTesting;
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using Xbim.Common;
using Xbim.Common.Geometry;
using Xbim.IO;
using Xbim.IO.Esent;

namespace Xbim.Essentials.Tests
{
    [TestClass]
    public class EsentGeometryCopyTests
    {
        private static readonly IEntityFactory Ef4 = new Ifc4.EntityFactoryIfc4();

        /// <summary>
        /// A copy into another Esent model (<c>CreateFrom(IModel)</c>, used by <c>SaveAs</c>) keeps each shape instance
        /// on the geometry it had in the source. The target store numbers geometries itself, in a sequence shared with
        /// region collections, so the source's labels can differ from the target's: here a region collection is
        /// written first, and the source's shape geometries start at label 2.
        /// </summary>
        [TestMethod]
        public void CopyKeepsEachInstanceOnItsGeometry()
        {
            var folder = Path.Combine(Path.GetTempPath(), "geometry-copy-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(folder);
            try
            {
                // product label -> IFC shape label of its geometry in the source
                var expected = new Dictionary<int, int>();
                var target = Path.Combine(folder, "copy.xbim");
                using (var source = EsentModel.CreateTemporaryModel(Ef4))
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
                            Assert.AreEqual(i + 1, label, "the region collection took the first label");
                            txn.AddShapeInstance(new XbimShapeInstance { IfcProductLabel = 10 + i, RepresentationContext = 50 }, label);
                            expected[10 + i] = 100 + i;
                        }
                        txn.Commit();
                    }
                    using (var reader = source.GeometryStore.BeginRead())
                        Assert.AreEqual(1, reader.ContextRegions.Count(), "the source has its regions");

                    using (var copy = new EsentModel(Ef4))
                        copy.CreateFrom(source, target);
                }

                using (var copy = new EsentModel(Ef4))
                {
                    copy.Open(target, XbimDBAccess.Read);
                    using (var reader = copy.GeometryStore.BeginRead())
                    {
                        Assert.AreEqual(3, reader.ShapeGeometries.Count());
                        var instances = reader.ShapeInstances.ToList();
                        Assert.AreEqual(3, instances.Count);
                        Assert.AreEqual(1, reader.ContextRegions.Count(), "the copy keeps the regions");
                        foreach (var instance in instances)
                        {
                            var geometry = reader.ShapeGeometry(instance.ShapeGeometryLabel);
                            Assert.AreEqual(expected[instance.IfcProductLabel], geometry.IfcShapeLabel,
                                $"product #{instance.IfcProductLabel} keeps its geometry");
                            Assert.AreEqual(1000 + expected[instance.IfcProductLabel] - 100, geometry.GeometryHash);
                        }
                    }
                    copy.Close();
                }
            }
            finally
            {
                try { Directory.Delete(folder, true); } catch (IOException) { } catch (UnauthorizedAccessException) { }
            }
        }

        private static XbimShapeGeometry Geometry() => new XbimShapeGeometry
        {
            IfcShapeLabel = 1,
            Format = XbimGeometryType.BoundingBox,
            GeometryHash = 0,
            LOD = XbimLOD.LOD100,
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
    }
}
