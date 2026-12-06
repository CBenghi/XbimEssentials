using FluentAssertions;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using Xbim.Common;
using Xbim.Common.Geometry;
using Xbim.Common.Step21;
using Xbim.IO;
using Xbim.IO.Esent;
using Xbim.IO.MultiStore;
using Xbim.IO.Memory;
using Xbim.IO.Sqlite;

namespace Xbim.Essentials.Tests
{
    /// <summary>
    /// The Esent to SQLite converter (phase 4): every Esent test file converts to an .xbimp model with the same
    /// entities, header and shape geometry, and the Esent file is left unchanged
    /// </summary>
    [TestClass]
    public class EsentToSqliteConverterTests
    {
        private string _folder;

        [TestInitialize]
        public void Init()
        {
            // the Esent files are copied, as opening one can leave log files beside it
            _folder = Path.Combine(Path.GetTempPath(), "esent-to-sqlite-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(_folder);
        }

        [TestCleanup]
        public void Cleanup()
        {
            try { Directory.Delete(_folder, true); } catch (IOException) { } catch (UnauthorizedAccessException) { }
        }

        private string Copy(string testFile)
        {
            var path = Path.Combine(_folder, Path.GetFileName(testFile));
            File.Copy(testFile, path);
            return path;
        }

        /// <summary>
        /// Every Esent test file. The rows are compared as stored for all of them; the IFC export is compared only
        /// where Esent can read its own entities back (the IFC4x3 version files were written with an earlier IFC4x3
        /// schema, and their entities fail to activate in Esent as well).
        /// </summary>
        [TestMethod]
        [DataRow(@"TestSourceFiles\P1.xBIM", true, true)]
        [DataRow(@"TestSourceFiles\P2.xBIM", true, true)]
        [DataRow(@"TestSourceFiles\BIM Logo-LetterB.xBIM", false, true)]
        [DataRow(@"TestFiles\OneWall.xBIM", true, true)]
        [DataRow(@"TestFiles\ShortRebar.xBIM", true, true)]
        [DataRow(@"TestFiles\EsentVersionFiles\win10-generatedJuly2022.xBIM", false, false)]
        [DataRow(@"TestFiles\EsentVersionFiles\win10-unconstrained.xbim", false, false)]
        [DataRow(@"TestFiles\EsentVersionFiles\win11-formatVersion9060.xbim", false, false)]
        [DataRow(@"TestFiles\EsentVersionFiles\win11-unconstrained.xbim", false, false)]
        [DataRow(@"GeometryCacheTestFiles\Monolith_v20.xBIM", true, true)]
        [DataRow(@"GeometryCacheTestFiles\Monolith_v10.xBIM", false, true)]
        [DataRow(@"GeometryCacheTestFiles\Monolith-NoGeomTables.xBIM", false, true)]
        public void ConvertsTestFile(string testFile, bool hasShapeGeometry, bool activates)
        {
            var source = Copy(testFile);
            var target = Path.Combine(_folder, "converted.xbimp");
            var bytes = File.ReadAllBytes(source);
            var lastWrite = File.GetLastWriteTimeUtc(source);
            var files = Directory.GetFiles(_folder);

            var result = EsentToSqliteConverter.Convert(source, target);

            // the source is opened read-only, and left as it was
            File.GetLastWriteTimeUtc(source).Should().Be(lastWrite);
            File.ReadAllBytes(source).Should().Equal(bytes);
            Directory.GetFiles(_folder).Should().BeEquivalentTo(files.Concat(new[] { target }));
            result.Entities.Should().BeGreaterThan(0);
            if (hasShapeGeometry)
            {
                result.GeometryCopied.Should().BeTrue();
                result.ShapeGeometries.Should().BeGreaterThan(0);
                result.ShapeInstances.Should().BeGreaterThan(0);
                result.GeometryNote.Should().BeNull();
            }
            else
                result.GeometryNote.Should().NotBeNull();
            File.Exists(target + "-wal").Should().BeFalse("a converted file is a single file");

            var schema = new EsentModelProvider().GetXbimSchemaVersion(source);
            using (var esent = new EsentModel(MemoryModel.GetFactory(schema)))
            using (var sqlite = new SqliteModel(MemoryModel.GetFactory(schema)))
            {
                esent.Open(source).Should().BeTrue();
                sqlite.Open(target).Should().BeTrue();

                sqlite.Instances.Count.Should().Be(esent.Instances.Count).And.Be(result.Entities);
                sqlite.Header.FileSchema.Schemas.Should().Equal(esent.Header.FileSchema.Schemas);
                sqlite.Header.FileName.Name.Should().Be(esent.Header.FileName.Name);
                ShouldMatchRows(esent, target);
                if (activates)
                    ShouldMatch(DataLines(sqlite), DataLines(esent));
                if (hasShapeGeometry)
                    ShouldMatchGeometry(sqlite, esent);
            }
        }

        /// <summary>
        /// The rows as stored: entity blobs, index keys and every geometry column, byte for byte
        /// </summary>
        private static void ShouldMatchRows(EsentModel esent, string target)
        {
            using (var reader = new EsentTableReader(esent))
            using (var sqlite = new Microsoft.Data.Sqlite.SqliteConnection($"Data Source={target};Mode=ReadOnly;Pooling=False"))
            {
                sqlite.Open();
                Rows(sqlite, "SELECT label, type_id, data FROM entities ORDER BY label")
                    .Should().Equal(reader.Entities().Select(e => Row(e.Label, e.TypeId, e.Data)));
                Rows(sqlite, "SELECT type_id, key, label FROM entity_index ORDER BY type_id, key, label")
                    .Should().Equal(reader.IndexKeys().Select(k => Row(k.TypeId, k.Key, k.Label)));
                if (!reader.HasTable(EsentTableReader.ShapeGeometryTable) || !reader.HasTable(EsentTableReader.ShapeInstanceTable))
                    return;
                Rows(sqlite, "SELECT label, ifc_shape_label, geometry_hash, cost, reference_count, lod, format, bounding_box, shape_data FROM shape_geometry ORDER BY label")
                    .Should().Equal(reader.ShapeGeometries().Select(g => Row(g.Label, g.IfcShapeLabel, g.GeometryHash, g.Cost,
                        g.ReferenceCount, g.Lod, g.Format, g.BoundingBox, g.ShapeData)));
                Rows(sqlite, "SELECT label, ifc_type_id, product_label, style_label, shape_label, context, representation_type, transformation, bounding_box FROM shape_instances")
                    .OrderBy(r => r).Should().Equal(reader.ShapeInstances().Select(i => Row(i.Label, i.IfcTypeId, i.ProductLabel,
                        i.StyleLabel, i.ShapeLabel, i.Context, i.RepresentationType, i.Transformation, i.BoundingBox)).OrderBy(r => r));
            }
        }

        private static List<string> Rows(Microsoft.Data.Sqlite.SqliteConnection connection, string sql)
        {
            var rows = new List<string>();
            using (var command = connection.CreateCommand())
            {
                command.CommandText = sql;
                using (var reader = command.ExecuteReader())
                    while (reader.Read())
                        rows.Add(Row(Enumerable.Range(0, reader.FieldCount)
                            .Select(i => reader.IsDBNull(i) ? null : reader.GetValue(i)).ToArray()));
            }
            return rows;
        }

        private static string Row(params object[] values) =>
            string.Join("|", values.Select(v => v is byte[] bytes ? Bytes(bytes) : v == null ? "null" : Convert.ToInt64(v).ToString("D12")));

        [TestMethod]
        public void InverseLookupsMatchEsent()
        {
            // inverse lookups go through the copied index keys
            var source = Copy(@"TestSourceFiles\P1.xBIM");
            var target = Path.Combine(_folder, "converted.xbimp");
            EsentToSqliteConverter.Convert(source, target).IndexKeys.Should().BeGreaterThan(0);

            var schema = new EsentModelProvider().GetXbimSchemaVersion(source);
            using (var esent = new EsentModel(MemoryModel.GetFactory(schema)))
            using (var sqlite = new SqliteModel(MemoryModel.GetFactory(schema)))
            {
                esent.Open(source);
                sqlite.Open(target);
                foreach (var rel in esent.Instances.OfType<Ifc4.Interfaces.IIfcRelDefinesByProperties>())
                {
                    var copy = (Ifc4.Interfaces.IIfcRelDefinesByProperties)sqlite.Instances[rel.EntityLabel];
                    copy.RelatingPropertyDefinition.PropertySetDefinitions.Select(d => d.EntityLabel)
                        .Should().Equal(rel.RelatingPropertyDefinition.PropertySetDefinitions.Select(d => d.EntityLabel));
                }
                foreach (var product in esent.Instances.OfType<Ifc4.Interfaces.IIfcProduct>())
                {
                    var copy = (Ifc4.Interfaces.IIfcProduct)sqlite.Instances[product.EntityLabel];
                    copy.IsDefinedBy.Select(r => r.EntityLabel).OrderBy(l => l)
                        .Should().Equal(product.IsDefinedBy.Select(r => r.EntityLabel).OrderBy(l => l));
                }
            }
        }

        [TestMethod]
        public void TheEsentContentIsNotChanged()
        {
            // Esent rewrites its database header on every open, read-only included, so the bytes of the file
            // change; its content must not
            var source = Copy(@"TestFiles\ShortRebar.xBIM");
            List<string> before;
            using (var esent = new EsentModel(new Ifc2x3.EntityFactoryIfc2x3()))
            {
                esent.Open(source);
                before = DataLines(esent);
            }
            EsentToSqliteConverter.Convert(source, Path.Combine(_folder, "converted.xbimp"));
            using (var esent = new EsentModel(new Ifc2x3.EntityFactoryIfc2x3()))
            {
                esent.Open(source);
                ShouldMatch(DataLines(esent), before);
            }
        }

        [TestMethod]
        public void ConvertsAnOpenModel()
        {
            var source = Copy(@"TestFiles\ShortRebar.xBIM");
            var target = Path.Combine(_folder, "converted.xbimp");
            using (var esent = new EsentModel(new Ifc2x3.EntityFactoryIfc2x3()))
            {
                esent.Open(source);
                var result = EsentToSqliteConverter.Convert(esent, target);
                result.Entities.Should().Be(esent.Instances.Count);
                esent.Instances.Count.Should().BeGreaterThan(0, "the model stays open");
            }
        }

        [TestMethod]
        public void GeometryCanBeLeftOut()
        {
            var source = Copy(@"TestFiles\ShortRebar.xBIM");
            var target = Path.Combine(_folder, "converted.xbimp");
            var result = EsentToSqliteConverter.Convert(source, target, new EsentToSqliteOptions { IncludeGeometry = false });
            result.GeometryCopied.Should().BeFalse();
            result.ShapeGeometries.Should().Be(0);
            using (var sqlite = new SqliteModel(new Ifc2x3.EntityFactoryIfc2x3()))
            {
                sqlite.Open(target);
                sqlite.GeometryStore.IsEmpty.Should().BeTrue();
            }
        }

        [TestMethod]
        public void AnExistingTargetIsKeptUnlessOverwriteIsSet()
        {
            var source = Copy(@"TestFiles\OneWall.xBIM");
            var target = Path.Combine(_folder, "converted.xbimp");
            File.WriteAllText(target, "keep me");

            var convert = () => EsentToSqliteConverter.Convert(source, target);
            convert.Should().Throw<IOException>();
            File.ReadAllText(target).Should().Be("keep me");

            EsentToSqliteConverter.Convert(source, target, new EsentToSqliteOptions { Overwrite = true }).Entities.Should().BeGreaterThan(0);
            using (var sqlite = new SqliteModel(new Ifc2x3.EntityFactoryIfc2x3()))
                sqlite.Open(target).Should().BeTrue();
        }

        [TestMethod]
        public void TheTargetCantBeTheSource()
        {
            var source = Copy(@"TestFiles\OneWall.xBIM");
            var convert = () => EsentToSqliteConverter.Convert(source, source, new EsentToSqliteOptions { Overwrite = true });
            convert.Should().Throw<ArgumentException>();
        }

        private static List<string> DataLines(IModel model)
        {
            var path = Path.GetTempFileName() + ".ifc";
            try
            {
                if (model is EsentModel esent)
                    esent.SaveAs(path, StorageType.Ifc);
                else
                    ((SqliteModel)model).SaveAs(path, StorageType.Ifc);
                return File.ReadAllLines(path).Where(l => l.StartsWith("#"))
                    .OrderBy(l => int.Parse(l.Substring(1, l.IndexOf('=') - 1))).ToList();
            }
            finally
            {
                File.Delete(path);
            }
        }

        private static void ShouldMatch(List<string> actual, List<string> expected)
        {
            var count = Math.Min(actual.Count, expected.Count);
            for (var i = 0; i < count; i++)
                actual[i].Should().Be(expected[i], "entity line {0} must match", i);
            actual.Count.Should().Be(expected.Count);
        }

        private static void ShouldMatchGeometry(IModel actual, IModel expected)
        {
            using (var a = actual.GeometryStore.BeginRead())
            using (var e = expected.GeometryStore.BeginRead())
            {
                a.ShapeGeometries.Select(GeometryKey).Should().Equal(e.ShapeGeometries.Select(GeometryKey));
                a.ShapeInstances.Select(InstanceKey).OrderBy(k => k)
                    .Should().Equal(e.ShapeInstances.Select(InstanceKey).OrderBy(k => k));
                // Esent reports a context 0, read from a shape row, when a file has no region rows (its region seek
                // on the descending cost index finds the nearest row); the SQLite reader reports none
                a.ContextIds.Should().BeEquivalentTo(e.ContextIds.Where(id => id != 0));
            }
        }

        private static string GeometryKey(XbimShapeGeometry g)
        {
            IXbimShapeGeometryData d = g;
            return string.Join("|", d.ShapeLabel, d.IfcShapeLabel, d.GeometryHash, d.ReferenceCount, d.LOD, d.Format,
                Bytes(d.BoundingBox), Bytes(d.ShapeData));
        }

        private static string InstanceKey(XbimShapeInstance i)
        {
            IXbimShapeInstanceData d = i;
            return string.Join("|", d.InstanceLabel.ToString("D10"), d.IfcTypeId, d.IfcProductLabel, d.StyleLabel,
                d.ShapeGeometryLabel, d.RepresentationContext, d.RepresentationType, Bytes(d.Transformation), Bytes(d.BoundingBox));
        }

        private static string Bytes(byte[] data) => data == null ? "null" : Convert.ToBase64String(data);

        // Progress, cancellation and the safe write of the target

        private string[] FolderFiles() => Directory.GetFiles(_folder).Select(Path.GetFileName).OrderBy(f => f).ToArray();

        [TestMethod]
        public void ProgressGoesUpToOneHundredThroughThePhases()
        {
            var source = Copy(@"TestSourceFiles\P1.xBIM");
            var reports = new List<(int Percent, string Phase)>();
            var options = new EsentToSqliteOptions { Progress = (p, s) => reports.Add((p, (string)s)) };

            EsentToSqliteConverter.Convert(source, Path.Combine(_folder, "converted.xbimp"), options);

            reports.Should().NotBeEmpty();
            reports.Select(r => r.Percent).Should().BeInAscendingOrder();
            reports.Select(r => r.Percent).Should().OnlyContain(p => p >= 0 && p <= 100);
            reports.Last().Should().Be((100, "Done"));
            reports.Select(r => r.Phase).Distinct().Should().ContainInOrder("Entities", "Index keys", "Shape geometries", "Shape instances", "Saving", "Done");
            // at most one report per percent within a phase, plus one per phase
            reports.Count.Should().BeLessThan(101 + 6);
        }

        [TestMethod]
        public void CancellingLeavesAnExistingTargetAsItWas()
        {
            var source = Copy(@"TestSourceFiles\P1.xBIM");
            var target = Path.Combine(_folder, "converted.xbimp");
            EsentToSqliteConverter.Convert(source, target, new EsentToSqliteOptions { IncludeGeometry = false });
            var bytes = File.ReadAllBytes(target);
            var files = FolderFiles();

            using (var cancellation = new System.Threading.CancellationTokenSource())
            {
                var options = new EsentToSqliteOptions
                {
                    Overwrite = true,
                    CancellationToken = cancellation.Token,
                    // cancel half way through the entities
                    Progress = (p, s) => { if (p >= 20) cancellation.Cancel(); }
                };
                Action convert = () => EsentToSqliteConverter.Convert(source, target, options);
                convert.Should().Throw<OperationCanceledException>();
            }

            File.ReadAllBytes(target).Should().Equal(bytes, "the target is replaced only when the new file is complete");
            FolderFiles().Should().Equal(files, "the temporary file is removed");
        }

        [TestMethod]
        public void CancellingBeforeTheStartWritesNothing()
        {
            var source = Copy(@"TestFiles\OneWall.xBIM");
            var files = FolderFiles();
            var options = new EsentToSqliteOptions { CancellationToken = new System.Threading.CancellationToken(true) };

            Action convert = () => EsentToSqliteConverter.Convert(source, Path.Combine(_folder, "converted.xbimp"), options);

            convert.Should().Throw<OperationCanceledException>();
            FolderFiles().Should().Equal(files);
        }

        [TestMethod]
        public void OverwritingRemovesTheOldTargetsJournalFiles()
        {
            var source = Copy(@"TestFiles\OneWall.xBIM");
            var target = Path.Combine(_folder, "converted.xbimp");
            EsentToSqliteConverter.Convert(source, target);
            // left by a writer of the old file that didn't close: they would be applied to the new file
            File.WriteAllBytes(target + "-wal", new byte[4096]);
            File.WriteAllBytes(target + "-shm", new byte[32768]);

            EsentToSqliteConverter.Convert(source, target, new EsentToSqliteOptions { Overwrite = true });

            File.Exists(target + "-wal").Should().BeFalse();
            File.Exists(target + "-shm").Should().BeFalse();
            FolderFiles().Should().Equal(new[] { "converted.xbimp", "OneWall.xBIM" }.OrderBy(f => f));
            using (var model = new SqliteModel(MemoryModel.GetFactory(XbimSchemaVersion.Ifc2X3)))
            {
                model.Open(target).Should().BeTrue();
                model.Instances.Count.Should().BeGreaterThan(0);
                model.Close();
            }
        }

        [TestMethod]
        public void ATargetInUseIsLeftAsItWas()
        {
            var source = Copy(@"TestFiles\OneWall.xBIM");
            var target = Path.Combine(_folder, "converted.xbimp");
            EsentToSqliteConverter.Convert(source, target, new EsentToSqliteOptions { IncludeGeometry = false });
            var bytes = File.ReadAllBytes(target);

            using (var model = new SqliteModel(MemoryModel.GetFactory(XbimSchemaVersion.Ifc2X3)))
            {
                // a reader holds the file open
                model.Open(target, XbimDBAccess.Read).Should().BeTrue();
                model.Instances.Count.Should().BeGreaterThan(0);
                Action convert = () => EsentToSqliteConverter.Convert(source, target, new EsentToSqliteOptions { Overwrite = true });
                convert.Should().Throw<IOException>();
                model.Close();
            }

            File.ReadAllBytes(target).Should().Equal(bytes);
            Directory.GetFiles(_folder, "*.tmp").Should().BeEmpty();
        }

        // EnsureConverted: an .xbimp kept as a cache of an .xbim

        [TestMethod]
        public void EnsureConvertedConvertsOnlyWhenTheSourceChanges()
        {
            var source = Copy(@"TestFiles\OneWall.xBIM");
            var target = Path.Combine(_folder, "converted.xbimp");

            var first = EsentToSqliteConverter.EnsureConverted(source, target);
            first.UpToDate.Should().BeFalse();
            first.Entities.Should().BeGreaterThan(0);
            var written = File.GetLastWriteTimeUtc(target);

            var second = EsentToSqliteConverter.EnsureConverted(source, target);
            second.UpToDate.Should().BeTrue();
            second.Entities.Should().Be(0);
            File.GetLastWriteTimeUtc(target).Should().Be(written, "an .xbimp that is up to date isn't touched");

            // an Esent open for writing changes the source
            using (var esent = new EsentModel(MemoryModel.GetFactory(XbimSchemaVersion.Ifc2X3)))
            {
                esent.Open(source, XbimDBAccess.ReadWrite).Should().BeTrue();
                esent.Close();
            }
            var third = EsentToSqliteConverter.EnsureConverted(source, target);
            third.UpToDate.Should().BeFalse("the source changed");
            third.Entities.Should().Be(first.Entities);
            EsentToSqliteConverter.EnsureConverted(source, target).UpToDate.Should().BeTrue();
        }

        [TestMethod]
        public void EnsureConvertedKeepsAnXbimpThatDoesntRecordItsSource()
        {
            var source = Copy(@"TestFiles\OneWall.xBIM");
            var target = Path.Combine(_folder, "converted.xbimp");
            // converted from an open model: no source is recorded
            using (var esent = new EsentModel(MemoryModel.GetFactory(XbimSchemaVersion.Ifc2X3)))
            {
                esent.Open(source).Should().BeTrue();
                EsentToSqliteConverter.Convert(esent, target);
                esent.Close();
            }
            var bytes = File.ReadAllBytes(target);

            Action ensure = () => EsentToSqliteConverter.EnsureConverted(source, target);
            ensure.Should().Throw<IOException>();
            File.ReadAllBytes(target).Should().Equal(bytes);

            EsentToSqliteConverter.EnsureConverted(source, target, new EsentToSqliteOptions { Overwrite = true })
                .UpToDate.Should().BeFalse();
            EsentToSqliteConverter.EnsureConverted(source, target).UpToDate.Should().BeTrue();
        }

        [TestMethod]
        public void EnsureConvertedReplacesAConversionOfAnotherSource()
        {
            var oneWall = Copy(@"TestFiles\OneWall.xBIM");
            var rebar = Copy(@"TestFiles\ShortRebar.xBIM");
            var target = Path.Combine(_folder, "converted.xbimp");
            EsentToSqliteConverter.EnsureConverted(oneWall, target);

            var result = EsentToSqliteConverter.EnsureConverted(rebar, target);

            result.UpToDate.Should().BeFalse();
            EsentToSqliteConverter.EnsureConverted(rebar, target).UpToDate.Should().BeTrue();
            EsentToSqliteConverter.EnsureConverted(oneWall, target).UpToDate.Should().BeFalse();
        }
    }
}
