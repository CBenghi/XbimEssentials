using FluentAssertions;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Security.Cryptography;
using Xbim.Common;
using Xbim.Common.Geometry;
using Xbim.Common.Step21;
using Xbim.Ifc4.Interfaces;
using Xbim.IO;
using Xbim.IO.Memory;
using Xbim.IO.Sqlite;

namespace Xbim.Essentials.Tests
{
    /// <summary>
    /// The SQLite model in memory mode (phase 3): no file while in use, streams in and out, and the same
    /// behaviour as file mode
    /// </summary>
    [TestClass]
    public class SqliteMemoryModeTests
    {
        private const string SampleHouse = "TestFiles\\SampleHouse4.ifc";
        private readonly List<string> _files = new List<string>();

        private static SqliteEngineOptions Memory(int busyTimeoutMs = 30_000) =>
            new SqliteEngineOptions { StorageMode = SqliteStorageMode.Memory, BusyTimeoutMs = busyTimeoutMs };

        [TestCleanup]
        public void Cleanup()
        {
            foreach (var file in _files.SelectMany(f => new[] { f, f + "-wal", f + "-shm" }).Where(File.Exists))
            {
                try { File.Delete(file); } catch (IOException) { }
            }
        }

        private string NewPath(string extension = ".xbimp")
        {
            var path = Path.Combine(Path.GetTempPath(), "sqlite-memory-" + Guid.NewGuid().ToString("N") + extension);
            _files.Add(path);
            return path;
        }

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

        private static string Hash(string path)
        {
            using (var sha = SHA256.Create())
            using (var stream = File.OpenRead(path))
                return Convert.ToBase64String(sha.ComputeHash(stream));
        }

        [TestMethod]
        [DataRow(false, false)]
        [DataRow(true, false)]
        [DataRow(false, true)]
        public void ImportIntoMemoryWritesNoFile(bool synchronousImport, bool cacheEntities)
        {
            var unused = NewPath();
            using (var reference = MemoryModel.OpenRead(SampleHouse))
            {
                var options = Memory();
                options.SynchronousImport = synchronousImport;
                options.ImportCommitInterval = 500; // commits during the import
                using (var model = new SqliteModel(reference.EntityFactory, null, options))
                {
                    model.CreateFrom(SampleHouse, unused, keepOpen: true, cacheEntities: cacheEntities).Should().BeTrue();
                    model.IsInMemory.Should().BeTrue();
                    model.DatabaseName.Should().BeNull();
                    File.Exists(unused).Should().BeFalse();
                    ShouldMatch(DataLines(model), DataLines(reference));
                }
            }
        }

        [TestMethod]
        public void StreamRoundTrip()
        {
            using (var reference = MemoryModel.OpenRead(SampleHouse))
            {
                var expected = DataLines(reference);
                byte[] image;
                using (var model = new SqliteModel(reference.EntityFactory, null, Memory()))
                {
                    model.CreateFrom(SampleHouse, null, keepOpen: true);
                    using (var stream = new MemoryStream())
                    {
                        model.SaveAs(stream);
                        image = stream.ToArray();
                    }
                }

                // into memory from a stream that is not a file
                using (var model = new SqliteModel(reference.EntityFactory))
                {
                    model.Open(new MemoryStream(image)).Should().BeTrue();
                    model.IsInMemory.Should().BeTrue();
                    model.Header.FileSchema.Schemas.Should().Equal(reference.Header.FileSchema.Schemas);
                    ShouldMatch(DataLines(model), expected);
                }

                // the bytes are an ordinary .xbimp file
                var path = NewPath();
                File.WriteAllBytes(path, image);
                using (var model = new SqliteModel(reference.EntityFactory))
                {
                    model.Open(path).Should().BeTrue();
                    model.IsInMemory.Should().BeFalse();
                    ShouldMatch(DataLines(model), expected);
                }
            }
        }

        [TestMethod]
        public void FileOpenedInMemoryIsOnlyReadUntilSaved()
        {
            var factory = new Ifc4.EntityFactoryIfc4();
            var path = NewPath();
            using (var model = SqliteModel.CreateModel(factory, path))
            {
                using (var txn = model.BeginTransaction("first"))
                {
                    model.Instances.New<Ifc4.SharedBldgElements.IfcWall>(w => w.Name = "On disk");
                    txn.Commit();
                }
                model.Close();
            }
            var before = Hash(path);

            var saved = NewPath();
            using (var model = new SqliteModel(factory, null, Memory()))
            {
                model.Open(path, XbimDBAccess.ReadWrite);
                model.IsInMemory.Should().BeTrue();
                using (var txn = model.BeginTransaction("in memory"))
                {
                    model.Instances.New<Ifc4.SharedBldgElements.IfcWall>(w => w.Name = "In memory");
                    txn.Commit();
                }
                Hash(path).Should().Be(before, "the file is only read");
                model.SaveAs(saved).Should().BeTrue();
                File.Exists(saved + "-wal").Should().BeFalse();
            }

            using (var model = new SqliteModel(factory))
            {
                model.Open(saved);
                model.Instances.OfType<IIfcWall>().Select(w => w.Name.ToString()).Should().BeEquivalentTo("On disk", "In memory");
            }
        }

        [TestMethod]
        public void EditingWhileEnumeratingDoesNotBlockCommits()
        {
            using (var reference = MemoryModel.OpenRead(SampleHouse))
            {
                // a short timeout: a commit blocked by an open read fails fast instead of waiting 30 s
                using (var model = new SqliteModel(reference.EntityFactory, null, Memory(busyTimeoutMs: 2000)))
                {
                    model.CreateFrom(SampleHouse, null, keepOpen: true);
                    var points = model.Instances.CountOf<IIfcCartesianPoint>();
                    points.Should().BeGreaterThan(2000, "the enumeration must span several chunks");

                    var watch = Stopwatch.StartNew();
                    var changed = 0;
                    using (var txn = model.BeginTransaction("edit while enumerating"))
                    {
                        txn.TransactionBatchSize = 50; // commits many times during the enumeration
                        foreach (var point in model.Instances.OfType<Ifc2x3.GeometryResource.IfcCartesianPoint>()
                                     .Concat<IPersistEntity>(model.Instances.OfType<Ifc4.GeometryResource.IfcCartesianPoint>()))
                        {
                            if (point is Ifc4.GeometryResource.IfcCartesianPoint p4)
                                p4.Coordinates[0] = p4.Coordinates[0] + 1;
                            changed++;
                            txn.Pulse();
                        }
                        txn.Commit();
                    }
                    changed.Should().Be((int)points);
                    watch.Elapsed.Should().BeLessThan(TimeSpan.FromSeconds(20));

                    // the same while a full traversal and a geometry reader are open
                    using (model.GeometryStore.BeginRead())
                    using (var txn = model.BeginTransaction("edit during traversal"))
                    {
                        txn.TransactionBatchSize = 50;
                        foreach (var entity in model.Instances.Take(3000))
                        {
                            ((IModel)model).Activate(entity);
                            if (entity is IIfcRoot root)
                                root.Description = "edited";
                            txn.Pulse();
                        }
                        txn.Commit();
                    }
                }
            }
        }

        [TestMethod]
        public void GeometryInMemory()
        {
            using (var model = SqliteModel.CreateTemporaryModel(new Ifc4.EntityFactoryIfc4(), Memory(busyTimeoutMs: 2000)))
            {
                model.IsInMemory.Should().BeTrue();
                model.DatabaseName.Should().BeNull();
                using (var init = model.GeometryStore.BeginInit())
                {
                    var label = init.AddShapeGeometry(new XbimShapeGeometry { ShapeData = "abc", Format = XbimGeometryType.PolyhedronBinary });
                    for (var i = 0; i < 5; i++)
                        init.AddShapeInstance(new XbimShapeInstance { IfcProductLabel = i + 1, RepresentationContext = 7 }, label);
                    var regions = new XbimRegionCollection { ContextLabel = 7 };
                    regions.Add(new XbimRegion("r", XbimRect3D.Empty, 5, XbimMatrix3D.Identity));
                    init.AddRegions(regions);
                    init.Commit();
                }
                using (var reader = model.GeometryStore.BeginRead())
                {
                    // an entity commit while the reader is open
                    using (var txn = model.BeginTransaction("while reading geometry"))
                    {
                        model.Instances.New<Ifc4.SharedBldgElements.IfcWall>();
                        txn.Commit();
                    }
                    reader.ShapeInstancesOfContext(7).Should().HaveCount(5);
                    reader.ShapeGeometries.Single().ReferenceCount.Should().Be(5);
                }
            }
        }

        [TestMethod]
        public void ProviderOpensStreamsInMemory()
        {
            byte[] image;
            using (var model = SqliteModel.CreateTemporaryModel(new Ifc4.EntityFactoryIfc4(), Memory()))
            {
                using (var txn = model.BeginTransaction("content"))
                {
                    model.Instances.New<Ifc4.SharedBldgElements.IfcWall>(w => w.Name = "Streamed");
                    txn.Commit();
                }
                using (var stream = new MemoryStream())
                {
                    model.SaveAs(stream);
                    image = stream.ToArray();
                }
            }

            var provider = new SqliteModelProvider();
            var temp = Directory.GetFiles(Path.GetTempPath(), "xbim-*.xbimp").Length;
            using (var model = provider.Open(new MemoryStream(image), StorageType.Xbimp, XbimSchemaVersion.Ifc4, XbimModelType.SqliteModel))
            {
                ((SqliteModel)model).IsInMemory.Should().BeTrue();
                provider.GetLocation(model).Should().BeNull();
                model.Instances.OfType<IIfcWall>().Single().Name.ToString().Should().Be("Streamed");
                Directory.GetFiles(Path.GetTempPath(), "xbim-*.xbimp").Length.Should().Be(temp, "no temporary file is written");
            }

            var notSqlite = () => new SqliteModel(new Ifc4.EntityFactoryIfc4()).Open(new MemoryStream(new byte[100]));
            notSqlite.Should().Throw<Xbim.Common.Exceptions.XbimException>();
        }

        [TestMethod]
        public void StreamsAbove2GBFailClearly()
        {
            using (var model = new SqliteModel(new Ifc4.EntityFactoryIfc4()))
            {
                var open = () => model.Open(new HugeStream());
                open.Should().Throw<NotSupportedException>().WithMessage("*2 GB*file mode*");
            }
        }

        /// <summary>
        /// A seekable stream that reports more than 2 GB and holds nothing
        /// </summary>
        private class HugeStream : Stream
        {
            public override bool CanRead => true;
            public override bool CanSeek => true;
            public override bool CanWrite => false;
            public override long Length => int.MaxValue + 1L;
            public override long Position { get; set; }
            public override void Flush() { }
            public override int Read(byte[] buffer, int offset, int count) => throw new InvalidOperationException("the size check comes first");
            public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
            public override void SetLength(long value) => throw new NotSupportedException();
            public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        }
    }
}
