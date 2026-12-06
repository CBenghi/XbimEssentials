using FluentAssertions;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using System;
using System.IO;
using System.Text;
using Xbim.Common.Exceptions;
using Xbim.Common.Step21;
using Xbim.Ifc;
using Xbim.IO;
using Xbim.IO.Esent;
using Xbim.IO.Memory;

namespace Xbim.Essentials.Tests
{
    /// <summary>
    /// The .xbimp extension and the new enum values are recognised, and the engines that can't handle SQLite files
    /// reject them with a clear message instead of misreading or overwriting them
    /// </summary>
    [TestClass]
    public class XbimpFormatTests
    {
        [TestMethod]
        public void XbimpExtensionIsRecognised()
        {
            "model.xbimp".StorageType().Should().Be(StorageType.Xbimp);
            "MODEL.XBIMP".StorageType().Should().Be(StorageType.Xbimp);
            "model.xbim".StorageType().Should().Be(StorageType.Xbim);
            ((int)StorageType.Xbimp).Should().Be(128);
        }

        [TestMethod]
        public void EsentRefusesToOpenSqliteFile()
        {
            var path = CreateFakeSqliteFile(".xbim");
            try
            {
                using (var model = new EsentModel(new Ifc4.EntityFactoryIfc4()))
                {
                    var open = () => model.Open(path);
                    open.Should().Throw<XbimException>().WithMessage("*SQLite*");
                }
                var header = () => EsentModel.GetStepFileHeader(path);
                header.Should().Throw<XbimException>().WithMessage("*SQLite*");

                // the file is untouched
                File.ReadAllBytes(path).Should().Equal(FakeSqliteContent);
            }
            finally
            {
                File.Delete(path);
            }
        }

        [TestMethod]
        public void EsentProvidersRefuseXbimp()
        {
            var path = CreateFakeSqliteFile(".xbimp");
            try
            {
                foreach (var provider in new IModelProvider[] { new HeuristicModelProvider(), new EsentModelProvider() })
                {
                    var open = () => provider.Open(path, XbimSchemaVersion.Ifc4);
                    open.Should().Throw<NotSupportedException>().WithMessage("*xbimp*");

                    using (var model = new MemoryModel(new Ifc4.EntityFactoryIfc4()))
                    {
                        var persist = () => provider.Persist(model, "out.xbimp");
                        persist.Should().Throw<NotSupportedException>().WithMessage("*xbimp*");
                    }
                    File.Exists("out.xbimp").Should().BeFalse();
                }
            }
            finally
            {
                File.Delete(path);
            }
        }

        [TestMethod]
        public void ProvidersWithoutSqliteRefuseSqliteStoreType()
        {
            foreach (var provider in new IModelProvider[] { new HeuristicModelProvider(), new EsentModelProvider(), new MemoryModelProvider() })
            {
                var create = () => provider.Create(XbimSchemaVersion.Ifc4, XbimStoreType.SqliteDatabase);
                create.Should().Throw<NotSupportedException>();
            }
            var open = () => new MemoryModelProvider().Open("model.xbimp", XbimSchemaVersion.Ifc4);
            open.Should().Throw<NotSupportedException>().WithMessage("*xbimp*");
        }

        private static readonly byte[] FakeSqliteContent = BuildFakeSqliteContent();

        private static byte[] BuildFakeSqliteContent()
        {
            var content = new byte[256];
            var signature = Encoding.ASCII.GetBytes("SQLite format 3\0");
            Buffer.BlockCopy(signature, 0, content, 0, signature.Length);
            return content;
        }

        private static string CreateFakeSqliteFile(string extension)
        {
            var path = Path.Combine(Path.GetTempPath(), Guid.NewGuid() + extension);
            File.WriteAllBytes(path, FakeSqliteContent);
            return path;
        }
    }
}
