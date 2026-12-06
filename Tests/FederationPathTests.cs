using System;
using System.Text;
using System.Collections.Generic;
using System.Linq;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using Xbim.Common.Exceptions;
using Xbim.Ifc;
using Xbim.Common.Step21;
using Xbim.Ifc4.ExternalReferenceResource;
using Xbim.Ifc4.Interfaces;
using Xbim.IO;
using System.IO;
using System.Diagnostics;

namespace Xbim.Essentials.Tests
{
    /// <summary>
    /// Summary description for FederationPathTests
    /// </summary>
    [TestClass]

    public class FederationPathTests
    {
        const string sourceFolder = @"FederationTestFiles\";
        const string federationFile = @"RelativePathFederation.ifc";

        [TestMethod]
        public void CanFindRelativeFiles()
        {
            if (Directory.Exists("moved"))
                Directory.Delete("moved", true);
            Directory.CreateDirectory("moved");

            File.Copy("FederationTestFiles\\RelativePathFederation.ifc", "moved\\RelativePathFederation.ifc");
            File.Copy("FederationTestFiles\\P1_cm.ifc", "moved\\P1_cm.ifc");
            File.Copy("FederationTestFiles\\P2_cm.ifc", "moved\\P2_cm.ifc");

            var store = IfcStore.Open("moved\\RelativePathFederation.ifc");
            Assert.AreEqual(2, store.ReferencedModels.Count());
        }

        [TestMethod]
        public void ReferencedModelUsesResolver()
        {
            using (var store = IfcStore.Open("FederationTestFiles\\RelativePathFederation.ifc"))
            {
                var docInfo = store.Instances.OfType<IIfcDocumentInformation>().First();
                var resolver = new StubResolver(new ResolvedModelReference("FederationTestFiles\\P1_cm.ifc"));

                using (var referenced = new XbimReferencedModel(docInfo, "root", resolver))
                {
                    Assert.IsNotNull(referenced.Model);
                    Assert.AreSame(docInfo, resolver.Received.DocumentInformation);
                    Assert.AreSame(docInfo.Model, resolver.Received.ReferencingModel);
                    Assert.AreEqual("root", resolver.Received.ReferencingModelPath);
                }
            }
        }

        [TestMethod]
        public void UnresolvedReferenceThrows()
        {
            using (var store = IfcStore.Open("FederationTestFiles\\RelativePathFederation.ifc"))
            {
                var docInfo = store.Instances.OfType<IIfcDocumentInformation>().First();
                Exception thrown = null;
                try
                {
                    new XbimReferencedModel(docInfo, "", new StubResolver(null));
                }
                catch (XbimException ex)
                {
                    thrown = ex;
                }
                Assert.IsNotNull(thrown);
            }
        }

        [TestMethod]
        public void FileResolverUsesDocumentReferenceLocation()
        {
            var expected = Path.GetFullPath("FederationTestFiles\\P1_cm.ifc");
            using (var store = IfcStore.Create(XbimSchemaVersion.Ifc4, XbimStoreType.InMemoryModel))
            {
                IfcDocumentInformation docInfo;
                using (var txn = store.BeginTransaction())
                {
                    docInfo = store.Instances.New<IfcDocumentInformation>(d =>
                    {
                        d.Identification = "1";
                        d.Name = "not-a-file.ifc";
                        d.IntendedUse = "XbimReferencedModel";
                    });
                    store.Instances.New<IfcDocumentReference>(r =>
                    {
                        r.Location = expected;
                        r.ReferencedDocument = docInfo;
                    });
                    txn.Commit();
                }

                var resolved = new FileReferencedModelResolver().Resolve(new ModelReference(docInfo, null));

                Assert.IsNotNull(resolved);
                Assert.AreEqual(expected, resolved.Path);
            }
        }

        private class StubResolver : IReferencedModelResolver
        {
            private readonly ResolvedModelReference _result;

            public StubResolver(ResolvedModelReference result)
            {
                _result = result;
            }

            public ModelReference Received { get; private set; }

            public ResolvedModelReference Resolve(ModelReference reference)
            {
                Received = reference;
                return _result;
            }
        }
    }
}
