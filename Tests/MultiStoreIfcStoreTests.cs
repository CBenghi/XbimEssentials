using FluentAssertions;
using System;
using System.IO;
using System.Linq;
using Xbim.Common;
using Xbim.Common.Configuration;
using Xbim.Common.Step21;
using Xbim.Ifc;
using Xbim.Ifc4.Interfaces;
using Xbim.IO;
using Xbim.IO.Esent;
using Xbim.IO.Memory;
using Xbim.IO.MultiStore;
using Xbim.IO.Sqlite;
using Xunit;

namespace Xbim.Essentials.Tests
{
    /// <summary>
    /// IfcStore with the provider for both database formats. IfcStore takes its provider from the global
    /// <see cref="XbimServices.Current"/>, so these tests replace it, in a collection that runs on its own.
    /// </summary>
    [CollectionDefinition(nameof(MultiStoreIfcStoreCollection), DisableParallelization = true)]
    public class MultiStoreIfcStoreCollection : ICollectionFixture<xUnitReinit>
    {
    }

    [Collection(nameof(MultiStoreIfcStoreCollection))]
    public class MultiStoreIfcStoreTests : IDisposable
    {
        private const string OneWall = @"TestFiles\OneWall.xBIM";
        private const string IfcFile = @"TestFiles\4walls1floorSite.ifc";

        private static readonly XbimEditorCredentials Credentials = new XbimEditorCredentials
        {
            ApplicationIdentifier = "MultiStoreTests",
            ApplicationDevelopersName = "xbim",
            EditorsOrganisationName = "xbim"
        };

        private readonly string _folder;

        public MultiStoreIfcStoreTests()
        {
            XbimServices.Current.Rebuild();
            XbimServices.Current.ConfigureServices(s => s.AddXbimToolkit(opt => opt.AddMultiStoreModel()));
            _folder = Path.Combine(Path.GetTempPath(), "multistore-store-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(_folder);
        }

        public void Dispose()
        {
            // the suite's own provider is restored for the tests that follow
            XbimServices.Current.Rebuild();
            xUnitReinit.Reset();
            Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
            try { Directory.Delete(_folder, true); } catch (IOException) { } catch (UnauthorizedAccessException) { }
        }

        [Fact]
        public void UsesTheMultiStoreProvider()
        {
            using (var store = IfcStore.Create(XbimSchemaVersion.Ifc4, XbimStoreType.InMemoryModel))
                store.ModelProvider.Should().BeOfType<MultiStoreModelProvider>();
        }

        [Fact]
        public void SavesEachEngineAsTheOther()
        {
            var xbim = Path.Combine(_folder, "source.xbim");
            File.Copy(OneWall, xbim);
            var xbimp = Path.Combine(_folder, "saved.xbimp");
            var xbimAgain = Path.Combine(_folder, "saved-again.xbim");

            long count;
            using (var store = IfcStore.Open(xbim))
            {
                store.Model.Should().BeOfType<EsentModel>();
                count = store.Instances.Count;
                store.SaveAs(xbimp);
            }
            using (var store = IfcStore.Open(xbimp))
            {
                store.Model.Should().BeOfType<SqliteModel>();
                store.Instances.Count.Should().Be(count);
                store.SaveAs(xbimAgain);
            }
            using (var store = IfcStore.Open(xbimAgain))
            {
                store.Model.Should().BeOfType<EsentModel>();
                store.Instances.Count.Should().Be(count);
            }
        }

        [Theory]
        [InlineData(".xbimp", ".xbim")]
        [InlineData(".xbim", ".xbimp")]
        public void FederatesModelsOfBothEngines(string rootExtension, string otherExtension)
        {
            var sameEngine = CreateModel("same" + rootExtension, "Same");
            var otherEngine = CreateModel("other" + otherExtension, "Other");
            var root = Path.Combine(_folder, "federation" + rootExtension);
            using (var store = IfcStore.Create(root, Credentials, XbimSchemaVersion.Ifc4))
            {
                store.AddModelReference(sameEngine, "Organisation", "Role");
                store.AddModelReference(otherEngine, "Organisation", "Role");
                store.Close();
            }

            using (var store = IfcStore.Open(root))
            {
                store.IsFederation.Should().BeTrue();
                // each referenced model is opened in an IfcStore of its own
                var models = store.ReferencedModels.Select(r => r.Model is IfcStore referenced ? referenced.Model : r.Model).ToList();
                models.Should().HaveCount(2);
                models.Select(m => m.GetType()).Should().BeEquivalentTo(new[] { typeof(EsentModel), typeof(SqliteModel) });
                store.FederatedInstances.OfType<IIfcProject>().Select(p => p.Name.ToString())
                    .Should().Contain(new[] { "Same", "Other" });
            }
        }

        private string CreateModel(string fileName, string projectName)
        {
            var path = Path.Combine(_folder, fileName);
            using (var store = IfcStore.Create(path, Credentials, XbimSchemaVersion.Ifc4))
            {
                store.Model.Should().BeOfType(fileName.EndsWith("p") ? typeof(SqliteModel) : typeof(EsentModel));
                using (var txn = store.BeginTransaction("Project"))
                {
                    var project = store.Instances.New<Ifc4.Kernel.IfcProject>(p => p.Name = projectName);
                    project.Initialize(ProjectUnits.SIUnitsUK);
                    txn.Commit();
                }
                store.Close();
            }
            return path;
        }

        [Theory]
        [InlineData(XbimModelType.SqliteModel, typeof(SqliteModel))]
        [InlineData(XbimModelType.EsentModel, typeof(EsentModel))]
        [InlineData(XbimModelType.MemoryModel, typeof(MemoryModel))]
        public void OpensIfcStreamsAsAsked(XbimModelType modelType, Type expected)
        {
            using (var stream = File.OpenRead(IfcFile))
            using (var store = IfcStore.Open(stream, StorageType.Ifc, XbimSchemaVersion.Ifc2X3, modelType))
            {
                store.Model.Should().BeOfType(expected);
                store.Instances.OfType<IIfcWall>().Should().NotBeEmpty();
            }
            using (var stream = File.OpenRead(IfcFile))
            using (var store = IfcStore.Open(stream, StorageType.Ifc, modelType))
                store.Model.Should().BeOfType(expected, "the overload that reads the schema from the stream routes the same way");
        }

        [Fact]
        public void OpensDatabaseStreamsByFormat()
        {
            var xbim = Path.Combine(_folder, "stream.xbim");
            File.Copy(OneWall, xbim);
            var xbimp = Path.Combine(_folder, "stream.xbimp");
            EsentToSqliteConverter.Convert(xbim, xbimp);

            using (var store = IfcStore.Open(File.OpenRead(xbim), StorageType.Xbim, XbimSchemaVersion.Ifc2X3, XbimModelType.EsentModel))
                store.Model.Should().BeOfType<EsentModel>();
            using (var store = IfcStore.Open(File.OpenRead(xbimp), StorageType.Xbimp, XbimSchemaVersion.Ifc2X3, XbimModelType.SqliteModel))
                store.Model.Should().BeOfType<SqliteModel>();
        }
    }
}
