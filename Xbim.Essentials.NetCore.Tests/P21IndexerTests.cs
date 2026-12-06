using FluentAssertions;
using Microsoft.Extensions.Logging.Abstractions;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using Xbim.Common;
using Xbim.Common.Step21;
using Xbim.IO.Esent;
using Xbim.IO.Memory;
using Xbim.IO.Persistence;
using Xbim.IO.Step21.Parser;
using Xunit;

namespace Xbim.Essentials.NetCore.Tests
{
    public class P21IndexerTests
    {
        private const string TestFile = "TestFiles/SampleHouse4.ifc";

        [Fact]
        public void SynchronousModeStoresTheSameEntitiesAsThreadedMode()
        {
            var threaded = Index(TestFile, synchronous: false);
            var synchronous = Index(TestFile, synchronous: true);

            synchronous.Entities.Should().NotBeEmpty();
            synchronous.Entities.Should().HaveCount(threaded.Entities.Count);
            for (var i = 0; i < threaded.Entities.Count; i++)
            {
                synchronous.Entities[i].Should().BeEquivalentTo(threaded.Entities[i], $"entity at position {i} should match");
            }
        }

        [Fact]
        public void SynchronousModeWritesTheHeaderAndCommits()
        {
            var sink = Index(TestFile, synchronous: true);

            sink.HeadersWritten.Should().Be(1);
            sink.Transactions.Should().HaveCount(1);
            sink.Transactions[0].Committed.Should().BeGreaterThan(0);
            sink.Transactions[0].Disposed.Should().BeTrue();
        }

        private static RecordingSink Index(string path, bool synchronous)
        {
            var sink = new RecordingSink();
            using var model = new MemoryModel(new Ifc4.EntityFactoryIfc4());
            var cache = new NonCachingCache(model);
            using var stream = File.OpenRead(path);
            using (var parser = new P21ToIndexParser(stream, stream.Length, sink, cache, -1, NullLoggerFactory.Instance, synchronous))
            {
                parser.Parse();
            }
            return sink;
        }

        private class StoredEntity
        {
            public int Label { get; set; }
            public short TypeId { get; set; }
            public int[] IndexKeys { get; set; }
            public byte[] Data { get; set; }
            public bool? Indexed { get; set; }
        }

        private class RecordingTransaction : IEntitySinkTransaction
        {
            public int Committed { get; private set; }
            public bool Disposed { get; private set; }
            public void Commit() => Committed++;
            public void Begin() { }
            public void Dispose() => Disposed = true;
        }

        private class RecordingSink : IEntitySink
        {
            public List<StoredEntity> Entities { get; } = new List<StoredEntity>();
            public List<RecordingTransaction> Transactions { get; } = new List<RecordingTransaction>();
            public int HeadersWritten { get; private set; }

            public IEntitySinkTransaction BeginTransaction()
            {
                var transaction = new RecordingTransaction();
                Transactions.Add(transaction);
                return transaction;
            }

            public void AddEntity(int label, short typeId, IEnumerable<int> indexKeys, byte[] data, bool? indexed, IEntitySinkTransaction transaction)
            {
                Entities.Add(new StoredEntity
                {
                    Label = label,
                    TypeId = typeId,
                    IndexKeys = indexKeys?.ToArray(),
                    Data = data,
                    Indexed = indexed
                });
            }

            public void WriteHeader(IStepFileHeader header) => HeadersWritten++;
        }

        private class NonCachingCache : IPersistedEntityCache
        {
            public NonCachingCache(IModel model)
            {
                Model = model;
            }

            public IModel Model { get; }
            public bool IsCaching => false;
            public ConcurrentDictionary<int, IPersistEntity> Read { get; } = new ConcurrentDictionary<int, IPersistEntity>();
            public BlockingCollection<StepForwardReference> ForwardReferences { get; } = new BlockingCollection<StepForwardReference>();
            public void AddForwardReference(StepForwardReference forwardReference) => throw new NotSupportedException();
            public IPersistEntity GetInstance(int label, bool loadProperties, bool unCached) => throw new NotSupportedException();
            public IPersistEntity GetOrCreateInstanceFromCache(int label, Type type, byte[] properties) => throw new NotSupportedException();
        }
    }
}
