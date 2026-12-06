using FluentAssertions;
using System;
using System.Linq;
using Xbim.IO.Esent;
using Xbim.IO.Memory;
using Xunit;

namespace Xbim.Essentials.NetCore.Tests
{
    /// <summary>
    /// Types that moved from Xbim.IO.Esent to the shared persistence core in Xbim.IO.MemoryModel must stay
    /// reachable through Xbim.IO.Esent, so that applications compiled against earlier versions keep working.
    /// </summary>
    public class PersistenceTypeForwardTests
    {
        [Theory]
        [InlineData("Xbim.IO.Step21.Parser.StepForwardReference")]
        [InlineData("Xbim.IO.PersistEntityExtensions")]
        [InlineData("Xbim.IO.Esent.P21ParseAction")]
        [InlineData("Xbim.IO.Esent.P21ToIndexParser")]
        [InlineData("Xbim.IO.Parser.IndexPropertyValue")]
        public void MovedTypeIsForwardedFromEsent(string typeName)
        {
            var esent = typeof(EsentModel).Assembly;
            var memoryModel = typeof(MemoryModel).Assembly;

            esent.GetForwardedTypes().Select(t => t.FullName).Should().Contain(typeName);
            var resolved = esent.GetType(typeName, throwOnError: true);
            resolved.Assembly.Should().BeSameAs(memoryModel);
        }
    }
}
