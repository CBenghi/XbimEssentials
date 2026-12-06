using Microsoft.VisualStudio.TestTools.UnitTesting;
using System;
using System.Collections.Generic;
using System.IO;
using Xbim.Common.Configuration;
using Xbim.Ifc;
using Xbim.IO;
using Xbim.IO.MultiStore;
using Xbim.IO.Sqlite;

namespace Xbim.Essentials.Tests
{
    /// <summary>
    /// The persistent engine the test suite runs on. The test files are shared by three projects:
    /// Xbim.Essentials.Tests uses the heuristic provider (memory and Esent); Xbim.Essentials.Sqlite.Tests and
    /// Xbim.Essentials.Sqlite.Memory.Tests, compiled with SQLITE_SUITE, use the SQLite provider (memory and SQLite),
    /// in file and in memory mode.
    /// </summary>
    public static class TestEngine
    {
#if SQLITE_SUITE
        public static bool IsSqlite => true;

        public static Type ProviderType => typeof(SqliteModelProvider);

        public static IXbimConfigurationBuilder AddModelProvider(IXbimConfigurationBuilder builder) =>
            builder.AddSqliteModel(o => o.StorageMode = SqliteStorageMode);

        /// <summary>
        /// The store type of a database model in this suite
        /// </summary>
        public static XbimStoreType DatabaseStoreType => XbimStoreType.SqliteDatabase;

        /// <summary>
        /// The file format of a database model in this suite
        /// </summary>
        public static StorageType DatabaseStorageType => StorageType.Xbimp;

        /// <summary>
        /// The file extension of a database model in this suite, with its dot
        /// </summary>
        public static string DatabaseExtension => ".xbimp";
#else
        public static bool IsSqlite => false;

        public static Type ProviderType => typeof(HeuristicModelProvider);

        public static IXbimConfigurationBuilder AddModelProvider(IXbimConfigurationBuilder builder) => builder.AddHeuristicModel();

        public static XbimStoreType DatabaseStoreType => XbimStoreType.EsentDatabase;

        public static StorageType DatabaseStorageType => StorageType.Xbim;

        public static string DatabaseExtension => ".xbim";
#endif

        /// <summary>
        /// Storage mode of the SQLite models the suite creates through the provider: memory in
        /// Xbim.Essentials.Sqlite.Memory.Tests (compiled with SQLITE_MEMORY_SUITE), file everywhere else
        /// </summary>
        public static SqliteStorageMode SqliteStorageMode =>
#if SQLITE_MEMORY_SUITE
            SqliteStorageMode.Memory;
#else
            SqliteStorageMode.File;
#endif

        /// <summary>
        /// Marks an MSTest test as inconclusive (reported as skipped) in the SQLite memory-mode suite, for
        /// tests about the files of a database store
        /// </summary>
        public static void RequireDatabaseFile(string reason)
        {
            if (IsSqlite && SqliteStorageMode == SqliteStorageMode.Memory)
                Assert.Inconclusive("Database files only: " + reason);
        }

        /// <summary>
        /// The path of an Esent test file for this suite: the file itself in the main suite; in the SQLite suites an
        /// .xbimp converted from it, once per run, in the ConvertedTestFiles folder of the test output
        /// </summary>
        public static string DatabaseTestFile(string esentFile)
        {
#if SQLITE_SUITE
            lock (ConvertedFiles)
            {
                if (ConvertedFiles.TryGetValue(esentFile, out var converted))
                    return converted;
                var folder = Path.GetFullPath("ConvertedTestFiles");
                Directory.CreateDirectory(folder);
                // a copy is converted, as Esent writes to the files it opens
                var name = esentFile.Replace('\\', '_').Replace('/', '_');
                var copy = Path.Combine(folder, name);
                File.Copy(esentFile, copy, true);
                converted = Path.ChangeExtension(copy, ".xbimp");
                EsentToSqliteConverter.Convert(copy, converted, new EsentToSqliteOptions { Overwrite = true });
                ConvertedFiles.Add(esentFile, converted);
                return converted;
            }
#else
            return esentFile;
#endif
        }

#if SQLITE_SUITE
        private static readonly Dictionary<string, string> ConvertedFiles = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
#endif

        /// <summary>
        /// Marks an MSTest test as inconclusive (reported as skipped) in the SQLite suite, for tests about Esent
        /// itself
        /// </summary>
        public static void RequireEsent(string reason)
        {
            if (IsSqlite)
                Assert.Inconclusive("Esent only: " + reason);
        }
    }
}
