using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using Xbim.Common;
using Xbim.Common.Step21;
using Xbim.Ifc4.Interfaces;
using Xbim.IO;
using Xbim.IO.Esent;
using Xbim.IO.Memory;
using Xbim.IO.Sqlite;

namespace Xbim.Essentials.Benchmarks
{
    /// <summary>
    /// Compares Esent, SQLite and the memory model on the large IFC files of a local folder.
    /// </summary>
    /// <remarks>
    /// <para>Usage: <c>dotnet run -c Release --project Xbim.Essentials.Benchmarks -- [FOLDER] [options]</c></para>
    /// <list type="bullet">
    /// <item><c>FOLDER</c> or <c>--dir FOLDER</c>: folder of model files; default the XBIM_LARGE_IFC_DIR environment variable</item>
    /// <item><c>--engines esent,sqlite,memory</c>: engines to run; default all three</item>
    /// <item><c>--repeat N</c>: runs of the query phase; default 3</item>
    /// <item><c>--work PATH</c>: folder for the databases; default %TEMP%\xbim-bench\work</item>
    /// <item><c>--out FILE</c>: results CSV; default %TEMP%\xbim-bench\results-&lt;time&gt;.csv</item>
    /// </list>
    /// <para>Each engine, file and phase runs in its own process, so every run starts cold and Esent's
    /// process-wide state is not shared. The model files are only read, never copied; results identify them by
    /// the CRC32 of their name (8 hex digits), size and schema, never by name, as they may be under NDA. Nothing is
    /// written to the repository.</para>
    /// </remarks>
    internal static class Program
    {
        private static int Main(string[] args)
        {
            try
            {
                if (args.Length > 0 && args[0] == "--worker")
                {
                    var options = Options.Parse(args.Skip(1).ToArray());
                    try
                    {
                        return Worker.Run(options);
                    }
                    catch (Exception e)
                    {
                        // reported on standard output, without the file name, which must not appear in results
                        var message = Orchestrator.Mask($"{e.GetType().Name}: {e.Message}", options.File, options.FileId);
                        Console.WriteLine("ERROR|" + message.Replace('\r', ' ').Replace('\n', ' '));
                        return 1;
                    }
                }
                return Orchestrator.Run(Options.Parse(args));
            }
            catch (Exception e)
            {
                Console.Error.WriteLine(e);
                return 1;
            }
        }
    }

    internal sealed class Options
    {
        public string Dir = Environment.GetEnvironmentVariable("XBIM_LARGE_IFC_DIR");
        public string[] Engines = { "esent", "sqlite", "memory" };
        public int Repeat = 3;
        public string Work = Path.Combine(Path.GetTempPath(), "xbim-bench", "work");
        public string Out = Path.Combine(Path.GetTempPath(), "xbim-bench", $"results-{DateTime.Now:yyyyMMdd-HHmmss}.csv");
        // worker only
        public string Engine;
        public string Phase;
        public string File;
        public string Database;
        public string FileId;
        public int Run;

        public static Options Parse(string[] args)
        {
            var o = new Options();
            for (var i = 0; i < args.Length; i++)
            {
                string Next() => args[++i];
                switch (args[i])
                {
                    case "--dir": o.Dir = Next(); break;
                    case "--engines": o.Engines = Next().ToLowerInvariant().Split(',', StringSplitOptions.RemoveEmptyEntries); break;
                    case "--repeat": o.Repeat = int.Parse(Next(), CultureInfo.InvariantCulture); break;
                    case "--work": o.Work = Next(); break;
                    case "--out": o.Out = Next(); break;
                    case "--engine": o.Engine = Next(); break;
                    case "--phase": o.Phase = Next(); break;
                    case "--file": o.File = Next(); break;
                    case "--db": o.Database = Next(); break;
                    case "--id": o.FileId = Next(); break;
                    case "--run": o.Run = int.Parse(Next(), CultureInfo.InvariantCulture); break;
                    default:
                        // a bare argument is the folder of model files, as --dir
                        if (!args[i].StartsWith("-", StringComparison.Ordinal))
                        {
                            o.Dir = args[i];
                            break;
                        }
                        throw new ArgumentException("Unknown option " + args[i]);
                }
            }
            return o;
        }
    }

    /// <summary>
    /// Starts the worker processes and collects their results
    /// </summary>
    internal static class Orchestrator
    {
        private static readonly string[] ModelExtensions = { ".ifc", ".ifczip", ".ifcxml" };

        public static int Run(Options o)
        {
            if (string.IsNullOrWhiteSpace(o.Dir) || !Directory.Exists(o.Dir))
            {
                Console.WriteLine("Skipped: pass a folder of large model files (FOLDER or --dir FOLDER), or set XBIM_LARGE_IFC_DIR.");
                return 0;
            }
            var files = Directory.GetFiles(o.Dir)
                .Where(f => ModelExtensions.Contains(Path.GetExtension(f).ToLowerInvariant()))
                .OrderBy(f => new FileInfo(f).Length).ToList();
            if (files.Count == 0)
            {
                Console.WriteLine("Skipped: no .ifc, .ifczip or .ifcxml files in the folder.");
                return 0;
            }

            Directory.CreateDirectory(o.Work);
            Directory.CreateDirectory(Path.GetDirectoryName(Path.GetFullPath(o.Out)));
            var results = new List<Result>();
            using (var csv = new StreamWriter(o.Out))
            {
                csv.WriteLine(Result.CsvHeader);
                foreach (var file in files)
                {
                    // file names may be under NDA: a file is identified by the CRC32 of its name
                    var id = FileId(file);
                    var sizeMb = new FileInfo(file).Length / 1024.0 / 1024.0;
                    var schema = MemoryModel.GetSchemaVersion(file);
                    Console.WriteLine($"file {id}: {sizeMb:N0} MB, {Path.GetExtension(file).ToLowerInvariant()}, {schema}");
                    foreach (var engine in o.Engines)
                    {
                        foreach (var r in RunEngine(o, engine, file, id))
                        {
                            r.FileSizeMb = sizeMb;
                            r.Schema = schema.ToString();
                            results.Add(r);
                            csv.WriteLine(r.ToCsv());
                            csv.Flush();
                        }
                    }
                }
            }
            PrintSummary(results);
            Console.WriteLine();
            Console.WriteLine("Results: " + o.Out);
            return 0;
        }

        /// <summary>
        /// The CRC32 (IEEE 802.3, as in zip) of the file name without its folder, as 8 hex digits: identifies a
        /// file in results without revealing its name
        /// </summary>
        internal static string FileId(string file)
        {
            var crc = 0xFFFFFFFFu;
            foreach (var b in System.Text.Encoding.UTF8.GetBytes(Path.GetFileName(file)))
            {
                crc ^= b;
                for (var k = 0; k < 8; k++)
                    crc = (crc & 1) != 0 ? (crc >> 1) ^ 0xEDB88320u : crc >> 1;
            }
            return (~crc).ToString("X8", CultureInfo.InvariantCulture);
        }

        /// <summary>
        /// Removes the path and the name of a model file from a message
        /// </summary>
        internal static string Mask(string message, string file, string id)
        {
            if (string.IsNullOrEmpty(file))
                return message;
            return message.Replace(file, $"<file {id}>").Replace(Path.GetFileName(file), $"<file {id}>");
        }

        private static IEnumerable<Result> RunEngine(Options o, string engine, string file, string id)
        {
            if (engine == "memory")
            {
                // nothing to persist: each run loads and queries in one process
                for (var run = 1; run <= o.Repeat; run++)
                    foreach (var r in Spawn(o, engine, "memory", file, null, id, run))
                        yield return r;
                yield break;
            }

            var db = Path.Combine(o.Work, $"file-{id}.{engine}{(engine == "esent" ? ".xbim" : ".xbimp")}");
            DeleteDatabase(db);
            var importFailed = false;
            foreach (var r in Spawn(o, engine, "import", file, db, id, 1))
            {
                importFailed |= r.Benchmark == "failed";
                yield return r;
            }
            if (importFailed || !File.Exists(db))
            {
                // a partial database would give meaningless query figures
                DeleteDatabase(db);
                yield break;
            }
            foreach (var r in Spawn(o, engine, "size", file, db, id, 1))
                yield return r;
            for (var run = 1; run <= o.Repeat; run++)
                foreach (var r in Spawn(o, engine, "query", file, db, id, run))
                    yield return r;

            // edits run on a copy, so that every query run sees the imported model
            var copy = Path.Combine(o.Work, "edit-" + Path.GetFileName(db));
            DeleteDatabase(copy);
            File.Copy(db, copy);
            foreach (var r in Spawn(o, engine, "edit", file, copy, id, 1))
                yield return r;
            DeleteDatabase(copy);
            DeleteDatabase(db);
        }

        private static void DeleteDatabase(string path)
        {
            foreach (var f in new[] { path, path + "-wal", path + "-shm", Path.ChangeExtension(path, ".jfm"), path + ".vacuum" })
                if (File.Exists(f))
                    File.Delete(f);
        }

        private static IEnumerable<Result> Spawn(Options o, string engine, string phase, string file, string db, string id, int run)
        {
            var self = Process.GetCurrentProcess().MainModule.FileName;
            var start = new ProcessStartInfo(self)
            {
                UseShellExecute = false,
                RedirectStandardOutput = true,
                RedirectStandardError = true
            };
            foreach (var a in new[] { "--worker", "--engine", engine, "--phase", phase, "--file", file, "--id", id, "--run", run.ToString(CultureInfo.InvariantCulture) })
                start.ArgumentList.Add(a);
            if (db != null)
            {
                start.ArgumentList.Add("--db");
                start.ArgumentList.Add(db);
            }

            Console.WriteLine($"  {engine,-6} {phase,-6} run {run}...");
            var results = new List<Result>();
            using (var process = Process.Start(start))
            {
                var error = process.StandardError.ReadToEndAsync();
                string line;
                string workerError = null;
                while ((line = process.StandardOutput.ReadLine()) != null)
                {
                    if (line.StartsWith("ERROR|", StringComparison.Ordinal))
                    {
                        workerError = line.Substring(6);
                        continue;
                    }
                    var r = Result.Parse(line);
                    if (r == null)
                        continue;
                    results.Add(r);
                    Console.WriteLine($"    {r.Benchmark,-28} {r.Value,14:N1} {r.Unit}");
                }
                process.WaitForExit();
                if (process.ExitCode != 0)
                {
                    // the file name must not appear in the output
                    var message = workerError ?? LastLine(Mask(error.Result, file, id));
                    Console.WriteLine($"    FAILED (exit {process.ExitCode}): {message}");
                    results.Add(new Result { Engine = engine, Phase = phase, FileId = id, Run = run, Benchmark = "failed", Value = process.ExitCode, Unit = "exit code" });
                }
            }
            return results;
        }

        /// <summary>
        /// The memory model runs every phase in one process: its rows are shown with the phase they compare to
        /// </summary>
        private static string SummaryPhase(Result r)
        {
            if (r.Phase != "memory")
                return r.Phase;
            switch (r.Benchmark)
            {
                case "import": return "import";
                case "create entities in txn": return "edit";
                default: return "query";
            }
        }

        private static string LastLine(string s) => s.Split('\n').Select(l => l.Trim()).LastOrDefault(l => l.Length > 0);

        private static void PrintSummary(List<Result> results)
        {
            Console.WriteLine();
            Console.WriteLine("Medians over runs:");
            foreach (var file in results.GroupBy(r => r.FileId))
            {
                var engines = file.Select(r => r.Engine).Distinct().ToList();
                Console.WriteLine();
                Console.WriteLine($"file {file.Key} ({file.First().FileSizeMb:N0} MB, {file.First().Schema})");
                Console.WriteLine($"  {"benchmark",-36}{string.Join("", engines.Select(e => $"{e,14}"))}  unit");
                foreach (var bench in file.GroupBy(r => SummaryPhase(r) + "/" + r.Benchmark).OrderBy(g => g.Key))
                {
                    var unit = bench.First().Unit;
                    var cells = engines.Select(e =>
                    {
                        var values = bench.Where(r => r.Engine == e).Select(r => r.Value).OrderBy(v => v).ToList();
                        return values.Count == 0 ? $"{"-",14}" : $"{values[values.Count / 2],14:N1}";
                    });
                    Console.WriteLine($"  {bench.Key,-36}{string.Join("", cells)}  {unit}");
                }
            }
        }
    }

    internal sealed class Result
    {
        public const string CsvHeader = "engine,phase,file_id,file_mb,schema,run,benchmark,value,unit";
        private const string Prefix = "RESULT|";

        public string Engine;
        public string Phase;
        public string FileId;
        public double FileSizeMb;
        public string Schema;
        public int Run;
        public string Benchmark;
        public double Value;
        public string Unit;

        public string ToLine() => string.Join("|", "RESULT", Engine, Phase, FileId, Run, Benchmark,
            Value.ToString("R", CultureInfo.InvariantCulture), Unit);

        public static Result Parse(string line)
        {
            if (!line.StartsWith(Prefix, StringComparison.Ordinal))
                return null;
            var p = line.Split('|');
            return new Result
            {
                Engine = p[1], Phase = p[2], FileId = p[3],
                Run = int.Parse(p[4], CultureInfo.InvariantCulture), Benchmark = p[5],
                Value = double.Parse(p[6], CultureInfo.InvariantCulture), Unit = p[7]
            };
        }

        public string ToCsv() => string.Join(",", Engine, Phase, FileId, FileSizeMb.ToString("F1", CultureInfo.InvariantCulture),
            Schema, Run, Benchmark, Value.ToString("R", CultureInfo.InvariantCulture), Unit);
    }

    /// <summary>
    /// Runs one phase for one engine and file, and prints its results on standard output
    /// </summary>
    internal static class Worker
    {
        private const int RandomReads = 10_000;
        private const int InverseLookupProducts = 5_000;
        private const int EditEntities = 10_000;

        private static Options _o;

        public static int Run(Options o)
        {
            _o = o;
            var schema = MemoryModel.GetSchemaVersion(o.File);
            var factory = MemoryModel.GetFactory(schema);
            switch (o.Phase)
            {
                case "import": Import(factory); break;
                case "query": Query(factory); break;
                case "size": Size(factory); break;
                case "edit": Edit(factory); break;
                case "memory": Memory(factory); break;
                case "probe": Probe(factory); break;
                default: throw new ArgumentException("Unknown phase " + o.Phase);
            }
            Report("peak working set", Process.GetCurrentProcess().PeakWorkingSet64 / 1024.0 / 1024.0, "MB");
            return 0;
        }

        private static void Report(string benchmark, double value, string unit)
        {
            Console.WriteLine(new Result
            {
                Engine = _o.Engine, Phase = _o.Phase, FileId = _o.FileId, Run = _o.Run,
                Benchmark = benchmark, Value = value, Unit = unit
            }.ToLine());
        }

        private static T Time<T>(string benchmark, Func<T> action)
        {
            var sw = Stopwatch.StartNew();
            var result = action();
            Report(benchmark, sw.Elapsed.TotalMilliseconds, "ms");
            return result;
        }

        private static void Time(string benchmark, Action action) => Time(benchmark, () => { action(); return 0; });

        private static void ReportManagedMemory(string benchmark)
        {
            Report(benchmark, GC.GetTotalMemory(true) / 1024.0 / 1024.0, "MB");
        }

        /// <summary>
        /// SQLite settings: the defaults, or the values of XBIM_BENCH_MMAP_MIB, XBIM_BENCH_CACHE_KIB and
        /// XBIM_BENCH_PAGE_SIZE, to compare settings
        /// </summary>
        private static SqliteEngineOptions SqliteOptions()
        {
            var options = new SqliteEngineOptions();
            int Env(string name, int value) =>
                int.TryParse(Environment.GetEnvironmentVariable(name), NumberStyles.Integer, CultureInfo.InvariantCulture, out var v) ? v : value;
            options.MemoryMapSizeMiB = Env("XBIM_BENCH_MMAP_MIB", options.MemoryMapSizeMiB);
            options.CacheSizeKiB = Env("XBIM_BENCH_CACHE_KIB", options.CacheSizeKiB);
            options.PageSize = Env("XBIM_BENCH_PAGE_SIZE", options.PageSize);
            return options;
        }

        #region Phases

        private static void Import(IEntityFactory factory)
        {
            var type = _o.File.StorageType();
            if (_o.Engine == "esent")
            {
                using (var model = new EsentModel(factory))
                    Time("import", () => model.CreateFrom(_o.File, _o.Database, null, keepOpen: false, cacheEntities: false, storageType: type));
            }
            else
            {
                using (var model = new SqliteModel(factory, null, SqliteOptions()))
                    Time("import", () => model.CreateFrom(_o.File, _o.Database, null, keepOpen: false, cacheEntities: false, storageType: type));
            }
            var size = DatabaseBytes(_o.Database);
            Report("database size", size / 1024.0 / 1024.0, "MB");
            Report("database size / model file", 100.0 * size / new FileInfo(_o.File).Length, "%");
        }

        /// <summary>
        /// Size of a database with its write-ahead log, if any is left
        /// </summary>
        private static long DatabaseBytes(string path)
        {
            var wal = new FileInfo(path + "-wal");
            return new FileInfo(path).Length + (wal.Exists ? wal.Length : 0);
        }

        /// <summary>
        /// How the database uses its space: per entity, compressed, and for SQLite after a vacuum and per table
        /// </summary>
        private static void Size(IEntityFactory factory)
        {
            var bytes = DatabaseBytes(_o.Database);
            long entities;
            using (var model = OpenDatabase(factory, XbimDBAccess.Read))
                entities = model.Instances.Count;
            Report("entities", entities, "count");
            Report("bytes per entity", (double)bytes / entities, "B");

            // how much a zip of the database would save: its redundancy, and the size to send it
            var zipped = Time("compress (deflate)", () => DeflatedBytes(_o.Database));
            Report("database size deflated", zipped / 1024.0 / 1024.0, "MB");

            if (_o.Engine != "sqlite")
                return;

            var connectionString = new Microsoft.Data.Sqlite.SqliteConnectionStringBuilder
            {
                DataSource = _o.Database,
                Mode = Microsoft.Data.Sqlite.SqliteOpenMode.ReadOnly,
                Pooling = false
            }.ToString();
            using (var connection = new Microsoft.Data.Sqlite.SqliteConnection(connectionString))
            {
                connection.Open();
                long Scalar(string sql)
                {
                    using (var command = connection.CreateCommand())
                    {
                        command.CommandText = sql;
                        return Convert.ToInt64(command.ExecuteScalar(), CultureInfo.InvariantCulture);
                    }
                }
                var pageSize = Scalar("PRAGMA page_size");
                Report("page size", pageSize, "B");
                Report("free pages", Scalar("PRAGMA freelist_count") * pageSize / 1024.0 / 1024.0, "MB");

                // the bundled SQLite has no dbstat table to break the size down by table: the entity data alone
                // shows what the tables and indexes add to it
                Report("entity data payload", Scalar("SELECT COALESCE(SUM(length(data)), 0) FROM entities") / 1024.0 / 1024.0, "MB");

                var vacuumed = _o.Database + ".vacuum";
                if (File.Exists(vacuumed))
                    File.Delete(vacuumed);
                Time("vacuum into copy", () =>
                {
                    using (var command = connection.CreateCommand())
                    {
                        command.CommandText = "VACUUM INTO $path";
                        command.Parameters.AddWithValue("$path", vacuumed);
                        command.ExecuteNonQuery();
                    }
                });
                Report("database size vacuumed", new FileInfo(vacuumed).Length / 1024.0 / 1024.0, "MB");
                File.Delete(vacuumed);
            }
        }

        private static long DeflatedBytes(string path)
        {
            var counter = new CountingStream();
            using (var input = File.OpenRead(path))
            using (var deflate = new System.IO.Compression.DeflateStream(counter, System.IO.Compression.CompressionLevel.Optimal, leaveOpen: true))
                input.CopyTo(deflate, 1 << 20);
            return counter.Length;
        }

        /// <summary>
        /// A write-only stream that only counts the bytes written to it
        /// </summary>
        private sealed class CountingStream : Stream
        {
            private long _length;
            public override bool CanRead => false;
            public override bool CanSeek => false;
            public override bool CanWrite => true;
            public override long Length => _length;
            public override long Position { get => _length; set => throw new NotSupportedException(); }
            public override void Flush() { }
            public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
            public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
            public override void SetLength(long value) => throw new NotSupportedException();
            public override void Write(byte[] buffer, int offset, int count) => _length += count;
            public override void Write(ReadOnlySpan<byte> buffer) => _length += buffer.Length;
        }

        private static IModel OpenDatabase(IEntityFactory factory, XbimDBAccess access)
        {
            if (_o.Engine == "esent")
            {
                var esent = new EsentModel(factory);
                esent.Open(_o.Database, access);
                return esent;
            }
            var sqlite = new SqliteModel(factory, null, SqliteOptions());
            sqlite.Open(_o.Database, access);
            return sqlite;
        }

        private static void Query(IEntityFactory factory)
        {
            var model = Time("open", () => OpenDatabase(factory, XbimDBAccess.Read));
            using (model)
            {
                Queries(model);
                // last, as it fills the cache: a traversal that keeps every activated entity
                Time("traverse+activate cached", () =>
                {
                    StartCaching(model);
                    return ActivateAll(model);
                });
                ReportManagedMemory("managed memory cached");
            }
        }

        private static void Memory(IEntityFactory factory)
        {
            var model = new MemoryModel(factory);
            using (model)
            {
                Time("import", () =>
                {
                    var type = _o.File.StorageType();
                    if (type.HasFlag(StorageType.IfcZip) || type.HasFlag(StorageType.Zip))
                        model.LoadZip(_o.File);
                    else if (type.HasFlag(StorageType.IfcXml))
                        model.LoadXml(_o.File);
                    else
                        model.LoadStep21(_o.File);
                });
                ReportManagedMemory("managed memory loaded");
                Queries(model);
                EditModel(model);
            }
        }

        private static void Edit(IEntityFactory factory)
        {
            var before = DatabaseBytes(_o.Database);
            using (var model = OpenDatabase(factory, XbimDBAccess.ReadWrite))
                EditModel(model);
            // after closing, when SQLite has moved its write-ahead log into the database
            var after = DatabaseBytes(_o.Database);
            Report("database size after edit", after / 1024.0 / 1024.0, "MB");
            Report("database growth", (after - before) / 1024.0, "KB");
        }

        /// <summary>
        /// Splits the cost of reading entities from an existing .xbimp database into its parts. Run by hand:
        /// <c>--worker --engine sqlite --phase probe --file F --db D</c>
        /// </summary>
        private static void Probe(IEntityFactory factory)
        {
            using (var model = new SqliteModel(factory, null, SqliteOptions()))
            {
                model.Open(_o.Database);
                var store = model.EntityStore;
                var labels = Time("scan labels", () => store.Scan(null, false).Select(e => e.Label).ToList());
                Report("entities", labels.Count, "count");
                // every 10th label: spread over the file, like a traversal, but quicker
                var sample = labels.Where((l, i) => i % 10 == 0).ToList();
                Report("sample", sample.Count, "count");

                Time("store TryGet", () =>
                {
                    long bytes = 0;
                    foreach (var label in sample)
                        if (store.TryGet(label, out var e))
                            bytes += e.Data?.Length ?? 0;
                    return bytes;
                });
                Time("raw sqlite point read", () =>
                {
                    var connection = store.Rent();
                    try
                    {
                        SQLitePCL.raw.sqlite3_prepare_v2(connection.Connection.Handle, "SELECT type_id, data FROM entities WHERE label = ?", out var stmt);
                        long bytes = 0;
                        foreach (var label in sample)
                        {
                            SQLitePCL.raw.sqlite3_bind_int(stmt, 1, label);
                            if (SQLitePCL.raw.sqlite3_step(stmt) == SQLitePCL.raw.SQLITE_ROW)
                                bytes += SQLitePCL.raw.sqlite3_column_blob(stmt, 1).ToArray().Length;
                            SQLitePCL.raw.sqlite3_reset(stmt);
                        }
                        stmt.Dispose();
                        return bytes;
                    }
                    finally
                    {
                        store.Return(connection);
                    }
                });
                Time("rent and return", () =>
                {
                    for (var i = 0; i < sample.Count; i++)
                        store.Return(store.Rent());
                    return 0;
                });
                Time("GetInstance+Activate", () =>
                {
                    foreach (var label in sample)
                        ((IModel)model).Activate(model.Cache.GetInstance(label));
                    return 0;
                });
                Time("scan all with data", () => store.Scan(null, true).Sum(e => (long)(e.Data?.Length ?? 0)));
                Time("traverse+activate", () => ActivateAll(model));
            }
        }

        #endregion

        #region Benchmarks

        private static void Queries(IModel model)
        {
            // SQLite builds an index of entity types once, after enough type lookups, in whichever query reaches
            // the threshold first: build it here and time it on its own, so that every query below measures the
            // steady state (Esent and the memory model have no such step)
            if (model is SqliteModel sqlite)
                Time("type index build", () => sqlite.Cache.BuildTypeIndex());
            Time("count", () => model.Instances.Count);
            Time("count products", () => model.Instances.CountOf<IIfcProduct>());
            var handles = Time("instance handles", () => model.InstanceHandles);
            Time("ofType products", () => model.Instances.OfType<IIfcProduct>().Count());
            Time("ofType products activated", () => model.Instances.OfType<IIfcProduct>(true).Count());
            Time("ofType points activated", () => model.Instances.OfType<IIfcCartesianPoint>(true).Count());

            var random = new Random(42);
            var labels = Enumerable.Range(0, RandomReads).Select(_ => handles[random.Next(handles.Count)].EntityLabel).ToList();
            Time("random reads by label", () => labels.Count(l => model.Instances[l] != null));

            int InverseLookups() => model.Instances.OfType<IIfcProduct>().Take(InverseLookupProducts).Sum(p => p.IsDefinedBy.Count());
            Time("inverse lookups", InverseLookups);

            // the same lookups with the opt-in inverse cache: the first pass fills it, the second reads from it; the
            // cache is dropped afterwards, so the traversals below are measured as before
            var inverseCache = Time("inverse cache begin", () => model.BeginInverseCaching());
            using (inverseCache)
            {
                Time("inverse lookups cached, first pass", InverseLookups);
                Time("inverse lookups cached, second pass", InverseLookups);
                ReportManagedMemory("managed memory with inverse cache");
            }

            Time("traverse+activate", () => ActivateAll(model));
            ReportManagedMemory("managed memory uncached");
        }

        private static int ActivateAll(IModel model)
        {
            var count = 0;
            foreach (var entity in model.Instances)
            {
                model.Activate(entity);
                count++;
            }
            return count;
        }

        private static void StartCaching(IModel model)
        {
            switch (model)
            {
                case EsentModel esent: esent.CacheStart(); break;
                case SqliteModel sqlite: sqlite.CacheStart(); break;
            }
        }

        private static void EditModel(IModel model)
        {
            var pointType = model.Metadata.ExpressType("IFCCARTESIANPOINT").Type;
            Time("create entities in txn", () =>
            {
                using (var txn = model.BeginTransaction("benchmark"))
                {
                    for (var i = 0; i < EditEntities; i++)
                    {
                        model.Instances.New(pointType);
                        switch (txn)
                        {
                            case XbimReadWriteTransaction esent: esent.Pulse(); break;
                            case SqliteModelTransaction sqlite: sqlite.Pulse(); break;
                        }
                    }
                    txn.Commit();
                }
            });
        }

        #endregion
    }
}
