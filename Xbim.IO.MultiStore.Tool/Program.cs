using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Threading;
using Microsoft.Extensions.Logging.Abstractions;
using Xbim.Common.Configuration;

namespace Xbim.IO.MultiStore.Tool
{
    /// <summary>
    /// Converts models between stores: one file, or every file of a folder. The conversion follows from the source;
    /// today Esent .xbim files are converted to SQLite .xbimp files, the only direction supported.
    /// </summary>
    internal static class Program
    {
        private const string Usage =
            "Converts xbim models between stores. The conversion follows from the source: Esent .xbim models are\n" +
            "converted to SQLite .xbimp files, copying entities and shape geometry as stored.\n" +
            "\n" +
            "Usage: xbim-multistore <source> [target] [--recurse] [--overwrite] [--update] [--no-geometry]\n" +
            "\n" +
            "  source         an .xbim file, or a folder: every .xbim file in it is converted\n" +
            "  target         the .xbimp file, or the folder for a folder source; by default beside each source,\n" +
            "                 with the .xbimp extension\n" +
            "  --recurse      with a folder source, also convert the files of its subfolders; with a target folder,\n" +
            "                 the subfolders are recreated under it\n" +
            "  --overwrite    replace existing .xbimp files (by default they are kept and reported as errors)\n" +
            "  --update       convert only where the .xbimp is missing, or was converted from an earlier state of\n" +
            "                 the .xbim (its name, size and last write time); an .xbimp that doesn't record its\n" +
            "                 source is kept unless --overwrite is given\n" +
            "  --no-geometry  copy entities only\n" +
            "\n" +
            "Ctrl+C stops the conversion in progress and leaves its target as it was.\n" +
            "\n" +
            "Exit code: 0 when every file converts, 1 when any fails or the run is stopped, 2 for wrong arguments.";

        private static int Main(string[] args)
        {
            var paths = args.Where(a => !a.StartsWith("--")).ToList();
            var flags = args.Where(a => a.StartsWith("--")).Select(a => a.ToLowerInvariant()).ToList();
            var unknown = flags.Except(new[] { "--recurse", "--overwrite", "--update", "--no-geometry", "--help" }).ToList();
            if (flags.Contains("--help") || paths.Count == 0 || paths.Count > 2 || unknown.Any())
            {
                foreach (var flag in unknown)
                    Console.Error.WriteLine($"Unknown option: {flag}");
                Console.WriteLine(Usage);
                return flags.Contains("--help") && !unknown.Any() ? 0 : 2;
            }

            // results and errors are reported here; xbim's own log output is not needed
            XbimServices.Current.ConfigureServices(s => s.AddXbimToolkit(c => c.AddLoggerFactory(NullLoggerFactory.Instance)));

            using var cancellation = new CancellationTokenSource();
            Console.CancelKeyPress += (_, e) =>
            {
                // stop the conversion cleanly rather than end the process, which would leave a temporary file
                e.Cancel = true;
                cancellation.Cancel();
            };
            var update = flags.Contains("--update");
            var options = new EsentToSqliteOptions
            {
                Overwrite = flags.Contains("--overwrite"),
                IncludeGeometry = !flags.Contains("--no-geometry"),
                CancellationToken = cancellation.Token
            };
            var source = paths[0];
            var target = paths.Count > 1 ? paths[1] : null;

            List<(string Source, string Target)> jobs;
            if (Directory.Exists(source))
            {
                var root = Path.GetFullPath(source);
                var folder = Path.GetFullPath(target ?? source);
                var search = flags.Contains("--recurse") ? SearchOption.AllDirectories : SearchOption.TopDirectoryOnly;
                jobs = Directory.GetFiles(root, "*.xbim", search)
                    .Where(f => string.Equals(Path.GetExtension(f), ".xbim", StringComparison.OrdinalIgnoreCase))
                    .OrderBy(f => f, StringComparer.OrdinalIgnoreCase)
                    // the path relative to the source folder is kept under the target folder
                    .Select(f => (f, Path.Combine(folder, Path.ChangeExtension(Path.GetRelativePath(root, f), ".xbimp"))))
                    .ToList();
                if (jobs.Count == 0)
                {
                    Console.Error.WriteLine($"No .xbim files in {source}");
                    return 1;
                }
                foreach (var directory in jobs.Select(j => Path.GetDirectoryName(j.Target)).Distinct(StringComparer.OrdinalIgnoreCase))
                    Directory.CreateDirectory(directory);
            }
            else if (File.Exists(source))
                jobs = new List<(string, string)> { (source, target ?? Path.ChangeExtension(source, ".xbimp")) };
            else
            {
                Console.Error.WriteLine($"Not found: {source}");
                return 2;
            }

            var failed = 0;
            foreach (var (from, to) in jobs)
            {
                var prefix = $"{from} -> {to}: ";
                Console.Write(prefix);
                // progress on the same line, only on a console
                options.Progress = Console.IsOutputRedirected
                    ? null
                    : (percent, phase) => Console.Write($"\r{prefix}{percent,3}% {phase,-20}");
                var watch = Stopwatch.StartNew();
                try
                {
                    var result = update
                        ? EsentToSqliteConverter.EnsureConverted(from, to, options)
                        : EsentToSqliteConverter.Convert(from, to, options);
                    if (options.Progress != null)
                        Console.Write($"\r{prefix}{new string(' ', 25)}\r{prefix}");
                    if (result.UpToDate)
                        Console.WriteLine("up to date");
                    else
                        Console.WriteLine($"{result.Entities:N0} entities, {result.ShapeGeometries:N0} shape geometries, " +
                            $"{result.ShapeInstances:N0} shape instances in {watch.Elapsed.TotalSeconds:N1} s");
                    if (result.GeometryNote != null)
                        Console.WriteLine($"  {result.GeometryNote}");
                }
                catch (OperationCanceledException)
                {
                    Console.WriteLine();
                    Console.Error.WriteLine("Stopped: the file being converted was left as it was");
                    return 1;
                }
                catch (Exception e)
                {
                    if (options.Progress != null)
                        Console.WriteLine();
                    failed++;
                    Console.WriteLine("failed");
                    Console.Error.WriteLine($"  {e.GetBaseException().Message}");
                }
            }
            if (jobs.Count > 1)
                Console.WriteLine($"{jobs.Count - failed} of {jobs.Count} files converted");
            return failed == 0 ? 0 : 1;
        }
    }
}
