using Microsoft.Extensions.Logging;
using System;
using System.Globalization;
using System.IO;
using System.Threading;
using Xbim.Common;
using Xbim.Common.Exceptions;
using Xbim.IO.Esent;
using Xbim.IO.Memory;
using Xbim.IO.Sqlite;

namespace Xbim.IO.MultiStore
{
    /// <summary>
    /// Converts Esent models (.xbim) to SQLite files (.xbimp). Entities, their index keys, the STEP header and the
    /// shape geometry are copied as they are stored, with the same labels: nothing is parsed or regenerated, so the
    /// converted model is the same model.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Esent runs on Windows only, and so does the converter. Geometry in the old Esent format (the single
    /// <c>Geometry</c> table of files written before the shape geometry tables) is not converted: the result says
    /// so, and the geometry can be generated again on the .xbimp model.
    /// </para>
    /// <para>
    /// The .xbimp is written to a temporary file beside the target and moved into place when complete, so a failed,
    /// cancelled or interrupted conversion never leaves a partial target, and an existing target is kept until the
    /// new one replaces it. A process that is killed can leave the temporary file (<c>*.tmp</c>) behind.
    /// </para>
    /// </remarks>
    public static class EsentToSqliteConverter
    {
        /// <summary>
        /// Converts an Esent file. The file is opened read-only and is not changed, neither its content nor its
        /// last write time (see <see cref="EsentEngineOptions.StrictReadOnly"/>).
        /// </summary>
        /// <param name="esentFile">The .xbim file to convert</param>
        /// <param name="xbimpFile">The .xbimp file to write</param>
        /// <param name="options">Conversion options; null for the defaults</param>
        /// <returns>What was copied</returns>
        /// <exception cref="IOException">The target exists and <see cref="EsentToSqliteOptions.Overwrite"/> is false</exception>
        /// <exception cref="OperationCanceledException">The conversion was cancelled through
        /// <see cref="EsentToSqliteOptions.CancellationToken"/>; the target is unchanged</exception>
        public static EsentToSqliteResult Convert(string esentFile, string xbimpFile, EsentToSqliteOptions options = null)
        {
            if (string.IsNullOrWhiteSpace(esentFile))
                throw new ArgumentNullException(nameof(esentFile));
            if (!File.Exists(esentFile))
                throw new FileNotFoundException("The Esent file does not exist", esentFile);
            options = options ?? new EsentToSqliteOptions();
            options.CancellationToken.ThrowIfCancellationRequested();
            // taken before the file is read: if it changes during the conversion, the next EnsureConverted converts again
            var signature = SourceSignature(esentFile);
            var schema = new EsentModelProvider().GetXbimSchemaVersion(esentFile);
            // strictly read-only, so that converting leaves the .xbim unchanged
            using (var model = new EsentModel(MemoryModel.GetFactory(schema), default(ILoggerFactory), new EsentEngineOptions { StrictReadOnly = true }))
            {
                if (!model.Open(esentFile, XbimDBAccess.Read))
                    throw new XbimException($"The Esent file could not be opened: {esentFile}");
                try
                {
                    return Convert(model, xbimpFile, options, signature);
                }
                finally
                {
                    model.Close();
                }
            }
        }

        /// <summary>
        /// Converts an open Esent model. Only committed data is copied; the model is not changed and stays open.
        /// </summary>
        /// <param name="source">The open Esent model</param>
        /// <param name="xbimpFile">The .xbimp file to write</param>
        /// <param name="options">Conversion options; null for the defaults</param>
        /// <returns>What was copied</returns>
        /// <exception cref="IOException">The target exists and <see cref="EsentToSqliteOptions.Overwrite"/> is false</exception>
        /// <exception cref="OperationCanceledException">The conversion was cancelled through
        /// <see cref="EsentToSqliteOptions.CancellationToken"/>; the target is unchanged</exception>
        public static EsentToSqliteResult Convert(EsentModel source, string xbimpFile, EsentToSqliteOptions options = null)
        {
            if (source == null)
                throw new ArgumentNullException(nameof(source));
            return Convert(source, xbimpFile, options ?? new EsentToSqliteOptions(), null);
        }

        /// <summary>
        /// Converts an Esent file unless the .xbimp is already a conversion of it, as the file is now: the .xbimp
        /// records the name, size and last write time of the .xbim it was converted from, and is converted again when
        /// they differ. Use it to keep an .xbimp as a cache of an .xbim.
        /// </summary>
        /// <remarks>
        /// <para>
        /// An .xbimp converted from another source, or from an earlier state of this one, is replaced. An .xbimp that
        /// doesn't record its source (written otherwise, or by an earlier version of the converter) is replaced only if
        /// <see cref="EsentToSqliteOptions.Overwrite"/> is true, as it may hold work that isn't in the .xbim.
        /// </para>
        /// <para>
        /// The check relies on the last write time of the .xbim, which Esent changes on every open of the file
        /// unless it is opened with <see cref="EsentEngineOptions.StrictReadOnly"/>: applications that read the .xbim
        /// otherwise see it as changed after each open, and convert it again.
        /// </para>
        /// </remarks>
        /// <param name="esentFile">The .xbim file</param>
        /// <param name="xbimpFile">The .xbimp file to keep current</param>
        /// <param name="options">Conversion options; null for the defaults</param>
        /// <returns>What was copied; <see cref="EsentToSqliteResult.UpToDate"/> is true, and nothing was copied, if
        /// the .xbimp was already current</returns>
        /// <exception cref="IOException">The .xbimp doesn't record its source and <see cref="EsentToSqliteOptions.Overwrite"/>
        /// is false</exception>
        public static EsentToSqliteResult EnsureConverted(string esentFile, string xbimpFile, EsentToSqliteOptions options = null)
        {
            if (string.IsNullOrWhiteSpace(esentFile))
                throw new ArgumentNullException(nameof(esentFile));
            if (string.IsNullOrWhiteSpace(xbimpFile))
                throw new ArgumentNullException(nameof(xbimpFile));
            if (!File.Exists(esentFile))
                throw new FileNotFoundException("The Esent file does not exist", esentFile);
            options = options ?? new EsentToSqliteOptions();
            var overwrite = options.Overwrite;
            if (File.Exists(xbimpFile))
            {
                var recorded = RecordedSignature(xbimpFile, options);
                if (recorded == SourceSignature(esentFile))
                {
                    Report(options, 100, "Up to date");
                    return new EsentToSqliteResult { UpToDate = true };
                }
                // a conversion of something else: it is a cache, and is replaced
                overwrite = overwrite || recorded != null;
            }
            var effective = options.Overwrite == overwrite ? options : options.With(overwrite);
            return Convert(esentFile, xbimpFile, effective);
        }

        private static EsentToSqliteResult Convert(EsentModel source, string xbimpFile, EsentToSqliteOptions options, string signature)
        {
            if (string.IsNullOrWhiteSpace(xbimpFile))
                throw new ArgumentNullException(nameof(xbimpFile));
            if (string.IsNullOrEmpty(source.DatabaseName))
                throw new ArgumentException("The Esent model is not open", nameof(source));
            var target = Path.GetFullPath(xbimpFile);
            if (string.Equals(target, Path.GetFullPath(source.DatabaseName), StringComparison.OrdinalIgnoreCase))
                throw new ArgumentException("The target is the Esent file itself", nameof(xbimpFile));
            if (File.Exists(target) && !options.Overwrite)
                throw new IOException($"The target file exists: {target}. Set Overwrite to replace it");
            var cancel = options.CancellationToken;
            cancel.ThrowIfCancellationRequested();

            var temporary = TemporaryPath(target);
            var result = new EsentToSqliteResult();
            try
            {
                using (var reader = new EsentTableReader(source))
                {
                    var progress = new Progress(options, reader, options.IncludeGeometry);
                    using (var writer = new SqliteBulkWriter(temporary, options.SqliteOptions))
                    {
                        var header = reader.ReadHeader();
                        if (header != null)
                            writer.WriteHeader(header);
                        if (signature != null)
                            writer.WriteMetadata(SqliteSchema.SourceSignatureKey, signature);

                        progress.Phase("Entities");
                        foreach (var entity in reader.Entities())
                        {
                            if (!entity.TypeId.HasValue)
                                throw new XbimException($"Entity #{entity.Label} has no type in the Esent file");
                            writer.AddEntity(entity.Label, entity.TypeId.Value, entity.Data);
                            result.Entities++;
                            progress.Row();
                        }
                        progress.Phase("Index keys");
                        foreach (var key in reader.IndexKeys())
                        {
                            writer.AddIndexKey(key.TypeId, key.Key, key.Label);
                            result.IndexKeys++;
                            progress.Row();
                        }

                        CopyGeometry(reader, writer, options, result, progress);
                        cancel.ThrowIfCancellationRequested();
                        progress.Phase("Saving");
                        writer.Complete();
                    }
                }
                cancel.ThrowIfCancellationRequested();
                MoveIntoPlace(temporary, target, options.Overwrite);
            }
            catch
            {
                try { SqliteEntityStore.DeleteDatabaseFiles(temporary); } catch (IOException) { } catch (UnauthorizedAccessException) { }
                throw;
            }
            Report(options, 100, "Done");
            return result;
        }

        private static void CopyGeometry(EsentTableReader reader, SqliteBulkWriter writer, EsentToSqliteOptions options,
            EsentToSqliteResult result, Progress progress)
        {
            var hasShapeTables = reader.HasTable(EsentTableReader.ShapeGeometryTable) && reader.HasTable(EsentTableReader.ShapeInstanceTable);
            if (!options.IncludeGeometry)
            {
                result.GeometryNote = "Geometry not requested";
                return;
            }
            if (!hasShapeTables)
            {
                result.GeometryNote = reader.HasTable(EsentTableReader.OldGeometryTable)
                    ? "The file holds geometry in the old Esent format, which is not converted: generate the geometry again"
                    : "The file has no geometry tables";
                return;
            }

            progress.Phase("Shape geometries");
            foreach (var g in reader.ShapeGeometries())
            {
                writer.AddShapeGeometry(g.Label, g.IfcShapeLabel, g.GeometryHash, g.Cost, g.ReferenceCount, g.Lod, g.Format,
                    g.BoundingBox, g.ShapeData);
                result.ShapeGeometries++;
                progress.Row();
            }
            progress.Phase("Shape instances");
            foreach (var i in reader.ShapeInstances())
            {
                writer.AddShapeInstance(i.Label, i.IfcTypeId, i.ProductLabel, i.StyleLabel, i.ShapeLabel, i.Context,
                    i.RepresentationType, i.Transformation, i.BoundingBox);
                result.ShapeInstances++;
                progress.Row();
            }
            result.GeometryCopied = true;
            if (result.ShapeGeometries == 0 && result.ShapeInstances == 0)
                result.GeometryNote = "The geometry tables are empty";
        }

        /// <summary>
        /// A file beside the target, so that the move into place stays on one volume
        /// </summary>
        private static string TemporaryPath(string target)
        {
            return Path.Combine(Path.GetDirectoryName(target),
                Path.GetFileName(target) + "." + Guid.NewGuid().ToString("N").Substring(0, 8) + ".tmp");
        }

        /// <summary>
        /// Replaces the target with the completed temporary file. The target's old -wal, -shm and -journal files are
        /// removed first: they belong to the old file, and SQLite would apply them to the new one. If another
        /// connection still holds the target, this fails and the target is left as it was.
        /// </summary>
        private static void MoveIntoPlace(string temporary, string target, bool overwrite)
        {
            var exists = File.Exists(target);
            if (exists && !overwrite)
                throw new IOException($"The target file exists: {target}. Set Overwrite to replace it");
            foreach (var suffix in new[] { "-wal", "-shm", "-journal" })
                if (File.Exists(target + suffix))
                    File.Delete(target + suffix);
            if (exists)
                File.Replace(temporary, target, null);
            else
                File.Move(temporary, target);
        }

        /// <summary>
        /// What identifies the state of a source file: its name, size and last write time
        /// </summary>
        private static string SourceSignature(string esentFile)
        {
            var info = new FileInfo(esentFile);
            return string.Join("|", info.Name, info.Length.ToString(CultureInfo.InvariantCulture),
                info.LastWriteTimeUtc.Ticks.ToString(CultureInfo.InvariantCulture));
        }

        /// <summary>
        /// The source signature recorded in an .xbimp, or null if it records none or isn't an .xbimp that can be read
        /// </summary>
        private static string RecordedSignature(string xbimpFile, EsentToSqliteOptions options)
        {
            try
            {
                var value = SqliteBulkWriter.ReadMetadata(xbimpFile, SqliteSchema.SourceSignatureKey, options.SqliteOptions);
                return value as string ?? (value is byte[] bytes ? System.Text.Encoding.UTF8.GetString(bytes) : null);
            }
            catch (Exception e) when (!(e is OperationCanceledException))
            {
                return null;
            }
        }

        private static void Report(EsentToSqliteOptions options, int percent, string phase)
        {
            options.Progress?.Invoke(percent, phase);
        }

        /// <summary>
        /// Reports progress as the share of rows copied, at most once per percent, with the phase as user state,
        /// and checks for cancellation every few rows
        /// </summary>
        private sealed class Progress
        {
            private const int CancellationCheckInterval = 1000;
            private readonly EsentToSqliteOptions _options;
            private readonly long _total;
            private long _done;
            private int _lastPercent = -1;
            private int _sinceCheck;
            private string _phase;

            internal Progress(EsentToSqliteOptions options, EsentTableReader reader, bool includeGeometry)
            {
                _options = options;
                if (options.Progress == null)
                    return;
                _total = reader.RowCount(EsentTableReader.EntityTable) + reader.RowCount(EsentTableReader.IndexTable);
                if (includeGeometry)
                    _total += reader.RowCount(EsentTableReader.ShapeGeometryTable) + reader.RowCount(EsentTableReader.ShapeInstanceTable);
            }

            internal void Phase(string phase)
            {
                _options.CancellationToken.ThrowIfCancellationRequested();
                _phase = phase;
                Report(force: true);
            }

            internal void Row()
            {
                _done++;
                if (++_sinceCheck >= CancellationCheckInterval)
                {
                    _sinceCheck = 0;
                    _options.CancellationToken.ThrowIfCancellationRequested();
                }
                Report(force: false);
            }

            private void Report(bool force)
            {
                if (_options.Progress == null)
                    return;
                // 99 at most until the file is in place
                var percent = _total <= 0 ? 0 : (int)Math.Min(99, _done * 100 / _total);
                if (percent == _lastPercent && !force)
                    return;
                _lastPercent = percent;
                _options.Progress(percent, _phase);
            }
        }
    }

    /// <summary>
    /// Options of <see cref="EsentToSqliteConverter"/>
    /// </summary>
    public sealed class EsentToSqliteOptions
    {
        /// <summary>
        /// Copies the shape geometry tables when the Esent file has them. True by default.
        /// </summary>
        public bool IncludeGeometry { get; set; } = true;

        /// <summary>
        /// Replaces an existing target file. False by default: an existing target is an error.
        /// </summary>
        public bool Overwrite { get; set; }

        /// <summary>
        /// Settings of the SQLite file written (page size, cache, commit interval); null for the defaults
        /// </summary>
        public SqliteEngineOptions SqliteOptions { get; set; }

        /// <summary>
        /// Called with the percentage of rows copied (0 to 100, at most once per percent) and the current phase as
        /// user state: "Entities", "Index keys", "Shape geometries", "Shape instances", "Saving", then "Done" (or
        /// "Up to date" from <see cref="EsentToSqliteConverter.EnsureConverted"/>). It runs on the converting thread.
        /// </summary>
        public ReportProgressDelegate Progress { get; set; }

        /// <summary>
        /// Cancels the conversion: it stops with an <see cref="OperationCanceledException"/>, the temporary file is
        /// removed and the target is left as it was
        /// </summary>
        public CancellationToken CancellationToken { get; set; }

        internal EsentToSqliteOptions With(bool overwrite)
        {
            return new EsentToSqliteOptions
            {
                IncludeGeometry = IncludeGeometry,
                Overwrite = overwrite,
                SqliteOptions = SqliteOptions,
                Progress = Progress,
                CancellationToken = CancellationToken
            };
        }
    }

    /// <summary>
    /// What <see cref="EsentToSqliteConverter"/> copied
    /// </summary>
    public sealed class EsentToSqliteResult
    {
        /// <summary>
        /// Entities copied
        /// </summary>
        public long Entities { get; internal set; }

        /// <summary>
        /// Index keys copied (entities referenced through indexed attributes)
        /// </summary>
        public long IndexKeys { get; internal set; }

        /// <summary>
        /// True if the shape geometry tables were copied, even if empty
        /// </summary>
        public bool GeometryCopied { get; internal set; }

        /// <summary>
        /// Shape geometry rows copied, regions included
        /// </summary>
        public long ShapeGeometries { get; internal set; }

        /// <summary>
        /// Shape instances copied
        /// </summary>
        public long ShapeInstances { get; internal set; }

        /// <summary>
        /// A note about the geometry: why it was not copied, or that its tables were empty; null otherwise
        /// </summary>
        public string GeometryNote { get; internal set; }

        /// <summary>
        /// True if <see cref="EsentToSqliteConverter.EnsureConverted"/> found the .xbimp current, and copied nothing
        /// </summary>
        public bool UpToDate { get; internal set; }
    }
}
