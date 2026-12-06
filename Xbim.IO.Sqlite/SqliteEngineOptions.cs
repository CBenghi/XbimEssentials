namespace Xbim.IO.Sqlite
{
    /// <summary>
    /// Where a SQLite model keeps its database
    /// </summary>
    public enum SqliteStorageMode
    {
        /// <summary>
        /// A database file on disk (.xbimp), with a write-ahead log while it is open
        /// </summary>
        File = 0,

        /// <summary>
        /// An in-memory database: no file is written while the model is in use. Files opened in this mode are
        /// copied into memory and only read; models are saved with SaveAs, to a file or to a stream.
        /// </summary>
        Memory = 1
    }

    /// <summary>
    /// How often SQLite waits for writes to reach the disk; see SQLite's PRAGMA synchronous
    /// </summary>
    public enum SqliteSynchronousMode
    {
        /// <summary>
        /// Fastest; a power loss or operating system crash may corrupt the file
        /// </summary>
        Off = 0,
        /// <summary>
        /// The default: with the write-ahead log the file stays consistent, but a power loss may undo the last commits
        /// </summary>
        Normal = 1,
        /// <summary>
        /// Every commit is durable, at a cost in speed
        /// </summary>
        Full = 2
    }

    /// <summary>
    /// Settings of the SQLite model. They are read when a model is created or opened, so each model can have its own.
    /// </summary>
    public class SqliteEngineOptions
    {
        /// <summary>
        /// Where the database is kept
        /// </summary>
        public SqliteStorageMode StorageMode { get; set; } = SqliteStorageMode.File;

        /// <summary>
        /// Page size in bytes of new databases: a power of two between 512 and 65536
        /// </summary>
        public int PageSize { get; set; } = 4096;

        /// <summary>
        /// Page cache of each database connection, in KiB
        /// </summary>
        public int CacheSizeKiB { get; set; } = 64 * 1024;

        /// <summary>
        /// Size of the file that each connection reads through memory-mapped I/O, in MiB; 0 turns it off.
        /// Mapped pages are shared by all the connections through the operating system's file cache, instead of
        /// being copied into each connection's own page cache.
        /// </summary>
        public int MemoryMapSizeMiB { get; set; }

        /// <summary>
        /// Durability of commits
        /// </summary>
        public SqliteSynchronousMode Synchronous { get; set; } = SqliteSynchronousMode.Normal;

        /// <summary>
        /// Number of entities an import stores between two commits
        /// </summary>
        public int ImportCommitInterval { get; set; } = 100_000;

        /// <summary>
        /// How long a connection waits for another one to release the database, in milliseconds
        /// </summary>
        public int BusyTimeoutMs { get; set; } = 30_000;

        /// <summary>
        /// True to store imported entities on the parsing thread, for hosts without threads such as browser WASM.
        /// By default a background task stores them while the file is parsed.
        /// </summary>
        public bool SynchronousImport { get; set; }

        internal SqliteEngineOptions Clone() => (SqliteEngineOptions)MemberwiseClone();
    }
}
