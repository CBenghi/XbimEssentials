namespace Xbim.IO.MultiStore
{
    /// <summary>
    /// A database engine of the <see cref="MultiStoreModelProvider"/>
    /// </summary>
    public enum DatabaseEngine
    {
        /// <summary>
        /// SQLite: .xbimp files, on any operating system
        /// </summary>
        Sqlite,

        /// <summary>
        /// Esent: .xbim files, on Windows only
        /// </summary>
        Esent
    }

    /// <summary>
    /// Options of the <see cref="MultiStoreModelProvider"/>, set with <c>AddMultiStoreModel()</c>
    /// </summary>
    public class MultiStoreOptions
    {
        /// <summary>
        /// The engine for what isn't decided by a file's format: new databases created at a path that is neither
        /// .xbim nor .xbimp, IFC files above the size threshold of <c>IfcStore.Open</c>, and in-memory models.
        /// SQLite by default, so large IFC files are imported into SQLite even where the heuristic (Esent) provider
        /// imported them into Esent; set <see cref="DatabaseEngine.Esent"/> to keep that behaviour. Off Windows
        /// Esent isn't available, and SQLite is used instead, with a warning.
        /// </summary>
        public DatabaseEngine PreferredDatabaseEngine { get; set; } = DatabaseEngine.Sqlite;
    }
}
