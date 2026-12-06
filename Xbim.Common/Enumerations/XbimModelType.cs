namespace Xbim.IO
{
    /// <summary>
    /// Enumeration indicating the type of model structure hosting the underlying model
    /// </summary>
    public enum XbimModelType: byte
    {
        EsentModel,
        MemoryModel,
        /// <summary>
        /// A model backed by a SQLite database (Xbim.IO.Sqlite)
        /// </summary>
        SqliteModel
    }
}
