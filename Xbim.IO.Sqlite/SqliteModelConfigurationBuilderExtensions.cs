using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using System;
using Xbim.IO;
using Xbim.IO.Sqlite;

namespace Xbim.Common.Configuration
{
    public static class SqliteModelConfigurationBuilderExtensions
    {
        /// <summary>
        /// Uses the <see cref="SqliteModelProvider"/> in the IfcStore: .xbimp files and large IFC files are held in
        /// a SQLite database, small IFC files in memory. It works on any operating system.
        /// </summary>
        /// <remarks>Like the other Add…Model() methods, only the first provider registered takes effect</remarks>
        /// <param name="builder"></param>
        /// <param name="configure">Sets the <see cref="SqliteEngineOptions"/> of the models, or null for the defaults</param>
        public static IXbimConfigurationBuilder AddSqliteModel(this IXbimConfigurationBuilder builder, Action<SqliteEngineOptions> configure = null)
        {
            builder.Services.TryAddSingleton<IModelProvider, SqliteModelProvider>();
            builder.Services.Configure(configure ?? (_ => { }));
            return builder;
        }
    }
}
