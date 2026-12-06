using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using System;
using Xbim.IO;
using Xbim.IO.Esent;
using Xbim.IO.MultiStore;
using Xbim.IO.Sqlite;

namespace Xbim.Common.Configuration
{
    /// <summary>
    /// Registers the <see cref="MultiStoreModelProvider"/>, which opens, creates and saves both Esent .xbim and
    /// SQLite .xbimp models
    /// </summary>
    public static class MultiStoreConfigurationBuilderExtensions
    {
        /// <summary>
        /// Uses the <see cref="MultiStoreModelProvider"/> in the IfcStore: .xbim files open with Esent, .xbimp files
        /// with SQLite, and new databases and large IFC files go to <see cref="MultiStoreOptions.PreferredDatabaseEngine"/>
        /// (SQLite by default, where <c>AddHeuristicModel()</c> used Esent).
        /// </summary>
        /// <remarks>
        /// Call it <b>in place of</b> the existing provider registration (<c>AddHeuristicModel()</c>,
        /// <c>AddEsentModel()</c> or <c>AddSqliteModel()</c>), not next to it: like the other Add…Model() methods,
        /// only the first provider registered takes effect. Each engine keeps its own options.
        /// </remarks>
        /// <param name="builder"></param>
        /// <param name="configure">Sets the <see cref="MultiStoreOptions"/>, or null for the defaults</param>
        /// <param name="configureSqlite">Sets the <see cref="SqliteEngineOptions"/> of the SQLite models, as
        /// <c>AddSqliteModel()</c> does, or null for the defaults</param>
        /// <param name="configureEsent">Configures the Esent engine, as <c>AddHeuristicModel()</c> does, or null for
        /// the defaults</param>
        public static IXbimConfigurationBuilder AddMultiStoreModel(this IXbimConfigurationBuilder builder,
            Action<MultiStoreOptions> configure = null,
            Action<SqliteEngineOptions> configureSqlite = null,
            Action<IEsentBuillder> configureEsent = null)
        {
            builder.Services.TryAddSingleton<IModelProvider, MultiStoreModelProvider>();
            builder.Services.Configure(configure ?? (_ => { }));
            builder.Services.Configure(configureSqlite ?? (_ => { }));
            builder.Services.Configure<EsentEngineOptions>(_ => { });
            configureEsent?.Invoke(new EsentBuilder(builder.Services));
            return builder;
        }

        /// <summary>
        /// The Esent builder of <c>AddHeuristicModel()</c> is internal to Xbim.IO.Esent; its interface is all it needs
        /// </summary>
        private sealed class EsentBuilder : IEsentBuillder
        {
            public EsentBuilder(IServiceCollection services)
            {
                Services = services;
            }

            public IServiceCollection Services { get; }
        }
    }
}
