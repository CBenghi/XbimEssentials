using System;
using System.Collections.Generic;
using System.Linq;
using Xbim.Common;

namespace Xbim.IO.Persistence.Cache
{
    /// <summary>
    /// Caches the results of indexed inverse lookups while no transaction is open. Same behaviour as the Esent
    /// model's InverseCache.
    /// </summary>
    internal sealed class InverseCache : IInverseCache
    {
        private readonly Dictionary<CacheKey, IEnumerable<IPersistEntity>> _cache =
            new Dictionary<CacheKey, IEnumerable<IPersistEntity>>();

        public bool TryGet<T>(string inverseProperty, IPersistEntity inverseArgument, out IEnumerable<T> entities)
            where T : IPersistEntity
        {
            var key = new CacheKey(inverseProperty, inverseArgument, typeof(T));
            if (_cache.TryGetValue(key, out IEnumerable<IPersistEntity> result))
            {
                entities = result.Cast<T>();
                return true;
            }

            entities = Enumerable.Empty<T>();
            return false;
        }

        public void Add<T>(string inverseProperty, IPersistEntity inverseArgument, IEnumerable<T> entities)
            where T : IPersistEntity
        {
            var key = new CacheKey(inverseProperty, inverseArgument, typeof(T));
            _cache.Add(key, entities.Cast<IPersistEntity>());
        }

        public int Size => _cache.Count;

        public bool IsDisposed { get; private set; }

        public void Dispose()
        {
            if (IsDisposed)
                return;
            _cache.Clear();
            IsDisposed = true;
        }

        public void Clear()
        {
            _cache.Clear();
        }

        private sealed class CacheKey
        {
            private readonly string _property;
            private readonly IPersistEntity _argument;
            private readonly Type _type;

            public CacheKey(string property, IPersistEntity argument, Type type)
            {
                _property = property;
                _argument = argument;
                _type = type;
            }

            public override int GetHashCode()
            {
                return _property.GetHashCode() + _argument.EntityLabel + _type.GetHashCode();
            }

            public override bool Equals(object obj)
            {
                return obj is CacheKey key &&
                       _argument.EntityLabel == key._argument.EntityLabel && _type == key._type &&
                       string.Equals(_property, key._property, StringComparison.Ordinal);
            }
        }
    }
}
