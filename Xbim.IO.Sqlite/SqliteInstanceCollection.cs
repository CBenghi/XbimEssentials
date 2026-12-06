using System;
using System.Collections;
using System.Collections.Generic;
using System.Linq;
using Xbim.Common;
using Xbim.IO.Persistence.Cache;

namespace Xbim.IO.Sqlite
{
    /// <summary>
    /// The instances of a <see cref="SqliteModel"/>, as the Esent model's XbimInstanceCollection
    /// </summary>
    internal sealed class SqliteInstanceCollection : IEntityCollection
    {
        private readonly SqliteModel _model;

        internal SqliteInstanceCollection(SqliteModel model)
        {
            _model = model;
        }

        private EntityInstanceCache Cache => _model.Cache;

        public long Count => Cache.Count;

        public int LastLabel => Cache.HighestLabel;

        public long CountOf<T>() where T : IPersistEntity => Cache.CountOf<T>();

        public IEnumerable<T> OfType<T>() where T : IPersistEntity => Cache.OfType<T>();

        public IEnumerable<T> OfType<T>(bool activate) where T : IPersistEntity => Cache.OfType<T>(activate);

        public IEnumerable<IPersistEntity> OfType(string stringType, bool activate) => Cache.OfType(stringType, activate);

        public IEnumerable<T> Where<T>(Func<T, bool> condition) where T : IPersistEntity => Cache.Where(condition);

        public IEnumerable<T> Where<T>(Func<T, bool> condition, string inverseProperty, IPersistEntity inverseArgument) where T : IPersistEntity =>
            Cache.Where(condition, inverseProperty, inverseArgument);

        public T FirstOrDefault<T>() where T : IPersistEntity => OfType<T>().FirstOrDefault();

        public T FirstOrDefault<T>(Func<T, bool> condition) where T : IPersistEntity => Where(condition).FirstOrDefault();

        public T FirstOrDefault<T>(Func<T, bool> condition, string inverseProperty, IPersistEntity inverseArgument) where T : IPersistEntity =>
            Where(condition, inverseProperty, inverseArgument).FirstOrDefault();

        /// <summary>
        /// Returns the instance with the label; the instance is activated and, as in Esent, not cached
        /// </summary>
        public IPersistEntity this[int label] => Cache.GetInstance(label, true, true);

        public bool Contains(int entityLabel) => Cache.Contains(entityLabel);

        public bool Contains(IPersistEntity instance) => Cache.Contains(instance);

        public IEnumerable<XbimInstanceHandle> Handles() => Cache.InstanceHandles;

        public IEnumerable<XbimInstanceHandle> Handles<T>() => Cache.InstanceHandlesOfType<T>();

        public T New<T>() where T : IInstantiableEntity => (T)New(typeof(T));

        public T New<T>(Action<T> initPropertiesFunc) where T : IInstantiableEntity
        {
            var instance = New<T>();
            initPropertiesFunc?.Invoke(instance);
            return instance;
        }

        public IPersistEntity New(Type t)
        {
            var entity = Cache.CreateNew(t);
            _model.HandleEntityChange(ChangeType.New, entity, 0);
            return entity;
        }

        public IEnumerator<IPersistEntity> GetEnumerator() => Cache.EnumerateInstances().GetEnumerator();

        IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
    }
}
