using Microsoft.Data.Sqlite;
using System;
using System.Collections.Generic;
using System.Linq;
using Xbim.Common;
using Xbim.Common.Geometry;

namespace Xbim.IO.Sqlite.Geometry
{
    /// <summary>
    /// Reads the geometry of a model from a consistent snapshot: it holds a read transaction on its own
    /// connection until it is disposed. Results come in the order of the Esent indexes they replace.
    /// </summary>
    internal sealed class SqliteGeometryStoreReader : IGeometryStoreReader
    {
        private const string InstanceColumns =
            "label, ifc_type_id, product_label, style_label, shape_label, context, representation_type, transformation, bounding_box";
        private const string GeometryColumns =
            "label, ifc_shape_label, geometry_hash, reference_count, lod, format, bounding_box, shape_data";

        private readonly SqliteEntityStore _store;
        private readonly SqliteDatabaseConnection _connection;
        private readonly XbimContextRegionCollection _regionsList = new XbimContextRegionCollection();
        private readonly HashSet<int> _contextIds;
        private readonly bool _inMemory;
        private bool _disposed;

        internal SqliteGeometryStoreReader(SqliteEntityStore store)
        {
            _store = store;
            _inMemory = store.IsInMemory;
            _connection = store.Rent();
            try
            {
                // a file reads from one snapshot; in memory a held transaction would block every commit of the model
                if (!_inMemory)
                    _connection.Execute("BEGIN");
                // regions are stored as geometries with cost and reference count -1
                foreach (var regions in ReadGeometries($"SELECT {GeometryColumns} FROM shape_geometry WHERE cost = -1 AND reference_count = -1 ORDER BY label", () => new XbimRegionCollection()))
                    _regionsList.Add((XbimRegionCollection)regions);
                _contextIds = new HashSet<int>(ContextIds);
            }
            catch
            {
                Release();
                throw;
            }
        }

        public IEnumerable<XbimShapeInstance> ShapeInstances =>
            ReadInstances($"SELECT {InstanceColumns} FROM shape_instances ORDER BY context, style_label, ifc_type_id, label");

        public IEnumerable<XbimShapeInstance> ShapeInstancesOfContext(int contextId) =>
            ReadInstances($"SELECT {InstanceColumns} FROM shape_instances WHERE context = $p0 ORDER BY style_label, ifc_type_id, label", contextId);

        public IEnumerable<XbimShapeGeometry> ShapeGeometries =>
            ReadGeometries($"SELECT {GeometryColumns} FROM shape_geometry WHERE format <> {(byte)XbimGeometryType.Region} ORDER BY label", () => new XbimShapeGeometry())
                .Cast<XbimShapeGeometry>();

        public XbimShapeGeometry ShapeGeometry(int shapeGeometryLabel)
        {
            return (XbimShapeGeometry)ReadGeometries($"SELECT {GeometryColumns} FROM shape_geometry WHERE label = $p0", () => new XbimShapeGeometry(), shapeGeometryLabel)
                .FirstOrDefault() ?? new XbimShapeGeometry();
        }

        public XbimShapeGeometry ShapeGeometryOfInstance(XbimShapeInstance shapeInstance)
        {
            return ShapeGeometry(shapeInstance.ShapeGeometryLabel);
        }

        public IEnumerable<XbimShapeInstance> ShapeInstancesOfEntity(IPersistEntity entity)
        {
            return ShapeInstancesOfEntity(entity.EntityLabel);
        }

        public IEnumerable<XbimShapeInstance> ShapeInstancesOfEntity(int entityLabel)
        {
            return ReadInstances($"SELECT {InstanceColumns} FROM shape_instances WHERE product_label = $p0 ORDER BY context, style_label, ifc_type_id, label", entityLabel)
                .Where(i => _contextIds.Contains(i.RepresentationContext));
        }

        public IEnumerable<XbimShapeInstance> ShapeInstancesOfEntityType(int entityTypeId)
        {
            return ReadInstances($"SELECT {InstanceColumns} FROM shape_instances WHERE ifc_type_id = $p0 ORDER BY context, style_label, ifc_type_id, label", entityTypeId)
                .Where(i => _contextIds.Contains(i.RepresentationContext));
        }

        public IEnumerable<XbimShapeInstance> ShapeInstancesOfStyle(int styleLabel)
        {
            foreach (var context in _contextIds)
                foreach (var instance in ReadInstances($"SELECT {InstanceColumns} FROM shape_instances WHERE context = $p0 AND style_label = $p1 ORDER BY ifc_type_id, label", context, styleLabel))
                    yield return instance;
        }

        public IEnumerable<XbimShapeInstance> ShapeInstancesOfGeometry(int geometryLabel)
        {
            return ReadInstances($"SELECT {InstanceColumns} FROM shape_instances WHERE shape_label = $p0 ORDER BY context, style_label, ifc_type_id, label", geometryLabel)
                .Where(i => _contextIds.Contains(i.RepresentationContext));
        }

        public bool EntityHasShapeInstances(IPersistEntity entity)
        {
            var command = _connection.Command("SELECT 1 FROM shape_instances WHERE product_label = $p0 LIMIT 1", 1);
            command.Parameters[0].Value = entity.EntityLabel;
            return command.ExecuteScalar() != null;
        }

        public ISet<int> StyleIds
        {
            get
            {
                var styleIds = new HashSet<int>();
                foreach (var context in _contextIds)
                {
                    var command = _connection.Command("SELECT DISTINCT style_label FROM shape_instances WHERE context = $p0 AND style_label > 0", 1);
                    command.Parameters[0].Value = context;
                    using (var reader = command.ExecuteReader())
                        while (reader.Read())
                            styleIds.Add(reader.GetInt32(0));
                }
                return styleIds;
            }
        }

        public XbimContextRegionCollection ContextRegions => _regionsList;

        public IEnumerable<int> ContextIds => ContextRegions.Select(r => r.ContextLabel);

        public XbimRect3D BoundingBox(int entityLabel)
        {
            var bBox = XbimRect3D.Empty;
            foreach (var shape in ShapeInstancesOfEntity(entityLabel))
                bBox.Union(shape.BoundingBox);
            return bBox;
        }

        /// <summary>
        /// The rows of a query; in memory they are all read before the first is returned, so that no statement
        /// stays open, and holds a lock, while the caller works on them
        /// </summary>
        private IEnumerable<XbimShapeInstance> ReadInstances(string sql, params object[] parameters)
        {
            var rows = ReadInstancesStreaming(sql, parameters);
            return _inMemory ? rows.ToList() : rows;
        }

        private IEnumerable<IXbimShapeGeometryData> ReadGeometries(string sql, Func<IXbimShapeGeometryData> create, params object[] parameters)
        {
            var rows = ReadGeometriesStreaming(sql, create, parameters);
            return _inMemory ? rows.ToList() : rows;
        }

        private IEnumerable<XbimShapeInstance> ReadInstancesStreaming(string sql, object[] parameters)
        {
            // a new command each time, so that enumerations can be nested on this connection
            using (var command = CreateCommand(sql, parameters))
            using (var reader = command.ExecuteReader())
            {
                while (reader.Read())
                {
                    IXbimShapeInstanceData data = new XbimShapeInstance();
                    data.InstanceLabel = reader.GetInt32(0);
                    data.IfcTypeId = (short)reader.GetInt32(1);
                    data.IfcProductLabel = reader.GetInt32(2);
                    data.StyleLabel = reader.GetInt32(3);
                    data.ShapeGeometryLabel = reader.GetInt32(4);
                    data.RepresentationContext = reader.GetInt32(5);
                    data.RepresentationType = (byte)reader.GetInt32(6);
                    data.Transformation = reader.IsDBNull(7) ? null : (byte[])reader.GetValue(7);
                    data.BoundingBox = reader.IsDBNull(8) ? null : (byte[])reader.GetValue(8);
                    yield return (XbimShapeInstance)data;
                }
            }
        }

        private IEnumerable<IXbimShapeGeometryData> ReadGeometriesStreaming(string sql, Func<IXbimShapeGeometryData> create, object[] parameters)
        {
            using (var command = CreateCommand(sql, parameters))
            using (var reader = command.ExecuteReader())
            {
                while (reader.Read())
                {
                    var data = create();
                    data.ShapeLabel = reader.GetInt32(0);
                    data.IfcShapeLabel = reader.GetInt32(1);
                    data.GeometryHash = reader.GetInt32(2);
                    data.ReferenceCount = reader.GetInt32(3);
                    data.LOD = (byte)reader.GetInt32(4);
                    data.Format = (byte)reader.GetInt32(5);
                    data.BoundingBox = reader.IsDBNull(6) ? null : (byte[])reader.GetValue(6);
                    data.ShapeDataCompressed = reader.IsDBNull(7) ? null : (byte[])reader.GetValue(7);
                    yield return data;
                }
            }
        }

        private SqliteCommand CreateCommand(string sql, object[] parameters)
        {
            var command = _connection.Connection.CreateCommand();
            command.CommandText = sql;
            for (var i = 0; i < parameters.Length; i++)
                command.Parameters.AddWithValue("$p" + i, parameters[i]);
            return command;
        }

        private void Release()
        {
            try
            {
                if (!_inMemory)
                    _connection.Execute("COMMIT");
            }
            catch (Exception)
            {
                // no transaction to end
            }
            _store.Return(_connection);
        }

        public void Dispose()
        {
            if (_disposed)
                return;
            _disposed = true;
            Release();
        }
    }
}
