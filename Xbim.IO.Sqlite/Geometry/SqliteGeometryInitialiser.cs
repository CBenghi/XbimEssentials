using System;
using System.Collections.Generic;
using System.Linq;
using Xbim.Common.Geometry;

namespace Xbim.IO.Sqlite.Geometry
{
    /// <summary>
    /// Writes the geometry of a model, replacing the previous one, in one transaction on its own connection.
    /// Nothing is visible to readers until it commits.
    /// </summary>
    /// <remarks>
    /// In a file the rows are written as they come. In memory an open write transaction would stop every other
    /// connection from reading entities, which geometry generation needs to do: the rows are kept in memory and
    /// written in one short transaction on commit. Labels are numbered from 1 in both cases, as the tables are
    /// emptied first.
    /// </remarks>
    internal sealed class SqliteGeometryInitialiser : IGeometryStoreInitialiser
    {
        private const string InsertGeometry =
            "INSERT INTO shape_geometry (label, ifc_shape_label, geometry_hash, cost, reference_count, lod, format, bounding_box, shape_data) " +
            "VALUES ($p0, $p1, $p2, $p3, $p4, $p5, $p6, $p7, $p8)";
        private const string InsertInstance =
            "INSERT INTO shape_instances (label, ifc_type_id, product_label, style_label, shape_label, context, representation_type, transformation, bounding_box) " +
            "VALUES ($p0, $p1, $p2, $p3, $p4, $p5, $p6, $p7, $p8)";

        private readonly SqliteGeometryStore _store;
        private readonly SqliteDatabaseConnection _connection;
        private readonly bool _deferred;
        private readonly object _lock = new object();
        private readonly List<object[]> _geometries = new List<object[]>();
        private readonly List<object[]> _instances = new List<object[]>();
        private int _geometryCount;
        private int _instanceCount;
        private bool _active;
        private bool _disposed;

        internal SqliteGeometryInitialiser(SqliteGeometryStore store, SqliteDatabaseConnection connection, bool inMemory)
        {
            _store = store;
            _connection = connection;
            _deferred = inMemory;
            if (_deferred)
                return;
            try
            {
                _connection.Execute("BEGIN IMMEDIATE");
                _active = true;
                ClearTables();
            }
            catch
            {
                if (_active)
                    _connection.Execute("ROLLBACK");
                _connection.Dispose();
                throw;
            }
        }

        private void ClearTables()
        {
            _connection.Execute("DELETE FROM shape_instances");
            _connection.Execute("DELETE FROM shape_geometry");
        }

        public int AddShapeGeometry(XbimShapeGeometry shapeGeometry)
        {
            return AddGeometry(shapeGeometry);
        }

        public int AddRegions(XbimRegionCollection regions)
        {
            return AddGeometry(regions);
        }

        private int AddGeometry(IXbimShapeGeometryData geometry)
        {
            lock (_lock)
            {
                var label = ++_geometryCount;
                var row = new object[]
                {
                    label, geometry.IfcShapeLabel, geometry.GeometryHash, geometry.Cost, geometry.ReferenceCount,
                    geometry.LOD, geometry.Format, (object)geometry.BoundingBox ?? DBNull.Value,
                    (object)geometry.ShapeDataCompressed ?? DBNull.Value
                };
                if (_deferred)
                    _geometries.Add(row);
                else
                    Execute(InsertGeometry, row);
                geometry.ShapeLabel = label;
                return label;
            }
        }

        public int AddShapeInstance(XbimShapeInstance shapeInstance, int geometryId)
        {
            lock (_lock)
            {
                var label = ++_instanceCount;
                shapeInstance.ShapeGeometryLabel = geometryId;
                IXbimShapeInstanceData data = shapeInstance;
                var row = new object[]
                {
                    label, data.IfcTypeId, data.IfcProductLabel, data.StyleLabel, data.ShapeGeometryLabel,
                    data.RepresentationContext, data.RepresentationType, (object)data.Transformation ?? DBNull.Value,
                    (object)data.BoundingBox ?? DBNull.Value
                };
                if (_deferred)
                    _instances.Add(row);
                else
                    Execute(InsertInstance, row);
                data.InstanceLabel = label;
                return label;
            }
        }

        private void Execute(string sql, object[] values)
        {
            var command = _connection.Command(sql, values.Length);
            for (var i = 0; i < values.Length; i++)
                command.Parameters[i].Value = values[i];
            command.ExecuteNonQuery();
        }

        /// <summary>
        /// Sets the reference count of each geometry to the number of its instances, and its cost to that count
        /// times its size, as Esent does
        /// </summary>
        internal void UpdateReferenceCounts()
        {
            lock (_lock)
            {
                if (_deferred)
                {
                    // instance rows hold the geometry label at index 4; geometry rows hold the cost at 3 and the count at 4
                    var counts = _instances.GroupBy(i => (int)i[4]).ToDictionary(g => g.Key, g => g.Count());
                    foreach (var geometry in _geometries)
                    {
                        if (!counts.TryGetValue((int)geometry[0], out var count))
                            continue;
                        geometry[3] = (int)geometry[3] * count;
                        geometry[4] = count;
                    }
                    return;
                }

                var stored = new List<KeyValuePair<int, int>>();
                using (var reader = _connection.Command("SELECT shape_label, count(*) FROM shape_instances GROUP BY shape_label").ExecuteReader())
                    while (reader.Read())
                        stored.Add(new KeyValuePair<int, int>(reader.GetInt32(0), reader.GetInt32(1)));
                var update = _connection.Command("UPDATE shape_geometry SET cost = cost * $p1, reference_count = $p1 WHERE label = $p0", 2);
                foreach (var count in stored)
                {
                    update.Parameters[0].Value = count.Key;
                    update.Parameters[1].Value = count.Value;
                    update.ExecuteNonQuery();
                }
            }
        }

        internal void CommitWork()
        {
            lock (_lock)
            {
                if (_deferred)
                {
                    _connection.Execute("BEGIN IMMEDIATE");
                    _active = true;
                    ClearTables();
                    foreach (var row in _geometries)
                        Execute(InsertGeometry, row);
                    foreach (var row in _instances)
                        Execute(InsertInstance, row);
                    _geometries.Clear();
                    _instances.Clear();
                }
                _connection.Execute("COMMIT");
                _active = false;
            }
        }

        void IGeometryStoreInitialiser.Commit()
        {
            _store.EndInit(this);
        }

        public void Dispose()
        {
            if (_disposed)
                return;
            _disposed = true;
            try
            {
                if (_active)
                    _connection.Execute("ROLLBACK");
                _active = false;
                _geometries.Clear();
                _instances.Clear();
            }
            finally
            {
                _connection.Dispose();
                _store.Abandon(this);
            }
        }
    }
}
