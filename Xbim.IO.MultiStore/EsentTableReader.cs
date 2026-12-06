using Microsoft.Isam.Esent.Interop;
using System;
using System.Collections.Generic;
using Xbim.IO.Esent;

namespace Xbim.IO.MultiStore
{
    /// <summary>
    /// Reads the tables of an open Esent model as they are stored, in its own session and read-only transaction,
    /// so that every table is read from the same committed state. The table and column names are those of the
    /// Esent cursors (<c>EsentEntityCursor</c>, <c>EsentShapeGeometryCursor</c>, <c>EsentShapeInstanceCursor</c>).
    /// </summary>
    internal sealed class EsentTableReader : IDisposable
    {
        internal const string MetadataTable = "MetaData";
        internal const string EntityTable = "IfcEntities";
        internal const string IndexTable = "IfcEntitiesIndex";
        internal const string ShapeGeometryTable = "ShapeGeometry";
        internal const string ShapeInstanceTable = "ShapeInstances";
        internal const string OldGeometryTable = "Geometry";

        private readonly Session _session;
        private readonly JET_DBID _database;
        private bool _inTransaction;
        private bool _disposed;

        internal EsentTableReader(EsentModel model)
        {
            _session = new Session(model.Cache.JetInstance);
            try
            {
                Api.JetOpenDatabase(_session, model.DatabaseName, string.Empty, out _database, OpenDatabaseGrbit.ReadOnly);
                Api.JetBeginTransaction2(_session, BeginTransactionGrbit.ReadOnly);
                _inTransaction = true;
            }
            catch
            {
                _session.Dispose();
                throw;
            }
        }

        internal bool HasTable(string name)
        {
            if (!Api.TryOpenTable(_session, _database, name, OpenTableGrbit.ReadOnly, out var table))
                return false;
            Api.JetCloseTable(_session, table);
            return true;
        }

        /// <summary>
        /// The number of rows of a table, 0 if it doesn't exist. It counts the rows of the current index, which is
        /// quick next to reading them.
        /// </summary>
        internal long RowCount(string name)
        {
            if (!Api.TryOpenTable(_session, _database, name, OpenTableGrbit.ReadOnly, out var table))
                return 0;
            try
            {
                if (!Api.TryMoveFirst(_session, table))
                    return 0;
                Api.JetIndexRecordCount(_session, table, out var count, 0);
                return count;
            }
            finally
            {
                Api.JetCloseTable(_session, table);
            }
        }

        /// <summary>
        /// The STEP header in its binary form, or null if the model has none
        /// </summary>
        internal byte[] ReadHeader()
        {
            byte[] header = null;
            WithTable(MetadataTable, table =>
            {
                if (Api.TryMoveFirst(_session, table))
                    header = Api.RetrieveColumn(_session, table, Api.GetTableColumnid(_session, table, "IfcHeader"));
            });
            return header;
        }

        internal IEnumerable<EntityRow> Entities()
        {
            JET_COLUMNID label = default, type = default, data = default;
            return Rows(EntityTable,
                table =>
                {
                    label = Api.GetTableColumnid(_session, table, "EntityLabel");
                    type = Api.GetTableColumnid(_session, table, "IfcType");
                    data = Api.GetTableColumnid(_session, table, "EntityData");
                },
                table => new EntityRow(
                    Api.RetrieveColumnAsInt32(_session, table, label).GetValueOrDefault(),
                    Api.RetrieveColumnAsInt16(_session, table, type),
                    Api.RetrieveColumn(_session, table, data)));
        }

        internal IEnumerable<IndexRow> IndexKeys()
        {
            JET_COLUMNID type = default, key = default, label = default;
            return Rows(IndexTable,
                table =>
                {
                    type = Api.GetTableColumnid(_session, table, "IfcType");
                    key = Api.GetTableColumnid(_session, table, "SecondaryKey");
                    label = Api.GetTableColumnid(_session, table, "EntityLabel");
                },
                table => new IndexRow(
                    Api.RetrieveColumnAsInt16(_session, table, type).GetValueOrDefault(),
                    Api.RetrieveColumnAsInt32(_session, table, key).GetValueOrDefault(),
                    Api.RetrieveColumnAsInt32(_session, table, label).GetValueOrDefault()));
        }

        internal IEnumerable<ShapeGeometryRow> ShapeGeometries()
        {
            var c = new JET_COLUMNID[9];
            return Rows(ShapeGeometryTable,
                table => Columns(table, c, "ShapeGeomLabel", "ShapeGeomIfcLabel", "ShapeGeomHash", "ShapeGeomCost",
                    "ShapeGeomReferenceCount", "ShapeGeomLOD", "ShapeGeomFormat", "BoundingBox", "ShapeGeomData"),
                table => new ShapeGeometryRow(
                    Int(table, c[0]), Int(table, c[1]), Int(table, c[2]), Int(table, c[3]), Int(table, c[4]),
                    Byte(table, c[5]), Byte(table, c[6]),
                    Api.RetrieveColumn(_session, table, c[7]), Api.RetrieveColumn(_session, table, c[8])));
        }

        internal IEnumerable<ShapeInstanceRow> ShapeInstances()
        {
            var c = new JET_COLUMNID[9];
            return Rows(ShapeInstanceTable,
                table => Columns(table, c, "InstanceLabel", "IfcTypeId", "IfcProductLabel", "StyleLabel", "ShapeLabel",
                    "RepresentationContext", "ShapeGeomRepType", "Transformation", "BoundingBox"),
                table => new ShapeInstanceRow(
                    Int(table, c[0]), Api.RetrieveColumnAsInt16(_session, table, c[1]).GetValueOrDefault(),
                    Int(table, c[2]), Int(table, c[3]), Int(table, c[4]), Int(table, c[5]), Byte(table, c[6]),
                    Api.RetrieveColumn(_session, table, c[7]), Api.RetrieveColumn(_session, table, c[8])));
        }

        private void Columns(JET_TABLEID table, JET_COLUMNID[] columns, params string[] names)
        {
            for (var i = 0; i < names.Length; i++)
                columns[i] = Api.GetTableColumnid(_session, table, names[i]);
        }

        private int Int(JET_TABLEID table, JET_COLUMNID column) =>
            Api.RetrieveColumnAsInt32(_session, table, column).GetValueOrDefault();

        private byte Byte(JET_TABLEID table, JET_COLUMNID column) =>
            Api.RetrieveColumnAsByte(_session, table, column).GetValueOrDefault();

        /// <summary>
        /// The rows of a table in the order of its primary index
        /// </summary>
        private IEnumerable<T> Rows<T>(string tableName, Action<JET_TABLEID> init, Func<JET_TABLEID, T> read)
        {
            Api.JetOpenTable(_session, _database, tableName, null, 0, OpenTableGrbit.ReadOnly | OpenTableGrbit.Sequential, out var table);
            try
            {
                init(table);
                if (!Api.TryMoveFirst(_session, table))
                    yield break;
                do
                    yield return read(table);
                while (Api.TryMoveNext(_session, table));
            }
            finally
            {
                Api.JetCloseTable(_session, table);
            }
        }

        private void WithTable(string tableName, Action<JET_TABLEID> action)
        {
            Api.JetOpenTable(_session, _database, tableName, null, 0, OpenTableGrbit.ReadOnly, out var table);
            try
            {
                action(table);
            }
            finally
            {
                Api.JetCloseTable(_session, table);
            }
        }

        public void Dispose()
        {
            if (_disposed)
                return;
            _disposed = true;
            try
            {
                if (_inTransaction)
                    Api.JetRollback(_session, RollbackTransactionGrbit.None);
                Api.JetCloseDatabase(_session, _database, CloseDatabaseGrbit.None);
            }
            finally
            {
                _session.Dispose();
            }
        }

        internal readonly struct EntityRow
        {
            internal EntityRow(int label, short? typeId, byte[] data)
            {
                Label = label;
                TypeId = typeId;
                Data = data;
            }

            internal int Label { get; }
            internal short? TypeId { get; }
            internal byte[] Data { get; }
        }

        internal readonly struct IndexRow
        {
            internal IndexRow(short typeId, int key, int label)
            {
                TypeId = typeId;
                Key = key;
                Label = label;
            }

            internal short TypeId { get; }
            internal int Key { get; }
            internal int Label { get; }
        }

        internal readonly struct ShapeGeometryRow
        {
            internal ShapeGeometryRow(int label, int ifcShapeLabel, int geometryHash, int cost, int referenceCount, byte lod,
                byte format, byte[] boundingBox, byte[] shapeData)
            {
                Label = label;
                IfcShapeLabel = ifcShapeLabel;
                GeometryHash = geometryHash;
                Cost = cost;
                ReferenceCount = referenceCount;
                Lod = lod;
                Format = format;
                BoundingBox = boundingBox;
                ShapeData = shapeData;
            }

            internal int Label { get; }
            internal int IfcShapeLabel { get; }
            internal int GeometryHash { get; }
            internal int Cost { get; }
            internal int ReferenceCount { get; }
            internal byte Lod { get; }
            internal byte Format { get; }
            internal byte[] BoundingBox { get; }
            internal byte[] ShapeData { get; }
        }

        internal readonly struct ShapeInstanceRow
        {
            internal ShapeInstanceRow(int label, short ifcTypeId, int productLabel, int styleLabel, int shapeLabel, int context,
                byte representationType, byte[] transformation, byte[] boundingBox)
            {
                Label = label;
                IfcTypeId = ifcTypeId;
                ProductLabel = productLabel;
                StyleLabel = styleLabel;
                ShapeLabel = shapeLabel;
                Context = context;
                RepresentationType = representationType;
                Transformation = transformation;
                BoundingBox = boundingBox;
            }

            internal int Label { get; }
            internal short IfcTypeId { get; }
            internal int ProductLabel { get; }
            internal int StyleLabel { get; }
            internal int ShapeLabel { get; }
            internal int Context { get; }
            internal byte RepresentationType { get; }
            internal byte[] Transformation { get; }
            internal byte[] BoundingBox { get; }
        }
    }
}
