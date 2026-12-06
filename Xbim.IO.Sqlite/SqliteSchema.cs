namespace Xbim.IO.Sqlite
{
    /// <summary>
    /// The tables of an .xbimp database. They follow the Esent tables: entities as binary blobs keyed by label, an
    /// index of the entities that reference others through indexed attributes, and the shape geometry tables.
    /// </summary>
    /// <remarks>The format may change freely until the first public release, when the contents of the metadata
    /// table and the versioning rules are decided (see docs/design/sqlite-persistence.md)</remarks>
    internal static class SqliteSchema
    {
        internal const string HeaderKey = "header";
        internal const string SchemaVersionKey = "schema_version";

        /// <summary>
        /// Written by the Esent converter: what identifies the .xbim the file was converted from (its name, size and
        /// last write time), so that a later conversion can tell whether the file is still current
        /// </summary>
        internal const string SourceSignatureKey = "source_signature";

        /// <summary>
        /// Provisional; see the remarks
        /// </summary>
        internal const string SchemaVersion = "0.1";

        internal const string CreateTables = @"
CREATE TABLE metadata (name TEXT PRIMARY KEY, value BLOB);
CREATE TABLE entities (label INTEGER PRIMARY KEY, type_id INTEGER NOT NULL, data BLOB);
CREATE INDEX entities_by_type ON entities (type_id, label);
CREATE TABLE entity_index (type_id INTEGER NOT NULL, key INTEGER NOT NULL, label INTEGER NOT NULL,
    PRIMARY KEY (type_id, key, label)) WITHOUT ROWID;
CREATE TABLE shape_geometry (label INTEGER PRIMARY KEY, ifc_shape_label INTEGER NOT NULL, geometry_hash INTEGER NOT NULL,
    cost INTEGER NOT NULL, reference_count INTEGER NOT NULL, lod INTEGER NOT NULL, format INTEGER NOT NULL,
    bounding_box BLOB, shape_data BLOB);
CREATE INDEX shape_geometry_by_cost ON shape_geometry (cost DESC, reference_count, label);
CREATE TABLE shape_instances (label INTEGER PRIMARY KEY, ifc_type_id INTEGER NOT NULL, product_label INTEGER NOT NULL,
    style_label INTEGER NOT NULL, shape_label INTEGER NOT NULL, context INTEGER NOT NULL, representation_type INTEGER NOT NULL,
    transformation BLOB, bounding_box BLOB);
CREATE INDEX shape_instances_by_context ON shape_instances (context, style_label, ifc_type_id, label);
CREATE INDEX shape_instances_by_product ON shape_instances (product_label);
CREATE INDEX shape_instances_by_type ON shape_instances (ifc_type_id);
CREATE INDEX shape_instances_by_shape ON shape_instances (shape_label);
";
    }
}
