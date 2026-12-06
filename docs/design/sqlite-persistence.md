# XbimEssentials: SQLite persistence alongside Esent — design proposal

Dec 1, 2026 · @Claudio · updated Dec 3, 2026 (see Decisions)

## Summary

Proposal: add a second persistent model, `Xbim.IO.Sqlite`, built behind the existing `IModelProvider` / `IModel` seams, and make it available **in parallel with Esent** for anyone who prefers it. Esent is not being replaced: it stays the default on Windows, keeps its current behaviour and remains fully supported. SQLite is opt-in, per application, through DI.

Today the only persistent store is `Xbim.IO.Esent` (about 11,000 lines in this repo), and it runs only on Windows. On every other OS, `IfcStore` silently falls back to `MemoryModel`, so large IFC files must fit in RAM and nothing can be saved as `.xbim`. A SQLite-backed model closes that gap on Linux, macOS and, with an in-memory storage mode, in environments with no filesystem access at all, such as a browser WebAssembly (WASM) runtime.

The new layer keeps the same shape as Esent: entities stored as binary blobs keyed by label, a secondary index for indexed classes, and separate geometry tables. It can run against a file on disk or against an in-memory database, and can move between the two at runtime: an `.xbimp` stream can be loaded straight into memory, and an in-memory model can be written back out to a stream, without temporary files.

Based on the `develop` branch at commit `0176a69` (the pipeline builds version 6.1).

**Goals**

1. A SQLite persistent model that users can choose instead of Esent, on any OS.
2. No behaviour change for existing Esent users: same defaults, same files, and existing code keeps compiling and running unchanged. New public APIs may be added (see compatibility rules).
3. An optional memory-backed SQLite mode that can be filled from, and saved to, a `Stream`, for hosts without filesystem access (WASM, sandboxed functions).

**Non-goals (for now)**

- Deprecating, freezing or removing Esent.
- Changing `IfcStore`'s default provider on any platform.
- Reading Esent `.xbim` files on non-Windows platforms.

## How persistence works today

Every persistent path goes through one class: `PersistedEntityInstanceCache` (2,724 lines). It owns the Esent session, the cursor pools, the STEP import and the binary entity format. The provider layer above it is already pluggable through DI.

| Component | Where | Role |
| --- | --- | --- |
| `IfcStore` | `Xbim.Ifc/IfcStore.cs` | Facade. Its static constructor registers `AddHeuristicModel()` on Windows and `AddMemoryModel()` elsewhere |
| `IModelProvider` | `Xbim.Common/IModelProvider.cs` | Seam: `Create`, `Open(stream \| path)`, `Persist`, `Close`, `GetXbimSchemaVersion`, `GetLocation`, `Capabilities` |
| `HeuristicModelProvider` | `Xbim.IO.Esent` | Uses `MemoryModel` below `DefaultIfcDatabaseSizeThreshHoldMb` (100 MB), `EsentModel` above it or for `.xbim` |
| `EsentModel` | `Xbim.IO.Esent/Esent/EsentModel.cs` (1,324 lines) | `IModel`, `IFederatedModel`; transactions, federation (`IsFederation` also recognises the `.xbimf` extension) |
| `PersistedEntityInstanceCache` | same folder | Engine setup, import (`ImportStep`, `ImportZip`, `ImportIfcXml`), `OfType`, `Where`, `SaveAs`, activation |
| `P21ToIndexParser` | `Esent/XbimP21Indexer.cs` | Streams STEP into the entity table without building objects |
| `PersistEntityExtensions` | `Xbim.IO.Esent/IPersistEntityExtensions.cs` | Custom binary format: `WriteEntity` / `ReadEntityProperties` |
| `EsentGeometryStore` | `Esent/EsentGeometryStore.cs` | `IGeometryStore` over the shape tables |
| `MemoryModel` / `StepModel` | `Xbim.IO.MemoryModel`, `Xbim.Common/Model` | In-RAM alternative with `InMemoryGeometryStore` |

**Tables in an `.xbim` file**

- `IfcEntities`: `EntityLabel` (int, primary index), `IfcType` (short type id), `EntityData` (long binary), `IsIndexedClass` (bit).
- `IfcEntitiesIndex`: `IfcType`, `SecondaryKey`, `EntityLabel`, one composite primary index. It serves `OfType<T>` and the inverse lookups behind `Where(…, inverseProperty, …)` for attributes marked `IsIndexed` in `ExpressType`.
- `ShapeGeometry` and `ShapeInstances`: geometry with indexes by product, product type and shape label, plus the older `Geometry` table. A `MetaData` table holds globals such as the header.

**Engine settings hard-coded in `PersistedEntityInstanceCache`:** 4 KB pages, a fixed 128 MB cache and `MaxInstances = 128` open models per process (static constructor); `MaxSessions = 512` per instance (`CreateInstance`); and pools of 32 cached entity and 32 cached geometry cursors (constants).

## Why add a SQLite option

Esent works well for Windows desktop and server users, and they keep it. The case for a second engine is about the hosts Esent can't serve, and about files that have to move between Windows versions. Since v6 targets `net8.0` and `net10.0`, users on Linux containers, macOS, cloud functions and browser WASM are a natural audience, and today they get no persistent model at all. The code shows where Esent's limits bite; points 1, 2 and 4 affect those hosts most, and points 3 and 5 affect Windows users too:

1. **Windows only.** `EsentModel`'s constructor throws `NotSupportedException` on other OSes (`EsentModel.cs` line 122). `HeuristicModelProvider` checks `IsEsentSupported()` and `IfcStore` registers `MemoryModel` there instead, so a large IFC file must fit entirely in RAM as fully built objects, and `.xbim` files can't be opened.
2. **Path-bound.** Esent has to work on a file on disk. Opening an `.xbim` from a stream means writing a temporary copy first (see the `IfcStore.Open(Stream, …)` remarks). Hosts with no writable filesystem can't use it at all.
3. **Process-wide settings.** Page size, cache size and instance limits are static `SystemParameters` fixed when the type loads. Two components in one process can't tune them separately.
4. **Recovery needs a Windows tool.** After a dirty shutdown the cache tries a repair by running `EsentUtl.exe` (`PersistedEntityInstanceCache.cs` line 489), which fails in sandboxed hosts.
5. **Files are tied to the Windows version that wrote them.** The engine is part of Windows, and by default (`EngineFormatVersion.Default`) new files use the format of the installed engine. A file written on a newer Windows may therefore not open on an older one: `EsentVersionCompatibilityTests` skips `win11-unconstrained.xbim` on Windows 10. Since #648–#650, applications can write an older format with `AddEsentModel(c => c.SetFormat(…))`, but this is opt-in, has to be chosen when the file is written, and doesn't make existing newer files readable on older systems. It is also a process-wide engine parameter. Files that travel the other way, from older to newer Windows, are covered by test files from Windows 10 and 11. With SQLite the engine ships with the application instead of the OS, and its file format is stable and documented across versions.

Points 1 to 4 are reasons to offer an alternative where Esent can't go, or where a user prefers a portable format. Point 5 is also a reason for Windows users to choose SQLite when files are exchanged or archived across Windows versions. The choice stays opt-in.

## Requirements

The new layer must be an `IModel` that passes the existing Esent test suite (24 test files reference `EsentModel` or `HeuristicModel`), run against both engines. For now it is built and tested on Windows only: Linux, macOS and WASM shape the architectural choices below, but are not supported or tested until a later decision (see Long-term roadmap).

**Functional**

- Implement `IModel`, `IFederatedModel` and `IModelProvider`, and register through `AddXbimToolkit(opt => opt.AddSqliteModel())`.
- Same import paths: STEP, IfcZip and IfcXml, streamed without building every object in memory.
- Same query surface: `Instances[label]`, `OfType<T>`, `CountOf<T>`, `Any<T>`, and the indexed inverse lookups behind `Where`.
- Lazy activation: entities load their properties on first access, as `Activate` does today.
- Transactions with commit and rollback, matching `XbimReadWriteTransaction`.
- A full `IGeometryStore` (`BeginInit`, `BeginRead`, `IsEmpty`) so `Xbim.Geometry` works unchanged.
- `SaveAs` to IFC, IfcXml, IfcZip and the SQLite `.xbimp` format.
- Two storage modes, chosen per model:
  - **File** (default): a SQLite file on disk, WAL journal.
  - **Memory** (option): an in-memory SQLite database, no filesystem access at any point.
- Stream round-trip in memory mode: open an `.xbimp` from any readable `Stream` straight into memory, and save the in-memory database to any writable `Stream`, with no temporary file.
- Saving a memory-backed model to a file (`SaveAs(path)`) while it stays in memory. Switching an open model between file and memory without reopening it (live conversion) is not in the first release; see Long-term roadmap.

**Non-functional**

- Coexistence: `Xbim.IO.Esent` and `Xbim.IO.Sqlite` can be referenced by the same application, and both can be open in the same process.
- No change to Esent's behaviour or defaults as a result of this work. Public API changes are allowed when they are additive (new types, members, overloads, enum values), so existing code keeps compiling and behaves the same.
- Native binaries shipped in the NuGet package for win, linux and osx on x64 and arm64, plus `browser-wasm`.
- Settings per model, set through `IOptions`, not static state.
- Crash-safe in file mode: an interrupted write leaves a readable file, with no external repair tool.
- Import and query speed measured against Esent and `MemoryModel` on the same benchmark files, and documented so that users choosing SQLite know the trade-off. There is no threshold versus Esent: SQLite is an architectural choice for users who need portability, streams or cross-version files, and its speed doesn't gate the work.
- File compatibility across OS versions: an `.xbimp` written on any supported OS version opens on every other one, in either direction, because the SQLite version comes from the package and not from the OS. The schema uses only SQLite features available in the oldest version we support, and the `metadata` table records a schema version.
- A single file per model, so an `.xbimp` is as easy to copy and share as an `.xbim`.

## Candidate storage engines

Recommendation: SQLite through `Microsoft.Data.Sqlite`. It is the only candidate that is a single file, ordered and indexed, crash-safe, shipped with native binaries for every target by Microsoft itself, **and** able to run the same database either on disk or entirely in memory, with built-in APIs to copy between the two. That last point decides it for the WASM goal.

| Engine (.NET package) | Layout on disk | Ordered keys + secondary index | Native binaries | In-memory / stream mode | Fit for `.xbim` | Main risk |
| --- | --- | --- | --- | --- | --- | --- |
| SQLite ([Microsoft.Data.Sqlite](https://www.nuget.org/packages/Microsoft.Data.Sqlite/) 11.0.0) | One file + WAL | Yes: B-tree tables and indexes, SQL | Bundled via `SQLitePCLRaw.bundle_e_sqlite3`, including a `browser-wasm` build | Yes: `:memory:` databases, online backup API, serialize / deserialize | High: maps 1:1 to today's tables | Per-row overhead in tight loops; needs prepared statements and batched transactions |
| LMDB ([LightningDB](https://www.nuget.org/packages/LightningDB) 0.23.1) | One memory-mapped file + lock file | Yes: sorted keys, `DuplicatesSort` for multi-value indexes | Bundled, including iOS | No: needs a memory-mapped file | High for reads, medium overall | One writer at a time; map size set up front; indexes built by hand; no WASM story |
| RocksDB ([RocksDB](https://www.nuget.org/packages/RocksDB) 11.12) | A directory of SST and log files | Yes: sorted keys; indexes by hand | Bundled for Linux, Windows, macOS | Partial (memory env), not exposed in .NET bindings | Medium: a folder breaks the single-file `.xbim` | Large native dependency, 64-bit only, tuning-heavy |
| FASTER / Tsavorite ([Garnet](https://microsoft.github.io/garnet/docs/dev/tsavorite/intro)) | Log + checkpoint files | No: hash index, no range scans | Pure managed | Yes | Low: `OfType<T>` needs range scans by type | Development has moved into Garnet's fork |
| LiteDB | One file | Yes: document indexes | Pure managed | Yes (`MemoryStream`) | Medium | Document model and BSON overhead don't match the existing binary entity blobs |

LMDB remains a candidate for a later, read-optimised provider, but it can't meet the memory/stream requirement, so it is no longer the fallback for this proposal.

## Proposed architecture

The guiding rule is **don't destabilise Esent**. SQLite is added next to Esent and shares only the import and binary-format code. `PersistedEntityInstanceCache` is not restructured: it changes only to implement the small interfaces that the shared code needs, and the existing Esent tests guard that change.

```mermaid
flowchart TB
    App["Application / IfcStore"]
    DI["AddXbimToolkit(opt => ...)"]
    App --> DI
    DI -->|"AddHeuristicModel() (default, Windows)"| HP["HeuristicModelProvider"]
    DI -->|"AddSqliteModel() (opt-in, any OS)"| SP["SqliteModelProvider"]
    HP --> MM["MemoryModel"]
    HP --> EM["EsentModel (unchanged)"]
    SP --> SM["SqliteModel"]
    EM --> EC["PersistedEntityInstanceCache (same behaviour)"]
    SM --> SC["SqliteEntityInstanceCache (neutral core + SQLite adapter)"]
    EC --> Core["Shared core (Xbim.IO.MemoryModel, namespace Xbim.IO.Persistence): binary entity format, P21 indexer"]
    SC --> Core
    EC --> ESE[("Esent .xbim")]
    SC --> F[("SQLite .xbimp")]
    SC --> MEM[("SQLite :memory:")]
    F <-->|"backup API"| MEM
    MEM <-->|"serialize / deserialize"| S["Stream"]
```

Only the bottom layers know which engine is in use. Above them, `IfcStore` changes only to recognise the new file extension.

**1. Extract a shared core behind small interfaces, leave the Esent cache's logic alone**

The import and binary-format code is not engine-neutral today, so it can't simply be moved:

- `P21ToIndexParser` takes an `EsentEntityCursor` and a `PersistedEntityInstanceCache` in its constructor, and creates `new EsentModel()` only to build an empty `StepFileHeader`. That constructor throws on any OS other than Windows.
- `ReadEntityProperties` (in `IPersistEntityExtensions.cs`) takes a `PersistedEntityInstanceCache`, and the file imports `Xbim.IO.Esent`. `WriteEntity` has no Esent dependency.
- `StepForwardReference` is already neutral (`Xbim.IO.Step21.Parser`) and is a plain move.

Phase 1 therefore introduces two internal interfaces: an entity sink for the indexer (`AddEntity`, `WriteHeader`, `BeginTransaction`), and the cache services that `ReadEntityProperties` uses. `EsentEntityCursor` and `PersistedEntityInstanceCache` implement them by delegating to their existing methods, with no change in behaviour, and the header is built with a model-neutral constructor. The existing Esent tests confirm nothing changed.

The indexer also needs a synchronous mode. Today the parser fills a bounded `BlockingCollection` that a background task drains (plus a second one when caching). That pipeline needs a second thread, so it isn't expected to work on single-threaded hosts such as browser WASM; phase 0 confirms this. The threaded mode stays the default; the synchronous mode is chosen when threads aren't available.

The shared core must not depend on `Xbim.IO.Esent` or ManagedEsent, so that a WASM app referencing `Xbim.IO.Sqlite` doesn't pull them in.

**Where the shared core lives.** No new package for now: the shared code goes into `Xbim.IO.MemoryModel`, so third-party applications deploy the same set of xbim packages as today.

| Candidate | New dependencies | Fit |
| --- | --- | --- |
| **`Xbim.IO.MemoryModel` (chosen)** | None. Esent already references it, for the IfcXml readers and the `MemoryModel` fallback. SQLite needs it for the same reasons | It is already the IO assembly that both engines share (`BaseModelProvider`, `Xbim.IO.Xml`). Its name no longer describes everything in it |
| `Xbim.Common` | None | Possible, since the code needs only types from `Xbim.Common`. But every consumer and every schema assembly references it, so persistence code would spread to applications that never persist |
| `Xbim.IO.Esent` | — | Ruled out: SQLite would depend on ManagedEsent |
| `Xbim.IO.Sqlite` | — | Ruled out: Esent would depend on SQLite |

The code keeps the boundary so that the decision can be revisited:

- **Namespace and folder:** all shared code is in namespace `Xbim.IO.Persistence` (sub-namespaces as needed), in folder `Xbim.IO.MemoryModel/Persistence`.
- **Dependencies:** code in `Xbim.IO.Persistence` uses only `Xbim.Common` and the IfcXml readers in `Xbim.IO.Xml`, never `MemoryModel` itself. Moving the folder into its own package later is then a file move.
- **Visibility:** new shared types are `internal`, exposed to `Xbim.IO.Esent` and `Xbim.IO.Sqlite` with `InternalsVisibleTo`. A later split then breaks no public API, and making a type public stays a possible addition.
- **Existing public types:** `PersistEntityExtensions`, `StepForwardReference`, `P21ToIndexParser`, `P21ParseAction` and `IndexPropertyValue` were public in `Xbim.IO.Esent`. Each one either stays in `Xbim.IO.Esent` and delegates to the shared code, or moves with its namespace unchanged and a `[TypeForwardedTo]` left in `Xbim.IO.Esent`, so that applications compiled against the old assembly keep working.

- The SQLite implementation is split in two: a database-neutral cache core (activation, caching, change tracking, `OfType` / `Where` / `CountOf`, import orchestration, `SaveAs`), and a thin SQLite adapter (connections, SQL, transactions, geometry tables, engine options). The core sees only a small internal `IEntityStore` interface. `SqliteEntityInstanceCache` is the core combined with the SQLite adapter.
- `IEntityStore` works on sets rather than rows, so that SQLite can use set-based queries: `Get(labels)`, `Put(label, typeId, bytes, indexKeys)`, `Scan(typeIds)`, `Lookup(typeIds, key)`, `Count(typeIds)`, `BeginTransaction()`. It has no cursor operations such as "move next".
- **Performance takes priority over neutrality.** The neutral core is kept as long as it doesn't noticeably slow SQLite down, judged from the Phase 0 comparison; no fixed threshold is set. Phase 0 compares import, activation and `OfType` through `IEntityStore` with direct SQLite calls. Where the interface adds a noticeable cost, the adapter gets a SQLite-specific path for that operation.
- Esent stays on `PersistedEntityInstanceCache` and shares only the Phase 1 pieces. Moving Esent onto the core is a separate decision after the public release, to be taken only if it proves beneficial. It would add an Esent adapter, with `PersistedEntityInstanceCache` kept as a wrapper so that legacy code keeps working, and would require the Esent tests to pass unchanged and no benchmark regression.

**2. SQLite schema** (same shape as today's tables)

```sql
CREATE TABLE entities (label INTEGER PRIMARY KEY, type_id INTEGER NOT NULL, data BLOB);
CREATE INDEX entities_by_type ON entities (type_id, label);
CREATE TABLE entity_index (type_id INTEGER, key INTEGER, label INTEGER, PRIMARY KEY (type_id, key, label)) WITHOUT ROWID;
CREATE TABLE metadata (name TEXT PRIMARY KEY, value BLOB);  -- contents and schema versioning decided in the Finally stage, before the first public release
-- shape_geometry and shape_instances mirror EsentShapeGeometryCursor / EsentShapeInstanceCursor,
-- with indexes on (context, style, type, label), product, type and shape label
```

Two differences from the Esent tables, found while porting. `entities_by_type` covers every type, so the `IsIndexedClass` flag and Esent's per-type `-1` rows in the index table aren't needed; `entity_index` holds only real keys. `data` may be null, as in Esent, for an entity created in a transaction before its properties are written.

`label INTEGER PRIMARY KEY` makes the label the SQLite row id, so a lookup by label is a single B-tree search, the same cost as Esent's primary index. The schema is identical in file and memory mode, which is what makes conversion between them a byte copy rather than an export.

**3. Storage modes and streams**

All database access goes through one connection owner inside the SQLite adapter. Because nothing else holds a connection, a later release could swap the database underneath an open model (live conversion, see Long-term roadmap). The first release only moves content between file and memory through streams and export, which needs no swap.

| Operation | Mechanism | Notes |
| --- | --- | --- |
| Open `.xbimp` from a `Stream` into memory | Read the stream into a buffer, then `sqlite3_deserialize` into a `:memory:` connection | No temp file. Peak memory briefly ≈ 2× file size while the buffer is handed over; a chunked loader can lower that later |
| Save an in-memory model to a `Stream` | `sqlite3_serialize`, then write the bytes to the stream | Taken inside a read transaction, so it's a consistent snapshot |
| Save an in-memory model to a file | `SqliteConnection.BackupDatabase` from memory to a new file connection | Export only: the model stays in memory. Gives "work in memory, save when done" |
| Open an `.xbimp` file directly | Normal file connection, WAL | Default where a filesystem exists |

The `Stream` entry points are what a WASM host needs: the browser hands over bytes (a fetched file, an upload, an IndexedDB or OPFS blob through JS interop) and gets bytes back on save. The model itself never sees a path. The toolkit stops at the `Stream` boundary for now: reading and writing browser storage is left to the host application. Helpers for browser storage are on the long-term roadmap.

Memory mode is an option, not a replacement for `MemoryModel`. Its purpose is to open and save prepared `.xbimp` models, including their geometry, on hosts without a filesystem: opening one needs no STEP parsing, and entities and geometry travel in one stream. For an IFC file that fits in memory and only needs to be loaded and queried, `MemoryModel` is likely the better choice: its objects already exist, it needs no native library, and a raw IFC still has to be imported before SQLite can use it.

Memory mode may also use less RAM, because entities stay as blobs and are activated lazily, but that depends on usage. With caching on, activated entities are retained as they are in Esent's cache, so an application that visits every entity holds both the blobs and the objects. Phase 0 measures this.

The serialize / deserialize calls are exposed by `SQLitePCLRaw` rather than by `Microsoft.Data.Sqlite`'s public API; the cache calls them through the connection's raw `Handle`. Phase 0 confirms they are available in the bundled native builds for every target, including `browser-wasm`.

**4. Runtime behaviour**

- **Esent parity first.** Transactions, object identity, caching and the geometry tables start as a faithful port of Esent's behaviour: the same commit and rollback rules, lazy transactions and batched import commits, the same caching and identity semantics, and geometry tables with the same columns and indexes as `EsentShapeGeometryCursor` and `EsentShapeInstanceCursor`. Converting an Esent model to SQLite then raises no semantic questions. Known Esent quirks, such as the `OfType` identity behaviour in section 1, are ported as they are and fixed later in both engines together.

- Import runs in one write transaction with a reused prepared `INSERT`, committing every N entities (N set in options).
- File mode uses the WAL journal, so readers keep working during a geometry write. Memory mode uses SQLite's in-memory journal.
- Page size, cache size, sync level and storage mode come from `IOptions<SqliteEngineOptions>`, set per model, not per process.
- One connection per thread from a small pool replaces Esent's 32-cursor pools. In memory mode the pool shares one named in-memory database (`file:/name?vfs=memdb`; SQLite discourages shared-cache mode). A database loaded with `sqlite3_deserialize` is private to its connection, so it has to be copied into the shared one with the backup API before the pool can use it; phase 0 confirms this. On single-threaded hosts such as WASM the pool size is 1.

**5. Provider selection (opt-in)**

- `IfcStore`'s static constructor is **not changed**: Windows still gets `AddHeuristicModel()` with Esent, other OSes still get `AddMemoryModel()`.
- Applications that prefer SQLite register it explicitly: `AddXbimToolkit(opt => opt.AddSqliteModel(o => o.StorageMode = SqliteStorageMode.File))`.
- `AddSqliteModel()` also provides a heuristic: `MemoryModel` below the size threshold, `SqliteModel` above it, mirroring `HeuristicModelProvider` so the switch is a one-line change for users.
- **File extension: `.xbimp`** ("xbim portable"). SQLite files get their own extension instead of sharing `.xbim`. It follows the existing pattern of `.xbim` plus a letter, as in `.xbimf`, and names the format's purpose rather than its engine. Extension checks in the toolkit are exact matches (`StorageType.cs`, `IfcStore`), so when an older xbim version opens an `.xbimp` through `IfcStore`, it fails with a `FileLoadException` instead of passing a SQLite file to Esent. Saving is different: `IfcStore.SaveAs("model.xbimp")` in older versions writes STEP to `model.xbimp.ifc`, and must be extended to recognise the new extension.
- `StorageType` gains an `Xbimp = 128` value, the next free flag. `StorageType.Xbim` keeps meaning the Esent format only. Asking a `SqliteModel` to `SaveAs(StorageType.Xbim)` fails with a message pointing to the converter.
- `.xbimp` is used for both single models and federations, with no separate extension or flag (see section 6).
- Each `Add…Model()` call registers its provider with `TryAddSingleton<IModelProvider, …>`, so only the first registration takes effect. Using both engines in one app therefore needs a new composite provider, `opt.AddMultiStoreModel()` in the `Xbim.IO.MultiStore` package (which also holds the converter). It routes `.xbim` files to Esent and `.xbimp` files to SQLite, and follows a configurable preference for new models. As a safety net for renamed files it also checks the first bytes: SQLite files begin with the text `SQLite format 3`. The existing `Add…Model()` methods stay as they are. The provider adds no Esent dependency to the SQLite-only path (`Xbim.Common`, `Xbim.IO.MemoryModel`, `Xbim.IO.Sqlite`, `Xbim.Ifc`), so that a later refactoring can let SQLite-only applications drop Esent.
- `XbimModelType` gains a `SqliteModel` value, for `IfcStore.Open(Stream, …, XbimModelType)` and the matching provider overloads, and `XbimStoreType` gains a `SqliteDatabase` value, for `IfcStore.Create` and `IModelProvider.Create`. Existing values and their behaviour don't change, and providers that don't support the new values fail with a clear message.
- `.xbimp` files are never sent to Esent. Inside the toolkit, `IfcStore` and the providers choose the engine by exact extension, and the composite provider also checks the header. For code that calls Esent directly (`EsentModel.Open`, `EsentModel.GetStepFileHeader`), Esent gains a guard: before opening or attaching a file it reads the first 16 bytes, and if they are `SQLite format 3\0` it throws an `XbimException` saying that the file needs the SQLite model. This matters because Esent attaches databases writable even when read access is requested (`PersistedEntityInstanceCache.AttachedDatabase`). The guard only changes a case that already fails, so legacy code keeps working.
- If a SQLite-only app is given an Esent `.xbim`, it fails with a clear message pointing to the converter (`.xbim` → `.xbimp`).

**6. Federation**

A federation is a model that references other models, not a different format. `IfcStore` already stores each reference as an `IfcDocumentInformation` entity with `IntendedUse` set to `XbimReferencedModel`, so an `.xbimp` needs nothing extra. Until the service below can return streams, references are opened from files, so federations aren't supported on hosts without a filesystem. A SQLite federation that references Esent `.xbim` files needs the composite provider, on Windows.

**Resolve referenced models through an injectable service.** At `e3c8777` the `XbimReferencedModel` constructor looks for each reference with `File.Exists` and opens it with `IfcStore.Open(path)`. Resolution becomes a service registered through DI, so that cloud storage or a common data environment (CDE) can supply referenced models. The first step starts now: the interface and the file-based implementation, synchronous and returning a path. Streams, async and identity follow, as additions.

- **Service:** `IReferencedModelResolver`, in `Xbim.Ifc` because it works with IFC entities; it is still independent of the storage engine. It receives a `ModelReference` carrying the `IIfcDocumentInformation` entity that records the reference, and the path of the root model if known. Implementers decide how to resolve it from all the properties of that entity and of the `IfcDocumentReference` instances linked to it (`HasDocumentReferences`): location, identification, name, description and owner. Federations written by xbim so far have no `IfcDocumentReference` and keep the location in the document name, which is why the entity passed is the document information. The resolver returns a `ResolvedModelReference`, or null if not found. The result holds a path today; a `Stream` with its format can be added without changing the interface. Opening that content stays with `IfcStore` and `IModelProvider`.
- **First implementation:** the current search code, extracted from `XbimReferencedModel` into `FileReferencedModelResolver`, which works out its own candidates from the entity: each document reference's `Location`, then the document name. It is the default when no resolver is registered, so existing applications see no change, and the existing public constructors delegate to it.
- **Cloud / CDE implementations** live outside this repo and own authentication, caching and version selection.
- **Identity:** `IReferencedModel.Identifier` can't serve, because it is a counter that is unique only within one federation. The toolkit doesn't define a model identity. Each resolver derives it from the entity and its document references, for example from a location, an identification or a CDE container ID, and also decides whether a reference means a fixed version or the latest one. The file-based resolver uses each document reference's `Location`, then the document name, so existing file paths stay valid.
- **Async:** references load synchronously while the store opens, which doesn't suit remote sources and can't work for network access in WASM. The service needs an asynchronous path, added next to the existing synchronous one: a separate `IAsyncReferencedModelResolver` with `ValueTask<ResolvedModelReference> ResolveAsync(ModelReference, CancellationToken)`, so existing resolvers are untouched, and one async entry point on the store, such as `await store.LoadReferencesAsync(ct)` after a synchronous open. Only fetching the references is asynchronous; opening each model's content stays synchronous (see Decisions, async API).
- **Failures:** an unresolved reference is logged and skipped today, so `IfcStore.IsFederation` is false if none load. The file-based resolver keeps this; remote sources also need to report the cause (not found, access denied, offline).

This is independent of SQLite, and neither waits for the other. A single `.xbimp` holding several models is also out of scope for now: entity labels are unique only within a model.

## Roadmap

Phase 1 makes a small internal change to Esent code; the other phases only add code. No existing user sees a change unless they opt in.

| Phase | Scope | Gate to move on |
| --- | --- | --- |
| 0. Spike (accepted through the phase 2 benchmarks) | Prototype entity table + import on SQLite; benchmark the neutral `IEntityStore` against direct SQLite calls (import, activation, `OfType`); benchmark file mode, memory mode, Esent and `MemoryModel` on large local files (see Benchmark files below) (open time from IFC and from a prepared file, peak memory, and memory after visiting every entity with caching on and off). The WASM smoke tests (serialize / deserialize and a synchronous STEP import in a Blazor WASM app) move to the multi-platform item of the long-term roadmap | Benchmark results recorded on Windows (no threshold versus Esent); cost of `IEntityStore` judged acceptable |
| 1. Shared core (done) | Extract the entity-sink and cache interfaces, add the indexer's synchronous mode, move the binary format, the P21 indexer and `StepForwardReference` into `Xbim.IO.MemoryModel` under namespace `Xbim.IO.Persistence`, with no Esent dependency | Existing Esent tests pass unchanged; the public types listed in section 1 still resolve from `Xbim.IO.Esent` |
| 2. `Xbim.IO.Sqlite`, file mode | Database-neutral cache core and SQLite adapter; Esent guard against SQLite files, with a test; `SqliteModel`, `SqliteModelProvider`, transactions, federation, `SaveAs`; Esent test suite parameterised over both engines | Full suite green on Windows |
| 3. Memory mode and streams | `SqliteStorageMode.Memory`, `Open(Stream)` / `SaveAs(Stream)` without temp files, `SaveAs(path)` from memory | Round-trip tests in memory mode, on Windows |
| 4. Geometry and tooling | Esent → SQLite converter in a new package (Windows; API, optionally a command-line tool) copying entity blobs and geometry tables byte for byte. Validation of `SqliteGeometryStore` against `Xbim.Geometry` moves to the Xbim.Geometry solution, once this work is robust in a preliminary version | Engine-parity geometry tests pass on both engines; converter round-trips the test files, including the Esent `.xbim` test files |
| 5. Package availability | Build targets file copying the x64 and x86 native SQLite for .NET Framework AnyCPU applications, checked with a test application; local, unpublished packages of `Xbim.IO.Sqlite`, the converter and its tool | The maintainer installs the local packages in their own code and their tests pass locally, with no Esent regressions. This opens a re-evaluation of the whole architecture ahead of the first public beta |
| Finally: before public release | After the architecture re-evaluation: decide what goes in the `metadata` table and how the `.xbimp` schema is versioned, then fix the format; publish `Xbim.IO.Sqlite` as the first public beta, then stable, in 6.x | Format and versioning documented; files from earlier builds open or fail with a clear message |

The injectable reference resolver (section 6) is a parallel work item that starts now with the interface and the file-based implementation. Its gate is that the existing federation tests pass unchanged. Stream, async and cloud / CDE support come later.

**Phase 1 progress** (updated as work lands on `feature/sqlite-persistence`):

- [x] Entity sink for the STEP indexer: `IEntitySink` and `IEntitySinkTransaction` (internal, `Xbim.IO.Persistence`), implemented explicitly by `EsentEntityCursor`; the Esent lazy transaction is wrapped without changing its copy semantics.
- [x] Cache services: `IPersistedEntityCache` (internal), implemented explicitly by `PersistedEntityInstanceCache` and used by the indexer and `ReadEntityProperties`. `StepForwardReference` moved to `Xbim.IO.MemoryModel` with its namespace unchanged and a `[TypeForwardedTo]` in `Xbim.IO.Esent`.
- [x] Model-neutral header: the indexer builds its empty header with the cache's model instead of `new EsentModel()`. The indexer no longer references any Esent type.
- [x] Synchronous indexer mode next to the threaded default: an internal `synchronous` constructor argument stores each entity as it is parsed, on the calling thread, with the same batching. The threaded path is unchanged. A test parses `SampleHouse4.ifc` in both modes into a recording sink and checks the stored entities are identical.
- [x] Moved into `Xbim.IO.MemoryModel/Persistence`: the binary format (`PersistEntityExtensions`), the indexer (`P21ToIndexParser`, `P21ParseAction`), the parser state (`XbimParserState`, now in namespace `Xbim.IO.Persistence`) and `IndexPropertyValue`. The moved public types keep their namespaces and are forwarded from `Xbim.IO.Esent`; a test checks each forward. The moved code depends only on `Xbim.Common`.

Phase 1 is complete: the existing test suites pass unchanged on every target, and the public types resolve from `Xbim.IO.Esent`. The `InternalsVisibleTo` entry for `Xbim.IO.Sqlite` is added in Phase 2, when that assembly exists.

**Phase 2 progress** (Phase 0 was not run as a separate step: the benchmarks run in this phase are accepted as its results):

- [x] Additive API: `StorageType.Xbimp = 128` (from the `.xbimp` extension), `XbimModelType.SqliteModel`, `XbimStoreType.SqliteDatabase`; `IfcStore.SaveAs` hands `.xbimp` to the provider. The Esent, heuristic and memory providers refuse `.xbimp` and the SQLite store type with a `NotSupportedException` pointing to `AddSqliteModel()`.
- [x] Esent guard: `EsentModel.Open` and `GetStepFileHeader` reject files that start with the SQLite signature (check in the shared core, `SqliteFileSignature`), with tests on a fake and a real `.xbimp`.
- [x] `Xbim.IO.Sqlite` (netstandard2.0, net8.0, net10.0) on `Microsoft.Data.Sqlite` 10.0.10: 11.0 targets net10.0 only. The native library is lifted to `SQLitePCLRaw.lib.e_sqlite3` 3.53.3 (SQLite 3.53.3, includes `browser-wasm`) because the 2.1.11 build has a high-severity advisory (GHSA-2m69-gcr7-jv3q); see Open questions.
- [x] Database-neutral cache core in `Xbim.IO.Sqlite/Cache` (namespace `Xbim.IO.Persistence.Cache`, internal, no database dependency): `IEntityStore` / `IEntityStoreWriter` and `EntityInstanceCache`, a port of `PersistedEntityInstanceCache` with the same caching, identity and transaction rules, including the `OfType` quirk. One deliberate difference: `Instances.Handles<T>()` returns the instances of every matching type, where Esent returns only those of indexed classes.
- [x] SQLite adapter: `SqliteEntityStore` (a pool of read connections, one writer connection, WAL, no Microsoft.Data.Sqlite pooling so that a closed model leaves a single file), import sink committing every `ImportCommitInterval` entities, `SaveAs(.xbimp)` through the backup API while the model stays open.
- [x] `SqliteModel` (`IModel`, `IFederatedModel`), `SqliteModelTransaction` (commit, rollback, `Pulse`), `SqliteGeometryStore` (validation against Xbim.Geometry is Phase 4), `SqliteModelProvider` (heuristic: memory below the threshold, SQLite above, `.xbimp` opened directly, Esent `.xbim` refused), `AddSqliteModel(o => …)` with `SqliteEngineOptions` per model.
- [x] Tests: import of IFC, IfcZip and IfcXml compared entity by entity with `MemoryModel`, reopen, inverse lookups and inverse cache, commit and rollback, pulsed transactions, batched and synchronous import, `.xbimp` copy, geometry round trip, provider and DI.
- [x] First tests run against both engines: the test `ModelFactory` (BasicModelTests, BinaryDataTests, InverseCacheTests, SearchTests, SubmittedFiles, TransactionalChanges) also yields SQLite models, and `GeometryStoreEngineTests` runs the geometry store scenarios on Esent and SQLite.
- [x] The test suite runs on both engines. `Xbim.Essentials.Sqlite.Tests` compiles the test files of `Xbim.Essentials.Tests` by link, with `SQLITE_SUITE` defined, so that the bootstrap (`Tests/TestEngine.cs`) registers the SQLite provider; new test files join both suites automatically. Tests that only named Esent as "the database model" use `TestEngine.DatabaseStoreType`, `DatabaseStorageType` and `DatabaseExtension`, which give the Esent values in the main suite. Excluded from the SQLite suite: files about one engine (Esent provider, header, parsing and version tests; the SQLite and `.xbimp` tests; the DI tests, which build their own containers). Skipped in it with `TestEngine.RequireEsent`: 9 tests that read the Esent `.xbim` files in `TestFiles`, `TestSourceFiles` and `GeometryCacheTestFiles` (until the Phase 4 converter can produce `.xbimp` copies), or check Esent itself (`.jfm` files, the Esent provider). Result on Windows, net48 and net10.0: 458 passed, 11 skipped (2 of them skipped in both suites).

**Phase 3 progress** (memory mode and streams, Windows only):

- [x] `SqliteStorageMode.Memory`: the database is an in-memory SQLite database (memdb VFS, `file:/xbim-<guid>?vfs=memdb`) shared by name between the connections of the store, kept alive by one connection held for the model's lifetime. `CreateTemporaryModel`, imports (`CreateFrom`) and `Open(path)` honour the mode; a file opened in memory mode is copied into memory and only read. `CreateModel(path)` and `CreateFrom(IModel, path)` always write their file.
- [x] `SqliteModel.Open(Stream)` loads an `.xbimp` from any stream into memory with `sqlite3_deserialize` and the backup API, with no temporary file; `SqliteModel.SaveAs(Stream)` writes the bytes of an `.xbimp` file with `sqlite3_serialize`. `SaveAs(path)` from memory uses the backup API. The header's journal bytes are adjusted both ways, so a stream written from memory opens as an ordinary WAL file, and a WAL file loads into memory. Databases above 2 GB can't go through a stream or into memory yet and fail with a message pointing to file mode (accepted for the first release; long-term roadmap: chunked loader and saver). `SqliteModelProvider.Open(Stream, Xbimp)` opens streams that are not local files in memory, instead of through a temporary file.
- [x] Isolation as in file mode, found by experiment: an in-memory database can't use the write-ahead log, a commit fails while another connection has a statement open, and a writer's reserved lock stops other connections from starting a read. So in memory mode (1) enumerations read in chunks of 1,000 rows by label range and never return a row while a statement is open, (2) the geometry reader reads each query fully and holds no transaction, and (3) the entity writer and the geometry initialiser queue their writes and apply them in one short transaction on commit (new labels come from the store's highest label and the queue; geometry labels count from 1, as initialisation replaces the geometry). Readers keep seeing the committed state, and editing while enumerating, with pulsed commits, works as with a file.
- [x] Tests: `SqliteMemoryModeTests` (imports in threaded, synchronous and caching modes; stream round trip, including the bytes opened as a file; a file opened in memory left unchanged until saved; editing while enumerating with a 2 s busy timeout; geometry with a reader open during an entity commit; the provider's stream path). The whole SQLite suite also runs in memory mode as its own project, `Xbim.Essentials.Sqlite.Memory.Tests` (compiled with `SQLITE_MEMORY_SUITE`; both SQLite suites share `Tests/LinkedTestSuite.props`): 457 passed, 12 skipped on net48 and net10.0 (the extra skip checks a store's temporary file). Tests that build their own SQLite model run in both modes through `[DataRow]`, and the test `ModelFactory` yields SQLite models in both modes.
- [ ] Phase 3 gate review. Not done in this phase: the WASM sample (moved to the long-term roadmap) and memory-mode benchmarks on the large file.

**Phase 4 progress** (Esent → SQLite converter, Windows only):

- [x] `Xbim.IO.MultiStore` (netstandard2.0, net8.0, net10.0), referencing both engines; neither engine references it. API: `EsentToSqliteConverter.Convert(esentFile, xbimpFile, options)` and `Convert(EsentModel, xbimpFile, options)` for an open model; `EsentToSqliteOptions` (`IncludeGeometry`, default true; `Overwrite`, default false; `SqliteOptions`); `EsentToSqliteResult` (counts of entities, index keys, shape geometries and instances, and a note when geometry is not copied).
- [x] Byte copy: the converter opens the Esent model read-only and reads its tables in its own session and read-only transaction, so every table comes from the same committed state. The STEP header, the entity blobs with their labels and type ids, the index keys, and every column of the shape geometry and shape instance tables (regions included) are written as stored, through an internal `SqliteBulkWriter` in `Xbim.IO.Sqlite` that commits every `ImportCommitInterval` rows and deletes the file if the copy fails. Nothing is parsed, so files whose entities the current schema can't read convert as well.
- [x] Not converted, with a note in the result: geometry in the old Esent format (the single `Geometry` table, before the shape geometry tables); it can be generated again on the `.xbimp` model.
- [x] Additive changes to the engines: one `InternalsVisibleTo` entry each in `Xbim.IO.Esent` and `Xbim.IO.Sqlite` for the converter. No Esent code changes.
- [x] Tests (`EsentToSqliteConverterTests`, main suite): all 12 Esent test files convert, and their rows match the Esent tables byte for byte; header, entity count, IFC export (where Esent can read its own entities) and geometry readers match; inverse lookups go through the copied index keys; an open model converts and stays open; geometry can be left out; an existing target is kept unless `Overwrite` is set; the source content is unchanged. The SQLite suites run 5 of the 9 tests that needed Esent `.xbim` files on converted copies (`TestEngine.DatabaseTestFile`); the 4 left check Esent itself. Results on net48 and net10.0: main 579 passed, 3 skipped; SQLite 464 passed, 6 skipped; memory mode 463 passed, 7 skipped.
- [x] Found while testing, both Esent behaviour left unchanged: Esent rewrites the database header of a file on every open, read-only included, and writes a `.jfm` file beside it, so the converter can't leave the bytes of the source unchanged, only its content. Esent's `ContextRegions` returns a context 0, read from a shape row, for files that have no region rows; the SQLite reader returns none.
- [x] Command-line tool: `Xbim.IO.MultiStore.Tool` (net8.0, packable as the .NET tool `xbim-multistore`). `xbim-multistore <source> [target] [--recurse] [--overwrite] [--no-geometry]` converts one `.xbim` file, or every `.xbim` file of a folder (with `--recurse`, of its subfolders too, recreated under a target folder); by default each `.xbimp` goes beside its source. It reports the counts and geometry notes of each file, and exits with 0 when every file converts, 1 when any fails and 2 for wrong arguments. Checked by hand on copies of the test files; it has no automated tests, as it only parses arguments and calls the tested API.
- [ ] Phase 4 gate review.

**Phase 5 progress** (package availability, Windows only):

- [x] Native SQLite for .NET Framework: `SQLitePCLRaw.lib.e_sqlite3` 3.x copies the native library only for x86, x64 and arm64 builds, and stops AnyCPU builds with an error. `Xbim.IO.Sqlite` carries the Windows builds of that package and a targets file (`build` and `buildTransitive`) that copies them to `runtimes\win-x64|win-x86|win-arm64\native\` of AnyCPU .NET Framework builds without a RuntimeIdentifier, where SQLitePCLRaw picks the one that matches the process, and replaces the AnyCPU error. Setting `XbimSqliteCopyNativeLibraries` to false restores SQLitePCLRaw's behaviour.
- [x] `AddMultiStoreModel()`, one provider for `.xbim` and `.xbimp`. The converter's package is `Xbim.IO.MultiStore` (tool command `xbim-multistore`); it also holds `MultiStoreModelProvider` and `MultiStoreOptions` (`PreferredDatabaseEngine`, SQLite by default). The SQLite-only path gains no Esent reference: a test checks the references of `Xbim.Common`, `Xbim.IO.MemoryModel`, `Xbim.IO.Sqlite` and `Xbim.Ifc`.
- [x] Cross-engine copies keep each shape instance on its geometry, in `CreateFrom(IModel)` (SQLite) and `ImportModel` (Esent); see Decisions.
- [x] Converter progress, cancellation and safe write: `EsentToSqliteOptions.Progress` and `CancellationToken`; the `.xbimp` is written to a temporary file beside the target and moved into place when complete, so a failed or cancelled conversion leaves an existing target as it was; `EnsureConverted` converts again only when the source's recorded name, size or last write time differ. The tool shows progress, stops cleanly on Ctrl+C and has `--update`.
- [x] Single-file `.xbimp` at rest: files keep a rollback journal while closed and use the write-ahead log only while a store writes, so read-only opens create no `-wal` or `-shm` file and work on read-only files.
- [x] Esent read-only opens (issue [#680](https://github.com/xBimTeam/XbimEssentials/issues/680)): `EsentEngineOptions.StrictReadOnly` and `model.CanWrite()`, merged into `develop` on their own ([#681](https://github.com/xBimTeam/XbimEssentials/pull/681)). A full fix needs Xbim.Geometry to check `CanWrite()` before it creates geometry.
- [x] The packages were tried in a downstream Windows application; its feedback led to the four items above.
- [ ] Phase 5 gate: the maintainer installs the local packages in their own code and their tests pass locally.

**Benchmark files.** The repo's `.ifc` test files total about 19 MB (largest 2.3 MB), too small to show import cost, and large files are not added to the repository: they would grow it, and some are under NDA. The benchmarks therefore use files from a local folder, only where one exists:

- The folder is given by an environment variable (working name `XBIM_LARGE_IFC_DIR`).
- If the variable isn't set or the folder doesn't exist, the large-file benchmarks are skipped and reported as skipped, never failed. CI and other machines run without them.
- The benchmarks read every supported model file in the folder, so one file is enough and more can be added locally.
- Because files may be under NDA, the benchmarks never copy them, and results report only figures (file size, entity count, times, memory), not file names or contents. A file is identified by the CRC32 of its name (8 hex digits), so results of different runs can be matched without revealing the name. Results are not committed.
- The tool is `Xbim.Essentials.Benchmarks`, a console project outside the test suites: `dotnet run -c Release --project Xbim.Essentials.Benchmarks -- [FOLDER] [--engines esent,sqlite,memory] [--repeat N]`, where the folder can also be given as `--dir FOLDER` or, by default, by the environment variable. For each `.ifc`, `.ifczip` and `.ifcxml` file in the folder, ordered by size, it runs each engine in separate processes, so that every run starts cold and Esent's process-wide state isn't shared: import (time, database size, size relative to the model file), then the database's use of space (entity count, bytes per entity, size once compressed with deflate; for SQLite also the entity data payload, free pages and the size after `VACUUM INTO`; the bundled SQLite has no `dbstat` table for a breakdown by table), then N query runs (open, for SQLite the build of the type index timed on its own so that the queries after it measure the steady state, counts, instance handles, `OfType` with and without activation, 10,000 random reads by label, inverse lookups on 5,000 products, then the same lookups with `BeginInverseCaching` (time to begin, a first pass that fills the cache, a second pass that reads it, and managed memory with the cache), a traversal activating every entity with caching off and on, managed memory), then an edit on a copy of the database (10,000 new entities in a pulsed transaction, and how much the database grows). Peak working set is reported for every process. The memory model is measured in one process per run, as the reference. Databases go to `%TEMP%\xbim-bench\work` and are deleted afterwards; results go to a CSV in `%TEMP%\xbim-bench` and a table of medians on the console.

**First benchmark results** (Dec 3, Windows, net10.0 Release, one local file of 329 MB, IFC2X3; medians of 3 runs, each in a fresh process; SQLite with default settings, no tuning yet):

| Benchmark | Esent | SQLite | MemoryModel |
| --- | ---: | ---: | ---: |
| Import (from IFC) | 14.9 s | 11.6 s | 9.3 s (load) |
| Database size | 371 MB | 332 MB | — |
| Peak working set during import | 227 MB | 157 MB | — |
| Open prepared database | 166 ms | 153 ms | — |
| `Instances.Count` | 0.3 ms | 69 ms | 0.1 ms |
| `CountOf<IIfcProduct>` | 2,871 ms | 7 ms | 5 ms |
| `InstanceHandles` | 2,932 ms | 1,047 ms | 124 ms |
| `OfType<IIfcProduct>` (not activated) | 1,102 ms | 20 ms | 5 ms |
| `OfType<IIfcProduct>(true)` | 450 ms | 677 ms | 3 ms |
| `OfType<IIfcCartesianPoint>(true)` | 2,497 ms | 702 ms | 37 ms |
| 10,000 random reads by label | 462 ms | 141 ms | 3 ms |
| Inverse lookups (`IsDefinedBy` of 5,000 products) | 258 ms | 272 ms | 107,985 ms |
| Traversal activating every entity, no cache | 16.8 s | 53.8 s | 33 ms |
| Same, with caching on | 15.0 s | 37.4 s | — |
| Managed memory after traversal: no cache / cache | 136 / 1,089 MB | 136 / 1,089 MB | 1,368 MB (loaded) |
| 10,000 new entities in a pulsed transaction | 128 ms | 139 ms | 18 ms |

First reading: SQLite imports faster than Esent, with a smaller file and less memory, and is faster for counts, type scans and random reads; inverse lookups and edits are on par. The clear gap is the full traversal, about 3 times slower: `Instances` enumerates labels and then reads each entity twice, once for the object and once to activate it, and every read is a separate statement on a pooled connection. That path is the first candidate for a SQLite-specific route (one scan returning labels, types and data), as section 1 allows. `Instances.Count` costs a scan in SQLite, where Esent keeps a counter. Managed memory is the same for both engines, as the cache core is the same. The import of this file first failed on both engines: it spells NaN and infinity the way the old Microsoft C runtime does (`-1.#IND`, `1.#INF`), which the memory model already accepted and the shared indexer now accepts too.

**After the first optimisations** (same file and machine, Esent and SQLite rerun together). A probe of the traversal showed that a SQLite point read costs about 4 µs, mostly in SQLite itself (raw SQLitePCL calls save only 0.8 µs, renting a pooled connection costs under 0.1 µs), while a scan returning every row with its data costs 0.36 µs per entity. Two changes in the cache core, both keeping Esent's semantics:

- `Instances` is enumerated with one scan that returns labels, types and data. Instances are still returned lazily; the data of the ones returned recently (two generations of 1,024) is kept for their activation, which then needs no read. Data not used in time is dropped and read normally.
- Resolving the references of an entity needs only the type of each referenced entity: it is read without the data (`IEntityStore.TryGetTypeId`), and after 100,000 such lookups the cache builds an in-memory index of the type of every label (2 bytes per label, about 9 MB here, built in about 1 s, not built above 32 million labels). The index answers only positively, so entities added by other connections are still found in the store; the cache's own inserts update it, and a rollback drops it.

| Benchmark | Esent | SQLite before | SQLite after |
| --- | ---: | ---: | ---: |
| Traversal activating every entity, no cache | 18.8 s | 53.8 s | 3.6 s |
| Same, with caching on | 17.6 s | 37.4 s | 7.9 s |
| Inverse lookups (`IsDefinedBy` of 5,000 products) | 296 ms | 272 ms | 90 ms |
| `OfType<IIfcProduct>(true)` | 502 ms | 677 ms | 678 ms |
| 10,000 random reads by label | 474 ms | 141 ms | 1,074 ms (includes the one-time index build) |

In this run the one-time index build fell inside the random reads; the current results below time it on its own.

Import times varied between the two runs for both engines (Esent 14.9 and 23.5 s, SQLite 11.6 and 16.6 s) with no change to the import code, so they depend on the machine's load; SQLite stayed the faster of the two. Memory-mapped I/O was also tried (`SqliteEngineOptions.MemoryMapSizeMiB`): about 5% faster reads, but a working set more than twice as large, so it stays off by default.

**Current results** (Dec 3, same machine and settings, three local IFC2X3 files identified by the CRC32 of their names; medians of 3 query runs, Esent and SQLite run together). The automatic build of the type index happens in whichever query first reaches 100,000 type lookups (on one file it fell inside `OfType<IIfcProduct>(true)`), so the benchmark now builds it right after opening and times it as a step of its own: every query after it measures the steady state.

| Benchmark | F978FB17 Esent | F978FB17 SQLite | 7675E6B4 Esent | 7675E6B4 SQLite | 67C987D0 Esent | 67C987D0 SQLite |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Model file | 85 MB | | 247 MB | | 329 MB | |
| Entities | 1,539,482 | | 4,287,932 | | 4,326,815 | |
| Import (from IFC) | 6.4 s | 5.0 s | 16.4 s | 13.5 s | 21.5 s | 16.4 s |
| Peak working set during import | 186 MB | 154 MB | 221 MB | 158 MB | 225 MB | 158 MB |
| Open prepared database | 168 ms | 154 ms | 167 ms | 154 ms | 172 ms | 151 ms |
| Type index build (SQLite, once per open) | — | 336 ms | — | 868 ms | — | 900 ms |
| `Instances.Count` | 0.3 ms | 19 ms | 0.3 ms | 46 ms | 0.3 ms | 53 ms |
| `CountOf<IIfcProduct>` | 982 ms | 7 ms | 2,624 ms | 7 ms | 2,989 ms | 7 ms |
| `InstanceHandles` | 790 ms | 336 ms | 2,803 ms | 898 ms | 3,046 ms | 947 ms |
| `OfType<IIfcProduct>` (not activated) | 25 ms | 11 ms | 299 ms | 21 ms | 1,106 ms | 20 ms |
| `OfType<IIfcProduct>(true)` | 58 ms | 27 ms | 394 ms | 183 ms | 456 ms | 249 ms |
| `OfType<IIfcCartesianPoint>(true)` | 931 ms | 377 ms | 2,879 ms | 1,265 ms | 2,660 ms | 681 ms |
| 10,000 random reads by label | 63 ms | 81 ms | 409 ms | 97 ms | 466 ms | 107 ms |
| Inverse lookups (`IsDefinedBy` of 5,000 products) | 31 ms | 68 ms | 34 ms | 70 ms | 275 ms | 118 ms |
| Traversal activating every entity, no cache | 6.7 s | 1.6 s | 18.8 s | 3.1 s | 17.2 s | 3.5 s |
| Same, with caching on | 5.2 s | 2.3 s | 15.3 s | 6.1 s | 15.5 s | 7.2 s |
| Managed memory after traversal: no cache / cache | 40 / 335 MB | 43 / 337 MB | 136 / 889 MB | 144 / 897 MB | 136 / 1,089 MB | 149 / 1,102 MB |
| Peak working set during queries | 575 MB | 597 MB | 1,242 MB | 1,220 MB | 1,437 MB | 1,421 MB |
| 10,000 new entities in a pulsed transaction | 126 ms | 138 ms | 125 ms | 138 ms | 125 ms | 136 ms |

The memory model, for reference, on the same files: load 3.3, 8.1 and 9.6 s; 376, 967 and 1,149 MB of managed memory once loaded; queries in single-digit milliseconds except inverse lookups (4.1 s, 2.2 s and 90 s), which it answers by scanning. Evaluating improvements to these is a task in the long-term roadmap.

Reading: once the index is built, SQLite is faster than Esent on every query of the two larger files except `Instances.Count` (a scan, where Esent keeps a counter) and inverse lookups on 7675E6B4. On the 85 MB file, random reads and inverse lookups are slower than Esent by a few tens of milliseconds: there Esent's cache holds most of the file, while each SQLite point read stays at a few microseconds. Edits are on par.

**Database size** (same run; MB are MiB):

| Measure | F978FB17 Esent | F978FB17 SQLite | 7675E6B4 Esent | 7675E6B4 SQLite | 67C987D0 Esent | 67C987D0 SQLite |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Database size | 85.0 MB | 79.1 MB | 229.0 MB | 221.6 MB | 371.0 MB | 331.9 MB |
| Relative to the model file | 100% | 93% | 93% | 90% | 113% | 101% |
| Bytes per entity | 57.9 | 53.9 | 56.0 | 54.2 | 89.9 | 80.4 |
| Entity data payload (sum of blob lengths) | — | 34.7 MB | — | 97.5 MB | — | 187.4 MB |
| Free pages | — | 0 | — | 0 | — | 0 |
| After `VACUUM INTO` | — | 76.5 MB | — | 214.7 MB | — | 322.6 MB |
| Compressed with deflate | 23.2 MB | 28.3 MB | 58.8 MB | 75.4 MB | 100.8 MB | 110.4 MB |
| Growth after 10,000 new entities | 2,048 KB | 348 KB | 0 KB | 364 KB | 2,048 KB | 372 KB |

Reading: SQLite files are 3 to 11% smaller than Esent's. The entity data is 44 to 56% of a SQLite file; the rest is structure, about 30 bytes per entity: the row header and type of each `entities` row (its label is already the rowid), the `entities_by_type (type_id, label)` index, the `entity_index` rows and the unused space of b-tree pages. It weighs most on models of many small entities. If the size is to shrink further, the type index is the first candidate (the in-memory type index could replace it for lookups, but type scans such as `CountOf` and `OfType` rely on it), to be weighed against the query times above. A vacuum saves another 3%. Esent compresses better (its pages keep more empty space), so for transfer a SQLite file is the larger once zipped. Esent grows in steps of 2 MB; SQLite grows by about 36 bytes per new point.

Making SQLite the default anywhere is a separate decision after the public release (see Long-term roadmap).

**Compatibility rules**

- Legacy code keeps working: public API changes are only additions, such as a new enum value, new provider registrations or new overloads. Nothing existing is removed, renamed or given a different meaning.
- SQLite models, single or federated, use the `.xbimp` extension; `.xbim` and `.xbimf` remain Esent-only. (`StorageType()` doesn't recognise `.xbimf` today, and this work doesn't change that.)
- Existing federations keep loading as they do now: same entities, same file search order, same public `XbimReferencedModel` constructors.
- Esent never opens a SQLite file: the guard in section 5 rejects it with a clear message.
- Esent `.xbim` files and Esent's behaviour are untouched. The Esent code changes only to implement the shared-core interfaces.
- The binary entity blob format stays byte-identical across both engines, so the converter copies blobs and never re-parses IFC. The converter must run on Windows, since only Esent can read the old format.
- `HeuristicModelProvider`'s public API, behaviour and 100 MB threshold stay as they are.
- CI runs on a single `windows-2022` image (`azure-pipelines.yml`), and stays that way for now: Linux and macOS jobs come with the multi-platform item of the long-term roadmap, which is also when the non-Windows code paths first get tested.

## Long-term roadmap

These items are not scheduled. Each needs its own decision, and none blocks the first release. Each can be added later without breaking existing code.

| Item | What it adds | Why not now | Before starting |
| --- | --- | --- | --- |
| Live file ↔ memory conversion | An open model switches between file and memory storage and stays the same `IModel`, so entity objects, references, event handlers and transaction state survive the switch. Examples: moving to memory for a long batch of edits, or switching to the file just saved without reopening | The swap has to handle open readers (lazy `OfType` results keep a read open between items), uncommitted transactions, the whole connection pool and geometry readers. These interleavings are hard to test. `Open(Stream)`, `SaveAs(Stream)` and `SaveAs(path)` already cover moving content between file and memory, at the cost of a reopen | An application that needs the same model object to survive the switch. A rule for when a swap is allowed, for example only with no open reader or transaction |
| Linux, macOS and WASM support | Builds, CI jobs and tests on Linux and macOS; a Blazor WASM sample that opens, queries and saves a model through streams; the Phase 0 WASM smoke tests (serialize / deserialize, synchronous STEP import) | Windows is the only target for now. The design keeps these hosts in reach: no Esent dependency in the shared core, a synchronous import mode, `Stream` entry points, a native package that includes `browser-wasm` | A decision to support them; Esent-only tests made to skip on other OSes |
| Browser storage helpers for WASM | Ready-made reading and writing of OPFS or IndexedDB through JS interop, on top of the `Stream` entry points | The host application owns its storage, and the `Stream` boundary is enough to start | The WASM sample from the item above |
| Resolver: streams, async and cloud / CDE | `ResolvedModelReference` carrying a `Stream` and its format; an asynchronous path, limited to `IAsyncReferencedModelResolver` and a `LoadReferencesAsync` entry point (section 6); federations on hosts without a filesystem; cloud or CDE resolvers, kept outside this repo | The first step is file-based and synchronous, which keeps today's behaviour | The resolver's first step merged, and a cloud resolver or the WASM sample that needs the async path |
| One `.xbimp` holding a whole federation | A single file or stream for all the models of a federation, which suits WASM | Entity labels are unique only within a model, so every table would need a model id in its keys, or each model its own tables | Prefer one set of tables per model, so the single-model layout doesn't change. The schema version in `metadata` makes room for it |
| Esent on the database-neutral cache core | One cache for both engines, so fixes land once | Risk to Esent, the default engine on Windows | SQLite stable after the public release. Esent tests pass unchanged and benchmarks show no regression. `PersistedEntityInstanceCache` stays as a public wrapper |
| Separate `Xbim.IO.Persistence` package | The shared core in its own package | One more package for third-party applications to deploy, with no benefit yet | The code already sits in its own namespace and folder, with internal types (section 1) |
| SQLite as the default on other OSes | A persistent model where today there is none | SQLite is opt-in only | Real usage after the public release |
| Lower peak memory and lift the 2 GB limit for streams and memory copies | A chunked loader and saver instead of one array of the whole database (a .NET array holds at most 2 GB, and loading briefly needs about twice the file size) | Not needed for the first release; above 2 GB, file mode is the answer (decision of Dec 3) | Measurements from phases 0 and 3 |
| Safer behaviour when files are handled outside the API | Evaluate APIs and behaviour that protect `.xbimp` files from crashes, kills and uncontrolled file handling. In file mode, after a crash the `-wal` and `-shm` files stay beside the `.xbimp` and hold the commits since the last checkpoint: copying or moving the `.xbimp` alone, or deleting the `-wal`, silently loses them, and a read-only reopen may not clean them up. An import killed part way leaves a partial `.xbimp` that opens without error. Options to evaluate: an "import in progress" mark in `metadata`, cleared by the last import commit, with `Open` refusing a marked file; detecting leftover `-wal` files on open and reporting or folding them in; an explicit API to make a file self-contained (checkpoint) before it is copied, and `SaveAs` as the safe way to copy an open model; tests that kill a child process during a transaction and during an import; documentation of the file set | Accepted as a known risk for now (decision of Dec 3); the `metadata` content and format versioning are also decided before release | Crash tests to establish the current behaviour exactly, in particular read-only opens after a crash |
| Faster inverse lookups in `MemoryModel` | Evaluate how to bring the memory model's inverse lookups closer to the persistent engines: on the benchmark files `IsDefinedBy` of 5,000 products takes 4.1 s, 2.2 s and 90 s, against 31–275 ms for Esent and 68–118 ms for SQLite. Without `BeginInverseCaching`, each lookup goes through `EntityCollection.Where(condition, inverseProperty, argument)`, which scans every instance of the relationship type; the persistent engines answer from a stored reference index (`entity_index`). Options to measure: the existing opt-in `MemoryInverseCache` (the benchmark now reports it, for every engine), a reference index built lazily per inverse property and kept up to date by transactions, or one built at load time. Weigh the memory cost against the 1.1–1.4 GB the largest model already uses | It concerns the memory model, not SQLite, and changes behaviour every Essentials user gets by default | Benchmark the options on the local files; any default change keeps results identical and stays additive. Raised in the phase 2 review (Dec 3) |
| LMDB as a read-optimised provider | Faster reads for read-mostly hosts | No memory or stream mode, so it can't replace SQLite | Evidence that read speed is a problem in practice |
| SQLite-only applications without Esent | An application that uses only the SQLite provider deploys no Esent assemblies (`Xbim.IO.Esent`, ManagedEsent) | It is a breaking dependency refactoring: `Xbim.Ifc` references `Xbim.IO.Esent` for `IfcStore`'s default provider on Windows, the `Xbim.Essentials` meta-package lists it, and some types in namespace `Xbim.Ifc` (`HeuristicModelProvider`) live in `Xbim.IO.Esent`. The SQLite provider's robustness must be evaluated first | The robustness evaluation; a decision on where the Windows default provider lives; a major version or a deprecation plan. Until then nothing new couples the SQLite-only path to Esent, which a test checks (`MultiStoreModelProviderTests`) |

## Risks and open questions

Keeping Esent's behaviour untouched moves the main risk from the refactor to duplicated logic: two caches that must behave the same.

| Risk | Effect | Mitigation |
| --- | --- | --- |
| Two instance caches drift apart | Bug fixed in one engine but not the other | Run the same test suite against both engines; keep shared code shared; a neutral core makes later convergence an adapter rather than a merge. Review Esent's behaviour before carrying it over: for example, `OfType` creates a new object for a cached entity that isn't activated, where `InstancesOf` activates the cached one (seen in the code, not yet tested) |
| Neutral core slows SQLite down | Slower import or queries than a direct implementation | Set-based `IEntityStore`; Phase 0 comparison; SQLite-specific paths where needed |
| SQLite slower than Esent on bulk STEP import | Users who opt in see longer loads on very large files | Phase 0 benchmark; batched commits, prepared statements, relaxed sync during import; document the trade-off |
| Serialize / deserialize or native build missing on a target (notably `browser-wasm`) | Memory/stream mode unavailable there | Confirm in phase 0; fallback is the backup API into a `:memory:` database fed through a custom stream VFS, or a custom native build via `SQLitePCLRaw.core` |
| Memory pressure in WASM | Large models don't fit | Keep memory mode optional; measure in phase 0 and in the WASM sample; document limits and when to prefer `MemoryModel` |
| Native binary gaps (e.g. some ARM Linux distros) | Package won't load on that platform | Rely on `SQLitePCLRaw` bundles; document the `.Core` route for custom native builds |
| Downstream packages (Xbim.Geometry, COBie, viewers) that cast to `EsentModel` | They won't work with `SqliteModel` | Search the xBimTeam repos for direct `EsentModel` use; push them towards `IModel` |

**Decisions**

These questions have been answered; the sections listed carry the details.

| Question | Decision | Date | Where |
| --- | --- | --- | --- |
| Should SQLite replace Esent, or become the default anywhere? | No. SQLite is opt-in only, on every OS; Esent stays the default on Windows. Changing defaults is a separate decision after the public release | Dec 2 | Summary, section 5 |
| Are public API changes allowed? | Yes, if they are additions. Legacy code must keep compiling and behaving the same | Dec 1 | Compatibility rules |
| Should SQLite files share the `.xbim` extension? | No. They use `.xbimp` ("xbim portable") for the time being, with a new `StorageType.Xbimp` value | Dec 1 | Section 5 |
| Is cross-version file compatibility a reason for SQLite? | Yes, alongside portability to other OSes: Esent files can be tied to the Windows version that wrote them | Dec 2 | Why add a SQLite option, point 5 |
| Is memory mode worth having next to `MemoryModel`? | Yes, as an option for opening and saving prepared `.xbimp` models, not as a replacement for `MemoryModel`. Phase 0 measures the memory claims | Dec 2 | Section 3 |
| One cache for both engines, or one per engine? | SQLite is built on a database-neutral cache core, as long as it doesn't noticeably slow SQLite down. Moving Esent onto it is a later, opt-in decision, taken only if beneficial | Dec 2 | Section 1 |
| Does a federation need its own SQLite format? | No. `.xbimp` serves single models and federations; references stay in the model's entities | Dec 2 | Section 6 |
| How are referenced models resolved? | Through an injectable `IReferencedModelResolver`, which receives the full `IfcDocumentInformation` entity and its linked `IfcDocumentReference` instances. The file-based implementation, extracted from today's code, is the default. This starts now, ahead of SQLite | Dec 2 | Section 6 |
| Should the toolkit ship helpers for browser storage in WASM? | Not now. The toolkit stops at the `Stream` boundary; helpers are on the long-term roadmap | Dec 2 | Section 3, Long-term roadmap |
| Which large IFC files should the benchmark use? | Files from a local folder, used only if it exists and skipped otherwise. They are never added to the repository, and results report figures only, since files may be under NDA | Dec 3 | Roadmap, Benchmark files |
| What identifies a referenced model, and which version? | Not defined by the toolkit. Each resolver derives identity and version from the IFC entity it receives; the file-based resolver uses locations and the document name | Dec 3 | Section 6 |
| What slowdown versus Esent is acceptable? | No threshold is set. SQLite is an architectural choice for some users (portability, streams, cross-version files) rather than a performance one. Benchmarks are run and the results documented, but they don't gate the work | Dec 3 | Requirements, Roadmap |
| Is live file ↔ memory conversion needed in the first release? | No. The first release moves content between file and memory with `Open(Stream)`, `SaveAs(Stream)` and `SaveAs(path)`, which reopen or export. Switching an open model in place is on the long-term roadmap | Dec 3 | Section 3, Long-term roadmap |
| How should transactions, identity and geometry tables behave in SQLite? | Like Esent, as a starting point. Parity means an Esent model converts without semantic questions; improvements come later in both engines | Dec 3 | Section 4 |
| What goes in the `metadata` table, and how is the `.xbimp` schema versioned? | Decided in the roadmap's Finally stage, before any public release; until then the format may change freely and nothing in it is relied on as stable | Dec 3 | Section 2, Roadmap |
| Could downstream tools hand `.xbimp` files to Esent, for example through loose `*.xbim*` matching? | `.xbimp` files are never sent to Esent. The toolkit picks the engine by exact extension and header, and Esent gains a header guard for code that calls it directly. A loose filter then only shows `.xbimp` files in a dialog; opening one through Esent fails with a clear message | Dec 3 | Section 5, Compatibility rules |
| Which platforms are built and tested now? | Windows only. Linux, macOS and WASM guide the architectural choices but are not supported or tested yet; their CI jobs, tests and WASM sample move to the long-term roadmap | Dec 3 | Requirements, Roadmap, Long-term roadmap |
| Does the shared core need a new `Xbim.IO.Persistence` package? | No. It lives in `Xbim.IO.MemoryModel` under namespace `Xbim.IO.Persistence`, kept separable so that the decision can be revisited | Dec 3 | Section 1 |
| Is phase 0 needed as a separate step? | No. The benchmarks run during phase 2 (three local files, Esent, SQLite and `MemoryModel`) are accepted as its results | Dec 3 | Roadmap |
| Where does the Esent → SQLite converter live? | In a new, separate package that references both engines (Windows only), offering an API and optionally a command-line tool. Neither `Xbim.IO.Sqlite` nor `Xbim.IO.Esent` gains a dependency on the other. The earlier `EsentConvert` experiment (Esent → Esent) is not a starting point | Dec 3 | Roadmap, phase 4 |
| How does the converter copy the data? | Byte for byte: entity blobs and geometry tables are copied as stored, IFC is never parsed again | Dec 3 | Roadmap, phase 4 |
| Where is the geometry store validated against Xbim.Geometry? | In the Xbim.Geometry solution, once this work is robust in a preliminary version. Phase 4 here keeps the engine-parity geometry tests | Dec 3 | Roadmap, phase 4 |
| How do .NET Framework applications get the native SQLite? | `SQLitePCLRaw.lib.e_sqlite3` 3.x stays (the 2.1.11 build has a high-severity advisory). The package adds a build targets file that copies both the x64 and x86 native builds, so AnyCPU applications keep working without a RuntimeIdentifier. Done in phase 5, with a test application | Dec 3 | Open questions, phase 5 |
| Should a disposed inverse cache still block transactions? | No. Esent and `StepModel` (the memory model) kept the cache through a weak reference and treated a disposed cache as active until the garbage collector removed it, so `BeginTransaction` could fail after `using (model.BeginInverseCaching())`, depending on GC timing. Both now ignore a disposed cache, as `SqliteModel` does; an exception to the rule that Esent's behaviour stays untouched, as a bug fix. Fixed on this branch and proposed separately to `develop` with an issue and a pull request | Dec 3 | Risks and open questions |
| Should file mode protect against crashes and outside file handling now? | Not yet; the current behaviour is accepted as a known risk. After a crash or a kill, committed data survives in the `-wal` file next to the `.xbimp` and the next open recovers it, but the files must be kept together until a clean close; an import killed part way leaves a partial `.xbimp` that opens without error. Better behaviour is a long-term task | Dec 3 | Long-term roadmap |
| Must streams and memory mode handle databases above 2 GB in the first release? | No. `Open(Stream)`, `SaveAs(Stream)` and loading a file into memory copy the whole database through one array, so they stop at 2 GB with a `NotSupportedException` that points to file mode; `Open(Stream)` checks a seekable stream's length before reading. File mode has no such limit. A chunked loader and saver is a long-term task | Dec 3 | Phase 3, long-term roadmap |
| Should the shared STEP indexer accept the C runtime's spellings of NaN and infinity (`-1.#IND`, `1.#INF`, `-1.#INF`)? | Yes. They are read through `ToDouble()`, as `MemoryModel` already did, so Esent imports of such files, which used to fail, now succeed. This is a behaviour change shared with Esent | Dec 3 | Phase 2, Benchmark results |
| How does SQLite handle `XbimDBAccess.Exclusive`? | Like `ReadWrite`: other processes can still open the file to read, and their writes wait for the lock. SQLite can't refuse other processes on open as Esent does, and `PRAGMA locking_mode=EXCLUSIVE` doesn't achieve that behaviour (it locks per connection, on first access, and other processes only fail later with "database is locked") | Dec 3 | Phase 2 |
| How can an application use both engines? | With one provider for both, `AddMultiStoreModel()`, in the converter's package, renamed `Xbim.IO.MultiStore` (namespace, package, tool `xbim-multistore`; the converter keeps its class names). New databases and large IFC imports go to SQLite by default; `PreferredDatabaseEngine = Esent` keeps Esent for them | Dec 3 | Section 5 |
| Do cross-engine copies keep the shape geometry of each instance? | They must. `CreateFrom(IModel)` in both engines copied instances with the source's geometry label, while the target assigns its own sequence (shared with region collections). Both now map source labels to target labels: an exception to the rule that Esent's behaviour stays untouched, as a bug fix that keeps every copy that was already correct | Dec 3 | Phase 5 |
| Should read-only opens remove the `-wal` and `-shm` files? | Superseded on Dec 4 by the next row. (Dec 3: no; a read-only SQLite connection can't remove them, and they were documented) | Dec 3 | Phase 5 |
| How do read-only opens of an `.xbimp` avoid `-wal` and `-shm` files? | Files keep a rollback journal while closed, and use the write-ahead log only while a store writes; the last writer to close switches back. Preferred to removing an empty `-wal` on close (a read-only connection can't, and deleting files under SQLite races with other processes) and to `immutable=1` (it ignores a `-wal` holding committed data, and other writers). Opening for writing now changes the file header even without edits | Dec 4 | Phase 5 |
| How does an application keep an `.xbimp` current with its `.xbim`? | `EsentToSqliteConverter.EnsureConverted`: the `.xbimp` records its source's name, size and last write time, and is converted again when they differ. An `.xbimp` without a recorded source is replaced only with `Overwrite`. The converter writes to a temporary file and moves it into place | Dec 4 | Phase 5 |
| May a downstream application use SQLite without Esent? | Yes, as a long-term option once the SQLite provider's robustness is evaluated; it needs a dependency refactoring. Until then nothing new couples the SQLite-only path to Esent | Dec 3 | Section 5, Long-term roadmap |
| Should the API gain async versions (`OpenAsync`, `SaveAsAsync`, `ConvertAsync`)? | No async wrappers over synchronous work. Esent has no async API and `Microsoft.Data.Sqlite` runs its async methods synchronously; the long operations are CPU-bound; entity access is synchronous by nature; and on `netstandard2.0` async members on `IModelProvider` would break its implementers. Long operations gain a `CancellationToken` and progress reporting instead, through options or new overloads rather than new interface members: the converter (done, Dec 4). The same for the long `IfcStore` operations (open or import of large IFC, `SaveAs`) is out of scope for this feature (Dec 4). Two patterns cover applications that need async: `Task.Run` for desktop UIs, and buffering remote content (download into a `MemoryStream` or temporary file, then `Open(Stream)`; `SaveAs(MemoryStream)`, then `CopyToAsync`), which also suits WASM. The only async path planned is for federations, on the long-term roadmap: an async resolver and `LoadReferencesAsync`. Revisit if an engine with real async I/O is added | Dec 4 | Section 6, Long-term roadmap |
| How can an Esent `Read` open leave the `.xbim` unchanged (#680) without breaking code that writes to `Read` models? | With a setting, `EsentEngineOptions.StrictReadOnly`, off by default, rather than a new `XbimDBAccess` value (code that tests `== XbimDBAccess.Read` would treat a new value as writable). Off: `Read` behaves as before (writes accepted, with a warning), except that files that can't be written open read-only. On: the file is attached read-only and writes fail early with a clear message. `model.CanWrite()` reports what the storage accepts. Proposed to the maintainers on #680, with the default flipping in the next major version and matching XbimGeometry changes; an exception to the rule that Esent's behaviour stays untouched, as a bug fix that keeps existing behaviour by default | Dec 4 | Phase 5 |

**Open questions for the maintainers**

| Question | Context |
| --- | --- |
| None at present | The phase 2 and phase 3 gate reviews are pending |
