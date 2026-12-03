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

The new layer must be an `IModel` that passes the existing Esent test suite (24 test files reference `EsentModel` or `HeuristicModel`), run against both engines, on Windows, Linux and macOS.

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
- **Existing public types:** `PersistEntityExtensions`, `StepForwardReference`, `P21ToIndexParser` and `P21ParseAction` are public in `Xbim.IO.Esent` today. Each one either stays in `Xbim.IO.Esent` and delegates to the shared code, or moves with its namespace unchanged and a `[TypeForwardedTo]` left in `Xbim.IO.Esent`, so that applications compiled against the old assembly keep working.

- The SQLite implementation is split in two: a database-neutral cache core (activation, caching, change tracking, `OfType` / `Where` / `CountOf`, import orchestration, `SaveAs`), and a thin SQLite adapter (connections, SQL, transactions, geometry tables, engine options). The core sees only a small internal `IEntityStore` interface. `SqliteEntityInstanceCache` is the core combined with the SQLite adapter.
- `IEntityStore` works on sets rather than rows, so that SQLite can use set-based queries: `Get(labels)`, `Put(label, typeId, bytes, indexKeys)`, `Scan(typeIds)`, `Lookup(typeIds, key)`, `Count(typeIds)`, `BeginTransaction()`. It has no cursor operations such as "move next".
- **Performance takes priority over neutrality.** The neutral core is kept as long as it doesn't noticeably slow SQLite down, judged from the Phase 0 comparison; no fixed threshold is set. Phase 0 compares import, activation and `OfType` through `IEntityStore` with direct SQLite calls. Where the interface adds a noticeable cost, the adapter gets a SQLite-specific path for that operation.
- Esent stays on `PersistedEntityInstanceCache` and shares only the Phase 1 pieces. Moving Esent onto the core is a separate decision after Phase 5, to be taken only if it proves beneficial. It would add an Esent adapter, with `PersistedEntityInstanceCache` kept as a wrapper so that legacy code keeps working, and would require the Esent tests to pass unchanged and no benchmark regression.

**2. SQLite schema** (same shape as today's tables)

```sql
CREATE TABLE entities (label INTEGER PRIMARY KEY, type_id INTEGER NOT NULL, data BLOB NOT NULL, indexed INTEGER NOT NULL);
CREATE INDEX entities_by_type ON entities (type_id, label);
CREATE TABLE entity_index (type_id INTEGER, key INTEGER, label INTEGER, PRIMARY KEY (type_id, key, label)) WITHOUT ROWID;
CREATE TABLE metadata (name TEXT PRIMARY KEY, value BLOB);
-- shape_geometry and shape_instances mirror EsentShapeGeometryCursor / EsentShapeInstanceCursor,
-- with indexes on product, (type, product) and shape label
```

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
- Each `Add…Model()` call registers its provider with `TryAddSingleton<IModelProvider, …>`, so only the first registration takes effect. Using both engines in one app therefore needs a new composite provider (for example `opt.AddSqliteAndEsentModel()`). It routes `.xbim` files to Esent and `.xbimp` files to SQLite, and follows a configurable preference for new models. As a safety net for renamed files it also checks the first bytes: SQLite files begin with the text `SQLite format 3`. The existing `Add…Model()` methods stay as they are.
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
- **Async:** references load synchronously while the store opens, which doesn't suit remote sources and can't work for network access in WASM. The service needs an asynchronous path, added next to the existing synchronous one.
- **Failures:** an unresolved reference is logged and skipped today, so `IfcStore.IsFederation` is false if none load. The file-based resolver keeps this; remote sources also need to report the cause (not found, access denied, offline).

This is independent of SQLite, and neither waits for the other. A single `.xbimp` holding several models is also out of scope for now: entity labels are unique only within a model.

## Roadmap

Phase 1 makes a small internal change to Esent code; the other phases only add code. No existing user sees a change unless they opt in.

| Phase | Scope | Gate to move on |
| --- | --- | --- |
| 0. Spike | Prototype entity table + import on SQLite; benchmark the neutral `IEntityStore` against direct SQLite calls (import, activation, `OfType`); benchmark file mode, memory mode, Esent and `MemoryModel` on large local files (see Benchmark files below) (open time from IFC and from a prepared file, peak memory, and memory after visiting every entity with caching on and off); smoke test `Microsoft.Data.Sqlite` with serialize / deserialize in a Blazor WASM app; in that app, run a STEP import through a synchronous indexer prototype | Benchmark results recorded (no threshold versus Esent); cost of `IEntityStore` judged acceptable; serialize / deserialize confirmed on all targets incl. `browser-wasm`; STEP import completes in WASM |
| 1. Shared core | Extract the entity-sink and cache interfaces, add the indexer's synchronous mode, move the binary format, the P21 indexer and `StepForwardReference` into `Xbim.IO.MemoryModel` under namespace `Xbim.IO.Persistence`, with no Esent dependency | Existing Esent tests pass unchanged; the public types listed in section 1 still resolve from `Xbim.IO.Esent` |
| 2. `Xbim.IO.Sqlite`, file mode | Database-neutral cache core and SQLite adapter; Esent guard against SQLite files, with a test; `SqliteModel`, `SqliteModelProvider`, transactions, federation, `SaveAs`; Esent test suite parameterised over both engines; Linux and macOS CI jobs added | Full suite green on Windows, Linux, macOS |
| 3. Memory mode and streams | `SqliteStorageMode.Memory`, `Open(Stream)` / `SaveAs(Stream)` without temp files, `SaveAs(path)` from memory; WASM sample | Round-trip tests in memory mode; WASM sample opens, queries and saves a model |
| 4. Geometry and tooling | `SqliteGeometryStore` validated against `Xbim.Geometry`; Esent → SQLite converter (Windows) | Geometry tests pass on both engines; converter round-trips the test files |
| 5. Ship opt-in | Publish `Xbim.IO.Sqlite` as a preview, then stable, in 6.x | Feedback from early users; no Esent regressions |

The injectable reference resolver (section 6) is a parallel work item that starts now with the interface and the file-based implementation. Its gate is that the existing federation tests pass unchanged. Stream, async and cloud / CDE support come later.

**Benchmark files.** The repo's `.ifc` test files total about 19 MB (largest 2.3 MB), too small to show import cost, and large files are not added to the repository: they would grow it, and some are under NDA. The benchmarks therefore use files from a local folder, only where one exists:

- The folder is given by an environment variable (working name `XBIM_LARGE_IFC_DIR`). On a maintainer's machine it points to a folder such as `C:\Data\Ifc\LargerThan300Mb`.
- If the variable isn't set or the folder doesn't exist, the large-file benchmarks are skipped and reported as skipped, never failed. CI and other machines run without them.
- The benchmarks read every supported model file in the folder, so one file is enough and more can be added locally.
- Because files may be under NDA, the benchmarks never copy them, and results report only figures (file size, entity count, times, memory), not file names or contents. Results are not committed.

Making SQLite the default anywhere is a separate decision after phase 5 (see Long-term roadmap).

**Compatibility rules**

- Legacy code keeps working: public API changes are only additions, such as a new enum value, new provider registrations or new overloads. Nothing existing is removed, renamed or given a different meaning.
- SQLite models, single or federated, use the `.xbimp` extension; `.xbim` and `.xbimf` remain Esent-only. (`StorageType()` doesn't recognise `.xbimf` today, and this work doesn't change that.)
- Existing federations keep loading as they do now: same entities, same file search order, same public `XbimReferencedModel` constructors.
- Esent never opens a SQLite file: the guard in section 5 rejects it with a clear message.
- Esent `.xbim` files and Esent's behaviour are untouched. The Esent code changes only to implement the shared-core interfaces.
- The binary entity blob format stays byte-identical across both engines, so the converter copies blobs and never re-parses IFC. The converter must run on Windows, since only Esent can read the old format.
- `HeuristicModelProvider`'s public API, behaviour and 100 MB threshold stay as they are.
- CI today runs on a single `windows-2022` image (`azure-pipelines.yml`). Phase 2 adds Linux and macOS jobs, which is also the first time the non-Windows code paths get tested.

## Long-term roadmap

These items are not scheduled. Each needs its own decision, and none blocks the first release. Each can be added later without breaking existing code.

| Item | What it adds | Why not now | Before starting |
| --- | --- | --- | --- |
| Live file ↔ memory conversion | An open model switches between file and memory storage and stays the same `IModel`, so entity objects, references, event handlers and transaction state survive the switch. Examples: moving to memory for a long batch of edits, or switching to the file just saved without reopening | The swap has to handle open readers (lazy `OfType` results keep a read open between items), uncommitted transactions, the whole connection pool and geometry readers. These interleavings are hard to test. `Open(Stream)`, `SaveAs(Stream)` and `SaveAs(path)` already cover moving content between file and memory, at the cost of a reopen | An application that needs the same model object to survive the switch. A rule for when a swap is allowed, for example only with no open reader or transaction |
| Browser storage helpers for WASM | Ready-made reading and writing of OPFS or IndexedDB through JS interop, on top of the `Stream` entry points | The host application owns its storage, and the `Stream` boundary is enough to start | The WASM sample from phase 3 |
| Resolver: streams, async and cloud / CDE | `ResolvedModelReference` carrying a `Stream` and its format; an asynchronous path; federations on hosts without a filesystem; cloud or CDE resolvers, kept outside this repo | The first step is file-based and synchronous, which keeps today's behaviour | The resolver's first step merged |
| One `.xbimp` holding a whole federation | A single file or stream for all the models of a federation, which suits WASM | Entity labels are unique only within a model, so every table would need a model id in its keys, or each model its own tables | Prefer one set of tables per model, so the single-model layout doesn't change. The schema version in `metadata` makes room for it |
| Esent on the database-neutral cache core | One cache for both engines, so fixes land once | Risk to Esent, the default engine on Windows | SQLite stable after phase 5. Esent tests pass unchanged and benchmarks show no regression. `PersistedEntityInstanceCache` stays as a public wrapper |
| Separate `Xbim.IO.Persistence` package | The shared core in its own package | One more package for third-party applications to deploy, with no benefit yet | The code already sits in its own namespace and folder, with internal types (section 1) |
| SQLite as the default on other OSes | A persistent model where today there is none | SQLite is opt-in only | Real usage after phase 5 |
| Lower peak memory when loading a stream | A chunked loader instead of a buffer of about twice the file size | Not needed for the first release | Measurements from phases 0 and 3 |
| LMDB as a read-optimised provider | Faster reads for read-mostly hosts | No memory or stream mode, so it can't replace SQLite | Evidence that read speed is a problem in practice |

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
| Should SQLite replace Esent, or become the default anywhere? | No. SQLite is opt-in only, on every OS; Esent stays the default on Windows. Changing defaults is a separate decision after phase 5 | Dec 2 | Summary, section 5 |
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
| Could downstream tools hand `.xbimp` files to Esent, for example through loose `*.xbim*` matching? | `.xbimp` files are never sent to Esent. The toolkit picks the engine by exact extension and header, and Esent gains a header guard for code that calls it directly. A loose filter then only shows `.xbimp` files in a dialog; opening one through Esent fails with a clear message | Dec 3 | Section 5, Compatibility rules |
| Does the shared core need a new `Xbim.IO.Persistence` package? | No. It lives in `Xbim.IO.MemoryModel` under namespace `Xbim.IO.Persistence`, kept separable so that the decision can be revisited | Dec 3 | Section 1 |

**Open questions for the maintainers**

None at present.
