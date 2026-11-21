# From the design to the code

This document follows the design section of the paper (OMG: Ownership-transfer MiGration) and points to the code that
implements each part. Paths are relative to the repository root; `server_main.cc` is
`harness/serverclient/server_main.cc`, `client_main.cc` is `harness/userclient/client_main.cc`, and `db_impl.cc` is
`engine/db/db_impl/db_impl.cc`.

## 1. Architecture

```
                 control plane
   ┌──────────────────────────────────────────────────────────────────────────────┐
   │ Migration Module                         Ownership Module                    │
   │   client_main.cc  run_migration          procp_server  StorageService         │
   │   userclient/migcoord_main.cc (FT runs)  (reference table, physical deletes)  │
   └────────┬───────────────────────────────────────────▲─────────────────────────┘
            │ PREPARE / GETSEQ / EXPORT / SETOWN /        │ own / release (gRPC)
            │ PAUSE / RESUME / route switch               │
   ┌────────▼──────────────┐   SST list + memtable copy   ┌─┴──────────────────────────┐
   │ source CN             │ ───────────────────────────▶ │ destination CN              │
   │ serverclient + engine │   hot cache blocks, SST       │ serverclient + engine       │
   │ ExportRelink          │   metadata (async)            │ Integration Module          │
   │ cache handoff threads │ ───────────────────────────▶ │ cache warm-up receivers     │
   └────────┬──────────────┘                               └─────────┬──────────────────┘
            │                     shared storage (HDFS)              │
            └──────────── same SST files, opened in place ───────────┘
```

| paper component | process | code |
|---|---|---|
| LSM-KVS instance (one per shard server) | `harness/build/serverclient` on a CN | `server_main.cc` (`HandleConn` = request and migration-op dispatch) on top of the engine (`engine/`) |
| shared storage | HDFS DataNodes on the storage nodes | `engine/plugin/hdfs/env_hdfs_impl.cc` (`HdfsFileSystem`; every SST and MANIFEST of every instance lives here) |
| Migration Module | the coordinator in `harness/build/userclient`; a stand-alone `harness/build/migcoord` in fault-tolerance runs | `client_main.cc` `run_migration` / `run_migration_batch`; `userclient/migcoord_main.cc` `RunMigration` |
| Ownership Module | `procp_server` on the control-plane node (also CaaS-LSM's compaction ProCP) | `engine/db/compaction/remote_compaction/procp_server.cc` `StorageImpl` |
| Integration Module | inside the destination's serverclient + engine | the destination's register / memtable handlers in `server_main.cc` + `DBImpl::RegisterExternalFilesInPlace`, `DBImpl::InstallExternalMemTable` |
| Async Cache Transfer Engine | threads in the source and destination serverclients | `BlockCacheWarmupDispatcher`, `TableCacheWarmupDispatcher`, `RelinkCacheHandoff*` (source), `OP_MIG_CACHE_WARMUP` / `OP_MIG_TABLE_CACHE_WARMUP` handlers (destination) |
| client routing (which instance serves a key) | inside userclient | `harness/userclient/router.h` (`Router`, `MigPublish`) |

The wire protocol between the coordinator and the shard servers, and between the servers, is in
`harness/common/wire.h` (one opcode per step, e.g. `OP_MIG_PREPARE`, `OP_MIG_GETSEQ_RELINK`, `OP_MIG_EXPORT`,
`OP_MIG_SETOWN`).

## 2. Migration protocol (steps ① – ⑦)

The coordinator runs the steps of one migration in `client_main.cc` `run_migration` (stop-and-go and live), or in
`migcoord_main.cc` `RunMigration`, which also writes the migration log (§6). Shards are key ranges; a migration moves
the key group `[lo, hi)` (`MigGroup` in `server_main.cc`, `AppendGroup` in `client_main.cc`).

| step | paper | code |
|---|---|---|
| ① | the Migration Module designates shard X, the source and the destination | `client_main.cc` `run_migration` (from `--migrate_kg` / `MIG_LO`,`MIG_HI`, or a plan `MIG_PLAN`); first wire op `OP_MIG_PREPARE` to the destination: an import pin so the destination's compactions keep the arriving keys (`server_main.cc` `OP_MIG_PREPARE` handler, `common/migration_ownership.h` `MigrationOwnership`). In fault-tolerance runs `migcoord` first writes the `STARTED` record |
| ② | the source sends the list of SSTs that overlap X and a pointer-free copy of its memtable | `OP_MIG_EXPORT` to the source → `server_main.cc` `ExportRelink`: builds the memtable copy of X as one sorted block (`common/memtable_block_export.h`, parallel build; `engine` `ExportMemTableRange` in library mode) and sends it (RDMA into a registered landing pool, or TCP); lists the live SSTs that overlap X (`GetColumnFamilyMetaData`) and sends them with their levels in one register batch (`OP_MIG_RELINK_REG_BATCH3`) |
| ③ | the destination registers its ownership of these SSTs with the Ownership Module | inside `DBImpl::RegisterExternalFilesInPlace` (`db_impl.cc`), before its MANIFEST write: `StorageCpNotifyLinkBatch` → `HdfsFileSystem::NotifyRelinkLinkBatch` → Ownership Module `NotifyLinkBatch` (or `PrepareReferences`, durable registry) = `own` |
| ④ | the Integration Module puts the SSTs at their levels and the memtable copy, with new version numbers, into the destination's LSM-tree and MANIFEST | `RegisterExternalFilesInPlace` (one MANIFEST write for all files; each file keeps the level it had at the source and gets a per-file sequence-number override) and `DBImpl::InstallExternalMemTable` (`engine/db/db_impl/db_impl_external_memtable.cc`, the memtable copy as an immutable memtable), called by the destination's `OP_MIG_RELINK_REG_BATCH3` and `OP_MIG_MEMTABLE_BLOCK` handlers in `server_main.cc` (§4) |
| ⑤ | the Migration Module commits and switches X to the destination | `OP_MIG_SETOWN` (add the range to the destination, drop it from the source; each server's ownership filter follows it) and the route switch in the client (`Router::MigPublish`; `migcoord` `BroadcastRoute`); in fault-tolerance runs after the `COMMITTED` record |
| ⑥ | the source removes the SSTs that hold only keys of X from its MANIFEST | `DBImpl::UnregisterFilesInPlace` (`db_impl.cc`), called from `ExportRelink` (phase `P5_src_drop`), or at the source's `SETOWN(0)` under the catch-up protocol |
| ⑦ | the source releases them | the source's normal obsolete-file purge deletes a file once no version of its LSM-tree uses it: `HdfsFileSystem::DeleteFile` → Ownership Module `RequestDelete` = `release`. The source holds a deletion pin during the export; with `MIG_RELINK_DEFER_RELEASE=1` it keeps the pin until the coordinator's `SETOWN(0)` after the switch and runs the purge then (`RelinkDeferredRelease*` in `server_main.cc`) |

Stop-and-go (`MIG_MODE=stopgo`) wraps the steps in `OP_PAUSE` / `OP_RESUME` of both shards; live migration
(`MIG_MODE=live`) keeps serving and ships the writes that arrive during the migration (catch-up).

## 3. Ownership Module (§ "Ownership Semantics", "Transferring Ownership During Migration")

**Reference table and the two operations.** `procp_server.cc` `StorageImpl` keeps one entry per SST path with its
owners and reference count. `own` is `NotifyCreate` / `NotifyCreateBatch` (a new file of an instance) and
`NotifyLink` / `NotifyLinkBatch` / `PrepareReferences` (an existing file another instance takes over); `release` is
`RequestDelete`. Instances create files on shared storage themselves; only the Ownership Module deletes them, in its
garbage-collection thread, once the count is zero (`RunStorageGC`, `legacy_cp::RunGC`). The RPC definitions are in
`engine/db/compaction/remote_compaction/protos/compaction_service.proto` (`StorageService`).

Two implementations of the table share these RPCs:
- **in-memory** (default): `legacy_cp` in `procp_server.cc`;
- **durable** (`STORAGE_CP_STATE_DIR` on the CP, `STORAGE_CP_DURABLE=1` on the CNs, used by the fault-tolerance runs):
  `engine/db/compaction/remote_compaction/storage_ownership_registry.h` (`Registry`: a checksummed append journal,
  fsync before acknowledging, replay at restart; unit test `storage_ownership_registry_test.cc`).

**Instance side.** `engine/plugin/hdfs/env_hdfs_impl.cc` turns file creation, relink and deletion into `own` /
`release` calls (`NewWritableFile`, `PrepareOutputs`, `NotifyRelinkLinkBatch`, `DeleteFile`, `RenameFile`);
`engine/plugin/hdfs/storage_cp_hook.h` exposes them to the engine.

**When the source releases** (three cases of the paper):
- *only keys of X, no ongoing operation*: unregistered in step ⑥, and the purge releases it at once;
- *only keys of X, still read by GETs, SCANs or a compaction*: RocksDB's versions keep the file live until the last
  reader of the old version finishes; only then does the purge call `release`;
- *shard-mixed SST* (holds keys of X and of other shards; typically L0 files and boundary files): stays in both
  LSM-trees, owned by both. Each side's compactions drop the keys it no longer owns with a compaction filter
  (`OwnershipFilter` in `server_main.cc` over `MigrationOwnership`; remote compactions get the same ranges as
  `RetainedRangesFilter` in `engine/db/compaction/remote_compaction/csa_server.cc`), and the old file is released when
  compaction has rewritten its keys.

Shards are aligned with SST boundaries as far as possible: L0 is grouped per key group (BucketLSM,
`DB::SetBucketBoundaries`) and compaction outputs are cut at key-group boundaries
(`KeyGroupAlignedPartitioner` in `engine/include/rocksdb/sst_partitioner.h`), so few files are shard-mixed.

## 4. Integration Module (§ "Appending the SSTs into Destination LSM")

- **Level placement.** Each `ExternalFileForRegister` (`engine/include/rocksdb/db.h`) carries the file's level at the
  source; `RegisterExternalFilesInPlace` adds it at that level in one `VersionEdit` / `LogAndApply`, with the file's
  path on shared storage (`external_path` in the destination's MANIFEST). The file is not copied or renamed.
- **Version numbers.** Before the register, the destination reserves a window of fresh sequence numbers above its
  latest one (`OP_MIG_GETSEQ_RELINK`; the arithmetic is in `harness/common/gsn_window.h`). The transferred files get
  numbers inside the window in their recency order (L0 files newest first, then one number per deeper level) and the
  memtable copy the highest one. A file's number is a per-file override stored in the destination's MANIFEST and
  applied to all of its keys at read time (`ExternalFileForRegister::global_seqno`; `engine/db/version_edit.cc`,
  `engine/db/table_cache.cc`), so the source and the destination give the same physical file different numbers.
- **Memtable copy.** `InstallExternalMemTable` installs the sorted block as an immutable memtable
  (`engine/memtable/sorted_block_rep.cc`); it is flushed like any memtable, which separates its keys by shard.

## 5. Async Cache Transfer Engine (§ "Transferring Cache Asynchronously")

The source queues both transfers during the export, as soon as it knows which SSTs move; each runs on its own worker
thread with a bounded, try-only queue, so it never delays the ownership transfer (`BlockCacheWarmupDispatcher`,
`TableCacheWarmupDispatcher` in `server_main.cc`).

| part | source | destination | engine |
|---|---|---|---|
| SST metadata (index, filter, table readers) | `RelinkTableCacheHandoff` | `OP_MIG_TABLE_CACHE_WARMUP` handler | `DB::StreamTableCacheWarmupEntries`, `DB::InstallExternalTableCacheEntries` (`engine/db/table_cache.cc`) |
| data blocks | `RelinkCacheHandoffRdmaPush` (RDMA, the paper's runs), `RelinkCacheHandoff` / `RelinkCacheHandoffRdma` (TCP / RDMA pull), `RelinkCacheHandoffTcpSelect` (MyRocks library) | `OP_MIG_CACHE_WARMUP` handler, `WarmupInserter` | `CatalogWarmupDataBlocksForPull` and the warm-up insert (`engine/utilities/cache_dump_load_impl.cc`, `engine/cache/lru_cache.cc`) |
| hotness selection | per-SST access counters and cached bytes (`engine/include/rocksdb/utilities/sst_access_stats.h`) sent with the catalog | `SelectPushRecordsByFile`: keeps the migrated SSTs whose hits per cached byte beat those of its own cached SSTs, within its cache room, and asks only for their blocks | per-entry hit counters (`SetBlockCacheHitCounting`) for the block-granularity variant |

Knobs (`harness/run/modes.sh arm ...`): `MIG_CACHE_POLICY=full` + `MIG_CACHE_SELECT=file` (OMG, SST-granularity hotness),
`MIG_CACHE_SELECT=block` (block granularity), `MIG_CACHE_POLICY=meta` (no block transfer); transports
`MIG_CACHE_TRANSPORT=tcp|rdma|rdma_push`.

## 6. Fault tolerance (§ "Fault tolerance")

| paper | code |
|---|---|
| migration log on shared storage, one record per migration | `harness/common/ft_log.h` (a record per migration on HDFS: STARTED → COMMITTED → DONE, or ABORTING → ABORTED), written by `migcoord_main.cc` `RunMigration` |
| commit = the record marked committed (step ⑤) | `migcoord` writes COMMITTED, then sends `SETOWN` and the route switch |
| before the commit: undo in reverse order | `migcoord` `Abort` → destination `OP_MIG_UNDO` handler in `server_main.cc`: unregister the listed files from the MANIFEST, release their references, drop the range's pin; the memtable copy is discarded (`MemCopyRelease`; the destination purges its remnants at the next `OP_MIG_PREPARE`) |
| after the commit: redo steps ⑥ ⑦ | `migcoord` `Recover` (reads the log at start) and `Redo` re-send the source's drop and release; both are idempotent |
| the Ownership Module rebuilds its references | durable `Registry` journal replay; a reopened instance re-verifies its live files (`RecoverReferences` in `engine/db/db_impl/db_impl_open.cc`) |
| the source keeps the WAL that covers the memtable copy | `--ft_mode`: WAL on local NVMe (`ROCKSDB_LOCAL_PREFIX`, `engine/plugin/hdfs/env_local_route.h`); live catch-up ships WAL slices (`OP_MIG_WAL_SLICE`, `OP_MIG_WAL_REBUILD`); the FT server logic is in `harness/serverclient/ft_server.inc` |
| a crashed module restarts | `harness/ops/ft_supervise.sh` (restart loop of a shard server, the Ownership Module or the Migration Module) |

The crash points used to inject a failure at every step are in `harness/common/ft_crash.h` and
`engine/util/ft_crash.h` (armed through `FT_CRASH_FILE`); `harness/run/ft_cell.sh` runs the nine-injection experiment
and the acknowledged-write audit, and `harness/run/ft_extract.py` decomposes each recovery.

## 7. Baselines and variants

| mechanism (paper) | knob (`modes.sh arm`) | source | destination |
|---|---|---|---|
| OMG | `omg` (`G5`, `MIG_RELINK_MODE=inplace`) | `ExportRelink` | `RegisterExternalFilesInPlace` (in place) |
| lock-OMG | `lock` (`G5`, `MIG_RELINK_MODE=rename`) | `ExportRelink` (waits for the source's background work, no ownership sharing) | `RegisterExternalFilesInPlace` with rename into the destination's directory |
| Key-Iteration | `iter` (`G1`) | `ExportIter` / `ExportIterParallel` (iterate X, stream key-value pairs) | `OP_MIG_RECV_KV` handler (re-insert) |
| SST-Shipping | `sst` (`G8`, `MIG_COPY_PIPELINE=1`) | `ExportSstCopy` (copy the overlapping SSTs on parallel streams) | `OP_MIG_RECV_SST_PIPE` / `OP_MIG_RECV_SST_DIRECT` handlers (write, then register) |
| no migration | `nomig` (`G0`) | — | — |

OMG for MyRocks (the OLAP workload): the same server code built as `libmigagent.so` (`-DMIGAGENT_LIB`) and loaded
into `mysqld` by `myrocks/omg_myrocks.patch` (`storage/rocksdb/rdb_migagent.cc`).

## 8. Paper terms and code terms

| paper | code |
|---|---|
| shard | key group / range `[lo, hi)` (`MigGroup`), served by one shard server (`s0`, `s1`, …) |
| OMG | relink in place (`transfer=relink`, `MIG_RELINK_MODE=inplace`, group `G5`) |
| lock-OMG | rename relink (`MIG_RELINK_MODE=rename`) |
| Ownership Module | Storage-CP (`procp_server` `StorageService`, `STORAGE_CP_ADDR`) |
| `own` / `release` | `NotifyCreate`, `NotifyLink[Batch]`, `PrepareReferences` / `RequestDelete` |
| version number | sequence number; a transferred file's per-file override = GSN (`global_seqno`) |
| memtable copy | memtable block (`OP_MIG_MEMTABLE_BLOCK`) |
| shard-mixed SST | straddling file |
| Migration Module | migration coordinator (`run_migration`); `migcoord` with the migration log |
