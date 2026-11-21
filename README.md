# OMG: fast shard migration for disaggregated LSM key-value stores

In a disaggregated LSM-KVS the SST files of every shard already live on shared storage, so moving a shard between
compute nodes does not have to copy them. OMG (Ownership-transfer MiGration) moves a shard by transferring the
ownership of its files: the destination links the source's SSTs into its own LSM-tree in place, takes over the
shard's memtable contents as an immutable memtable, and warms its block cache with the blocks the source found hot,
while a reference-counting ownership service on the storage side decides when a shared file may be deleted. The copy
baselines (key iteration, SST shipping) and lock-OMG (rename-based ownership transfer) are implemented in the same
code base for comparison.

## Design → code

The four modules of the design and the migration protocol, and where they are implemented
(the full map, step by step, is [docs/DESIGN.md](docs/DESIGN.md)):

| design | what it does | main code |
|---|---|---|
| **Migration Module** (control plane) | picks shard X, the source and the destination, drives steps ①–⑦, commits and switches routing; with the migration log it recovers from crashes | `harness/userclient/client_main.cc` (`run_migration`), `harness/userclient/migcoord_main.cc` (stand-alone, with the log `harness/common/ft_log.h`), routing `harness/userclient/router.h` |
| **Ownership Module** (control plane) | reference-counts the owners of every SST (`own` / `release`) and is the only component that deletes SST files | `engine/db/compaction/remote_compaction/procp_server.cc` (`StorageImpl`; durable journal `storage_ownership_registry.h`); instance side `engine/plugin/hdfs/env_hdfs_impl.cc` |
| **Integration Module** (destination) | links the transferred SSTs in place at their source levels, gives them and the memtable copy fresh version numbers, installs the memtable copy | `DBImpl::RegisterExternalFilesInPlace` (`engine/db/db_impl/db_impl.cc`), `DBImpl::InstallExternalMemTable` (`engine/db/db_impl/db_impl_external_memtable.cc`), version window `harness/common/gsn_window.h` |
| **Async Cache Transfer Engine** (source → destination) | sends SST metadata and the hot cached blocks, chosen by per-SST hotness, off the critical path | `harness/serverclient/server_main.cc` (`RelinkTableCacheHandoff`, `RelinkCacheHandoffRdmaPush`, `SelectPushRecordsByFile`), engine `sst_access_stats.h`, `cache_dump_load_impl.cc` |
| source side of a migration | sends the SST list and the memtable copy (②), drops the shard's SSTs (⑥) and releases them (⑦) | `ExportRelink` in `harness/serverclient/server_main.cc`, `DBImpl::UnregisterFilesInPlace` |
| shard-mixed SSTs | each side's compactions drop the keys it no longer owns | `OwnershipFilter` (`server_main.cc`), `RetainedRangesFilter` (`csa_server.cc`) |
| fault tolerance | undo before the commit, redo after it, crash injection | `migcoord_main.cc` (`Abort`, `Recover`, `Redo`), `harness/serverclient/ft_server.inc`, `harness/run/ft_cell.sh` |
| baselines | Key-Iteration, SST-Shipping, lock-OMG | `ExportIter`, `ExportSstCopy`, rename mode of `ExportRelink` / `RegisterExternalFilesInPlace` |

## Repository layout

| path | what |
|---|---|
| `engine/` | the storage engine: RocksDB 7.9 with an HDFS file system and remote compaction (a fork of CaaS-LSM), extended with in-place file registration/unregistration (`RegisterExternalFilesInPlace`, `UnregisterFilesInPlace`), memtable export/install (`ExportMemTableRange`, `InstallExternalMemTable`), table/block-cache warm-up transfer, key-range-aligned L0 buckets and SSTs, the ownership filter for compaction, and the Storage-CP ownership service (`db/compaction/remote_compaction/procp_server.cc`, volatile or durable registry) |
| `harness/` | the experiment system: `serverclient/` (one LSM-KVS shard server per process; also the migration agent library for MyRocks), `userclient/` (open-loop load generator, workloads, migration coordinator, Migration Module `migcoord`), `common/` (wire protocol, RDMA transport, migration log), `run/` (experiment driver `run_group.sh`, the paper's knob table `modes.sh`, fault-tolerance cells), `ops/` (launchers), `ownership_bench/` (ownership-service capacity benchmark), `tools/` and `relink/` (tests) |
| `myrocks/` | a patch to Percona Server 8.0.35-27 (MyRocks on this engine, in-process migration agent, write fence) and its build / run scripts |
| `workloads/` | trace converters and drivers: `kvcache/` (KV-cache index trace from public LLM-agent sessions), `ibm_cos/` (IBM COS object-storage traces), `cab/` (CAB multi-tenant OLAP on MyRocks) |
| `scripts/build_engine.sh` | builds the engine on a node |
| `docs/` | [DESIGN.md](docs/DESIGN.md) (the design, mapped to the code), [SETUP.md](docs/SETUP.md) (cluster setup and a first run), [EXPERIMENTS.md](docs/EXPERIMENTS.md) (how each experiment is run), [HARDWARE.md](docs/HARDWARE.md) (the testbeds) |

## Quick start

1. Five Linux nodes (two compute nodes, a driver, two storage nodes; see [docs/HARDWARE.md](docs/HARDWARE.md)), JDK 11
   and Hadoop 3.3.1, an HDFS cluster on the storage nodes.
2. `cp harness/cluster.env.example harness/cluster.env` and edit it (addresses, paths) on every node.
3. `scripts/build_engine.sh` on the compute and storage nodes, `cd harness && ./build.sh` on the compute nodes and the
   driver ([docs/SETUP.md](docs/SETUP.md)).
4. A first migration run: [docs/SETUP.md §6](docs/SETUP.md#6-a-first-run); then [docs/EXPERIMENTS.md](docs/EXPERIMENTS.md).

The evaluation's traces (IBM COS, LMCache/ServeGen, CAB) are public datasets and are not redistributed here; the
converters in `workloads/` produce the inputs from them.

## License

`engine/` keeps the licenses of RocksDB (GPLv2 or Apache 2.0, see `engine/COPYING`, `engine/LICENSE.Apache`,
`engine/LICENSE.leveldb`). `myrocks/omg_myrocks.patch` modifies Percona Server and is distributed under GPLv2 like it.
Everything else is under the Apache License 2.0 (`LICENSE`).
