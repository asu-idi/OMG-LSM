# OMG: fast shard migration for disaggregated LSM key-value stores

In a disaggregated LSM-KVS the SST files of every shard already live on shared storage, so moving a shard between
compute nodes does not have to copy them. OMG (Ownership-transfer MiGration) moves a shard by transferring the
ownership of its files: the destination links the source's SSTs into its own LSM-tree in place, takes over the
shard's memtable contents as an immutable memtable, and warms its block cache with the blocks the source found hot,
while a reference-counting ownership service on the storage side decides when a shared file may be deleted. The copy
baselines (key iteration, SST shipping) and lock-OMG (rename-based ownership transfer) are implemented in the same
code base for comparison.

## Repository layout

| path | what |
|---|---|
| `engine/` | the storage engine: RocksDB 7.9 with an HDFS file system and remote compaction (a fork of CaaS-LSM), extended with in-place file registration/unregistration (`RegisterExternalFilesInPlace`, `UnregisterFilesInPlace`), memtable export/install (`ExportMemTableRange`, `InstallExternalMemTable`), table/block-cache warm-up transfer, key-range-aligned L0 buckets and SSTs, the ownership filter for compaction, and the Storage-CP ownership service (`db/compaction/remote_compaction/procp_server.cc`, volatile or durable registry) |
| `harness/` | the experiment system: `serverclient/` (one LSM-KVS shard server per process; also the migration agent library for MyRocks), `userclient/` (open-loop load generator, workloads, migration coordinator, Migration Module `migcoord`), `common/` (wire protocol, RDMA transport, migration log), `run/` (experiment driver `run_group.sh`, the paper's knob table `modes.sh`, fault-tolerance cells), `ops/` (launchers), `ownership_bench/` (ownership-service capacity benchmark), `tools/` and `relink/` (tests) |
| `myrocks/` | a patch to Percona Server 8.0.35-27 (MyRocks on this engine, in-process migration agent, write fence) and its build / run scripts |
| `workloads/` | trace converters and drivers: `kvcache/` (KV-cache index trace from public LLM-agent sessions), `ibm_cos/` (IBM COS object-storage traces), `cab/` (CAB multi-tenant OLAP on MyRocks) |
| `scripts/build_engine.sh` | builds the engine on a node |
| `docs/` | [SETUP.md](docs/SETUP.md) (cluster setup and a first run), [EXPERIMENTS.md](docs/EXPERIMENTS.md) (how each experiment is run), [HARDWARE.md](docs/HARDWARE.md) (the testbeds) |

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
