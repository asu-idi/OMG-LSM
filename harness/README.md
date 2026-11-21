# Harness

The shard servers, the client and migration coordinator, and the experiment driver. How the design maps to these
files: [../docs/DESIGN.md](../docs/DESIGN.md); setup and usage: [../docs/SETUP.md](../docs/SETUP.md) and
[../docs/EXPERIMENTS.md](../docs/EXPERIMENTS.md).

| path | what |
|---|---|
| `serverclient/server_main.cc` | one LSM-KVS instance (shard) behind a TCP server: GET/PUT/SCAN, and the source/destination side of every migration mechanism (OMG relink in place, lock-OMG rename, key iteration, SST shipping; stop-and-go and live), memtable handoff, block/table-cache transfer, the fault-tolerance protocol (`ft_server.inc`). Built with `-DMIGAGENT_LIB` it is `libmigagent.so`, the agent MyRocks loads |
| `userclient/client_main.cc` | open-loop load generator (YCSB, MixGraph, Nutanix-like, trace replay in pool or ordered mode), router, and the migration coordinator; `migcoord_main.cc` is the stand-alone Migration Module of the fault-tolerance runs |
| `userclient/workload/` | workload generators (`ycsb.h`, `mixgraph.h`, `regions.h`, `trace.h` = RTRACE v1/v2 reader) |
| `common/` | wire protocol (`wire.h`), RDMA transport (`rdma_peer.*`, `rdma_arena.*`), GSN window arithmetic, migration journal and ownership bookkeeping, crash points |
| `run/run_group.sh` | the experiment driver (one run = reset, LOAD, RUN with migration, collection); `run/modes.sh` = the knob table of the paper's runs; `run/ft_cell.sh` + `run/ft_extract.py` = fault-tolerance cells; `run/sst_latency.py` = ownership latency on the SST creation path; presets `run/{mixgraph,nutanix,ycsb_b,ycsb_c,ycsb_e,kvcache}.sh` |
| `ops/` | launchers of the Storage-CP / ProCP (`start_cp.sh`), the compaction agents (`start_csa.sh`), the fault-tolerance restart loop (`ft_supervise.sh`), cgroup wrapper |
| `hdfsbench/dn_ctl.sh` | DataNode control on a storage node (memory-capped, CPU-pinned DataNode) |
| `ownership_bench/` | capacity benchmark of the ownership service (see its README) |
| `relink/`, `tools/`, `migagent/` | tests: relink round trips, protocol / integrity / journal tests, mock-server end-to-end tests, the migration-agent host test |
| `experiment.conf` | default engine/workload configuration of the shard servers and the client (overridden by run_group.sh) |
| `cluster.env.example` | the site configuration every script reads |

Build: `./build.sh` (needs the engine build for `serverclient`; `CAAS_BUILD=/nonexistent ./build.sh` builds the client only;
`MIGRATION_LOG_HDFS=1` adds the HDFS migration log and `migcoord`; `./build.sh migagent` builds the MyRocks agent library).
