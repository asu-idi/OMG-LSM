# Running the experiments

Every key-value experiment is one invocation of `harness/run/run_group.sh` on compute node A. It resets the cluster
(kills the shard servers, clears their HDFS directories, restarts the ProCP / Storage-CP and the compaction agents),
starts the shards, LOADs the key space, runs the workload for `RUN_S` seconds with an open-loop client, triggers the
migration at `AT_S`, collects every log and sampler, and writes one run directory. All behaviour is selected by env
knobs whose unset value is the plain baseline, so a run is fully described by its knob string (recorded in the run's
`RUN_CONFIG.txt`).

`harness/run/modes.sh` prints the knob strings the paper's runs used:

```bash
cd harness && . run/modes.sh
env $(mode <workload>) $(geom <geometry>) $(rates <...>) $(site <lab|chameleon_a|chameleon_b>) $(arm <mechanism>) \
    RUN_S=<s> AT_S=<s> WL=<tag> GRPS=$(arm_grp <mechanism>) bash run/run_group.sh
bash run/modes.sh        # prints every entry and checks that each knob is one run_group.sh knows
```

`env` keeps the last assignment of a repeated knob, so words to the right override words to the left. Launch long runs
detached on node A (`setsid nohup ... &`); a run survives the loss of the controlling ssh session.

## Mechanisms (`arm`)

| arm | mechanism | group |
|---|---|---|
| `nomig` | no migration (control) | G0 |
| `omg` | **OMG**: ownership transfer by in-place reference relink + memtable handoff + hotness-aware block-cache transfer (file granularity) | G5 |
| `block` | OMG, block-granularity cache transfer | G5 |
| `none` | OMG without cache transfer | G5 |
| `lock` | lock-OMG: ownership transfer by renaming the files into the destination (the source pauses its background work) | G5 |
| `iter` | Key-Iteration: the source iterates the range and the destination re-inserts every key | G1 |
| `sst` | SST-Shipping: copy the range's SST files and register them at the destination (pipelined, 4 readers / 16 writers) | G8 |

Stop-and-go is the default (`MIG_MODE=stopgo`, `STOPGO_SCOPE=all`: both shards pause their foreground work for the
migration); `$(mode live)` selects live migration (catch-up of the writes that arrive during the copy). lock-OMG runs
under stop-and-go only.

## Workloads (`mode`) and geometries (`geom`)

| workload | knobs | geometry used |
|---|---|---|
| rwrandom 90:10 / 50:50 / 10:90 | `mode ycsb_rw` + `rates rw <read %> <ops/s>` | `geom rw_a` (120M x 1 KiB on one shard, move 60 GB) |
| YCSB-C / YCSB-E (hotspot) | `mode ycsb_hot` + `rates ycsbc R` / `rates ycsbe R` | `geom ycsb_b15` (move 65 GB, 15 GiB cache) |
| MixGraph (prefix-dist model) | `mode mixgraph` | `geom mixgraph_1018` (384M x 1 KiB, move 66 GB, 8 GiB cache) |
| Nutanix (zipfian 0.9, 57:41:2 PUT:GET:SCAN) | `mode nutanix` + `rates nutanix R` | `geom nutanix_1015` (24M x 4 KiB, move 47 GB) |
| IBM COS 072 (8 copies, pool replay) | `mode trace_pool` + `TRACE_FILE`, `rates trace R` | `geom ibm072_x8L` |
| IBM COS 043 (4 copies) / 036 (2 copies), ordered replay | `mode trace_ordered` + `TRACE_FILE`, `rates trace R` | `geom ibm043_x4` / `geom ibm036_x2` |
| KVCache Indexing | `run/kvcache.sh` with the converter's `run_group_env_<cfg>.sh` (`mode kvcache` adds the paper's extra knobs) | from the converter |
| OLAP (CAB on MyRocks) | `workloads/cab/run_cab.sh` (not run_group.sh) | 20 CAB tenants, the hot small tenants move |

Trace workloads need their RTRACE files: `workloads/ibm_cos/` (IBM COS traces from SNIA) and `workloads/kvcache/`
(LMCache sessions). The CAB setup is in `workloads/cab/README.md` and `myrocks/README.md`.

## Experiment families

- **Overall performance** (throughput over time, stop window of each mechanism): one run per (workload, arm) with the
  workload's geometry; the stop window is `ph_stop_window` in `G*/migration_breakdown.csv`, the throughput over time
  `latency_timeseries.csv` (client) and `kgstats_s*.csv` (servers).
- **Migration-time decomposition**: the same runs; `migration_breakdown.csv` and the per-phase traces
  `migphase_s*.csv` split the time into its phases (settle, SST list, memtable handoff, ownership update / rename,
  MANIFEST, copy read / network / write for the copy baselines).
- **Cache transfer**: arms `omg` (file hotness), `block` (block hotness) and `none` on the same workload; the block-cache
  hit ratio of the moved range and the read latency around the migration come from `gpsamples_s*.csv` /
  `get_cdf_mig_{before,during,after}.csv`.
- **Migration volume vs. time**: keep `MIG_LO` and vary `MIG_HI` (e.g. 8 / 16 / 32 / 64 GiB of the range).
- **Scale-in**: `$(scalein <lo> <hi> <shard>)` starts from the scaled-out layout and moves the range back; swap
  `MIG_SRC`/`MIG_DST`.
- **Live migration**: `$(mode live)` (or `MIG_MODE=live`); for OMG add `RELINK_CATCHUP=1` to run it under the same
  catch-up protocol as the copy baselines.
- **Concurrent migrations**: `MIG_PLAN=lo:hi:dst,...` with `MIG_PLAN_PARALLEL=1` issues several range moves in one
  stop-and-go window (sorted, contiguous ranges, one destination). OMG with N concurrent jobs needs
  `MIG_MEMTABLE_POOL_SLOTS=N`, `MIG_CACHE_MAX_PENDING=N` and `MAX_WBN` > N.
- **Fault tolerance**: `run/ft_cell.sh` (MODE=stopgo|live) runs nine migrations of one range with one injected crash each
  (source, destination, Ownership Module or Migration Module at each protocol step) and audits that no acknowledged
  write is lost; `run/ft_extract.py <run>/G5` decomposes each recovery. `SMOKE=1` is a short three-injection version.
- **Ownership-operation capacity**: `harness/ownership_bench/` (see its README).
- **Ownership latency on the SST creation path**: `harness/run/sst_latency.py` with the engine's `SST_CREATION_TRACE`
  instrumentation (`engine/tools/SST_CREATION_TRACE.md`); `run/analyze_sst_latency.py` summarizes the traces.

## Before every run

- Trim the storage nodes' HDFS volume (`fstrim`); consumer NVMe drives slow down over days of deletes. Do not run across
  a scheduled weekly trim.
- Check that no other user's processes load the five nodes.
- Run each configuration once and judge the data; a run that hit a transient fault (link flap, foreign load) should be
  noted rather than silently retried.

## What a valid run looks like

`$OUT_ROOT/migration_mechanism_<MMDD>_<WL>_<N>/` holds `RUN_CONFIG.txt`, `DONE` and one directory per group. A run is
valid when `DONE` exists, there is no `INVALID` file (written when the migration aborts or a gate fails), `run.log` says
`empty responses: none` and `put failures: none`, the shard logs `srv_s*.log` have no `★` lines, and for remote
compaction the reset reported both compaction agents registered.

## Unit and integration tests

```bash
cd harness
for t in run/test_*.py; do (cd run && python3 -m unittest -q "$(basename "${t%.py}")"); done
(cd ownership_bench && python3 -m unittest aggregate_distributed_test async_capacity_test capacity_ramp_test)
bash tools/test_migration_validity_gate.sh
bash tools/run_migration_ownership_test.sh                 # pure C++; CAAS_SRC/CAAS_BUILD for the engine variant
for t in test_ordered_unit_pipe test_router_publish test_migration_journal test_trace_workload; do
  c++ -std=c++17 -O1 -I. -Icommon -Iuserclient tools/$t.cc -lpthread -o build/$t && build/$t; done
bash tools/run_memtable_block_export_test.sh               # against the engine build
python3 tools/test_migration_protocol.py --client build/userclient   # also test_put_integrity.py, test_migration_log_measurement.py
UC=$PWD/build/userclient bash tools/run_trace_mock_e2e.sh; UC=$PWD/build/userclient bash tools/run_trace_order_mock_e2e.sh
```

Engine tests: the durable ownership registry and the SST-creation trace need no build system
(`python3 engine/tools/test_storage_ownership_registry.py --work-dir <dir>`,
`python3 engine/tools/test_sst_creation_trace.py --work-dir <dir>`); the gtest suites need a POSIX Debug build
(`-DCMAKE_BUILD_TYPE=Debug -DWITH_HDFS=OFF -DWITH_TESTS=ON`; sync points are compiled out of Release builds):
`storage_cp_recovery_plan_test`, `external_memtable_test`, `db_flush_test`, `external_sst_file_basic_test`,
`import_column_family_test`, `version_edit_test`, `options_test`, `lru_cache_test`, `db_block_cache_test`.
