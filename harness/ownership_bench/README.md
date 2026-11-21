# Ownership-table capacity benchmark

A standalone prototype of the Storage-CP ownership table (the per-SST reference table that OMG updates instead of
copying data), used to measure how many ownership operations per second one Ownership Module can serve.

- `table.h` — the striped reference table (`Table::ApplyBatch()`); `table_test.cc` is its correctness test.
- `server.cc` — gRPC server around the table: `--api=sync|async`, `--mode=striped_id|striped_path|global_path|noop`,
  `--partitions`, and for the async API `--cq-count`, `--cq-threads`, `--request-slots`.
- `client.cc` — open-loop load generator (`--target`, rate, batch, in-flight limit, deadline); `--self-test` checks a server.
- `local_table_bench.cc` / `local_table_run.py` — the table without gRPC, on one host.

The benchmark measures the gRPC service and the in-memory table only: it does not include journaling or HDFS deletes.

## Build

The server and client need gRPC/protobuf; `build.py` reuses the copy the engine build fetched:

```bash
python3 build.py --caas-build <engine build dir> [--build-dir build]   # builds the binaries and runs ctest (table_correctness)
```

## Runs

| script | what it runs |
|---|---|
| `runner.py` | one generator against one server (`--profile=smoke|ramp|empirical`); prints the plan unless `--execute` |
| `distributed_runner.py` | several generator hosts (`--client-hosts`) offering a total rate to one server (`--server-ssh`, `--target`) |
| `capacity_ramp.py` | adaptive search for the highest rate that meets the latency target, on top of `distributed_runner.py` |
| `async_capacity.py` | the fixed async configuration at a list of offered rates |
| `async_cluster.py` | deploys one revision to five hosts (`--hosts`, the third one serves), builds, self-tests, then `async_capacity.py` |
| `aggregate_distributed.py`, `summarize.py` | merge the per-host results of a cell and summarize a run |

Every host runs the same checkout (`--repo`); ssh uses `--ssh-config` / `--known-hosts`.

The `empirical` workload replays the own:release mix of a real migration run. Extract it from the Storage-CP log
(`$OMG_NODE_ROOT/logs/procp.log`, copied into each G5 result directory as `procp.log`) for a UTC window:

```bash
python3 extract_profile.py --log=<procp.log> --start=<UTC> --end=<UTC> --output=profile.json
python3 runner.py --profile=empirical --event-profile=profile.json            # plan
```

Unit tests: `python3 -m unittest aggregate_distributed_test async_capacity_test capacity_ramp_test`.
