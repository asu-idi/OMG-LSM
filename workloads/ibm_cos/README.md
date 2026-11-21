# IBM Cloud Object Storage traces

The IBM COS traces (SNIA IOTTA repository, trace set 36305) are not redistributed; download the per-volume `.tgz` files
from SNIA. These scripts turn one trace into the RTRACE file `harness/userclient` replays (`WORKLOAD=trace`):

- `ibm_to_rtrace.py --tgz <IBMObjectStoreTrace0xxPart0.tgz> --out <dir> --name <name> [--seg-lo F --seg-hi F]
  [--split-hex HEX] [--meta-bytes 200]` — maps each object to 1 MiB chunk keys plus one metadata key: a GET inside one
  chunk becomes a GET, a GET over several chunks a SCAN, HEAD a GET of the metadata key, PUT/COPY a PUT of every chunk
  and of the metadata key; DELETEs are dropped. Objects that are read before they are written are loaded first.
  Keys below `--split-hex` start on shard 0, the rest on shard 1. Only the request rows in `[seg_lo, seg_hi)` (fractions
  of the trace) are emitted. Writes `<name>.rtrace`, `objects.csv` and `summary.json`.
- `rtrace_copies.py --rtrace <in> --objects <objects.csv> --sides 1,1,1,0 --out <out> [--stagger 0|1]` — N copies of
  a trace, each a contiguous key block on the side (shard) listed for it, interleaved round-robin with staggered starts
  (`--stagger 0`: all copies start at the trace start, needed when objects are created inside the trace). This is how
  the IBM072 x8 and IBM043 x4 workloads were built from one trace.
- `rtrace_check.py <file> [--ks N]` (needs numpy) — the same validation the client runs at startup (header, flags, record bounds).

Replay with `$(mode trace_pool)` or `$(mode trace_ordered)` and the matching `geom` from `harness/run/modes.sh`, plus
`TRACE_FILE=<rtrace on the driver> TRACE_RATE=<ops/s>`.
