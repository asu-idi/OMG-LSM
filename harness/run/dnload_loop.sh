#!/usr/bin/env bash
# [foreign-load 2026-09-23] DataNode contention sampler, started by run_group.sh on each SN
# (87/88) next to dnstat_loop. Every 2 s: ts_ms, 1-min loadavg, and the summed %CPU of every
# process NOT owned by the DN's user (= colleagues' jobs on the shared node) plus their user
# names. Why: on 2026-09-23 a colleague's parallel C++ build (~33 cores) + a db_bench on node 87
# doubled every CN's HDFS read latency (sst_read 3 -> 4.8 ms) and halved the closed-loop GET rate
# for whole arms, which first looked like an RDMA-arm effect. Output /tmp/dnload.csv is fetched
# as dnload_<87|88>.csv into the run dir so an arm can be flagged as contaminated post hoc.
# Best-effort: a dead sampler never gates a run.
me=$(id -un)
echo "ts_ms,load1,foreign_cpu_pct,foreign_users" > /tmp/dnload.csv
while :; do
  t=$(date +%s%3N)
  l=$(cut -d' ' -f1 /proc/loadavg)
  f=$(ps -eo user:32,pcpu --no-headers 2>/dev/null | awk -v me="$me" '
        $1 != me && $1 != "root" { c += $2; u[$1] = 1 }
        END { n = ""; for (k in u) n = n k ";"; printf "%.0f,%s", c, n }')
  echo "$t,$l,$f" >> /tmp/dnload.csv
  sleep 2
done
