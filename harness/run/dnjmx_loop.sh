#!/usr/bin/env bash
# [dn-jmx 2026-10-12] HDFS-level DataNode I/O sampler (what the DataNode SERVICE received/sent, as opposed to
# /proc/diskstats = what the nvme device did under it, and kgstats hdfs_rd/wr_mb = what OUR shards asked for).
# Polls the DataNode's own JMX bean every 2 s: Hadoop:service=DataNode,name=DataNodeActivity-<host>-<ipc port>
# on the DN http port 9864 (loopback). Cumulative counters (bytes; TotalRead/WriteTime in ms) -> diff offline.
# Remote* = traffic from clients on OTHER hosts (our CNs, the other DN's replication); the non-remote remainder
# = local clients (the CSA compaction service on the same node). A failed poll writes no row (best-effort).
# Output /tmp/dnjmx.csv -> fetched by run_group as dnjmx_<87|88>.csv.
OUT=/tmp/dnjmx.csv
URL='http://127.0.0.1:9864/jmx?qry=Hadoop:service=DataNode,name=DataNodeActivity*'
echo "ts_ms,bytes_written,bytes_read,remote_bytes_written,remote_bytes_read,blocks_written,blocks_read,total_write_time_ms,total_read_time_ms,writes_from_remote,reads_from_remote" > "$OUT"
while :; do
  t=$(date +%s%3N)
  row=$(curl -s --max-time 1.5 "$URL" | python3 -c '
import sys, json
try:
    b = json.load(sys.stdin)["beans"][0]
    print(",".join(str(b.get(k, "")) for k in ("BytesWritten","BytesRead","RemoteBytesWritten","RemoteBytesRead","BlocksWritten","BlocksRead","TotalWriteTime","TotalReadTime","WritesFromRemoteClient","ReadsFromRemoteClient")))
except Exception:
    pass' 2>/dev/null)
  [ -n "$row" ] && echo "$t,$row" >> "$OUT"
  sleep 2
done
