#!/usr/bin/env bash
# SST-shipping emulation, data path: copy whole SST files (HDFS) to DST with P concurrent copy streams, files dealt
# round-robin largest first, like the KV SST-shipping baseline (src streams files, dst <= 4 concurrent writes).
# Register/ingest on the destination is metadata only and not emulated. Prints one line "files= bytes= secs= MBps= rc=".
# usage: ship_copy.sh <list: "bytes hdfs_path" per line> <hdfs_dst_dir> [P=4]     env: HDFS_BIN, SHIP_TMO (s, default 1800)
set -uo pipefail
L=$1; DST=$2; P=${3:-4}
_CAB_SELF=$(cd "$(dirname "$0")" && pwd -P)
. "${OMG_CLUSTER_ENV:-$_CAB_SELF/../../harness/cluster.env}"   # MYROCKS_DIR, CAB_DIR come from there too
export HADOOP_HOME=${HADOOP_HOME:-$OMG_HADOOP_HOME} HADOOP_USER_NAME=${HADOOP_USER_NAME:-$OMG_HDFS_USER}
export JAVA_HOME=${JAVA_HOME:-$OMG_JAVA_HOME}
HD=${HDFS_BIN:-$HADOOP_HOME/bin/hdfs}
n=$(grep -c . "$L"); total=$(awk '{s += $1} END {printf "%.0f", s}' "$L")
[ "$n" -gt 0 ] || { echo "files=0 bytes=0 secs=0 MBps=0 rc=2 (empty list)"; exit 2; }
$HD dfs -mkdir -p "$DST" || { echo "files=$n bytes=$total secs=0 MBps=0 rc=2 (mkdir failed)"; exit 2; }
t0=$(date +%s.%N); rc=0; pids=()
for g in $(seq 0 $((P - 1))); do
  files=$(sort -rn "$L" | awk -v g="$g" -v p="$P" '(NR - 1) % p == g {print $2}')
  [ -n "$files" ] || continue
  timeout "${SHIP_TMO:-1800}" $HD dfs -cp -f $files "$DST/" & pids+=($!)
done
for p in "${pids[@]}"; do wait "$p" || rc=1; done
t1=$(date +%s.%N)
awk -v n="$n" -v b="$total" -v a="$t0" -v c="$t1" -v rc="$rc" 'BEGIN {printf "files=%d bytes=%.0f secs=%.1f MBps=%.0f rc=%d\n", n, b, c - a, b / 1e6 / (c - a), rc}'
exit $rc
