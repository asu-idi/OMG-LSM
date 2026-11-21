#!/usr/bin/env bash
# [relink] e2e smoke: 2 shards (keygroup_aligned_sst=1), LOAD, relink-migrate s0->s1,
# verify 0-byte (mig_relink_files>0, mig_export_mb << group size) + no errors.
set -u
DIR="$(cd "$(dirname "$0")/.." && pwd)"; cd "$DIR"
. "${OMG_CLUSTER_ENV:-$DIR/cluster.env}" || { echo "cluster.env not found (copy cluster.env.example)" >&2; exit 1; }
export JAVA_HOME=$OMG_JAVA_HOME
export HADOOP_HOME=$OMG_HADOOP_HOME
export CAAS_HDFS_URI=${CAAS_HDFS_URI:-hdfs://$OMG_SUBNET.$OMG_NN:${OMG_NN_PORT:-9000}/}
export LD_LIBRARY_PATH=$HADOOP_HOME/lib/native:$JAVA_HOME/lib/server:$OMG_ENGINE_BUILD:${LD_LIBRARY_PATH:-}
export CLASSPATH=$($HADOOP_HOME/bin/hadoop classpath --glob 2>/dev/null)
export HADOOP_USER_NAME=${HADOOP_USER_NAME:-$OMG_HDFS_USER}
HDFS=$HADOOP_HOME/bin/hdfs

KS=2000000; VS=512; NSH=2; AG=4
# both smoke shards run on THIS node; CN_A = the CN-A/CP role slot (same env name + default as
# run/run_group.sh).
CN_A=${CN_A:-$OMG_SUBNET.$OMG_CN_A}
SH=$CN_A:50051,$CN_A:50052
# Storage-CP (procp) is OPTIONAL here and OFF by default: this smoke never starts procp (RESET only kills
# serverclients + clears HDFS), and with --storage_cp_addr unset the userclient's StorageNotifyLink is a
# no-op, so the smoke runs standalone on any node. Passing the flag without a live CP makes the relink
# NotifyLink dial a refused port -> userclient SIGPIPE-dies mid-relink (run_group.sh, 0629_14 G5 exit=141).
# SMOKE_STORAGE_CP=1 opts in (start procp first: `PRO_CP_ADDR=$CN_A:8020 bash ops/start_cp.sh`); the
# address is PRO_CP_ADDR when set, else $CN_A:8020. (The serverclients here run remote_compaction=0
# — the config default — so they never dial the ProCP; PRO_CP_ADDR is only exported if the caller set it.)
SCP_ARG=""
if [ "${SMOKE_STORAGE_CP:-0}" = 1 ]; then SCP_ARG="--storage_cp_addr=${PRO_CP_ADDR:-$CN_A:8020}"; fi
[ -n "${PRO_CP_ADDR:-}" ] && export PRO_CP_ADDR
# [rename 2026-10-10] MIG_RELINK_MODE=inplace (default) | rename reaches both servers as their --relink_mode
# default (exported into their environment ONLY under rename, so the inplace launch is unchanged; note a
# `VAR=x` word produced by expansion is NOT an assignment prefix in bash, hence export rather than a prefix).
# rename = the June baseline: NO Storage-CP (the dst is the sole owner of every file it references; SCP_ARG is
# forced empty), the cache policy must be none|meta (the server refuses rename + meta_table|full at startup;
# default meta here), and the migration runs stop-and-go with scope=all on both sides (the src loses the
# renamed files inside the export, so reads must stall for the window -- the same rule run/run_group.sh enforces).
MIG_RELINK_MODE=${MIG_RELINK_MODE:-inplace}
case "$MIG_RELINK_MODE" in inplace|rename) ;; *) echo "MIG_RELINK_MODE must be inplace|rename (got '$MIG_RELINK_MODE')"; exit 1 ;; esac
SRV_RENAME_ARGS=""; CLI_RENAME_ARGS=""
if [ "$MIG_RELINK_MODE" = rename ]; then
  export MIG_RELINK_MODE
  SCP_ARG=""
  export MIG_CACHE_POLICY=${MIG_CACHE_POLICY:-meta}
  SRV_RENAME_ARGS="--stopgo=1 --stopgo_scope=all"
  # [rename fix 2026-10-11] --relink_mode=rename on the coordinator too (it would also read the exported
  # MIG_RELINK_MODE; explicit here like run/run_group.sh): journal mark + the ★RELINK_MODE_SKEW check.
  CLI_RENAME_ARGS="--mig_mode=stopgo --stopgo_scope=all --relink_mode=rename"
fi
COMMON="--config=experiment.conf --shards=$SH --num_shards=$NSH --key_space=$KS --value_size=$VS --mode=keyrange --keygroup_aligned_sst=1 --keygroup_align_groups=$AG"

echo "=== RESET: kill servers + clear HDFS ==="
pkill -f 'build/serverclient' 2>/dev/null; sleep 2
$HDFS dfs -rm -r -f /kg/smoke_s0 /kg/smoke_s1 >/dev/null 2>&1
rm -f /tmp/kgstats_5005{1,2}.csv /tmp/smoke_s{0,1}.log

echo "=== START 2 servers (aligned_sst=1, relink_mode=$MIG_RELINK_MODE) ==="
setsid build/serverclient $COMMON $SRV_RENAME_ARGS --port=50051 --db_path=/kg/smoke_s0 --shard_index=0 </dev/null >/tmp/smoke_s0.log 2>&1 &
setsid build/serverclient $COMMON $SRV_RENAME_ARGS --port=50052 --db_path=/kg/smoke_s1 --shard_index=1 </dev/null >/tmp/smoke_s1.log 2>&1 &
sleep 8
grep -h "serverclient (raw-TCP)\|aligned\|relink_mode=" /tmp/smoke_s0.log /tmp/smoke_s1.log

echo "=== LOAD ($KS keys x $VS B) ==="
build/userclient $COMMON --phase=load 2>&1 | tail -4

echo "=== RUN 40s + relink migrate [500k,1M) s0->s1 at t=15s ==="
OUT=/tmp/relink_meas; rm -rf $OUT; mkdir -p $OUT
build/userclient $COMMON --phase=run --run_seconds=40 --put_threads=8 --scan_threads=8 --out_dir=$OUT \
  --migrate_enable=1 --transfer=relink --migrate_src=0 --migrate_kg=500000:1000000 --migrate_dst=1 --migrate_at_s=15 \
  $SCP_ARG $CLI_RENAME_ARGS \
  2>&1 | grep -iE "mechanism|relink|mig\]|throughput|breakdown|dispersion|measure\]|EXPORT fail" | head -25
echo "=== measurement CSVs ($OUT) ==="; ls -la $OUT
echo "--- migration_breakdown.csv ---"; cat $OUT/migration_breakdown.csv 2>/dev/null
echo "--- dispersion.csv ---"; cat $OUT/dispersion.csv 2>/dev/null
echo "--- latency_timeseries.csv (head) ---"; head -6 $OUT/latency_timeseries.csv 2>/dev/null
echo "--- put_cdf.csv (head) ---"; head -3 $OUT/put_cdf.csv 2>/dev/null

echo "=== relink server logs (errors/warnings only) ==="
# [rename 2026-10-10] + the rename-mode integrity markers (a failed hdfsRename / rename-back at the dst, the src's
# ★RENAME_INVALID checks, an envelope the dst refused = binary/mode skew). [rename fix 2026-10-10] the dst's
# rename-back failures reach stderr as '[relink] ★RENAME_INVALID RenameFile rename-back failed for N of M files'
# (the engine's per-file lines go to the RocksDB LOG only), so 'RenameFile.*fail' is live here; a mixed-mode
# launch (one server inplace, one rename) is refused in both directions ('unsupported batch-register envelope').
grep -iE "relink.*fail|Register.*fail|WARNING|straddle|Corruption|NotSupported|RenameFile.*fail|RENAME_INVALID|unsupported batch-register envelope" /tmp/smoke_s0.log /tmp/smoke_s1.log | head || echo "  (none)"
if [ "$MIG_RELINK_MODE" = rename ]; then
  echo "=== rename-mode receipts (src wait + extract, dst rename-registered, no NotifyLink path list) ==="
  grep -hE "\[relink\] rename:|rename-registered|register wire v.*flags=rename|P0_wait_compaction|P3b_rename|export TIMING" /tmp/smoke_s0.log /tmp/smoke_s1.log | head -12 || echo "  (none)"
fi

echo "=== mig metrics (CSV last line) ==="
echo "hdr: ...,mig_export_keys,mig_export_mb,mig_recv_keys,mig_recv_mb,mig_ingest_files,mig_relink_files"
echo "s0(src): $(tail -1 /tmp/kgstats_50051.csv)"
echo "s1(dst): $(tail -1 /tmp/kgstats_50052.csv)"

echo "=== VERDICT (group [500k,1M) = 500k keys x 512B ~ 244MB) ==="
S0_REL=$(tail -1 /tmp/kgstats_50051.csv | awk -F, '{print $NF}')
S1_REL=$(tail -1 /tmp/kgstats_50052.csv | awk -F, '{print $NF}')
S0_EXP=$(tail -1 /tmp/kgstats_50051.csv | awk -F, '{print $(NF-4)}')
echo "s0 relinked files sent=$S0_REL   s1 registered files=$S1_REL   s0 L0-copy export_mb=$S0_EXP"
echo "PASS if: relink_files>0 (relink happened) AND export_mb << 244MB (L1+ bulk was 0-byte, only L0 copied)"
pkill -f 'build/serverclient' 2>/dev/null
