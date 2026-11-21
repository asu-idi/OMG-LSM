#!/usr/bin/env bash
# ============================================================================
# PRESET: KV-cache index trace (LMCache x ServeGen) replayed in ORDER  [trace-order 2026-10-21]
# ============================================================================
#   KVCACHE_ENV=/path/run_group_env_<cfg>.sh  TRACE_FILE=/path/kvcache_<cfg>.rtrace  TRACE_RATE=R \
#   RUN_S=600 AT_S=240 GRPS="G0 G5" bash run/kvcache.sh
#
# The converter (workloads/kvcache/convert.py) writes
# run_group_env_<cfg>.sh with the layout that its RTRACE was built for: KS, NUM_SHARDS=2, L0_BUCKETS,
# ALIGN_GROUPS, MIG_LO/MIG_HI (the moved key range = whole tenant slots, L0-bucket aligned),
# ALIGN_BOUNDARIES, TRACE_RATE. This preset sources it and adds the engine / node layout of
# nutanix_overall1015 (the panel this one is compared with): s0 = hot source on node 54 (SWAP_NODES=1),
# s1 = destination on node 53, 8 GiB block cache per instance, memtable 2 GiB x 2, max_bg 40, CSA 4,
# remote compaction, stop-and-go scope=all, FLUSH_BEFORE_DRAIN, deferred release for OMG.
#
# Ordered replay: ONE dispatcher paces the whole trace at TRACE_RATE; TRACE_WORKERS stream-affine
# workers each keep --trace_pipeline (64, the client default) ops in flight on FIFO connections. VS=0 is
# mandatory (per-record value sizes: 32 B). PUT_RTT must stay 0 (PUT-pool instrument). SCAN_SPLIT 0.
# The mechanism arms are the nutanix chain's strings (REFOMG / KEYITER / SSTCOPY / LOCKOMG below).
# ---------------------------------------------------------------------------
set -u
: "${KVCACHE_ENV:?KVCACHE_ENV=<run_group_env_<cfg>.sh from the converter> is required}"
: "${TRACE_FILE:?TRACE_FILE=<RTRACE v2 path readable on the driver node> is required}"
_TF=$TRACE_FILE; _TR=${TRACE_RATE:-}; _RS=${RUN_S:-}; _AT=${AT_S:-}; _TO=${TRACE_ORDER:-}   # the command line wins over the env file
# shellcheck disable=SC1090
source "$KVCACHE_ENV"             # WORKLOAD TRACE_ORDER VS NUM_SHARDS L0_BUCKETS ALIGN_GROUPS KS TRACE_RATE MIG_* ALIGN_BOUNDARIES
TRACE_FILE=$_TF; [ -n "$_TR" ] && TRACE_RATE=$_TR; [ -n "$_RS" ] && RUN_S=$_RS; [ -n "$_AT" ] && AT_S=$_AT; [ -n "$_TO" ] && TRACE_ORDER=$_TO
export WORKLOAD=trace VS=0
export TRACE_ORDER=${TRACE_ORDER:-1}   # TRACE_ORDER=0 = the pool replay of the same file (throughput-ceiling comparison, spec §5.6)
export TRACE_FILE TRACE_RATE
export NUM_SHARDS KS MIG_SRC MIG_DST MIG_LO MIG_HI ALIGN_BOUNDARIES L0_BUCKETS ALIGN_GROUPS
case "${TRACE_RATE:-}" in ''|*[!0-9]*|0) echo "TRACE_RATE=R (ops/s) is required (the env file has a placeholder until a knee ramp picks R)" >&2; exit 1 ;; esac
[ "$TRACE_ORDER" = 1 ] && export TRACE_WORKERS=${TRACE_WORKERS:-64}   # x --trace_pipeline 64 (client default) in flight (ordered mode only)
export SCAN_SPLIT=${SCAN_SPLIT:-0}
export PUT_RTT=0

export RUN_S=${RUN_S:-4500}
export AT_S=${AT_S:-1200}
export ROUTER_KS=${ROUTER_KS:-0}

# --- node layout + engine (= nutanix_overall1015 COMMON4) ---
export SWAP_NODES=${SWAP_NODES:-1}
export PER_NODE_CACHE=${PER_NODE_CACHE:-1}
export CACHE_HIGH=${CACHE_HIGH:-8192}
export CACHE_LOW=${CACHE_LOW:-8192}
export WB_MB=${WB_MB:-2048}
export MAX_WBN=${MAX_WBN:-2}
export MAX_BG=${MAX_BG:-40}
export SRV_LIBHDFS_OPTS=${SRV_LIBHDFS_OPTS:--Xmx4g}
export PARALLEL_FLUSH=${PARALLEL_FLUSH:-16}
export BUCKET_ALL=${BUCKET_ALL:-1}
export REMOTE=${REMOTE:-1}
export CSA_TASKS=${CSA_TASKS:-4}
export PROCP_MAX_ACCUM=${PROCP_MAX_ACCUM:-5}
export DRAIN_GATE=${DRAIN_GATE:-1}
export FLUSH_BEFORE_DRAIN=${FLUSH_BEFORE_DRAIN:-1}
export MIG_MODE=${MIG_MODE:-stopgo}
export STOPGO_SCOPE=all
export SG_WATCHDOG_S=${SG_WATCHDOG_S:-7200}
export MIG_MEMTABLE_REQUEST_FLUSH=${MIG_MEMTABLE_REQUEST_FLUSH:-0}
export MIG_MEMTABLE_POOL_SLOTS=${MIG_MEMTABLE_POOL_SLOTS:-1}
export DST_L0_STOP=${DST_L0_STOP:-1000}
export DST_L0_SLOW=${DST_L0_SLOW:-1000}
export MIG_ITER_READAHEAD_MB=${MIG_ITER_READAHEAD_MB:-8}
export CDF_MIG_WINDOWS=${CDF_MIG_WINDOWS:-100}
export GET_PERF_SAMPLE=${GET_PERF_SAMPLE:-100}
export SCAN_PERF_SAMPLE=${SCAN_PERF_SAMPLE:-10}
export PERF_SAMPLE=${PERF_SAMPLE:-1024}
export WALL_STATS=1

# --- mechanism arms (nutanix chain strings; pick with ARM=refomg|lockomg|keyiter|sstcopy, default by group) ---
XPORT="MIG_CACHE_TRANSPORT=rdma_push MIG_CACHE_PUSH_SRC=stage MIG_WARMUP_ZERO_COPY=0 MIG_CACHE_RECV_RING_MB=256 MIG_BLOCK_CACHE_MAX_TOTAL_MB=8192"
REFOMG="MIG_CACHE_POLICY=full $XPORT MIG_CACHE_SELECT=${MIG_CACHE_SELECT:-file} MIG_RELINK_DEFER_RELEASE=1"
LOCKOMG="MIG_CACHE_POLICY=meta MIG_RELINK_MODE=rename"
KEYITER="MIG_CACHE_POLICY=meta"
SSTCOPY="MIG_CACHE_POLICY=meta MIG_COPY_PIPELINE=1 MIG_COPY_PIPE_WRITERS=${MIG_COPY_PIPE_WRITERS:-16} MIG_COPY_PIPE_READERS=${MIG_COPY_PIPE_READERS:-4}"
export WL=${WL:-kvc}                 # run dir -> migration_mechanism_{MMDD}_kvc_{N}
export GRPS=${GRPS:-"G0 G5"}         # G0 = no migration, G5 = OMG (relink), G1 = key iteration, G8 = SST shipping (sst_copy)
ARM=${ARM:-}
if [ -z "$ARM" ]; then
  case "$GRPS" in *G5*) ARM=refomg ;; *G1*) ARM=keyiter ;; *G8*) ARM=sstcopy ;; *) ARM=none ;; esac
fi
case "$ARM" in
  refomg)  for kv in $REFOMG;  do export "$kv"; done ;;
  lockomg) for kv in $LOCKOMG; do export "$kv"; done ;;
  keyiter) for kv in $KEYITER; do export "$kv"; done ;;
  sstcopy) for kv in $SSTCOPY; do export "$kv"; done ;;
  none) ;;
  *) echo "unknown ARM=$ARM (refomg|lockomg|keyiter|sstcopy|none)" >&2; exit 1 ;;
esac

echo "=== preset: kvcache (LMCache x ServeGen KV-cache index trace, ordered replay) ==="
echo "  trace     $TRACE_FILE  rate=$TRACE_RATE ops/s  mode=$([ "$TRACE_ORDER" = 1 ] && echo "ordered workers=${TRACE_WORKERS:-?}" || echo "pool PUT_T=${PUT_T:-?}x${PUT_PIPE:-?} GET_T=${GET_T:-?}x${GET_PIPE:-?} SCAN_T=${SCAN_T:-?}")  env=$KVCACHE_ENV"
echo "  layout    NUM_SHARDS=$NUM_SHARDS KS=$KS  move [$MIG_LO,$MIG_HI) s$MIG_SRC->s$MIG_DST at t=${AT_S}s  ALIGN_BOUNDARIES=$ALIGN_BOUNDARIES  L0_BUCKETS=$L0_BUCKETS ALIGN_GROUPS=$ALIGN_GROUPS"
echo "  engine    cache ${CACHE_HIGH}/${CACHE_LOW} MB  memtable ${WB_MB}MBx${MAX_WBN}  max_bg $MAX_BG  CSA $CSA_TASKS  remote=$REMOTE  mig_mode=$MIG_MODE  arm=$ARM"
echo "  groups    $GRPS   RUN_S=$RUN_S"
exec bash "$(cd "$(dirname "$0")" && pwd)/run_group.sh"
