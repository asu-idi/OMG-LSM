#!/bin/bash
# ft_cell.sh -- one fault-tolerance cell: G5 OMG under FT_MODE=1 (WAL on, migration log on HDFS, separate Migration Module
# on the driver, durable Storage-CP), NINJ migrations of the same range back and forth with ONE cooperative crash each,
# then the "nothing acknowledged is lost" audit. Run it on compute node A, detached:
#     MODE=stopgo|live [SMOKE=1] [INJ="1 6 4"] setsid nohup bash run/ft_cell.sh > ft_cell.out 2>&1 < /dev/null &
# Platform: Nutanix-like YCSB zipfian 0.9, 1 KiB values, 57:41:2 PUT:GET:SCAN at RATE ops/s, two shards.
# Results: $OUT_ROOT/migration_mechanism_<MMDD>_<TAG>_<N>/G5/{ft/, srv_s*.log, ...}; summary lines in $LOG.
# Recovery timeline per migration: python3 run/ft_extract.py <run dir>/G5   (-> G5/ft/ft_recovery.csv)
#
# Injection points (index: role @ protocol step -> crash point compiled into the binaries, see common/ft_crash.h):
#   1 src@1 src_export_begin   2 src@2 src_after_memtable   3 dst@3 dst_after_prepare   4 OM@3 om_after_link
#   5 dst@4 dst_after_register 6 MM@5 mm_after_commit       7 src@6 src_after_drop      8 src@7 src_after_release
#   9 OM@7 om_after_release
# A crash before the commit record (1, 2, 3, 5) is undone (the range stays); any later one is completed (the range moves).
set -u
H=$(cd "$(dirname "$0")/.." && pwd)
. "${OMG_CLUSTER_ENV:-$H/cluster.env}"
MODE=${MODE:-stopgo}; RATE=${RATE:-195000}; TAG=${TAG:-ft${MODE:0:1}}
KS=${KS:-96000000}; MIG_HI=${MIG_HI:-9300000}; ALIGN_B=${ALIGN_B:-300340,9300000,48000000}
if [ "${SMOKE:-0}" = 1 ]; then   # a short shake-out: 4M keys, 20k ops/s, 3 injections
  KS=4000000; MIG_HI=2000000; ALIGN_B=300340,2000000; RATE=${RATE_SMOKE:-20000}; TAG=${TAG}s
  AT0=${AT0:-240}; GAP=${GAP:-150}; NINJ=${NINJ:-3}; INJ=${INJ:-"1 6 4"}   # undo / Migration Module redo / OM crash with retry
fi
AT0=${AT0:-900}; GAP=${GAP:-180}; NINJ=${NINJ:-9}; LEAD_S=${LEAD_S:-30}   # crash file written LEAD_S before the migration starts
RUN_EXTRA=${RUN_EXTRA:-420}
LOG=${FT_CELL_LOG:-$OMG_NODE_ROOT/ft_cell_${MODE}.log}; say(){ echo "[$(date '+%F %T')] $*" | tee -a "$LOG"; }
cd "$H" || exit 4
rsh(){ timeout 30 ssh -n -F "${OMG_SSH_CONFIG:-$HOME/.ssh/config}" -o BatchMode=yes -o ConnectTimeout=10 "$@"; }
export OUT_ROOT=${OUT_ROOT:-$OMG_NODE_ROOT/exp_out}
CN_A_HOST=$OMG_SUBNET.$OMG_CN_A; CN_B_HOST=$OMG_SUBNET.$OMG_CN_B; DRV=$OMG_SUBNET.$OMG_DRIVER
CP_HOST=${CP_HOST:-$DRV}           # the Ownership Module runs on its own node so that a crash of it kills nothing else
FT_DRIVER_DIR=${FT_DRIVER_DIR:-$OMG_NODE_ROOT/ft}
ft_local_dir(){ local _v="FT_LOCAL_DIR_${1##*.}"; echo "${!_v:-${FT_LOCAL_DIR:-$OMG_LOCAL_DIR/ftwal}}"; }
mkdir -p "$OUT_ROOT"

PLATFORM="WORKLOAD=ycsb YCSB_DIST=zipfian ZIPF_THETA=0.9 KEY_CLUSTERS=1 READ_OP=scan SCAN_MAX=16
 NUM_SHARDS=2 ROUTER_KS=0 SWAP_NODES=1 PER_NODE_CACHE=1 CACHE_HIGH=8192 CACHE_LOW=8192 WB_MB=2048
 ALIGN_GROUPS=64 L0_BUCKETS=64 MAX_BG=40 MAX_WBN=2 SRV_LIBHDFS_OPTS=-Xmx4g PARALLEL_FLUSH=16 BUCKET_ALL=1 REMOTE=1 CSA_TASKS=4 PROCP_MAX_ACCUM=5 DRAIN_GATE=1 FLUSH_BEFORE_DRAIN=1
 KS=$KS VS=1024 MIG_SRC=0 MIG_DST=1 MIG_LO=300340 MIG_HI=$MIG_HI ALIGN_BOUNDARIES=$ALIGN_B
 MIG_MEMTABLE_REQUEST_FLUSH=1 MIG_MEMTABLE_POOL_SLOTS=1"
POOLS="PUT_T=1024 PUT_PIPE=1 GET_T=1024 SCAN_T=128"
rates(){ echo "TPR=$(( $1 * 57 / 100 )) TGR=$(( $1 * 41 / 100 )) TSR=$(( $1 * 2 / 100 ))"; }
XPORT="MIG_CACHE_TRANSPORT=rdma_push MIG_CACHE_PUSH_SRC=stage MIG_WARMUP_ZERO_COPY=0 MIG_CACHE_RECV_RING_MB=256 MIG_BLOCK_CACHE_MAX_TOTAL_MB=8192"
E_OMG="MIG_CACHE_POLICY=full $XPORT MIG_CACHE_SELECT=file MIG_RELINK_DEFER_RELEASE=1"
# FT_WAL_SYNC=0: the WAL is written on every PUT and left to the page cache (durable across a process crash, which is
# what the kill emulates); 1 fsyncs per write group. STOPGO_LIFT_STALL=1: the pause lifts the write-stall triggers so
# admitted PUTs finish.
FT="FT_MODE=1 CP_HOST=$CP_HOST STORAGE_CP_DURABLE=1 STOPGO_DROP_DELAY_S=0 FT_STEP_GAP_S=0 FT_WAL_SYNC=${FT_WAL_SYNC:-0} MIG_MEMTABLE_FLUSH_TIMEOUT_S=120 MIG_RELINK_DEFER_RELEASE_TIMEOUT_MS=900000 STOPGO_LIFT_STALL=${STOPGO_LIFT_STALL:-1}"
INJ=(${INJ:-$(seq 1 $NINJ)}); NINJ=${#INJ[@]}
plan=""; for i in $(seq 0 $((NINJ-1))); do plan="$plan${plan:+;}300340:$MIG_HI:0:1@$((AT0 + i*GAP))"; done
RUN_S=$((AT0 + (NINJ-1)*GAP + RUN_EXTRA))
ROLE=(_ src src dst om dst mm src src om)
POINT=(_ src_export_begin src_after_memtable dst_after_prepare om_after_link dst_after_register mm_after_commit src_after_drop src_after_release om_after_release)
# The range X starts at s0; a point before the commit record is undone and X stays, every other point completes and X
# moves -- so the source of the k-th migration follows from the outcomes of the points before it (the Migration Module
# swaps the direction the same way, from its log).
ABORTS=(_ 1 1 1 0 1 0 0 0 0)
src_of(){ local k x=0 j; for ((k=1; k<$1; k++)); do j=${INJ[$((k-1))]}; [ "${ABORTS[$j]}" = 1 ] || x=$((1-x)); done; echo $x; }
crash_file_write(){  # $1 role (src|dst|om|mm) $2 shard of the role $3 point $4 cell's FT dir (same path on the CP host and the driver)
  case "$1" in
    om) if [ "$3" = om_after_release ]; then rsh "$DRV" "echo $3 > $4/ft_inject_om_before_drop"   # the MM arms it right before steps 6-7
        else rsh "$CP_HOST" "echo $3 > $4/ft_crash_om"; fi ;;
    mm) rsh "$DRV" "echo $3 > $4/ft_crash_mm" ;;
    *)  local h d; for h in "$CN_A_HOST" "$CN_B_HOST"; do d=$(ft_local_dir "$h"); rsh "$h" "mkdir -p $d; echo $3 > $d/ft_crash_s$2"; done ;;
  esac
}
mm_finals(){ rsh "$DRV" "grep -cE ',(DONE|ABORTED),' $1/mm_timeline.csv 2>/dev/null" | tr -dc '0-9'; }
crash_files_clear(){ local h; for h in "$CN_A_HOST" "$CN_B_HOST"; do rsh "$h" "rm -f $(ft_local_dir "$h")/ft_crash_s*"; done; }
injector(){  # waits for the Migration Module's start line, then arms one crash point per migration
  local ftd="" t0="" i target now cell_t0_ms; cell_t0_ms=$(date +%s%3N)
  for _ in $(seq 1 600); do   # up to 50 min for LOAD + the Migration Module start
    ftd=$(rsh "$DRV" "ls -dt $FT_DRIVER_DIR/*_${TAG}_*_G5 2>/dev/null | head -1")
    [ -n "$ftd" ] && t0=$(rsh "$DRV" "grep -m1 -oE 't3 mm main epoch_ms=[0-9]+' $ftd/migcoord.log 2>/dev/null | grep -oE '[0-9]+$'")
    [ -n "${t0:-}" ] && [ "$t0" -lt "$cell_t0_ms" ] && t0=""     # an older cell's Migration Module, not ours
    [ -n "${t0:-}" ] && break
    sleep 5
  done
  [ -z "${t0:-}" ] && { say "injector: migcoord never started (no t3 line) -> no injections"; return 1; }
  say "injector: migcoord t3=$t0 ms, ft dir $ftd"
  for k in $(seq 1 $NINJ); do
    i=${INJ[$((k-1))]}
    target=$(( t0 + (AT0 + (k-1)*GAP) * 1000 - LEAD_S * 1000 ))
    now=$(date +%s%3N); [ "$now" -lt "$target" ] && sleep $(( (target - now) / 1000 ))
    if [ "$k" -gt 1 ]; then   # never arm while the previous migration (or its recovery) is still running
      local fin; for _ in $(seq 1 60); do fin=$(mm_finals "$ftd"); [ "${fin:-0}" -ge $((k-1)) ] && break; sleep 2; done
      [ "${fin:-0}" -lt $((k-1)) ] && say "injector: migration $((k-1)) not final yet (finals=$fin) -- arming anyway"
    fi
    local src shard; src=$(src_of $k); shard=$src; [ "${ROLE[$i]}" = dst ] && shard=$((1-src))
    crash_file_write "${ROLE[$i]}" "$shard" "${POINT[$i]}" "$ftd"
    say "injector: migration $k (point $i) armed: ${ROLE[$i]}(s$shard) ${POINT[$i]} src=s$src"
  done
  say "injector: all $NINJ points armed"
}
say "START ft cell MODE=$MODE RATE=$RATE TAG=$TAG injections=${INJ[*]} plan=$plan RUN_S=$RUN_S"
crash_files_clear
injector & INJP=$!
# shellcheck disable=SC2086
env $PLATFORM $POOLS $(rates "$RATE") $E_OMG $FT WL="$TAG" GRPS=G5 MIG_MODE=$MODE RELINK_CATCHUP=$([ "$MODE" = live ] && echo 1 || echo 0) \
    FT_PLAN="$plan" AT_S=$AT0 RUN_S=$RUN_S bash run/run_group.sh >> "$OMG_NODE_ROOT/ft_cell_${MODE}_rg.log" 2>&1; rc=$?
kill $INJP 2>/dev/null; crash_files_clear
d=$(ls -dt $OUT_ROOT/migration_mechanism_*_${TAG}_* 2>/dev/null | head -1)
say "END rc=$rc -> $d $( [ -f "$d/DONE" ] && echo DONE || echo NO-DONE )"
say "audit: $(grep -h 'RESULT' $d/G5/ft/audit.log 2>/dev/null | tail -1)"
say "migcoord timeline: $(wc -l < $d/G5/ft/mm_timeline.csv 2>/dev/null) rows; crashes: $(grep -h 'ft-crash' $d/G5/srv_s*.log $d/G5/ft/migcoord.log 2>/dev/null | wc -l) in CN/MM logs"
