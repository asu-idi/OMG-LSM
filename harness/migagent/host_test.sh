#!/usr/bin/env bash
# migagent/host_test.sh -- [migagent 2026-10-20] two agents inside migagent_host_test
# (forked A = shard 0 = source, B = shard 1 = destination; see host_test.cc for why two processes), then the
# UNMODIFIED userclient's migration-only command for each mode, then the host-side checks. POSIX only: the fork
# is built WITH_HDFS=OFF, both DB dirs live under one directory (rename relink moves files across them).
#
#   ./build.sh && CAAS_SRC=... CAAS_BUILD=... ./build.sh migagent && migagent/host_test.sh
#   MODES="rename iter" migagent/host_test.sh        # subset
#
# modes: rename       relink, MIG_RELINK_MODE=rename (lock-OMG), flush-before-relink (default memtable step)
#        rename_block relink rename with MIGAGENT_MEMTABLE=block (typed memtable block via ExportMemTableRange)
#        iter         key iteration (OP 7 whole-key records between the two agents)
#        sst_copy     SST shipping (OP 16/30)
#        inplace      relink in place (OMG) = Storage-CP refcounts over HDFS: SKIPPED here (procp_server links
#                     libhdfs unconditionally and a WITH_HDFS=OFF fork has no env_hdfs); run it on the lab.
set -u
DIR="$(cd "$(dirname "$0")/.." && pwd)"
OUT=${OUT:-$DIR/build}
WORK=${WORK:-$OUT/host_test}
MODES=${MODES:-rename rename_block iter sst_copy inplace}
PORT_A=${PORT_A:-47051}; PORT_B=${PORT_B:-47052}
KEYS=${KEYS:-2000}
ID_LO=${ID_LO:-2}; ID_HI=${ID_HI:-4}                 # moved index ids [ID_LO, ID_HI) of A's 1,2,3,4
LO=$((ID_LO << 32)); HI=$((ID_HI << 32))              # --migrate_kg=lo:hi, lo = id_lo << 32 (§4.5 prefix-8)
TIMEOUT_S=${TIMEOUT_S:-300}
# [migagent rdma 2026-10-26] block-cache handoff checks (migagent/host_test.cc header): LISTEN = the agents' address (an
# RDMA stream needs this host's fabric address, e.g. the CN's data-network address), CACHE_MB > 0 = LRU block cache on both DBs,
# WARM / WARM_B = read passes on A (moved ids) / B (own ids), EXPECT_CACHE = all|none|any for B's first read pass over the
# moved keys (data-block misses: 0 / > 0 / report), FLUSH_TAIL=1 = every key flushed on A (what EXPECT_CACHE assumes).
# The cache knobs themselves (MIG_CACHE_POLICY, MIG_CACHE_TRANSPORT, MIG_CACHE_PUSH_SRC, MIG_CACHE_SELECT, ...) are
# taken from this script's environment, like every other MIG_* knob. UC = the userclient (default $OUT/userclient).
LISTEN=${LISTEN:-127.0.0.1}; CACHE_MB=${CACHE_MB:-0}; WARM=${WARM:-2}; WARM_B=${WARM_B:-0}; EXPECT_CACHE=${EXPECT_CACHE:-any}
UC=${UC:-$OUT/userclient}

for b in "$UC" "$OUT/migagent_host_test" "$OUT/libmigagent.so"; do
  [ -x "$b" ] || [ -f "$b" ] || { echo "missing $b (run ./build.sh and ./build.sh migagent first)" >&2; exit 2; }
done
export MIG_CACHE_POLICY=${MIG_CACHE_POLICY:-none}    # the agent refuses policies that need the host's block cache
unset MIG_MEMTABLE_TRANSPORT                          # the library sets tcp itself
# The fork installs MyTestCompactionService on EVERY DB::Open unless this is "off" (db_impl_open.cc); with it on,
# each compaction first dials the ProCP and falls back to local after ~20 s -- the lab sets it off for MyRocks too.
export CAAS_COMPACTION_SERVICE=${CAAS_COMPACTION_SERVICE:-off}
# --key_space is the userclient's WORKLOAD key space (the YCSB generator initialises over it: 2^35 hangs for minutes);
# the migration range comes from --migrate_kg alone, which the coordinator forwards verbatim, so keep it tiny.
KEY_SPACE=${KEY_SPACE:-32}

wait_file() { local f=$1 t=$2; local i=0; while [ ! -e "$f" ]; do sleep 0.2; i=$((i+1)); [ $i -ge $((t*5)) ] && return 1; done; return 0; }

overall=0
for mode in $MODES; do
  W=$WORK/$mode; rm -rf "$W"; mkdir -p "$W/cli"
  xfer=""; cli_extra=""; agent_env=""; HOLD=0
  case "$mode" in
    rename)       xfer=relink;   cli_extra="--relink_mode=rename"; agent_env="MIG_RELINK_MODE=rename" ;;
    rename_block) xfer=relink;   cli_extra="--relink_mode=rename"; agent_env="MIG_RELINK_MODE=rename MIGAGENT_MEMTABLE=block" ;;
    iter)         xfer=iter ;;
    sst_copy)     xfer=sst_copy ;;
    inplace)
      echo "=== [$mode] SKIP: in-place relink needs HDFS + Storage-CP (procp_server/env_hdfs); not buildable WITH_HDFS=OFF"
      echo "    lab command: STORAGE_CP_ADDR=<cp>:8020 agents + userclient --transfer=relink --storage_cp_addr=<cp>:8020"
      continue ;;
    inplace_posix)
      # [migagent rdma 2026-10-26] in-place relink (OMG) WITHOUT Storage-CP on one POSIX host: B references A's files by
      # external path; MIG_RELINK_DEFER_RELEASE keeps A's dropped files until B releases them (no refcount here), long
      # enough for the checks. For the block-cache transports (the CAB cells' relink mode; rename refuses policy full).
      xfer=relink; cli_extra="--relink_mode=inplace"
      agent_env="MIG_RELINK_MODE=inplace MIGAGENT_MEMTABLE=block MIG_RELINK_DEFER_RELEASE=1 MIG_RELINK_DEFER_RELEASE_TIMEOUT_MS=${DEFER_MS:-600000}"
      HOLD=1 ;;   # A keeps its obsolete files until B's checks are done (what Storage-CP's refcount does on the lab)
    *) echo "unknown mode $mode"; overall=1; continue ;;
  esac
  echo "=== [$mode] agents (A :$PORT_A shard 0 -> B :$PORT_B shard 1), keys/id=$KEYS, moving ids [$ID_LO,$ID_HI) = kg [$LO,$HI)"
  ( cd "$W" && env MIG_RELINK_MODE= $agent_env "$OUT/migagent_host_test" --dir_a="$W/a" --dir_b="$W/b" \
      --port_a=$PORT_A --port_b=$PORT_B --ready="$W/ready" --signal="$W/signal" --keys=$KEYS \
      --move_lo=$ID_LO --move_hi=$ID_HI --timeout_s=$TIMEOUT_S --listen=$LISTEN --cache_mb=$CACHE_MB --warm=$WARM \
      --warm_b=$WARM_B --expect_cache=$EXPECT_CACHE --flush_tail=${FLUSH_TAIL:-0} --hold_files=$HOLD \
      > "$W/host_test.out" 2>&1 ) &
  HT=$!
  if ! wait_file "$W/ready.A" 120 || ! wait_file "$W/ready.B" 120; then
    echo "[$mode] FAIL: agents not ready"; cat "$W/host_test.out"; touch "$W/signal"; wait $HT; overall=1; continue
  fi
  echo "--- [$mode] userclient (unmodified) migration-only command:"
  CMD=("$UC" "--shards=$LISTEN:$PORT_A,$LISTEN:$PORT_B" --workload=ycsb --key_space=$KEY_SPACE --mode=keyrange
       --put_threads=0 --scan_threads=0 --get_threads=0 --run_seconds=2 --migrate_enable=1 --migrate_at_s=0.01
       --migrate_src=0 --migrate_dst=1 "--migrate_kg=$LO:$HI" "--transfer=$xfer" --mig_mode=stopgo --stopgo_scope=all
       $cli_extra "--out_dir=$W/cli" "--migrate_log=$W/cli/migration.log")
  echo "    ${CMD[*]}"
  ( cd "$W/cli" && env MIG_RELINK_MODE= timeout $TIMEOUT_S "${CMD[@]}" > "$W/cli/userclient.out" 2>&1 ); cli_rc=$?
  touch "$W/signal"
  wait $HT; ht_rc=$?
  echo "--- [$mode] coordinator: rc=$cli_rc"
  grep -hE "\[stopgo\]|MOVED|DONE|ABORT|EXPORT fail|★" "$W/cli/userclient.out" "$W/cli/migration.log" 2>/dev/null | head -12
  echo "--- [$mode] stop window (ph_stop_window, s):"
  grep -h "ph_stop_window" "$W/cli/migration_breakdown.csv" 2>/dev/null || echo "    (no migration_breakdown.csv row)"
  echo "--- [$mode] agent logs (errors/aborts):"
  grep -hE "ABORT|ERROR|fatal|refused|★|flush-before-relink|typed block|started|RENAME" "$W/a/migagent.log" "$W/b/migagent.log" 2>/dev/null | head -14
  echo "--- [$mode] cache handoff lines (A src / B dst):"
  grep -hE "\[warmup\] (src|dst)|\[warmup:select\] mode|\[warmup:table\]|rdma_push wired|cache handoff wired" \
    "$W/a/migagent.log" "$W/b/migagent.log" 2>/dev/null | cut -c1-400 | head -20
  echo "--- [$mode] host checks:"
  cat "$W/host_test.out"
  if [ $cli_rc -eq 0 ] && [ $ht_rc -eq 0 ] && grep -q "DONE " "$W/cli/migration.log" 2>/dev/null; then
    echo "=== [$mode] PASS"
  else
    echo "=== [$mode] FAIL (userclient rc=$cli_rc host_test rc=$ht_rc)"; overall=1
  fi
done
echo "HOST_TEST_SH overall=$([ $overall -eq 0 ] && echo PASS || echo FAIL)"
exit $overall
