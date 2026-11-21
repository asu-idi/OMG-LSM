#!/usr/bin/env bash
# CAB on MyRocks/fork/HDFS, orchestrated FROM node 53 (launch detached). Design of 2026-10-19 (user):
# all 20 tenants on 53, 54 empty; later cells move the hot small tenants to 54.
#   run_cab.sh emul <speed> <cpus|all> <dbids> [at_s] [dstwarm]   route-flip emulation; SHIP=1 [SHIP_MODE=stopgo|live]
#                                               [SHIP_P=4] = SST shipping: hold, copy the set's SST files on HDFS to
#                                               /kg/ship_emul/<label>/ (left there), then flip; KITER=1 [KITER_MODE=stopgo|live]
#                                               [KITER_P=4] = key iteration: hold, re-PUT the set's keys (kiter read on 53 |
#                                               kiter write on 54) into /kg/keyiter_emul/<label>/s<i>/ (left there), then flip
#   MIG=rename|inplace|iter|sst_copy emul ...   REAL migration through the in-process agents (mysqld restarted with the
#                                               mode's env; 54 tables of the set must be EMPTY): at at_s hold + drain the set,
#                                               run the unmodified userclient once per tenant, then flip. DRAIN_MAX_S, MIG_TMO_S. MIG_ANALYZE_DST=1 = ANALYZE TABLE on 54 for the set before the flip (statistics handoff, logged).
#                                               [migphase 2026-10-27] MIG_SRV_ENV_54 = extra agent env for 54's mysqld only (e.g. LIBHDFS_OPTS=-Xmx8g
#                                               for the 16-writer pipelined copy). Each MIG cell gets its own per-phase migration trace on each CN
#                                               (MIGAGENT_PHASE_CSV=$R/log/migphase_<label>_s<i>.csv: the library truncates the file at every mysqld
#                                               start, so the fixed default migphase_s<i>.csv kept only the last start = header-only after cell4x's
#                                               post-cell restart) and mig_collect copies it, the agents' log lines of the cell and the effective
#                                               knobs into ramp/<label>/mig/ -- the files Figure 14 (make_decomp_eval.py) decomposes, like
#                                               run_group.sh's G*/migphase_s*.csv for the KV cells.
#   run_cab.sh probe <speed> [cpus|all] [label]   one load run on 53: cold restart (optionally mysqld pinned to a
#                                               cpu list, e.g. "0-31"), CN sampler, driver
#                                               on 71 (detached, DONE polled), collect to myrocks/out/ramp/<label>/
# Driver settings (env): Q23=rollback|commit (rollback = load finding only, no KV writes), RUN_S=1800, WIN_LO=900,
# WIN_HI=1800, GRACE_S=300, POOL=256, TMO=900, TMO_PER_SF=120, PLAN=auto, SCAN_MIN_SF=2, SKIP_FILL=1, JOIN_MB=256,
# BASE=<base.csv on 71 or empty>, EXTRA="<more replay_tcp.py args>".
# log: myrocks/logs/cab.log ; per-run driver log on 71: cab_hdfs/out/<label>/driver.log
set -uo pipefail
_CAB_SELF=$(cd "$(dirname "$0")" && pwd -P)
. "${OMG_CLUSTER_ENV:-$_CAB_SELF/../../harness/cluster.env}"   # MYROCKS_DIR, CAB_DIR come from there too
R=${MYROCKS_DIR:?set MYROCKS_DIR (myrocks/build.sh work dir, same path on both compute nodes; $R/scripts -> <repo>/myrocks)}
SSH="ssh -F ${OMG_SSH_CONFIG:-$HOME/.ssh/config} -o ControlMaster=auto -o ControlPath=${TMPDIR:-/tmp}/cm_cab_%h -o ControlPersist=7200"
# (connection reuse: a fresh ssh 53->71 costs ~6.7 s, which padded every hold/flip until 10-20 00:05)
# D71 = the driver, CN53 / CN54 = compute nodes A / B (named after the testbed this was written on)
D71=$OMG_SUBNET.$OMG_DRIVER; CN53=$OMG_SUBNET.$OMG_CN_A; CN54=$OMG_SUBNET.$OMG_CN_B
X=${CAB_DIR:?set CAB_DIR (CAB work dir on the driver and the CNs; $X/scripts -> <repo>/workloads/cab)}
PY=${CAB_PYTHON:-python3}   # needs pymysql (replay_tcp.py)
TEN=${CAB_TENANTS:-$X/data/k${CAB_K:-10}/tenants.txt}
EXP_OLD=$OMG_HARNESS_DIR; CP_ADDR=$CN53:8020   # [migagent] coordinator + Storage-CP
export MYROCKS_DIR=$R CAB_DIR=$X   # for restore_orders.py and the helpers
UC=${UC:-$EXP_OLD/build/userclient}
Q23=${Q23:-rollback}; RUN_S=${RUN_S:-1800}; WIN_LO=${WIN_LO:-900}; WIN_HI=${WIN_HI:-1800}; GRACE_S=${GRACE_S:-300}
POOL=${POOL:-256}; TMO=${TMO:-900}; TMO_PER_SF=${TMO_PER_SF:-120}; PLAN=${PLAN:-auto}; SCAN_MIN_SF=${SCAN_MIN_SF:-2}
SKIP_FILL=${SKIP_FILL:-1}; JOIN_MB=${JOIN_MB:-1024}; BASE=${BASE:-}; EXTRA=${EXTRA:-}
mkdir -p $R/out/ramp
exec >> $R/logs/cab.log 2>&1

log() { echo "[$(date -Is)] $*"; }
cn() { local h=$1; shift; if [ "$h" = "$CN53" ]; then bash -c "$*"; else $SSH $h "$*"; fi; }

mig_collect() {  # [migphase 2026-10-27] label since mig env53 env54: this cell's per-phase migration trace from both agents, the
  # agents' log lines since the cell's mysqld restart and the effective knobs -> ramp/<label>/mig/ (Figure 14's input; before
  # this the trace was lost: one fixed path per CN, truncated at every mysqld start, never copied). Read-only on the nodes; a
  # missing file is logged with a ★, never fatal -- the cell's other data stays valid.
  local label=$1 since=$2 out=$R/out/ramp/$1/mig f h lib; mkdir -p $out
  f=$R/log/migphase_${label}_s0.csv
  if [ -s $f ]; then cp $f $out/migphase_s0_node53.csv; else log "  ★mig_collect: $f missing or empty on 53"; fi
  if $SSH $CN54 "cat $R/log/migphase_${label}_s1.csv" > $out/migphase_s1_node54.csv 2>/dev/null && [ -s $out/migphase_s1_node54.csv ]; then :
  else log "  ★mig_collect: migphase_${label}_s1.csv missing or empty on 54"; rm -f $out/migphase_s1_node54.csv; fi
  awk -v t="$since" 'substr($0,1,19) >= t' $R/log/migagent_s0.log > $out/migagent_s0_node53.log 2>/dev/null || true
  $SSH $CN54 "awk -v t='$since' 'substr(\$0,1,19) >= t' $R/log/migagent_s1.log" > $out/migagent_s1_node54.log 2>/dev/null || true
  { echo "label=$label"; echo "since=$since"; echo "mig=$3"; echo "env53=$4"; echo "env54=$5"
    lib=$(awk -F= '/^rocksdb_migagent_lib=/{print $2}' $R/my.cnf); echo "lib53=$lib $(md5sum $lib 2>/dev/null | cut -c1-32)"
    echo "lib54=$($SSH $CN54 "l=\$(awk -F= '/^rocksdb_migagent_lib=/{print \$2}' $R/my.cnf); echo \$l \$(md5sum \$l 2>/dev/null | cut -c1-32)" 2>/dev/null)"
    echo "libhdfs_opts53=$(grep -oE "jvm='[^']*'" $R/log/mysqld.out | tail -n 1)"
    echo "libhdfs_opts54=$($SSH $CN54 "grep -oE \"jvm='[^']*'\" $R/log/mysqld.out | tail -n 1" 2>/dev/null)"
    for h in 53 54; do
      echo "--- agent start lines, $h (knobs / started / migphase):"
      grep -h "\[migagent\] knobs\|\[migagent\] started\|\[migphase\]" $out/migagent_s$(( h - 53 ))_node$h.log 2>/dev/null | head -n 6
    done
    echo "--- pipeline / iteration lines (both agents):"
    grep -h "\[sst_pipe\] dst: session\|\[sst_copy\] shipped\|\[sst_copy\] src: flush-before-copy\|\[iter\] src\|\[iter\] dst: done\|\[export TIMING\]" $out/migagent_s0_node53.log $out/migagent_s1_node54.log 2>/dev/null | cut -c1-300 | head -n 24
  } > $out/agent_env.txt
  for f in migphase_s0_node53.csv migphase_s1_node54.csv; do
    [ -f $out/$f ] && log "  mig_collect: $f $(( $(wc -l < $out/$f) - 1 )) rows: $(awk -F, 'NR>1{c[$3"/"$4"/"$5]++} END{for (k in c) printf "%s×%d ", k, c[k]}' $out/$f | cut -c1-260)"
  done
  log "  mig_collect: agent log lines since $since: 53=$(wc -l < $out/migagent_s0_node53.log) 54=$(wc -l < $out/migagent_s1_node54.log) -> $out/ (+ agent_env.txt)"
}

guard() {  # refuse to start on a sick node (2026-10-18: a runaway chain ate 730 GB on 53)
  local a53 n53
  a53=$(awk '/MemAvailable/{print int($2/1048576)}' /proc/meminfo); n53=$(ps -u "$(id -u)" -o pid= | wc -l)
  log "guard: 53 avail ${a53} GB, our procs ${n53}"
  [ "${a53:-0}" -ge 100 ] && [ "${n53:-99999}" -lt 3000 ] || { log "GUARD FAILED, stop"; return 1; }
}

cred() {  # driver credentials on the driver (the `cab` user: myrocks/mysqld_hdfs.sh user; same cab_pw on both CNs)
  $SSH $D71 "printf '[client]\nuser=cab\npassword=%s\nport=3399\n' '$(cat $R/cab_pw)' > $X/cab.cnf && chmod 600 $X/cab.cnf"
}

driver() {  # label deadline_s cmd...  -> run detached on 71, poll its DONE file
  local label=$1 deadline=$2; shift 2
  $SSH $D71 "mkdir -p $X/out/$label && cd $X && setsid nohup $* > $X/out/$label/driver.log 2>&1 < /dev/null &" || return 1
  local t=0
  while ! $SSH $D71 "test -f $X/out/$label/DONE"; do
    sleep 30; t=$((t + 30))
    if [ $t -ge "$deadline" ]; then
      log "driver $label passed its ${deadline}s deadline: killing it so it cannot overlap the next run"
      $SSH $D71 "pkill -u \$(id -u) -f 'out/$label ' ; sleep 2; pkill -9 -u \$(id -u) -f 'out/$label '"
      return 1
    fi
  done
}

print_summary() {  # label -> host verdict lines + per-tenant lines from summary.json
  python3 -I - "$R/out/ramp/$1/summary.json" <<'EOF' 2>&1
import json, sys
d = json.load(open(sys.argv[1]))
for h, v in d["hosts"].items():
    print(f"  host {h}: {v['verdict']} | arr/min {v['win_arrival_per_min']} ok/min {v['win_completion_per_min']} ok_ratio {v['win_ok_ratio']} | backlog {v['backlog_first_third']}->{v['backlog_last_third']} | lat p50 {v['lat_p50']} p99 {v['lat_p99']} | tmo {v['win_timeouts']} cut {v['win_cut']} | max_running {v['max_running']}")
small = [(k, v) for k, v in d["tenants"].items() if v.get("plan") == "index"]
big = [(k, v) for k, v in d["tenants"].items() if v.get("plan") == "scan"]
for name, grp in (("index tenants", small), ("scan tenants", big)):
    for k, v in sorted(grp, key=lambda kv: int(kv[0])):
        print(f"  {name} {k:>2} sf {v['sf']:>4}: n {v['n']:>5} lat p50 {v['lat_p50']} p99 {v['lat_p99']} svc p50 {v['svc_p50']} | {v['verdict']}")
EOF
}

do_probe() {  # speed cpus label
  local s=$1 cpus=${2:-all} label=${3:-} tenants
  [ -n "$label" ] || label="all53_s${s}_c${cpus//[^0-9a-z]/}_$(date +%m%d%H%M)"
  tenants=$(awk -v h=$CN53 '{printf "%s%s:%s:%s", (NR>1?",":""), $1, h, $2}' $TEN)
  guard || return 1
  cred
  $R/scripts/mysqld_hdfs.sh stop > /dev/null 2>&1; sleep 3
  if [ "$cpus" = all ]; then $R/scripts/mysqld_hdfs.sh start || { log "mysqld start FAILED"; return 1; }
  else MYSQLD_CPUS="$cpus" $R/scripts/mysqld_hdfs.sh start || { log "mysqld start FAILED"; return 1; }; fi
  $X/scripts/cn_sampler.sh start $R/out/cn_sampler_$label.csv 5 || { log "sampler FAILED"; return 1; }
  log "probe $label start (speed=$s cpus=$cpus q23=$Q23 run_s=$RUN_S window=[$WIN_LO,$WIN_HI) plan=$PLAN scan_min_sf=$SCAN_MIN_SF skip_fill=$SKIP_FILL join_mb=$JOIN_MB pool=$POOL base=${BASE:-none})"
  driver $label $((RUN_S + GRACE_S + 1800)) "$PY -I scripts/replay_tcp.py --tenants '$tenants' --hosts $CN54 --streams streams/small_1tb_10cpu --out out/$label --cnf $X/cab.cnf --speed $s --run_s $RUN_S --win_lo $WIN_LO --win_hi $WIN_HI --grace_s $GRACE_S --q23 $Q23 --plan $PLAN --scan_min_sf $SCAN_MIN_SF --scan_skip_fill_cache $SKIP_FILL --join_buffer_mb $JOIN_MB --timeout_s $TMO --timeout_per_sf $TMO_PER_SF --max_inflight $POOL --sample_s 5 --control $X/out/$label/control.json --state $X/out/$label/state.json ${BASE:+--base $BASE} $EXTRA"
  local rc=$?
  $X/scripts/cn_sampler.sh stop > /dev/null
  mkdir -p $R/out/ramp/$label
  $SSH $D71 "tar -C $X/out -cf - $label" | tar -C $R/out/ramp -xf -
  cp $R/out/cn_sampler_$label.csv $R/out/ramp/$label/cn_53.csv
  log "probe $label driver rc=$rc"
  print_summary $label
  python3 -I $X/scripts/cn_window.py $R/out/ramp/$label 2>&1 | while IFS= read -r l; do log "$l"; done   # CN CPU / RSS / NIC over the window
  echo "$label" > $R/out/ramp/LAST_LABEL
  return $rc
}

do_warm() {  # dbid speed run_s : one tenant alone on a COLD 54 -> how fast its cache warms (hit ratio / latency vs time)
  local dbid=$1 s=$2 run=${3:-1500} label tenants
  label="warm54_t${dbid}_s${s}_$(date +%m%d%H%M)"
  tenants=$(awk -v d="$dbid" -v h=$CN54 '$1==d {printf "%s:%s:%s", $1, h, $2}' $TEN)
  [ -n "$tenants" ] || { log "no tenant $dbid"; return 1; }
  cred
  $SSH $CN54 "$R/scripts/mysqld_hdfs.sh stop > /dev/null 2>&1; sleep 3; $R/scripts/mysqld_hdfs.sh start" || { log "54 start FAILED"; return 1; }
  $SSH $CN54 "$X/scripts/cn_sampler.sh start $R/out/cn_sampler_$label.csv 5" || { log "54 sampler FAILED"; return 1; }
  log "warm $label start (tenant $dbid on cold 54, speed=$s run_s=$run plan=$PLAN)"
  driver $label $((run + GRACE_S + 1200)) "$PY -I scripts/replay_tcp.py --tenants '$tenants' --streams streams/small_1tb_10cpu --out out/$label --cnf $X/cab.cnf --speed $s --run_s $run --win_lo $((run / 2)) --win_hi $run --grace_s $GRACE_S --q23 $Q23 --plan $PLAN --scan_min_sf $SCAN_MIN_SF --scan_skip_fill_cache $SKIP_FILL --join_buffer_mb $JOIN_MB --timeout_s $TMO --timeout_per_sf $TMO_PER_SF --max_inflight 64 --sample_s 5 $EXTRA"
  local rc=$?
  $SSH $CN54 "$X/scripts/cn_sampler.sh stop" > /dev/null
  mkdir -p $R/out/ramp/$label
  $SSH $D71 "tar -C $X/out -cf - $label" | tar -C $R/out/ramp -xf -
  $SSH $CN54 "cat $R/out/cn_sampler_$label.csv" > $R/out/ramp/$label/cn_54.csv
  log "warm $label driver rc=$rc"
  python3 -I - "$R/out/ramp/$label" <<'EOF' 2>&1
import csv, json, sys, pathlib
d = pathlib.Path(sys.argv[1]); st = [r for r in csv.DictReader(open(d / "status.csv")) if r["host"].endswith(".54")]
q = list(csv.DictReader(open(d / "queries.csv")))
print("  minute | hit ratio | Gets/s | miss/s | queries done | lat p50 | lat p99 (s)")
for m in range(0, int(float(st[-1]["t_s"]) // 60) + 1):
    rows = [r for r in st if m * 60 <= float(r["t_s"]) < (m + 1) * 60]
    qs = [float(r["lat_s"]) for r in q if r["status"] == "ok" and m * 60 <= float(r["end_s"]) < (m + 1) * 60]
    if not rows: continue
    hit = sum(float(r["bc_hit"]) for r in rows); miss = sum(float(r["bc_miss"]) for r in rows)
    qs.sort()
    print(f"  {m:6d} | {hit / max(1, hit + miss):9.3f} | {sum(float(r['get']) for r in rows) / len(rows):6.0f} | {miss / len(rows):6.0f} | {len(qs):12d} | {qs[len(qs)//2] if qs else float('nan'):7.2f} | {qs[int(0.99*(len(qs)-1))] if qs else float('nan'):7.2f}")
EOF
  echo "$label" > $R/out/ramp/LAST_WARM
  return $rc
}

ship_list() {  # moveset outfile : "bytes hdfs_path" for every SST file on 53 that holds any index of the set
  # (whole files, as SST shipping copies them). Opens the tables first (ROCKSDB_DDL names are filled on open).
  local ms=$1 out=$2 tabs ids dbdir MY="$R/install/bin/mysql --defaults-file=$R/my.cnf -N"
  for d in ${ms//,/ }; do for t in region nation supplier customer part partsupp orders lineitem; do
    $MY -e "SELECT 1 FROM cab.${t}_$((100 + d)) LIMIT 1" > /dev/null; done; done
  tabs=$(for d in ${ms//,/ }; do printf "'%s'," $((100 + d)); done | sed 's/,$//')
  ids=$($MY -e "SELECT GROUP_CONCAT(index_number) FROM information_schema.ROCKSDB_DDL WHERE table_schema='cab' AND SUBSTRING_INDEX(table_name, '_', -1) IN ($tabs)")
  [ -n "$ids" ] && [ "$ids" != NULL ] || { log "ship_list: no index ids for {$ms}"; return 1; }
  $MY -e "SELECT DISTINCT sst_name FROM information_schema.ROCKSDB_INDEX_FILE_MAP WHERE index_number IN ($ids)" > $out.names
  local n impure; n=$(grep -c . $out.names)
  [ "$n" -gt 0 ] || { log "ship_list: no SST files for {$ms}"; return 1; }
  impure=$($MY -e "SELECT COUNT(DISTINCT sst_name) FROM information_schema.ROCKSDB_INDEX_FILE_MAP WHERE sst_name IN ($(sed "s/.*/'&'/" $out.names | paste -sd,)) AND index_number NOT IN ($ids)")
  dbdir=$(awk -F= '/^rocksdb_datadir=/{print $2}' $R/my.cnf)
  ( export HADOOP_HOME=$OMG_HADOOP_HOME HADOOP_USER_NAME=$OMG_HDFS_USER JAVA_HOME=$OMG_JAVA_HOME
    timeout 300 $HADOOP_HOME/bin/hdfs dfs -du $(sed "s#^#hdfs://$OMG_SUBNET.$OMG_NN:${OMG_NN_PORT:-9000}$dbdir/#" $out.names) ) | awk 'NF >= 2 {print $1, $NF}' > $out
  local m b; m=$(grep -c . $out); b=$(awk '{s += $1} END {printf "%.2f", s / 1e9}' $out)
  [ "$m" = "$n" ] || { log "ship_list: $n files listed, $m sized"; return 1; }
  log "ship_list {$ms}: index ids [$ids], $n SST files, $b GB, $impure files also hold other tenants' keys"
}

kiter_plan() {  # moveset P out : P lines of index ids (LPT by SST data size) for key iteration; out.expected = keys
  local ms=$1 P=$2 out=$3 tabs ids MY="$R/install/bin/mysql --defaults-file=$R/my.cnf -N"
  for d in ${ms//,/ }; do for t in region nation supplier customer part partsupp orders lineitem; do
    $MY -e "SELECT 1 FROM cab.${t}_$((100 + d)) LIMIT 1" > /dev/null; done; done
  tabs=$(for d in ${ms//,/ }; do printf "'%s'," $((100 + d)); done | sed 's/,$//')
  ids=$($MY -e "SELECT GROUP_CONCAT(index_number) FROM information_schema.ROCKSDB_DDL WHERE table_schema='cab' AND SUBSTRING_INDEX(table_name, '_', -1) IN ($tabs)")
  [ -n "$ids" ] && [ "$ids" != NULL ] || { log "kiter_plan: no index ids for {$ms}"; return 1; }
  $MY -e "SELECT index_number, SUM(data_size) FROM information_schema.ROCKSDB_INDEX_FILE_MAP WHERE index_number IN ($ids) GROUP BY index_number ORDER BY 2 DESC" |
    awk -v p="$P" '{best = 0; for (i = 1; i < p; i++) if (load[i] < load[best]) best = i; load[best] += $2; grp[best] = grp[best] (grp[best] ? "," : "") $1}
                   END {for (i = 0; i < p; i++) if (grp[i]) printf "%s\t%.2f\n", grp[i], load[i] / 1e9}' > $out.sized
  cut -f1 $out.sized > $out
  $MY -e "SELECT SUM(num_rows) FROM information_schema.ROCKSDB_INDEX_FILE_MAP WHERE index_number IN ($ids)" > $out.expected
  [ -s $out ] || { log "kiter_plan: no SST data for {$ms}"; return 1; }
  log "kiter_plan {$ms}: $(echo $ids | tr ',' '\n' | wc -l) indexes, expected keys $(cat $out.expected), streams (GB): $(cut -f2 $out.sized | paste -sd/)"
}

do_emul() {  # speed cpus moveset at_s dstwarm : "instant OMG" emulation = route flip to 54, whose copy is pre-loaded
  # moveset = comma dbids already loaded on 54 (KEEP_DDL=1, same index ids); at_s = hold+flip time (driver s);
  # dstwarm=1 -> before the run, replay the move set against 54 for WARM_S (default 600 s) so 54's cache holds
  # it (stands in for OMG's cache transfer); dstwarm=0 -> 54 cold-restarted. Q23 must be rollback (two copies).
  local s=$1 cpus=${2:-all} ms=$3 at=${4:-900} dw=${5:-0} label tenants mt
  local ship=${SHIP:-0} smode=${SHIP_MODE:-stopgo} tag="" kit=${KITER:-0} kmode=${KITER_MODE:-stopgo} kp=${KITER_P:-4}
  local mig=${MIG:-} env53="" env54=""   # MIG=rename|inplace|iter|sst_copy = REAL migration through the in-process agents
  [ "$ship" = 1 ] && [ "$kit" = 1 ] && { log "emul: SHIP=1 and KITER=1 are exclusive"; return 1; }
  [ -n "$mig" ] && { [ "$ship" = 1 ] || [ "$kit" = 1 ]; } && { log "emul: MIG is exclusive with SHIP/KITER"; return 1; }
  [ "$ship" = 1 ] && tag="_ship${smode}"
  [ "$kit" = 1 ] && tag="_kiter${kmode}${kp}"
  if [ -n "$mig" ]; then
    case "$mig" in
      rename)   env53="MIG_RELINK_MODE=rename";  env54="MIG_RELINK_MODE=rename" ;;
      inplace)  env53="MIG_RELINK_MODE=inplace STORAGE_CP_ADDR=$CP_ADDR"; env54="MIG_RELINK_MODE=inplace STORAGE_CP_ADDR=$CP_ADDR" ;;
      iter|sst_copy) ;;
      *) log "emul: MIG must be rename|inplace|iter|sst_copy"; return 1 ;;
    esac
    env53="$env53 ${MIG_SRV_ENV:-}"; env54="$env54 ${MIG_SRV_ENV:-}"   # [2026-10-20] agent knobs for both mysqlds, e.g. MIGAGENT_COPY_PIPELINE=1 MIGAGENT_COPY_PIPE_WRITERS=4 (pipelined SST shipping)
    tag="_mig${mig}${MIG_LABEL_TAG:-}"; [ "$dw" = 0 ] || { log "emul: MIG needs dstwarm=0 (the destination holds nothing before the move)"; return 1; }   # MIG_LABEL_TAG e.g. _cache
  fi
  label="emul_${ms//,/-}_s${s}_c${cpus//[^0-9a-z]/}_w${dw}_h${HOLD_S:-0}${tag}_$(date +%m%d%H%M)"
  local since; since=$(date '+%Y-%m-%d %H:%M:%S')   # [migphase] the agents' log lines of this cell start here (mig_collect)
  if [ -n "$mig" ]; then   # [migphase 2026-10-27] one per-phase trace per cell and CN (see the header); MIG_SRV_ENV_54 = 54 only
    env53="$env53 MIGAGENT_PHASE_CSV=$R/log/migphase_${label}_s0.csv"
    env54="$env54 MIGAGENT_PHASE_CSV=$R/log/migphase_${label}_s1.csv ${MIG_SRV_ENV_54:-}"
  fi
  tenants=$(awk -v h=$CN53 '{printf "%s%s:%s:%s", (NR>1?",":""), $1, h, $2}' $TEN)
  mt=$(awk -v h=$CN54 -v set=",$ms," 'index(set, ","$1",") {printf "%s%s:%s:%s", (n++?",":""), $1, h, $2}' $TEN)
  # [fence 2026-10-21] a route-flip EMULATION keeps two copies of the moved tenants, so its Q23 must roll back; a REAL move
  # (MIG) has one copy and the write fence in the source's MyRocks refuses commits to a range being exported or handed off
  # (ER_LOCK_DEADLOCK -> replay_tcp.py re-runs the Q23 at the new owner), so MIG cells may COMMIT.
  [ -n "$mig" ] || [ "$Q23" = rollback ] || { log "emul without MIG needs Q23=rollback (two copies of the moved tenants)"; return 1; }
  guard || return 1
  cred
  for d in ${ms//,/ }; do
    for t in lineitem orders; do
      c54=$($SSH $CN54 "$R/install/bin/mysql --defaults-file=$R/my.cnf -N -e 'SELECT COUNT(*) FROM cab.${t}_$((100 + d))'")
      c53=$($R/install/bin/mysql --defaults-file=$R/my.cnf -N -e "SELECT COUNT(*) FROM cab.${t}_$((100 + d))")
      if [ -n "$mig" ]; then   # real move: 54's tables of the set must be EMPTY (same index ids), 53's complete
        [ "$c54" = 0 ] && [ "$c53" != 0 ] || { log "tenant $d ${t}: 54 has $c54 rows, 53 has $c53 -> 54 must be empty for a real move"; return 1; }
      else                     # emulation: the 54 copy must exist and be complete
        [ "$c54" = "$c53" ] && [ "$c54" != 0 ] || { log "tenant $d ${t}: 54 has $c54 rows, 53 has $c53 -> load it on 54 first"; return 1; }
      fi
    done
  done
  if [ "$mig" = inplace ] && ! ss -ltn | awk '{print $4}' | grep -qE ":8020$"; then   # Storage-CP refcount service
    log "starting procp_server via $EXP_OLD/ops/start_cp.sh"
    PRO_CP_ADDR=$CP_ADDR bash $EXP_OLD/ops/start_cp.sh > $R/logs/start_cp_$label.out 2>&1 || { log "procp start failed"; return 1; }
  fi
  $R/scripts/mysqld_hdfs.sh stop > /dev/null 2>&1; sleep 3
  if [ "$cpus" = all ]; then env $env53 $R/scripts/mysqld_hdfs.sh start || return 1; else env $env53 MYSQLD_CPUS="$cpus" $R/scripts/mysqld_hdfs.sh start || return 1; fi
  $SSH $CN54 "$R/scripts/mysqld_hdfs.sh stop > /dev/null 2>&1; sleep 3; env $env54 $R/scripts/mysqld_hdfs.sh start" || return 1
  if [ -n "$mig" ]; then   # agents up on both CNs; per-tenant wire ranges from the index ids (identical on both sides)
    sleep 2
    for h in $CN53 $CN54; do cn $h "ss -ltn | awk '{print \$4}' | grep -qE ':7900$'" || { log "no migration agent listening on $h:7900"; return 1; }; done
    : > $R/out/mig_$label.ranges
    for d in ${ms//,/ }; do
      for t in region nation supplier customer part partsupp orders lineitem; do $R/install/bin/mysql --defaults-file=$R/my.cnf -N -e "SELECT 1 FROM cab.${t}_$((100 + d)) LIMIT 1" > /dev/null; done
      read -r idlo idhi < <($R/install/bin/mysql --defaults-file=$R/my.cnf -N -e "SELECT MIN(index_number), MAX(index_number)+1 FROM information_schema.ROCKSDB_DDL WHERE table_schema='cab' AND SUBSTRING_INDEX(table_name,'_',-1)='$((100 + d))'")
      echo "$d $((idlo << 32)) $((idhi << 32)) $idlo $idhi" >> $R/out/mig_$label.ranges
    done
    log "mig $mig ranges: $(awk '{printf "%s:[%s,%s) ", $1, $4, $5}' $R/out/mig_$label.ranges)"
  fi
  if [ "$ship" = 1 ]; then   # SST-shipping emulation: the file list is fixed before the run (read-only load: no flush/compaction)
    [ "$dw" = 0 ] || log "emul $label: WARNING SST shipping carries no cache, dstwarm=$dw"
    $R/scripts/mysqld_hdfs.sh plugins > /dev/null 2>&1   # ROCKSDB_DDL / ROCKSDB_INDEX_FILE_MAP (idempotent)
    ship_list "$ms" $R/out/ship_$label.txt || { log "emul $label: ship_list failed, cell not run"; return 1; }
  fi
  if [ "$kit" = 1 ]; then    # key-iteration emulation: index ids per stream fixed before the run (read-only load)
    [ "$dw" = 0 ] || log "emul $label: WARNING key iteration carries no cache, dstwarm=$dw"
    $R/scripts/mysqld_hdfs.sh plugins > /dev/null 2>&1
    kiter_plan "$ms" "$kp" $R/out/kiter_$label.ids || { log "emul $label: kiter_plan failed, cell not run"; return 1; }
  fi
  if [ "$dw" = 1 ]; then
    log "emul $label: pre-warming 54 with the move set for ${WARM_S:-600} s"
    driver ${label}_prewarm $(( ${WARM_S:-600} + 900 )) "$PY -I scripts/replay_tcp.py --tenants '$mt' --streams streams/small_1tb_10cpu --out out/${label}_prewarm --cnf $X/cab.cnf --speed $s --run_s ${WARM_S:-600} --win_lo 0 --win_hi ${WARM_S:-600} --grace_s 60 --q23 rollback --plan $PLAN --scan_min_sf $SCAN_MIN_SF --scan_skip_fill_cache $SKIP_FILL --join_buffer_mb $JOIN_MB --timeout_s $TMO --timeout_per_sf $TMO_PER_SF --max_inflight 64 --sample_s 5" || log "prewarm driver rc != 0 (continuing)"
  fi
  $X/scripts/cn_sampler.sh start $R/out/cn_sampler_$label.csv 5 || return 1
  $SSH $CN54 "$X/scripts/cn_sampler.sh start $R/out/cn_sampler_$label.csv 5" || return 1
  local ctl=$X/out/$label/control.json st=$X/out/$label/state.json
  $SSH $D71 "mkdir -p $X/out/$label && echo '{}' > $ctl"
  local route_json; route_json=$(for d in ${ms//,/ }; do printf '"%s": "%s",' "$d" "$CN54"; done | sed 's/,$//')
  log "emul $label start (speed=$s cpus=$cpus move={$ms} at=$at hold_s=${HOLD_S:-0} ship=$ship kiter=$kit mig=${mig:-none}${tag:+ tag=$tag} dstwarm=$dw q23=$Q23 srv_env='${MIG_SRV_ENV:-}' srv_env54='${MIG_SRV_ENV_54:-}' run_s=$RUN_S window=[$WIN_LO,$WIN_HI))"
  # coordinator: at at_s (driver seconds) flip the set's route to 54. In-flight statements finish on 53 (both copies
  # are read-only, Q23 rolled back), new ones start on 54 = an instant, lossless OMG. HOLD_S > 0 first holds the
  # set's new queries for that long (a cutover pause; the held time is recorded per query as hold_s).
  # control_log.json on 71 has the driver-time stamps of both changes.
  ( sleep "$at"
    if [ "$ship" = 1 ]; then   # SST shipping: (stopgo) hold the set, copy its SST files on HDFS (4 streams), then flip
      [ "$smode" = stopgo ] && { $SSH $D71 "echo '{\"hold\": [${ms}]}' > $ctl"; log "emul $label: holding {$ms} during the SST copy"; }
      res=$($X/scripts/ship_copy.sh $R/out/ship_$label.txt hdfs://$OMG_SUBNET.$OMG_NN:${OMG_NN_PORT:-9000}/kg/ship_emul/$label ${SHIP_P:-4} 2> $R/logs/ship_$label.err)
      log "emul $label: SST copy ($smode) $res"
      case "$res" in *"rc=0"*) ;; *) log "emul $label: SST COPY FAILED -> this cell is INVALID (see $R/logs/ship_$label.err)";; esac
    elif [ "$kit" = 1 ]; then  # key iteration: (stopgo) hold the set, re-PUT its keys into a new LSM from 54, then flip
      [ "$kmode" = stopgo ] && { $SSH $D71 "echo '{\"hold\": [${ms}]}' > $ctl"; log "emul $label: holding {$ms} during key iteration"; }
      local srcdir g=0 rcall=0 t0 t1 pids=() rk wk rb ex
      srcdir=$(awk -F= '/^rocksdb_datadir=/{print $2}' $R/my.cnf)
      t0=$(date +%s.%N)
      while read -r idl; do
        ( $X/scripts/kiter.sh read $srcdir "$idl" 2> $R/logs/kiter_${label}_r$g.log |
          $SSH $CN54 "$X/scripts/kiter.sh write /kg/keyiter_emul/$label/s$g" 2> $R/logs/kiter_${label}_w$g.log ) &
        pids+=($!); g=$((g + 1))
      done < $R/out/kiter_$label.ids
      for p in "${pids[@]}"; do wait "$p" || rcall=1; done
      t1=$(date +%s.%N)
      rk=$(cat $R/logs/kiter_${label}_r*.log | awk '/^KITER read/ {for (i = 1; i <= NF; i++) if ($i ~ /^keys=/) {split($i, a, "="); s += a[2]}} END {printf "%.0f", s}')
      wk=$(cat $R/logs/kiter_${label}_w*.log | awk '/^KITER write/ {for (i = 1; i <= NF; i++) if ($i ~ /^keys=/) {split($i, a, "="); s += a[2]}} END {printf "%.0f", s}')
      rb=$(cat $R/logs/kiter_${label}_w*.log | awk '/^KITER write/ {for (i = 1; i <= NF; i++) if ($i ~ /^bytes=/) {split($i, a, "="); s += a[2]}} END {printf "%.0f", s}')
      ex=$(cat $R/out/kiter_$label.ids.expected)
      log "emul $label: key iteration ($kmode, $g streams) keys read=$rk written=$wk expected=$ex bytes=$rb secs=$(awk -v a=$t0 -v b=$t1 'BEGIN {printf "%.1f", b - a}') MBps=$(awk -v a=$t0 -v b=$t1 -v x=$rb 'BEGIN {printf "%.0f", x / 1e6 / (b - a)}') rc=$rcall"
      [ "$rcall" = 0 ] && [ "$rk" = "$wk" ] && [ "$rk" = "$ex" ] || log "emul $label: KEY ITERATION FAILED or incomplete -> this cell is INVALID (logs/kiter_${label}_*.log)"
    elif [ -n "$mig" ]; then   # REAL migration: hold the set, drain its in-flight statements, move each tenant, flip
      $SSH $D71 "echo '{\"hold\": [${ms}]}' > $ctl"; local th0; th0=$(date +%s.%N)
      local i dr=0
      for i in $(seq 1 $(( ${DRAIN_MAX_S:-300} * 2 ))); do
        dr=$($SSH $D71 "python3 -c \"import json,sys; d=json.load(open('$st')); print(sum(v for k, v in d.get('running', {}).items() if k in '${ms}'.split(',')))\"" 2>/dev/null || echo 99)
        [ "$dr" = 0 ] && break; sleep 0.5
      done
      local th1; th1=$(date +%s.%N); log "emul $label: set held, drained in $(awk -v a=$th0 -v b=$th1 'BEGIN{printf "%.1f", b-a}') s (running left: $dr)"
      local mdir=$R/out/mig_$label; mkdir -p $mdir; local rcall=0 xfer cli_extra
      case "$mig" in rename) xfer=relink; cli_extra="--relink_mode=rename" ;; inplace) xfer=relink; cli_extra="--relink_mode=inplace --storage_cp_addr=$CP_ADDR" ;; *) xfer=$mig; cli_extra="" ;; esac
      # [user 2026-10-21] --stopgo_drop_delay_s=0 by default for SQL cells: the 5-s wait before the source drop exists for KV
      # stop-and-go, where reads parked INSIDE the source server run after resume and meet its read-time ownership filter.
      # Here the router (71 driver) parks the moved tenants' queries and sends them to 54 after the flip, nothing parks in
      # the source agent, and MyRocks' SQL read path has no ownership filter (the drop only arms the compaction filter;
      # running statements keep their pinned version). Override with MIG_DROP_DELAY_S=<s>.
      cli_extra="$cli_extra --stopgo_drop_delay_s=${MIG_DROP_DELAY_S:-0} ${MIG_CLI_EXTRA:-}"   # MIG_CLI_EXTRA: e.g. pipelined SST-shipping flags
      while read -r d lo hi idlo idhi; do
        mkdir -p $mdir/t$d; local tm0; tm0=$(date +%s.%N)
        ( cd $mdir/t$d && env MIG_RELINK_MODE= MIG_CACHE_POLICY=none timeout ${MIG_TMO_S:-1800} $UC "--shards=$CN53:7900,$CN54:7900" --workload=ycsb --key_space=32 --mode=keyrange \
            --put_threads=0 --scan_threads=0 --get_threads=0 --run_seconds=2 --migrate_enable=1 --migrate_at_s=0.01 --migrate_src=0 --migrate_dst=1 \
            "--migrate_kg=$lo:$hi" "--transfer=$xfer" --mig_mode=stopgo --stopgo_scope=all $cli_extra "--out_dir=$mdir/t$d" "--migrate_log=$mdir/t$d/migration.log" > $mdir/t$d/userclient.out 2>&1 )
        local trc=$?; local tm1; tm1=$(date +%s.%N)
        grep -q "DONE " $mdir/t$d/migration.log 2>/dev/null || rcall=1
        log "emul $label: tenant $d $mig rc=$trc wall=$(awk -v a=$tm0 -v b=$tm1 'BEGIN{printf "%.1f", b-a}') s $(grep -h ph_stop_window $mdir/t$d/migration_breakdown.csv 2>/dev/null | head -1) $(grep -hoE 'downtime [0-9.]+s' $mdir/t$d/userclient.out | head -1)"
      done < $R/out/mig_$label.ranges
      local th2; th2=$(date +%s.%N); log "emul $label: migrations done in $(awk -v a=$th1 -v b=$th2 'BEGIN{printf "%.1f", b-a}') s, hold total $(awk -v a=$th0 -v b=$th2 'BEGIN{printf "%.1f", b-a}') s (rc=$rcall)"
      [ "$rcall" = 0 ] || log "emul $label: MIGRATION FAILED for some tenant -> this cell is INVALID (see $mdir)"
      if [ "${MIG_ANALYZE_DST:-0}" = 1 ] && [ "$rcall" = 0 ]; then   # [2026-10-20] statistics handoff: 54's DDL copies of the moved tenants carry no index
        local ta0 ta1 arc sql=""; ta0=$(date +%s.%N)                  # statistics; MyRocks recomputes them on demand while 54 re-compacts the moved files, and
        for d in ${ms//,/ }; do for t in region nation supplier customer part partsupp orders lineitem; do sql="$sql ANALYZE TABLE cab.${t}_$((100 + d));"; done; done   # q5 of tenant 8 went pathological once -> refresh before the flip
        $SSH $CN54 "$R/install/bin/mysql --defaults-file=$R/my.cnf -N -e '$sql'" > $mdir/analyze_dst.out 2>&1; arc=$?
        ta1=$(date +%s.%N); log "emul $label: ANALYZE on 54 for {$ms} took $(awk -v a=$ta0 -v b=$ta1 'BEGIN{printf "%.1f", b-a}') s (rc=$arc, $(grep -c OK $mdir/analyze_dst.out) OK) -> hold incl. ANALYZE $(awk -v a=$th0 -v b=$ta1 'BEGIN{printf "%.1f", b-a}') s"
      fi
    elif [ "${HOLD_S:-0}" != 0 ]; then
      $SSH $D71 "echo '{\"hold\": [${ms}]}' > $ctl"; log "emul $label: holding {$ms} for ${HOLD_S}s"; sleep "$HOLD_S"
    fi
    $SSH $D71 "echo '{\"hold\": [], \"route\": {$route_json}}' > $ctl"
    log "emul $label: route {$ms} -> $CN54 (driver t ~ $at + ${HOLD_S:-0} s)"
  ) &
  driver $label $((RUN_S + GRACE_S + 1800)) "$PY -I scripts/replay_tcp.py --tenants '$tenants' --hosts $CN54 --streams streams/small_1tb_10cpu --out out/$label --cnf $X/cab.cnf --speed $s --run_s $RUN_S --win_lo $WIN_LO --win_hi $WIN_HI --grace_s $GRACE_S --q23 $Q23 --plan $PLAN --scan_min_sf $SCAN_MIN_SF --scan_skip_fill_cache $SKIP_FILL --join_buffer_mb $JOIN_MB --timeout_s $TMO --timeout_per_sf $TMO_PER_SF --max_inflight $POOL --sample_s 5 --control $ctl --state $st ${BASE:+--base $BASE} $EXTRA"
  local rc=$?
  wait
  $X/scripts/cn_sampler.sh stop > /dev/null; $SSH $CN54 "$X/scripts/cn_sampler.sh stop" > /dev/null
  mkdir -p $R/out/ramp/$label
  $SSH $D71 "tar -C $X/out -cf - $label $( [ "$dw" = 1 ] && echo ${label}_prewarm )" | tar -C $R/out/ramp -xf -
  cp $R/out/cn_sampler_$label.csv $R/out/ramp/$label/cn_53.csv
  $SSH $CN54 "cat $R/out/cn_sampler_$label.csv" > $R/out/ramp/$label/cn_54.csv
  log "emul $label driver rc=$rc"
  [ "$ship" = 1 ] && cp $R/out/ship_$label.txt $R/out/ramp/$label/ship_files.txt
  [ "$kit" = 1 ] && { cp $R/out/kiter_$label.ids.sized $R/out/ramp/$label/kiter_streams.tsv; cat $R/logs/kiter_${label}_*.log > $R/out/ramp/$label/kiter.log 2>/dev/null; }
  if [ -n "$mig" ]; then
    cp -r $R/out/mig_$label $R/out/ramp/$label/mig 2>/dev/null; cp $R/out/mig_$label.ranges $R/out/ramp/$label/mig_ranges.txt 2>/dev/null
    mig_collect "$label" "$since" "$mig" "$env53" "$env54"   # [migphase 2026-10-27] before cell4x's post-cell restart truncates anything
    for d in ${ms//,/ }; do
      log "  after move: tenant $d lineitem rows 53=$($R/install/bin/mysql --defaults-file=$R/my.cnf -N -e "SELECT COUNT(*) FROM cab.lineitem_$((100 + d))") 54=$($SSH $CN54 "$R/install/bin/mysql --defaults-file=$R/my.cnf -N -e 'SELECT COUNT(*) FROM cab.lineitem_$((100 + d))'")"
    done
  fi
  print_summary $label
  for w in "$WIN_LO $WIN_HI" "300 $at" "$at $WIN_HI"; do   # run window, before the flip, after the flip (both CNs)
    python3 -I $X/scripts/cn_window.py $R/out/ramp/$label $w 2>&1 | while IFS= read -r l; do log "$l"; done
  done
  echo "$label" > $R/out/ramp/LAST_LABEL
  return $rc
}

case "${1:-}" in
  probe) do_probe "$2" "${3:-all}" "${4:-}" ;;
  warm) do_warm "$2" "${3:-1}" "${4:-1500}" ;;
  emul) do_emul "$2" "$3" "$4" "${5:-900}" "${6:-0}" ;;
  kplan) kiter_plan "$2" "${3:-4}" "${4:-$R/out/kiter_dry.ids}" && cat "${4:-$R/out/kiter_dry.ids}.sized" ;;   # dry run of the key-iteration plan
  *) echo "usage: $0 probe <speed> [cpus|all] [label] | warm <dbid> [speed] [run_s] | emul <speed> <cpus|all> <dbids> [at_s] [dstwarm 0|1]"; exit 1 ;;
esac
