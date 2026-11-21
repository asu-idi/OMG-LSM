#!/bin/bash
# start_cp.sh — launcher for the CaaS control plane (procp_server, the Storage-CP refcount /
# remote-compaction scheduler).  Runs ON the CP host; restarts procp from scratch, idempotently.
#
# Tracked in the repository (ops/).
# on node 53 and was lost when node 53 died.  run/run_group.sh invokes it synchronously, once per
# group, over ssh to $CP_HOST:
#     $SSH "$CP_HOST" "PRO_CP_ADDR=$CP_ADDR PROCP_MAX_ACCUMULATION=$PROCP_MAX_ACCUM \
#                      bash $EXP/ops/start_cp.sh" || echo "  [reset] WARN: procp restart reported failure"
# run_group treats the EXIT STATUS as the verdict and then immediately (re)starts the CSAs, which
# RegisterCSA exactly ONCE with no retry (csa_server.cc) — so this script MUST NOT return before
# procp is verified LISTENING, or every compaction silently falls back to local (the 0626_1 trap).
#
# What it does, in order:
#   0. PREFLIGHT with zero side effects: runtime env (JAVA_HOME / HADOOP_HOME / LD_LIBRARY_PATH with
#      java-11 lib/server FIRST because libhdfs.so's baked RUNPATH points at java-8 / CLASSPATH /
#      HADOOP_USER_NAME), cd into the build dir and check ./procp_server is executable.  These run
#      BEFORE the kill/rotate so a misconfigured host (procp_server never built here — it only ever
#      existed on 53) exits 2 with the old instance and its live log untouched.  Otherwise the
#      run_group verifier's newest-log lookup (`ls -t procp.log procp.log.*`) would resolve to the
#      PREVIOUS instance's rotated log and its old 'Register CSA' lines would print a false OK.
#   1. SIGKILL any old procp_server (self-excluding '[p]rocp_server' pattern: a plain
#      `pgrep -f procp_server` matches this shell's own cmdline and kill -9 would suicide the
#      launcher).  SIGKILL, not TERM: procp has no signal handler and a stale instance holding the
#      port makes AddListeningPort fail.
#   2. WAIT until the process is gone AND the CP port has no LISTEN socket.  The port is the port
#      part of PRO_CP_ADDR when set, else 8020.  Matched on ANY address: procp binds the literal
#      IP from pro_cp_address, not 0.0.0.0/127.0.0.1.  LISTEN detection uses ss, else netstat, else
#      /proc/net/tcp{,6} directly (state 0A) — a host without iproute2/net-tools must not make the
#      check fail closed (that would kill a healthy procp at step 5 every group).
#   3. ROTATE $OMG_NODE_ROOT/logs/procp.log -> procp.log.<epoch> (mv, never copy+truncate — the
#      newest-by-mtime lookup in run_group and the `-newer` filter in isolation_c1c4.sh depend on
#      the old file keeping its old mtime).  The live instance always writes the suffix-less file,
#      and it is created (launch banner) before procp starts so a live log ALWAYS exists from here on.
#   4. Launch ./procp_server detached (setsid nohup, all three fds redirected) and VERIFY within
#      ~15s that the pid is alive and EITHER the port is in LISTEN OR the log carries procp's own
#      verdict 'Server listening on' (printed only after AddListeningPort succeeded).
#      [2026-09-17 shared-cluster] when CG_NAME is set (run_group's CGENV prefix) the launch goes
#      through $(dirname $0)/cg_exec.sh, which moves ITSELF into /sys/fs/cgroup/$CG_NAME via the
#      sudo root helper and then execs ./procp_server — same pid ($! is still procp), so the
#      kill -0 / pgrep checks are unchanged; its one '[cg_exec] ...' receipt line lands in $LOG.
#      CG_NAME unset/empty => plain `setsid nohup ./procp_server`, byte-identical to before.
#   5. When PRO_CP_ADDR is set, additionally require procp_server's OWN startup line
#      'ProCP knobs: ... pro_cp_address=<PRO_CP_ADDR> (from PRO_CP_ADDR)' (procp_server.cc main()).
#      Anchored on 'ProCP knobs:' because librocksdb.so (linked into procp_server) prints a look-alike
#      '[procp-client] pro_cp_address=... (from PRO_CP_ADDR)' at library load — a fresh .so next to a
#      stale procp_server binary would otherwise pass.  A binary built before PRO_CP_ADDR support
#      ignores the env and binds the compiled default (localhost:8020) instead: on a foreign host
#      that fails to bind (caught by step 4), but on 53 itself it would silently listen on the wrong
#      address.  Missing line => kill + exit 5.
#
# Pass-through env (NOT re-derived here): PRO_CP_ADDR (host:port; unset/empty => compiled default
# localhost:8020), PROCP_MAX_ACCUMULATION, PROCP_MAX_RESCHEDULE, STORAGE_GC_*, STORAGE_CP_STATE_DIR (durable; preserve across restart), LIBHDFS_OPTS,
# CG_NAME/CG_MEM_MAX/CG_CPUS/CG_STRICT (consumed by cg_exec.sh, see step 4).
# HOST CONSTRAINT: run this on the host that owns the IP in PRO_CP_ADDR (gRPC binds that literal
# IP; elsewhere => "Cannot assign requested address" => FATAL => exit 5 here).
# NOTE: procp creates its JVM lazily (first hdfsConnect happens after STORAGE_GC_INTERVAL_S, ~60s),
# so a broken CLASSPATH/JVM env is NOT caught by the bind check — look for
# "[storage-gc] hdfsConnect FAILED" in the log a minute later.
#
# Exit codes: 0 success | 2 binary missing / cd failed (nothing killed or rotated) |
#             3 old instance would not die | 4 port still busy / bad port |
#             5 new instance died, never bound within ~15s, or ignores PRO_CP_ADDR (log tail printed)
set -u

# site configuration: the cluster.env of this checkout (see cluster.env.example)
_OPS_DIR=$(cd "$(dirname "$0")" && pwd)
OMG_CLUSTER_ENV=${OMG_CLUSTER_ENV:-$_OPS_DIR/../cluster.env}
[ -f "$OMG_CLUSTER_ENV" ] || { echo "start_cp: FAIL $OMG_CLUSTER_ENV not found (copy cluster.env.example)" >&2; exit 2; }
. "$OMG_CLUSTER_ENV"
BUILD_DIR=${CP_BUILD_DIR:-$OMG_ENGINE_BUILD}   # the engine build holding procp_server
LOG_DIR=$OMG_NODE_ROOT/logs
mkdir -p "$LOG_DIR"
LOG=$LOG_DIR/procp.log
PGREP_PAT='[p]rocp_server'

# effective address (informational) and the port we check
EFF_ADDR="${PRO_CP_ADDR:-localhost:8020}"
if [ -n "${PRO_CP_ADDR:-}" ]; then PORT="${PRO_CP_ADDR##*:}"; else PORT=8020; fi
case "$PORT" in ''|*[!0-9]*) echo "start_cp: bad port in PRO_CP_ADDR='${PRO_CP_ADDR:-}'" >&2; exit 4;; esac

port_listening() {   # true if any LISTEN socket on $PORT (any address)
  if command -v ss >/dev/null 2>&1; then
    ss -ltn 2>/dev/null | awk '{print $4}' | grep -qE ":${PORT}$"
  elif command -v netstat >/dev/null 2>&1; then
    netstat -ltn 2>/dev/null | awk '{print $4}' | grep -qE ":${PORT}$"
  else
    # tool-independent fallback: /proc/net/tcp{,6} rows "sl local_address rem_address st ...",
    # local port in hex, st 0A = LISTEN.
    local hex; hex=$(printf '%04X' "$PORT")
    grep -qiE "^ *[0-9]+: [0-9A-F]+:${hex} [0-9A-F]+:[0-9A-F]+ 0A" /proc/net/tcp /proc/net/tcp6 2>/dev/null
  fi
}

# ---- 0. preflight: runtime env + binary present. NO side effects before this passes. ----
# (same conditional as run_group.sh HENV / start_server.sh)
export JAVA_HOME=$OMG_JAVA_HOME
export HADOOP_HOME=$OMG_HADOOP_HOME
export HADOOP_USER_NAME=${HADOOP_USER_NAME:-$OMG_HDFS_USER}
# the CP's own HDFS client (physical deletes of refcount-0 files) and the engine's default file system
export STORAGE_GC_NN_HOST=${STORAGE_GC_NN_HOST:-$OMG_SUBNET.$OMG_NN}
export STORAGE_GC_NN_PORT=${STORAGE_GC_NN_PORT:-${OMG_NN_PORT:-9000}}
export CAAS_HDFS_URI=${CAAS_HDFS_URI:-hdfs://$STORAGE_GC_NN_HOST:$STORAGE_GC_NN_PORT/}
export LD_LIBRARY_PATH="$JAVA_HOME/lib/server:$JAVA_HOME/lib:$BUILD_DIR:$HADOOP_HOME/lib/native${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
export CLASSPATH=$("$HADOOP_HOME/bin/hadoop" classpath --glob 2>/dev/null)

# [cgroup] wrapper path resolved BEFORE the cd (a relative $0 would break after it). Empty unless CG_NAME set.
CGX=""
if [ -n "${CG_NAME:-}" ]; then
  CGX="$(cd "$(dirname "$0")" && pwd)/cg_exec.sh"
  [ -x "$CGX" ] || { echo "start_cp: FAIL CG_NAME=$CG_NAME but $CGX missing/not executable (ops/ not git-synced?); old procp left untouched" >&2; exit 2; }
fi
cd "$BUILD_DIR" || { echo "start_cp: FAIL cannot cd $BUILD_DIR (old procp left untouched)" >&2; exit 2; }
if [ ! -x ./procp_server ]; then
  echo "start_cp: FAIL $BUILD_DIR/procp_server missing or not executable on $(hostname) (build with WITH_TESTS=ON + -lhdfs); old procp left untouched" >&2
  exit 2
fi

# ---- 1. kill old instance (self-excluding pattern), 2a. wait until gone ----
# [ft 2026-11-05] an earlier cell's restart loop (ops/ft_supervise.sh om ...) would relaunch procp the moment we kill it
# (smoke 1105_ftss_3 left one running): stop the loop first, then the process.
pkill -f '[f]t_supervise.sh om ' 2>/dev/null
pgrep -f "$PGREP_PAT" | xargs -r kill -9 2>/dev/null
i=0
while pgrep -f "$PGREP_PAT" >/dev/null 2>&1; do
  i=$((i+1))
  if [ "$i" -ge 30 ]; then
    echo "start_cp: FAIL old procp_server would not die (pids: $(pgrep -f "$PGREP_PAT" | tr '\n' ' '))" >&2
    exit 3
  fi
  sleep 0.5
done

# ---- 2b. wait until the port is free ----
i=0
while port_listening; do
  i=$((i+1))
  if [ "$i" -ge 30 ]; then
    echo "start_cp: FAIL port $PORT still in LISTEN state after old procp was killed" >&2
    exit 4
  fi
  sleep 0.5
done

# ---- 3. rotate the previous instance's log (after it is dead, before the new one starts) ----
mkdir -p "$LOG_DIR"
if [ -s "$LOG" ]; then
  ts=$(date +%s); rot="$LOG.$ts"; n=0
  while [ -e "$rot" ]; do n=$((n+1)); rot="$LOG.$ts.$n"; done
  mv "$LOG" "$rot"
fi
# the launch banner creates the live (suffix-less) log unconditionally, so from here on any FAIL
# path leaves a live log behind and the verifier can never fall back to a dead instance's log.
echo "[start_cp] $(date '+%F %T') launching procp_server on $(hostname) PRO_CP_ADDR=${PRO_CP_ADDR:-<unset>} (effective $EFF_ADDR) PROCP_MAX_ACCUMULATION=${PROCP_MAX_ACCUMULATION:-<unset>} PROCP_MAX_RESCHEDULE=${PROCP_MAX_RESCHEDULE:-<unset>} JAVA_HOME=$JAVA_HOME" >>"$LOG"

# ---- 4. launch detached, then verify ----
if [ -n "${FT_SUPERVISE_LOG:-}" ]; then   # [ft 2026-11-04] restart loop (ops/ft_supervise.sh); the crash points read FT_CRASH_FILE
  rm -f "$FT_SUPERVISE_LOG.stop"
  setsid nohup bash "$(cd "$(dirname "$0")" && pwd)/ft_supervise.sh" om "$FT_SUPERVISE_LOG" -- ${CGX:+"$CGX"} ./procp_server </dev/null >>"$LOG" 2>&1 &
else
  setsid nohup ${CGX:+"$CGX"} ./procp_server </dev/null >>"$LOG" 2>&1 &
fi
PID=$!

i=0
while :; do
  if ! kill -0 "$PID" 2>/dev/null; then
    echo "start_cp: FAIL procp_server (pid $PID) exited before binding $EFF_ADDR" >&2
    tail -n 20 "$LOG" >&2
    exit 5
  fi
  # procp prints 'Server listening on' only after AddListeningPort succeeded (procp_server.cc), so
  # its own verdict is accepted alongside the socket-table check.
  if port_listening || grep -q 'Server listening on' "$LOG" 2>/dev/null; then break; fi
  i=$((i+1))
  if [ "$i" -ge 30 ]; then
    echo "start_cp: FAIL procp_server (pid $PID) alive but port $PORT not LISTENing after ~15s; killing it" >&2
    kill -9 "$PID" 2>/dev/null
    tail -n 20 "$LOG" >&2
    exit 5
  fi
  sleep 0.5
done

# cross-check the log for the bind verdict (procp_server.cc prints one of these)
if grep -q 'FATAL: procp failed to bind' "$LOG" 2>/dev/null && ! grep -q 'Server listening on' "$LOG" 2>/dev/null; then
  echo "start_cp: FAIL log reports bind failure (port $PORT held by someone else?)" >&2
  kill -9 "$PID" 2>/dev/null
  tail -n 20 "$LOG" >&2
  exit 5
fi

# ---- 5. stale-binary guard: a procp_server built before PRO_CP_ADDR support ignores the env ----
# Anchored on procp_server's own 'ProCP knobs:' line: librocksdb.so also logs
# '[procp-client] pro_cp_address=... (from PRO_CP_ADDR)' into this file, which must NOT count.
# HARD only when the requested address differs from the compiled default: run_group.sh always
# passes PRO_CP_ADDR=$CP_ADDR, so in the default topology (node 53 back, CP_HOST unset) the value
# equals the compiled default and a pre-override procp_server binary is listening on
# exactly the right address — killing it would break "unset => identical". WARN there instead.
COMPILED_DEFAULT=localhost:8020
if [ -n "${PRO_CP_ADDR:-}" ]; then
  want="pro_cp_address=$PRO_CP_ADDR (from PRO_CP_ADDR)"
  i=0
  until grep 'ProCP knobs:' "$LOG" 2>/dev/null | grep -qF "$want"; do
    i=$((i+1))
    if [ "$i" -ge 10 ]; then
      if [ "$PRO_CP_ADDR" != "$COMPILED_DEFAULT" ]; then
        echo "start_cp: FAIL procp_server binary predates PRO_CP_ADDR support (log lacks 'ProCP knobs: ... $want') - it is bound to the compiled $COMPILED_DEFAULT, not $PRO_CP_ADDR; rebuild/redeploy CaaS on $(hostname); killing it" >&2
        kill -9 "$PID" 2>/dev/null
        tail -n 20 "$LOG" >&2
        exit 5
      fi
      echo "start_cp: WARN procp_server binary predates PRO_CP_ADDR support (log lacks 'ProCP knobs: ... $want'); harmless here because $PRO_CP_ADDR is the compiled default — rebuild before moving the CP" >&2
      break
    fi
    sleep 0.5
  done
fi

echo "start_cp: OK procp_server pid=$PID addr=$EFF_ADDR (PRO_CP_ADDR=${PRO_CP_ADDR:-<unset>}) log=$LOG"
exit 0
