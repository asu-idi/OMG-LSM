#!/usr/bin/env bash
# collect_pending.sh <run_dir> — re-fetch a run's group artifacts from the nodes.
# Sources are run-scoped (/tmp/${RTAG}_*, written by run_group's immortal-artifacts
# scheme, 2026-08-27) and are never wiped by later runs, so this works ANY time after
# the run — the recovery path for COLLECT_PENDING groups (lsass/PBIS outage during
# collection). Idempotent; clears COLLECT_PENDING when the core trio lands non-empty.
# Usage:  bash run/collect_pending.sh <OUT_ROOT>/migration_mechanism_<MMDD>_<WL>_<N>
set -u
RUN_DIR="${1:?usage: collect_pending.sh <run_dir>}"
_CP_DIR=$(cd "$(dirname "$0")/.." && pwd); . "${OMG_CLUSTER_ENV:-$_CP_DIR/cluster.env}"
SSH="ssh -F ${OMG_SSH_CONFIG:-$HOME/.ssh/config} -o ConnectTimeout=20 -o ControlMaster=auto -o ControlPath=/tmp/rg_cm_%h -o ControlPersist=14400"
SCP="scp -F ${OMG_SSH_CONFIG:-$HOME/.ssh/config} -o ConnectTimeout=20 -o ControlMaster=auto -o ControlPath=/tmp/rg_cm_%h -o ControlPersist=14400"

until timeout 5 id -un >/dev/null 2>&1; do echo "[nss] local lsass down — waiting 15s"; sleep 15; done

# Default: touch ONLY groups flagged COLLECT_PENDING. Re-fetching healthy groups is how
# the 0827 p375 G0 pcsamples got clobbered (run-shared RTAG names meant /tmp held G5's
# bytes by re-fetch time). Per-group RTAG_G scoping now prevents cross-group aliasing,
# but stay conservative anyway; --all forces every group.
ALL=0; [ "${2:-}" = "--all" ] && ALL=1
rc=0
for S in "$RUN_DIR"/G*/SOURCES.txt; do
  [ -f "$S" ] || continue
  gout="$(dirname "$S")"
  [ "$ALL" = 1 ] || [ -e "$gout/COLLECT_PENDING" ] || { echo "skip $(basename "$gout") (not pending)"; continue; }
  echo "=== $(basename "$RUN_DIR")/$(basename "$gout") ==="
  while read -r src dst; do
    [ -n "$src" ] || continue
    if [ "$dst" = "." ]; then $SCP -q "$src" "$gout/" 2>/dev/null || echo "  miss: $src"
    else $SCP -q "$src" "$gout/$dst" 2>/dev/null || echo "  miss: $src"; fi
  done < "$S"
  if [ -s "$gout/run.log" ] && [ -s "$gout/latency_timeseries.csv" ] && [ -s "$gout/kgstats_s0.csv" ]; then
    rm -f "$gout/COLLECT_PENDING"; echo "  OK — core artifacts present"
  else
    rc=1; echo "  ★still incomplete (COLLECT_PENDING stays)"
  fi
done
exit $rc
