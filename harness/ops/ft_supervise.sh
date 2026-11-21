#!/bin/bash
# ft_supervise.sh -- [ft 2026-11-04] the restart loop of a failure-tolerance cell ("supervisor"): runs the command, logs the
# exit (t1) and the relaunch (t2) with epoch milliseconds, and restarts it immediately, forever, until the stop file appears.
#   ft_supervise.sh <role> <log> -- <command ...>
# The command inherits the environment (FT_CRASH_FILE etc.). A crash point deletes its control file before exiting, so the
# restarted process does not crash again. Stop: touch <log>.stop (checked after every exit) or kill this shell.
set -u
ROLE="$1"; LOG="$2"; shift 2; [ "${1:-}" = "--" ] && shift
now_ms() { date +%s%3N; }
echo "[ftsup $(now_ms)] $ROLE supervisor pid $$ cmd: $*" >> "$LOG"
n=0
while true; do
  n=$((n+1))
  echo "[ftsup $(now_ms)] $ROLE t2 launch #$n" >> "$LOG"
  "$@"
  rc=$?
  echo "[ftsup $(now_ms)] $ROLE t1 exit #$n rc=$rc" >> "$LOG"
  [ -f "$LOG.stop" ] && { echo "[ftsup $(now_ms)] $ROLE stop file seen; not restarting" >> "$LOG"; exit 0; }
  [ "$rc" = 0 ] && { echo "[ftsup $(now_ms)] $ROLE clean exit; not restarting" >> "$LOG"; exit 0; }
done
