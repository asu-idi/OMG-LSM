#!/usr/bin/env bash
# CN-side sampler for mysqld (runs on each compute node): every INTERVAL s cn_sampler.py appends
#   t_epoch, cpu_cores (mysqld utime+stime / s), rss_mb, threads, NIC rx/tx bytes, ncpu_allowed,
#   node_busy/user/sys/iowait_pct (whole node, /proc/stat), set_busy_pct (busy % over mysqld's allowed CPUs)
# to OUT (old 6-column schema + node columns; cn_window.py summarizes a run's window). usage: cn_sampler.sh start <out.csv> [interval_s] | stop
set -uo pipefail
_CAB_SELF=$(cd "$(dirname "$0")" && pwd -P)
. "${OMG_CLUSTER_ENV:-$_CAB_SELF/../../harness/cluster.env}"   # MYROCKS_DIR, CAB_DIR come from there too
R=${MYROCKS_DIR:?set MYROCKS_DIR (the myrocks/build.sh work dir)}
PIDF=$R/run/cn_sampler.pid
case "${1:-}" in
  start)
    OUT=$2; IV=${3:-5}
    [ -f $PIDF ] && kill "$(cat $PIDF)" 2>/dev/null
    NIC=$(ip -o -4 addr | awk -v p="$OMG_SUBNET." 'index($4, p) == 1 {print $2; exit}')
    setsid nohup python3 -I "$(dirname "$0")/cn_sampler.py" "$OUT" "$IV" "$NIC" $R/run/mysqld.pid > /dev/null 2>&1 < /dev/null &
    echo $! > $PIDF; echo "sampler pid $! -> $OUT every ${IV}s (nic $NIC)" ;;
  stop)
    [ -f $PIDF ] && { kill "$(cat $PIDF)" 2>/dev/null; rm -f $PIDF; echo stopped; } || echo "not running" ;;
  *) echo "usage: $0 start <out.csv> [interval_s] | stop"; exit 1 ;;
esac
