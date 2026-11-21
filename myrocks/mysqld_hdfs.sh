#!/usr/bin/env bash
# mysqld (MyRocks on the OMG engine, data on HDFS) on one compute node: init | start | stop | status | plugins | user | sql <stmt>
#   MYROCKS_DIR = the build work dir of myrocks/build.sh (install/ and engine_build/ inside); SHARD = 0 | 1 (this node's
#   shard id); MIGAGENT_PORT (default 7900, 0 = no agent). Instance files (my.cnf, data/, log/, run/, tmp/) live in $MYROCKS_DIR.
# The agent reads its knobs from the environment at start: MIG_RELINK_MODE (inplace = OMG, which needs the Storage-CP via
# STORAGE_CP_ADDR; rename = lock-OMG), MIG_CACHE_POLICY, MIGAGENT_MEMTABLE, MIGAGENT_PHASE_CSV.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd -P); REPO=$(cd "$HERE/.." && pwd -P)
. "${OMG_CLUSTER_ENV:-$REPO/harness/cluster.env}"
# MYROCKS_DIR defaults to the parent of the directory this script is called from ($MYROCKS_DIR/scripts -> this directory)
M=${MYROCKS_DIR:-$(cd "$(dirname "$0")/.." && pwd)}
PS=$M/install; R=$M; CNF=$R/my.cnf
ADDR=$(hostname -I | tr ' ' '\n' | grep -m1 -F "$OMG_SUBNET.")
OCT=${ADDR##*.}
if [ -z "${SHARD:-}" ]; then   # compute node A serves shard 0, node B shard 1
  if [ "$OCT" = "$OMG_CN_A" ]; then SHARD=0; elif [ "$OCT" = "$OMG_CN_B" ]; then SHARD=1; else echo "set SHARD" >&2; exit 1; fi
fi
mkdir -p $R/data $R/tmp $R/run $R/log $R/load
MYTMP=${MYSQL_TMPDIR:-$R/tmp}   # hash-join spill files: put them on a large local disk
MIGPORT=${MIGAGENT_PORT:-7900}
MIGLIB=${MIGAGENT_LIB:-$OMG_HARNESS_DIR/build/libmigagent.so}
sed -e "s#@ROOT@#$R#g" -e "s#@INSTALL@#$PS#g" -e "s#@TMPDIR@#$MYTMP#g" -e "s#@ADDR@#$ADDR#g" -e "s/@SHARD@/$SHARD/g" \
    -e "s/@MIGPORT@/$MIGPORT/g" -e "s#@MIGLIB@#$MIGLIB#g" "$HERE/my_hdfs.cnf.template" > $CNF
export MIG_CACHE_POLICY=${MIG_CACHE_POLICY:-none} MIG_RELINK_MODE=${MIG_RELINK_MODE:-inplace}
export MIGAGENT_MEMTABLE=${MIGAGENT_MEMTABLE:-flush} MIGAGENT_PHASE_CSV=${MIGAGENT_PHASE_CSV:-$R/log/migphase_s$SHARD.csv}
if [ -n "${STORAGE_CP_ADDR:-}" ]; then export STORAGE_CP_ADDR STORAGE_CP_SHARD=${STORAGE_CP_SHARD:-$SHARD}; fi
export JAVA_HOME=$OMG_JAVA_HOME HADOOP_HOME=$OMG_HADOOP_HOME HADOOP_USER_NAME=$OMG_HDFS_USER
export CAAS_HDFS_URI=${CAAS_HDFS_URI:-hdfs://$OMG_SUBNET.$OMG_NN:${OMG_NN_PORT:-9000}/}
export LD_LIBRARY_PATH=$HADOOP_HOME/lib/native:$JAVA_HOME/lib/server:$M/engine_build
export CLASSPATH=$($HADOOP_HOME/bin/hadoop classpath --glob 2>/dev/null)
export LIBHDFS_OPTS=${LIBHDFS_OPTS:--Xmx4g}
export CAAS_COMPACTION_SERVICE=${CAAS_COMPACTION_SERVICE:-off}   # unset it and set PRO_CP_ADDR for remote compaction
export TMPDIR=$R/tmp
case "${1:-status}" in
  init)
    [ -z "$(ls -A $R/data)" ] || { echo "datadir not empty: $R/data"; exit 1; }
    "$PS/bin/mysqld" --no-defaults --basedir="$PS" --datadir=$R/data --tmpdir=$R/tmp --log-error=$R/log/init.log --initialize-insecure
    echo initialized ;;
  start)
    # the patch creates the libhdfs JVM in mysqld_main() before any plugin is loaded (MyRocks would otherwise create it
    # inside dlopen() and deadlock on the loader lock)
    export MYSQLD_JVM_PRESTART=$HADOOP_HOME/lib/native/libhdfs.so.0.0.0 MYSQLD_JVM_PRESTART_NN=$OMG_SUBNET.$OMG_NN MYSQLD_JVM_PRESTART_PORT=${OMG_NN_PORT:-9000}
    setsid nohup ${MYSQLD_CPUS:+taskset -c "$MYSQLD_CPUS"} "$PS/bin/mysqld" --defaults-file="$CNF" >> $R/log/mysqld.out 2>&1 < /dev/null &
    for _ in $(seq 1 300); do
      "$PS/bin/mysqladmin" --defaults-file="$CNF" ping > /dev/null 2>&1 && { echo up; exit 0; }
      pgrep -u "$(id -u)" -x mysqld > /dev/null || break
      sleep 1
    done
    echo "mysqld did not come up"; tail -40 $R/log/error.log; exit 1 ;;
  stop)
    pid=$(cat $R/run/mysqld.pid 2>/dev/null || true)
    "$PS/bin/mysqladmin" --defaults-file="$CNF" shutdown
    for _ in $(seq 1 600); do
      [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null || { echo stopped; exit 0; }
      sleep 1
    done
    echo "mysqld $pid still running after 600 s"; exit 1 ;;
  sql) shift; "$PS/bin/mysql" --defaults-file="$CNF" -e "$*" ;;
  plugins)   # MyRocks information_schema plugins (ROCKSDB_DDL = the index-id map the agent uses)
    for p in ROCKSDB_DDL ROCKSDB_INDEX_FILE_MAP ROCKSDB_CFSTATS ROCKSDB_DBSTATS ROCKSDB_SST_PROPS ROCKSDB_PERF_CONTEXT ROCKSDB_PERF_CONTEXT_GLOBAL; do
      "$PS/bin/mysql" --defaults-file="$CNF" -e "INSTALL PLUGIN $p SONAME 'ha_rocksdb.so'" 2>&1 | grep -v "already exists" || true
    done ;;
  user)   # the CAB driver's account 'cab'@<data network>; random password in $MYROCKS_DIR/cab_pw (copy the file to the other node)
    PW=$(cat $R/cab_pw 2>/dev/null || { tr -dc 'A-Za-z0-9' < /dev/urandom | head -c 24 > $R/cab_pw; chmod 600 $R/cab_pw; cat $R/cab_pw; })
    "$PS/bin/mysql" --defaults-file="$CNF" -e "CREATE USER IF NOT EXISTS 'cab'@'$OMG_SUBNET.%' IDENTIFIED WITH mysql_native_password BY '$PW'; GRANT ALL ON *.* TO 'cab'@'$OMG_SUBNET.%'" ;;
  status) "$PS/bin/mysqladmin" --defaults-file="$CNF" ping || true ;;
esac
