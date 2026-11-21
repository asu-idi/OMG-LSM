#!/usr/bin/env bash
# [relink] build + run the RegisterExternalFileInPlace PoC test against librocksdb.
# The librocksdb default env is HDFS, so we need the CaaS-LSM runtime env (libhdfs/libjvm)
# and HDFS paths (mirrors start_server.sh).
#   CAAS_SRC=<engine source> CAAS_BUILD=<engine build> ./run_test.sh [db_path] [ext_sst]   (defaults from cluster.env)
set -e
_RT_DIR=$(cd "$(dirname "$0")/.." && pwd); [ -f "${OMG_CLUSTER_ENV:-$_RT_DIR/cluster.env}" ] && . "${OMG_CLUSTER_ENV:-$_RT_DIR/cluster.env}"
CAAS_SRC=${CAAS_SRC:-${OMG_ENGINE_SRC:?set CAAS_SRC or OMG_ENGINE_SRC}}
CAAS_BUILD=${CAAS_BUILD:-${OMG_ENGINE_BUILD:?set CAAS_BUILD or OMG_ENGINE_BUILD}}
DIR="$(cd "$(dirname "$0")" && pwd)"
OUT="$DIR/../build"; mkdir -p "$OUT"

# ---- CaaS-LSM HDFS runtime env (same as start_server.sh) ----
export JAVA_HOME=${JAVA_HOME:-${OMG_JAVA_HOME:?set JAVA_HOME}}
export HADOOP_HOME=${HADOOP_HOME:-${OMG_HADOOP_HOME:?set HADOOP_HOME}}
[ -n "${OMG_SUBNET:-}" ] && export CAAS_HDFS_URI=${CAAS_HDFS_URI:-hdfs://$OMG_SUBNET.$OMG_NN:${OMG_NN_PORT:-9000}/}
export LD_LIBRARY_PATH=$HADOOP_HOME/lib/native:$JAVA_HOME/lib/server:$CAAS_BUILD:$LD_LIBRARY_PATH
export CLASSPATH=$($HADOOP_HOME/bin/hadoop classpath --glob 2>/dev/null)
export HADOOP_USER_NAME=${HADOOP_USER_NAME:-${OMG_HDFS_USER:-$USER}}

DB_PATH=${1:-/kg/relink_test_db}
EXT_SST=${2:-/kg/relink_test_ext.sst}

echo "[build test_relink] rocksdb=$CAAS_BUILD"
g++ -std=c++17 -O2 -I"$CAAS_SRC/include" "$DIR/test_relink.cc" \
  -L"$CAAS_BUILD" -lrocksdb -Wl,-rpath,"$CAAS_BUILD" -Wl,--allow-shlib-undefined \
  -lpthread -ldl -o "$OUT/test_relink"
echo "[run]  db=$DB_PATH  ext=$EXT_SST"
"$OUT/test_relink" "$DB_PATH" "$EXT_SST"
