#!/usr/bin/env bash
# Run kiter (key-iteration emulation tool) with the libhdfs environment mysqld uses (mysqld_hdfs.sh), fork remote
# compaction off. usage: kiter.sh read <src_db_dir> <ids_csv> | kiter.sh write <dst_db_dir> | kiter.sh build
set -uo pipefail
_CAB_SELF=$(cd "$(dirname "$0")" && pwd -P)
. "${OMG_CLUSTER_ENV:-$_CAB_SELF/../../harness/cluster.env}"   # MYROCKS_DIR, CAB_DIR come from there too
R=${MYROCKS_DIR:?set MYROCKS_DIR}; X=${CAB_DIR:?set CAB_DIR}
export JAVA_HOME=$OMG_JAVA_HOME HADOOP_HOME=$OMG_HADOOP_HOME HADOOP_USER_NAME=$OMG_HDFS_USER
export CAAS_HDFS_URI=${CAAS_HDFS_URI:-hdfs://$OMG_SUBNET.$OMG_NN:${OMG_NN_PORT:-9000}/}
export LD_LIBRARY_PATH=$HADOOP_HOME/lib/native:$JAVA_HOME/lib/server:$R/engine_build
export CAAS_COMPACTION_SERVICE=off LIBHDFS_OPTS=${LIBHDFS_OPTS:--Xmx4g}
unset PRO_CP_ADDR
if [ "${1:-}" = build ]; then   # against the engine headers and MyRocks' engine build (same defines)
  mkdir -p $X/bin
  g++ -std=gnu++17 -O2 -include cstdint -march=native -DROCKSDB_PLATFORM_POSIX -DROCKSDB_LIB_IO_POSIX -DOS_LINUX -DHDFS \
      -DROCKSDB_USE_RTTI -DROCKSDB_FALLOCATE_PRESENT -DROCKSDB_MALLOC_USABLE_SIZE -DROCKSDB_PTHREAD_ADAPTIVE_MUTEX \
      -DROCKSDB_RANGESYNC_PRESENT -DROCKSDB_SCHED_GETCPU_PRESENT -DHAVE_SSE42 -DHAVE_PCLMUL \
      -I$OMG_ENGINE_SRC/include -I$OMG_ENGINE_SRC $X/scripts/kiter.cc -o $X/bin/kiter \
      -L$R/engine_build -Wl,-rpath,$R/engine_build -L$HADOOP_HOME/lib/native -L$JAVA_HOME/lib/server -lrocksdb -lpthread \
      -Wl,--allow-shlib-undefined && echo "built $X/bin/kiter"
  exit $?
fi
export CLASSPATH=$($HADOOP_HOME/bin/hadoop classpath --glob 2>/dev/null)
exec $X/bin/kiter "$@"
