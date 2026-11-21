#!/usr/bin/env bash
# Standalone real-HDFS journal smoke. No SSH, DB servers, or HDFS deletion.
# Example on a host with matching native Hadoop/JDK libraries:
#   HADOOP_HOME=/opt/hadoop-3.3.1 \
#   JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64 \
#   SCRATCH_ROOT=/local/scratch/migration_log_smoke \
#     ./tools/run_migration_journal_hdfs_smoke.sh \
#       --root=hdfs://<namenode>:9000/migration_log_smoke --repeat=2
# Optional --build-only builds without connecting to HDFS; binary path is printed.
# All local artifacts and all unique HDFS journal files are kept.
set -euo pipefail

DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
HADOOP_PREFIX=${HADOOP_HOME:-$DIR/../../hadoop-3.3.1}
: "${JAVA_HOME:?set JAVA_HOME to the JDK matching the native libhdfs runtime}"
JVM_LIB_DIR=$JAVA_HOME/lib/server
if [[ ! -d $JVM_LIB_DIR && -d $JAVA_HOME/jre/lib/amd64/server ]]; then
  JVM_LIB_DIR=$JAVA_HOME/jre/lib/amd64/server
fi
if [[ ! -f $HADOOP_PREFIX/include/hdfs.h || ! -d $HADOOP_PREFIX/lib/native || ! -d $JVM_LIB_DIR ]]; then
  echo "missing HDFS header/native library directory or JVM library directory" >&2
  exit 2
fi
MODE=run
if [[ ${1:-} == --build-only ]]; then
  MODE=build
  shift
  if [[ $# != 0 ]]; then echo "--build-only takes no additional arguments" >&2; exit 2; fi
elif [[ $# == 0 ]]; then
  echo "usage: $0 --root=hdfs://authority/absolute/root [--repeat=2]" >&2
  exit 2
fi

SCRATCH_ROOT=${SCRATCH_ROOT:-$DIR/../../exp_out/_scratch/migration_log_1008}
mkdir -p "$SCRATCH_ROOT"
SCRATCH_ROOT=$(cd "$SCRATCH_ROOT" && pwd)
RUN=$(mktemp -d "$SCRATCH_ROOT/hdfs_smoke.XXXXXX")
CXX=${CXX:-c++}
read -r -a EXTRA_CXX <<< "${CXXFLAGS:-}"
read -r -a EXTRA_LINK <<< "${LDFLAGS:-}"
echo "[journal-smoke-build] artifacts: $RUN" >&2
"$CXX" -std=c++17 -O2 -g -Wall -Wextra -Werror -pedantic -DMIGRATION_LOG_HDFS=1 \
  ${EXTRA_CXX[@]+"${EXTRA_CXX[@]}"} -I"$HADOOP_PREFIX/include" \
  "$DIR/migration_journal_hdfs_smoke.cc" \
  -L"$HADOOP_PREFIX/lib/native" -Wl,-rpath,"$HADOOP_PREFIX/lib/native" \
  -L"$JVM_LIB_DIR" -Wl,-rpath,"$JVM_LIB_DIR" -lhdfs -ljvm -pthread \
  ${EXTRA_LINK[@]+"${EXTRA_LINK[@]}"} -o "$RUN/migration_journal_hdfs_smoke" \
  >"$RUN/build.log" 2>&1 || { cat "$RUN/build.log" >&2; exit 1; }
echo "[journal-smoke-build] binary: $RUN/migration_journal_hdfs_smoke" >&2
if [[ $MODE == build ]]; then exit 0; fi

export HADOOP_HOME=$HADOOP_PREFIX
export LD_LIBRARY_PATH="$HADOOP_PREFIX/lib/native:$JVM_LIB_DIR${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
if [[ -z ${CLASSPATH:-} ]]; then
  export CLASSPATH
  CLASSPATH=$("$HADOOP_PREFIX/bin/hadoop" classpath --glob)
fi
"$RUN/migration_journal_hdfs_smoke" "$@" \
  2> >(tee "$RUN/events.log" >&2) | tee "$RUN/results.csv"
