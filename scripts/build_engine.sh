#!/usr/bin/env bash
# Build the engine (librocksdb.so with the HDFS file system, procp_server, csa_server) on this node.
#   usage: scripts/build_engine.sh [build dir]        (default: $OMG_ENGINE_BUILD of harness/cluster.env)
# Needs cmake, a C++17 compiler, gflags, and the JDK + Hadoop of cluster.env (hdfs.h, libhdfs.so, libjvm.so). gRPC is
# fetched by cmake (FetchContent); set GRPC_SOURCE_DIR to a local gRPC checkout to build offline. Link with gold or lld:
# the default GNU ld takes ~30 minutes for librocksdb.so.
set -euo pipefail
REPO=$(cd "$(dirname "$0")/.." && pwd)
. "${OMG_CLUSTER_ENV:-$REPO/harness/cluster.env}"
B=${1:-$OMG_ENGINE_BUILD}; SRC=$REPO/engine
export JAVA_HOME=$OMG_JAVA_HOME HADOOP_HOME=$OMG_HADOOP_HOME
export CPATH=$HADOOP_HOME/include:$JAVA_HOME/include:$JAVA_HOME/include/linux
export LIBRARY_PATH=$HADOOP_HOME/lib/native:$JAVA_HOME/lib/server:$JAVA_HOME/lib
LINKDIRS="-L$JAVA_HOME/lib/server -L$JAVA_HOME/lib -L$HADOOP_HOME/lib/native"
LD=${ENGINE_LINKER:-"-fuse-ld=gold -Wl,--threads,--thread-count=$(nproc)"}
cmake -S "$SRC" -B "$B" -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_FLAGS="-include cstdint" \
  -DCMAKE_EXE_LINKER_FLAGS="$LINKDIRS $LD" -DCMAKE_SHARED_LINKER_FLAGS="$LINKDIRS $LD" \
  -DWITH_HDFS=ON -DWITH_GFLAGS=ON -DWITH_TESTS=ON -DWITH_TOOLS=OFF -DWITH_BENCHMARK_TOOLS=OFF -DPORTABLE=OFF \
  -DROCKSDB_BUILD_SHARED=ON -DWITH_JEMALLOC=OFF -DUSE_RTTI=1 -DGRPC_FETCHCONTENT=ON -DFAIL_ON_WARNINGS=OFF \
  -DCMAKE_SKIP_INSTALL_RULES=ON ${GRPC_SOURCE_DIR:+-DFETCHCONTENT_SOURCE_DIR_GRPC=$GRPC_SOURCE_DIR}
cmake --build "$B" --target rocksdb-shared procp_server csa_server -j "${JOBS:-$(nproc)}"
ls -la "$B"/librocksdb.so* "$B/procp_server" "$B/csa_server"
