#!/usr/bin/env bash
# Build MyRocks (Percona Server 8.0.35-27 + omg_myrocks.patch) on this repository's engine, with the data on HDFS.
#   usage: myrocks/build.sh <work dir> [engine|percona|install|all]      (default: all)
# Needs gcc-11/g++-11, cmake, the Percona Server build dependencies, and the JDK / Hadoop of harness/cluster.env.
#   <work dir>/engine_build   a separate engine build for mysqld: gcc-11 (the compiler of mysqld and the plugin) and
#                             -Wl,--exclude-libs,ALL, so the gRPC/protobuf archives inside librocksdb.so stay local
#                             (mysqld exports its own bundled protobuf)
#   <work dir>/percona-server the patched source; <work dir>/build, <work dir>/install the Percona build and install prefix
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd); REPO=$(cd "$HERE/.." && pwd)
W=${1:?usage: build.sh <work dir> [engine|percona|install|all]}; STEP=${2:-all}
. "${OMG_CLUSTER_ENV:-$REPO/harness/cluster.env}"
mkdir -p "$W/logs"; W=$(cd "$W" && pwd)
JOBS=${JOBS:-$(nproc)}
export JAVA_HOME=$OMG_JAVA_HOME HADOOP_HOME=$OMG_HADOOP_HOME
export CPATH=$HADOOP_HOME/include:$JAVA_HOME/include:$JAVA_HOME/include/linux
export LIBRARY_PATH=$HADOOP_HOME/lib/native:$JAVA_HOME/lib/server:$JAVA_HOME/lib
LINKDIRS="-L$JAVA_HOME/lib/server -L$JAVA_HOME/lib -L$HADOOP_HOME/lib/native"

engine() {
  cmake -S "$REPO/engine" -B "$W/engine_build" \
    -DCMAKE_C_COMPILER=gcc-11 -DCMAKE_CXX_COMPILER=g++-11 -DCMAKE_BUILD_TYPE=Release -DUSE_RTTI=1 \
    -DWITH_HDFS=ON -DGRPC_FETCHCONTENT=ON ${GRPC_SOURCE_DIR:+-DFETCHCONTENT_SOURCE_DIR_GRPC=$GRPC_SOURCE_DIR} \
    -DCMAKE_SKIP_INSTALL_RULES=ON -DWITH_TESTS=ON -DWITH_ALL_TESTS=OFF -DFAIL_ON_WARNINGS=OFF \
    -DCMAKE_CXX_FLAGS="-include cstdint" \
    -DCMAKE_SHARED_LINKER_FLAGS="$LINKDIRS -Wl,--exclude-libs,ALL" -DCMAKE_EXE_LINKER_FLAGS="$LINKDIRS" \
    -DWITH_GFLAGS=ON -DWITH_SNAPPY=OFF -DWITH_LZ4=OFF -DWITH_ZSTD=OFF -DWITH_ZLIB=OFF \
    -DWITH_BENCHMARK_TOOLS=OFF -DWITH_TOOLS=OFF -DWITH_CORE_TOOLS=OFF -DWITH_TRACE_TOOLS=OFF > "$W/logs/engine_configure.log" 2>&1
  cmake --build "$W/engine_build" --target rocksdb-shared -j "$JOBS" > "$W/logs/engine_build.log" 2>&1
}
percona() {
  if [ ! -d "$W/percona-server/.git" ]; then
    git clone --branch Percona-Server-8.0.35-27 --depth 1 https://github.com/percona/percona-server.git "$W/percona-server"
    git -C "$W/percona-server" apply "$HERE/omg_myrocks.patch"
  fi
  cmake -S "$W/percona-server" -B "$W/build" \
    -DCMAKE_C_COMPILER=gcc-11 -DCMAKE_CXX_COMPILER=g++-11 \
    -DCMAKE_BUILD_TYPE=RelWithDebInfo -DMYSQL_MAINTAINER_MODE=OFF \
    -DCMAKE_INSTALL_PREFIX="$W/install" -DINSTALL_LAYOUT=STANDALONE -DMYSQL_DATADIR="$W/data" \
    -DWITH_BOOST="$W/boost" -DDOWNLOAD_BOOST=1 \
    -DWITH_ROCKSDB=1 -DHAVE_EXTERNAL_ROCKSDB=1 -DROCKSDB_SRC_PATH="$REPO/engine" \
    -DROCKSDB_LIB_PATH="$W/engine_build" -DROCKSDB_LIB_NAME=librocksdb.so \
    -DCMAKE_CXX_FLAGS="-include cstdint" \
    -DWITH_SSL=system -DWITH_CURL=system -DWITH_ZLIB=bundled -DWITH_ZSTD=bundled -DWITH_LZ4=bundled \
    -DWITH_PROTOBUF=bundled -DWITH_EDITLINE=bundled -DWITH_LIBEVENT=bundled -DWITH_ICU=bundled \
    -DWITH_AUTHENTICATION_LDAP=OFF -DWITH_AUTHENTICATION_KERBEROS=OFF -DWITH_AUTHENTICATION_FIDO=OFF \
    -DWITH_KERBEROS=none -DWITH_ROUTER=OFF -DWITH_UNIT_TESTS=OFF -DWITH_TOKUDB=OFF -DWITHOUT_TOKUDB=ON \
    -DWITH_PERCONA_TELEMETRY=OFF -DWITH_PERCONA_AUTHENTICATION_LDAP=OFF -DWITH_PAM=OFF > "$W/logs/percona_configure.log" 2>&1
  cmake --build "$W/build" -j "$JOBS" > "$W/logs/percona_build.log" 2>&1
}
install_ps() { cmake --install "$W/build" > "$W/logs/percona_install.log" 2>&1; }
case "$STEP" in
  engine) engine ;; percona) percona ;; install) install_ps ;;
  all) engine; percona; install_ps ;;
  *) echo "unknown step $STEP" >&2; exit 2 ;;
esac
echo "done: $STEP (logs in $W/logs)"
