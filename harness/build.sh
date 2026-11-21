#!/usr/bin/env bash
# Build the harness. No gRPC/protobuf/cmake — raw TCP.  (scaffolded from keygroup_exp)
#   userclient + tools : pure g++ (any node, incl. 71).
#   serverclient       : links librocksdb.so (only where CaaS-LSM is, i.e. every CN host: 53/54 by
#                        default; under the 2026-09-17 outage override CN_A=54 AND CN_B=71, so 71 then
#                        needs a CaaS-LSM build tree + jdk/hadoop for HENV, not just this client build).
#
# ★ DEPLOY (2026-09-17, PRO_CP_ADDR env override — CaaS-LSM compaction_service.cc / procp_server.cc /
#   csa_server.cc + the CMakeLists.txt `hdfs` link hunk for procp_server): the override is COMPILED INTO
#   librocksdb.so and the two CP binaries, so any host running a build from before it silently keeps
#   dialing/binding the compiled default. Required per role:
#     librocksdb.so  (rocksdb-shared) on CN_A AND CN_B   (54 + 71 under the override)
#     procp_server                    on CP_HOST         (54: never ran the CP before; its link needs the
#                                                         CMakeLists `hdfs` hunk that was hand-patched on 53)
#     csa_server                      on 87 AND 88
#   run/run_group.sh reset verifies the new startup lines ('ProCP knobs: ... pro_cp_address=<CP_ADDR>
#   (from PRO_CP_ADDR)' in procp.log, 'CSA knobs: pro_cp_address=<CP_ADDR> (from PRO_CP_ADDR)' in
#   /tmp/csa.log — anchored on the binary's own line, since librocksdb.so prints a look-alike
#   '[procp-client] ...' line into the same logs) and the PRO_CP_ADDR string in each CN's
#   librocksdb.so, and WARNs on a stale build.
#
#   CAAS_SRC=<engine source> CAAS_BUILD=<engine build> ./build.sh     (defaults: OMG_ENGINE_SRC / OMG_ENGINE_BUILD of cluster.env)
set -e
DIR="$(cd "$(dirname "$0")" && pwd)"
[ -f "${OMG_CLUSTER_ENV:-$DIR/cluster.env}" ] && . "${OMG_CLUSTER_ENV:-$DIR/cluster.env}"
CAAS_SRC=${CAAS_SRC:-${OMG_ENGINE_SRC:-$DIR/../engine}}
CAAS_BUILD=${CAAS_BUILD:-${OMG_ENGINE_BUILD:-$CAAS_SRC/build}}
OUT="$DIR/build"; mkdir -p "$OUT"
CXX=${CXX:-g++}; STD="-std=c++17 -O2"

# [migagent 2026-10-20] `./build.sh migagent` builds ONLY libmigagent.so (serverclient/server_main.cc in library
# mode) + migagent/host_test.cc, then returns; the default `./build.sh` is unchanged.
#   CXX=g++-11 CAAS_SRC=<engine source> CAAS_BUILD=<engine build used by MyRocks> ./build.sh migagent
# The library is always built WITHOUT -DHAVE_IBVERBS: it never opens a verbs device or pins a pool (no main()),
# so every RDMA plane is refused at migagent_start and the tcp paths are the only ones compiled in. The .so
# names librocksdb.so.7 in DT_NEEDED (checked below) so dlopen inside mysqld binds to the copy MyRocks loaded.
# [migagent rdma 2026-10-26] MIGAGENT_RDMA=1 ./build.sh migagent builds the RDMA library instead: -DHAVE_IBVERBS + -libverbs,
# output in build_rdma/ (libmigagent.so + migagent_host_test + a userclient for host_test.sh), so the TCP library in build/
# (what the TCP cells load) is never overwritten. It serves MIG_CACHE_TRANSPORT=rdma_push with MIG_CACHE_PUSH_SRC=stage
#; every other cache transport is refused at migagent_start as before.
if [ "${1:-}" = "migagent" ]; then
  RDMA_DEFS=""; RDMA_LIBS=""
  if [ "${MIGAGENT_RDMA:-0}" = 1 ]; then
    [ -f /usr/include/infiniband/verbs.h ] || { echo "[migagent] MIGAGENT_RDMA=1 but no /usr/include/infiniband/verbs.h (libibverbs-dev)" >&2; exit 1; }
    RDMA_DEFS="-DHAVE_IBVERBS"; RDMA_LIBS="-libverbs"; OUT="$DIR/build_rdma"; mkdir -p "$OUT"
    echo "[migagent] RDMA build (HAVE_IBVERBS) -> $OUT"
  fi
  if [ ! -f "$CAAS_BUILD/librocksdb.so" ]; then
    echo "[migagent] no $CAAS_BUILD/librocksdb.so (set CAAS_BUILD to the fork's build tree)" >&2; exit 1
  fi
  echo "[migagent]  (rocksdb=$CAAS_BUILD, headers=$CAAS_SRC/include)"
  MIGAGENT_SHA=$(git -C "$DIR" rev-parse --short HEAD 2>/dev/null || echo unknown)
  $CXX $STD -DMIGAGENT_LIB $RDMA_DEFS -DMIGAGENT_GIT_SHA="\"$MIGAGENT_SHA\"" -fPIC -shared \
    -I"$DIR" -I"$DIR/common" -I"$CAAS_SRC/include" \
    "$DIR/serverclient/server_main.cc" "$DIR/common/rdma_peer.cc" "$DIR/common/rdma_arena.cc" \
    -L"$CAAS_BUILD" -lrocksdb $RDMA_LIBS \
    -Wl,-rpath,"$CAAS_BUILD" -Wl,--allow-shlib-undefined -Wl,-soname,libmigagent.so \
    -lpthread -ldl -o "$OUT/libmigagent.so"
  if readelf -d "$OUT/libmigagent.so" | grep -q 'NEEDED.*\[librocksdb\.so\.7\]'; then
    echo "  DT_NEEDED librocksdb.so.7: ok"
  else
    echo "  ★WARN: libmigagent.so does not name librocksdb.so.7 in DT_NEEDED:"; readelf -d "$OUT/libmigagent.so" | grep NEEDED
  fi
  echo "[migagent_host_test]"
  $CXX $STD -I"$DIR" -I"$CAAS_SRC/include" "$DIR/migagent/host_test.cc" \
    -L"$OUT" -lmigagent -L"$CAAS_BUILD" -lrocksdb \
    -Wl,-rpath,"$OUT" -Wl,-rpath,"$CAAS_BUILD" -Wl,--allow-shlib-undefined -lpthread -ldl -o "$OUT/migagent_host_test"
  # (--allow-shlib-undefined as for serverclient: a WITH_HDFS=ON librocksdb.so references libhdfs/libjvm symbols
  #  that are resolved at run time through LD_LIBRARY_PATH, not at link time)
  if [ "${MIGAGENT_RDMA:-0}" = 1 ]; then   # host_test.sh needs a userclient next to the library (pure g++, as regression.sh)
    $CXX $STD -I"$DIR" -I"$DIR/userclient" "$DIR/userclient/client_main.cc" -lpthread -o "$OUT/userclient"
  fi
  echo "DONE -> $OUT/libmigagent.so $OUT/migagent_host_test"
  exit 0
fi

# Optional coordinator journal support; the default userclient remains a pure
# C++ build. This links libhdfs directly and does not need librocksdb or gRPC.
MIGRATION_LOG_CXXFLAGS=()
MIGRATION_LOG_LDLIBS=()
if [ "${MIGRATION_LOG_HDFS:-0}" = "1" ]; then
  MIGRATION_LOG_HADOOP_DIR=${HADOOP_HOME:-${HADOOP:-${OMG_HADOOP_HOME:-"$DIR/../hadoop-3.3.1"}}}
  if [ ! -f "$MIGRATION_LOG_HADOOP_DIR/include/hdfs.h" ] || \
     { [ ! -f "$MIGRATION_LOG_HADOOP_DIR/lib/native/libhdfs.so" ] && \
       [ ! -f "$MIGRATION_LOG_HADOOP_DIR/lib/native/libhdfs.dylib" ]; }; then
    echo "MIGRATION_LOG_HDFS=1 requires hdfs.h and shared libhdfs under $MIGRATION_LOG_HADOOP_DIR" >&2
    exit 1
  fi
  MIGRATION_LOG_CXXFLAGS=(-DMIGRATION_LOG_HDFS "-I$MIGRATION_LOG_HADOOP_DIR/include")
  MIGRATION_LOG_LDLIBS=("-L$MIGRATION_LOG_HADOOP_DIR/lib/native" \
    "-Wl,-rpath,$MIGRATION_LOG_HADOOP_DIR/lib/native" -lhdfs)
  # [integrate 2026-10-09] libhdfs.so needs libjvm.so, and GNU ld must resolve a shared
  # library's own dependencies at link time, so link the JVM explicitly on Linux, as
  # tools/run_migration_journal_hdfs_smoke.sh does. Same JDK choice as run_group.sh's HENV.
  if [ "$(uname -s)" = "Linux" ]; then
    MIGRATION_LOG_JH=${JAVA_HOME:-${OMG_JAVA_HOME:-/usr/lib/jvm/java-11-openjdk-amd64}}
    [ -d "$MIGRATION_LOG_JH" ] || MIGRATION_LOG_JH=/usr/lib/jvm/java-11-openjdk-amd64
    MIGRATION_LOG_JVM=$MIGRATION_LOG_JH/lib/server
    [ -f "$MIGRATION_LOG_JVM/libjvm.so" ] || MIGRATION_LOG_JVM=$MIGRATION_LOG_JH/jre/lib/amd64/server
    if [ ! -f "$MIGRATION_LOG_JVM/libjvm.so" ]; then
      echo "MIGRATION_LOG_HDFS=1 needs libjvm.so (looked under $MIGRATION_LOG_JH); set JAVA_HOME" >&2
      exit 1
    fi
    MIGRATION_LOG_LDLIBS+=("-L$MIGRATION_LOG_JVM" "-Wl,-rpath,$MIGRATION_LOG_JVM" -ljvm)
  fi
  echo "[migration-log] HDFS journal enabled (hadoop=$MIGRATION_LOG_HADOOP_DIR${MIGRATION_LOG_JVM:+ jvm=$MIGRATION_LOG_JVM})"
fi

echo "[userclient]"
# [relink/Storage-CP] When STORAGE_CP=1, link the StorageService gRPC stub so the migration
# coordinator NotifyLink's relinked files (shared-file refcount++). Requires grpc++/protobuf and
# the generated stub from compaction_service.proto. The stub is produced in the CaaS-LSM CMake
# build dir (compaction_service.{pb,grpc.pb}.{cc,h}); set CAAS_BUILD to that dir.
#   STORAGE_CP=1 CAAS_SRC=<engine source> CAAS_BUILD=<engine build> ./build.sh
# Default (STORAGE_CP unset): pure g++, builds anywhere (incl. node 71); NotifyLink is a no-op.
if [ "${STORAGE_CP:-0}" = "1" ]; then
  PROTO_DIR="$DIR/../CaaS-LSM/db/compaction/remote_compaction/protos"
  GEN_PB="$CAAS_BUILD/compaction_service.pb.cc"
  GEN_GRPC="$CAAS_BUILD/compaction_service.grpc.pb.cc"
  if [ ! -f "$GEN_PB" ] || [ ! -f "$GEN_GRPC" ]; then
    echo "  regenerating proto stubs into $OUT (not found in $CAAS_BUILD)"
    protoc -I"$PROTO_DIR" --cpp_out="$OUT" --grpc_out="$OUT" \
      --plugin=protoc-gen-grpc="$(which grpc_cpp_plugin)" \
      "$PROTO_DIR/compaction_service.proto"
    GEN_PB="$OUT/compaction_service.pb.cc"; GEN_GRPC="$OUT/compaction_service.grpc.pb.cc"
    GEN_INC="$OUT"
  else
    GEN_INC="$CAAS_BUILD"
  fi
  # system pkg-config grpc++ is ABSENT on the cluster (gRPC is a CaaS-LSM FetchContent build),
  # so use the CaaS-LSM grpc headers + the EXACT static-lib set that procp_server links (known-good).
  GS="$CAAS_BUILD/_deps/grpc-src"
  GINC="-I$GS/include -I$GS/third_party/protobuf/src -I$GS/third_party/abseil-cpp"
  GLIBS=$(grep -oE "_deps/[^ \"]+\.a" "$CAAS_BUILD/CMakeFiles/procp_server.dir/link.txt" 2>/dev/null \
            | sed "s#^#$CAAS_BUILD/#" | tr '\n' ' ')
  $CXX $STD "${MIGRATION_LOG_CXXFLAGS[@]}" -DSTORAGE_CP -I"$DIR" -I"$DIR/userclient" -I"$DIR/common" -I"$GEN_INC" $GINC \
    "$DIR/userclient/client_main.cc" "$GEN_PB" "$GEN_GRPC" \
    -Wl,--start-group $GLIBS -Wl,--end-group \
    -lpthread -lz -ldl "${MIGRATION_LOG_LDLIBS[@]}" -o "$OUT/userclient"
else
  $CXX $STD "${MIGRATION_LOG_CXXFLAGS[@]}" -I"$DIR" -I"$DIR/userclient" "$DIR/userclient/client_main.cc" \
    -lpthread "${MIGRATION_LOG_LDLIBS[@]}" -o "$OUT/userclient"
fi

# [ft 2026-11-04] migcoord = the Migration Module as its own process (userclient/migcoord_main.cc); needs libhdfs for the
# migration log, so it is built only under MIGRATION_LOG_HDFS=1 (same flags as the coordinator journal above).
if [ "${MIGRATION_LOG_HDFS:-0}" = "1" ]; then
  echo "[migcoord]"
  $CXX $STD "${MIGRATION_LOG_CXXFLAGS[@]}" -I"$DIR" -I"$DIR/userclient" -I"$DIR/common" "$DIR/userclient/migcoord_main.cc" \
    -lpthread "${MIGRATION_LOG_LDLIBS[@]}" -o "$OUT/migcoord"
fi

# [RDMA cache handoff 2026-09-23] libibverbs is optional: present on the CNs (53/54: mlx5, RoCE v2,
# implicit ODP), absent on client-only nodes. When the header exists, serverclient gets
# -DHAVE_IBVERBS -libverbs (MIG_CACHE_TRANSPORT=rdma becomes selectable; the default tcp path is
# byte-identical either way) and tools/rdma_selftest is built. Without it common/rdma_peer.cc
# compiles to stubs and the selftest is skipped.
RDMA_CXXFLAGS=""; RDMA_LDLIBS=""
if [ -f /usr/include/infiniband/verbs.h ]; then
  RDMA_CXXFLAGS="-DHAVE_IBVERBS"; RDMA_LDLIBS="-libverbs"
  echo "[rdma] libibverbs found -> HAVE_IBVERBS (serverclient + rdma_selftest)"
else
  echo "[rdma] no /usr/include/infiniband/verbs.h -> serverclient without RDMA, rdma_selftest skipped"
fi

if [ -d "$DIR/tools" ]; then
  echo "[tools]"
  [ -f "$DIR/tools/plot_hotspot.cc" ] && \
    $CXX $STD -I"$DIR/userclient" "$DIR/tools/plot_hotspot.cc" -o "$OUT/plot_hotspot"
  [ -f "$DIR/tools/smoke_local.cc" ] && \
    $CXX $STD -I"$DIR/userclient" "$DIR/tools/smoke_local.cc"  -o "$OUT/smoke_local"
  # [rdma arena 2026-09-23] the selftest's --arena=1 exercises PinnedArena + RdmaDevice::RegisterArena
  # without RocksDB: rdma_arena.cc is compiled with -DRDMA_ARENA_NO_ROCKSDB (stand-in base class with
  # the same virtuals), so this stays a pure g++ build (no librocksdb, any node).
  if [ -n "$RDMA_LDLIBS" ] && [ -f "$DIR/tools/rdma_selftest.cc" ]; then
    $CXX $STD $RDMA_CXXFLAGS -DRDMA_ARENA_NO_ROCKSDB -I"$DIR/common" \
      "$DIR/tools/rdma_selftest.cc" "$DIR/common/rdma_peer.cc" "$DIR/common/rdma_arena.cc" \
      $RDMA_LDLIBS -lpthread -o "$OUT/rdma_selftest"
  fi
fi

if [ -f "$CAAS_BUILD/librocksdb.so" ]; then
  echo "[serverclient]  (rocksdb=$CAAS_BUILD)"
  # ★ [2026-09-22] ABI trap: server_main.cc is compiled against $CAAS_SRC/include but links $CAAS_BUILD's
  # librocksdb.so. If that .so predates the headers (e.g. BlockBasedTableOptions grew fields/virtuals in
  # ebb141e), the binary segfaults in the .so's static init before printing anything (the executable's
  # inlined ~BlockBasedTableOptions interposes on the old-layout object). Build the engine first.
  _so=$(readlink -f "$CAAS_BUILD/librocksdb.so"); _hdr=$(ls -t "$CAAS_SRC"/include/rocksdb/*.h | head -1)
  if [ -n "$_so" ] && [ "$_hdr" -nt "$_so" ]; then
    echo "  ★WARN: $_so ($(date -r "$_so" '+%m-%d %H:%M')) is OLDER than $(basename "$_hdr") ($(date -r "$_hdr" '+%m-%d %H:%M'))"
    echo "         -> header/.so ABI mismatch; the serverclient will likely SIGSEGV at startup. Rebuild librocksdb first."
  fi
  # [rdma arena 2026-09-23] common/rdma_arena.cc = the block cache's MemoryAllocator (MIG_CACHE_ARENA);
  # compiled always (its verbs parts are #ifdef HAVE_IBVERBS) against $CAAS_SRC/include like server_main.
  $CXX $STD $RDMA_CXXFLAGS -I"$DIR/common" -I"$CAAS_SRC/include" \
    "$DIR/serverclient/server_main.cc" "$DIR/common/rdma_peer.cc" "$DIR/common/rdma_arena.cc" \
    -L"$CAAS_BUILD" -lrocksdb \
    -Wl,-rpath,"$CAAS_BUILD" -Wl,--allow-shlib-undefined \
    -lpthread -ldl $RDMA_LDLIBS -o "$OUT/serverclient"
else
  echo "[serverclient] SKIP (no $CAAS_BUILD/librocksdb.so — client-only node; NOTE a CN_A/CN_B host, e.g. 71 under the 2026-09-17 override, needs the CaaS-LSM build here)"
fi
echo "DONE -> $OUT"
