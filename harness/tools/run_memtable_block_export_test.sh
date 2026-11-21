#!/usr/bin/env bash
# Real-engine regression; headers and library must be ABI-compatible.
#   CAAS_SRC=/path/CaaS-LSM CAAS_BUILD=/path/current-build ./tools/run_memtable_block_export_test.sh
# Static: CAAS_LIB=/path/librocksdb_debug.a ENGINE_LDFLAGS='-lz -lbz2 -llz4 -lzstd'.
# LOCAL_COMPACTION_STUB=1 supplies the missing remote-service vtable in local
# development archives only; it requests local compaction, never mocks DB APIs.
# BENCH_KEYS=1000000 (up to 4000000) adds sparse tenant-key timings: serial,
# original numeric16, and populated partitions with16 workers (no RDMA).
set -euo pipefail
DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
CAAS_SRC=${CAAS_SRC:-$DIR/../../CaaS-LSM}
# Optional pinned public headers, while CAAS_SRC supplies the local compaction
# shim's internal header. Normally both come from the same engine checkout.
CAAS_INCLUDE=${CAAS_INCLUDE:-$CAAS_SRC/include}
SCRATCH_ROOT=${SCRATCH_ROOT:-$DIR/../../exp_out/memtable_parallel1024/_scratch}
mkdir -p "$SCRATCH_ROOT"
SCRATCH_ROOT=$(cd "$SCRATCH_ROOT" && pwd)
RUN=$(mktemp -d "$SCRATCH_ROOT/run.XXXXXX")
export TMPDIR="$RUN"
CXX=${CXX:-c++}
read -r -a EXTRA_CXX <<< "${CXXFLAGS:-}"
read -r -a EXTRA_LINK <<< "${ENGINE_LDFLAGS:-}"
ARGS=(-std=c++17 -O2 -pthread -fno-rtti -I"$CAAS_INCLUDE" ${EXTRA_CXX[@]+"${EXTRA_CXX[@]}"})
if [[ -n ${CAAS_LIB:-} ]]; then
  LIBS=("$CAAS_LIB")
else
  : "${CAAS_BUILD:?set CAAS_BUILD to a matching RocksDB build, or CAAS_LIB to its archive}"
  LIBS=(-L"$CAAS_BUILD" -Wl,-rpath,"$CAAS_BUILD" -lrocksdb)
fi
case ${LOCAL_COMPACTION_STUB:-0} in
  0) ;;
  1)
    echo '[build] explicit test-only local compaction service shim enabled'
    mkdir -p "$RUN/include"
    # The service class header includes this generated header but references no
    # protobuf declarations. This shim does not implement or exercise RPCs.
    printf '#pragma once\n' > "$RUN/include/compaction_service.pb.h"
    ARGS+=(-DMEMTABLE_BLOCK_TEST_LOCAL_COMPACTION -DROCKSDB_PLATFORM_POSIX
           -I"$CAAS_SRC" -I"$RUN/include")
    case $(uname -s) in
      Darwin) ARGS+=(-DOS_MACOSX) ;;
      Linux) ARGS+=(-DOS_LINUX) ;;
      *) echo 'local compaction shim supports POSIX Mac/Linux only' >&2; exit 2 ;;
    esac
    ;;
  *) echo 'LOCAL_COMPACTION_STUB must be 0 or 1' >&2; exit 2 ;;
esac
echo "[build] artifacts: $RUN"
"$CXX" "${ARGS[@]}" "$DIR/test_memtable_block_export.cc" "${LIBS[@]}" \
  ${EXTRA_LINK[@]+"${EXTRA_LINK[@]}"} -o "$RUN/test_memtable_block_export"
PRO_CP_ADDR="unix:$RUN/no-procp.sock" \
  "$RUN/test_memtable_block_export" "$RUN/dbs" "${BENCH_KEYS:-0}" 2>&1 | tee "$RUN/results.log"
