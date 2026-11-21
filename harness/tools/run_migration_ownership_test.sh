#!/usr/bin/env bash
# Default: pure C++ ownership/pin/concurrency regression, no RocksDB dependency.
# Engine regression (use headers and library from the SAME CaaS-LSM revision):
#   CAAS_SRC=/path/CaaS-LSM CAAS_BUILD=/path/current-build ./tools/run_migration_ownership_test.sh --engine
# For a static build, CAAS_LIB=/path/librocksdb.a and ENGINE_LDFLAGS supply its
# dependency libraries/extra objects. CXXFLAGS and ENGINE_LDFLAGS are word lists.
set -euo pipefail

DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
MODE=${1:---state-only}
if [[ $# -gt 1 || ( $MODE != --state-only && $MODE != --engine ) ]]; then
  echo "usage: $0 [--state-only|--engine]" >&2
  exit 2
fi
SCRATCH_ROOT=${SCRATCH_ROOT:-$DIR/../../exp_out/_scratch/sst_ownership}
mkdir -p "$SCRATCH_ROOT"
SCRATCH_ROOT=$(cd "$SCRATCH_ROOT" && pwd)
RUN=$(mktemp -d "$SCRATCH_ROOT/run.XXXXXX")
CXX=${CXX:-c++}
read -r -a EXTRA_CXX <<< "${CXXFLAGS:-}"
read -r -a EXTRA_LINK <<< "${ENGINE_LDFLAGS:-}"
ARGS=(-std=c++17 -O2 -pthread -fno-rtti ${EXTRA_CXX[@]+"${EXTRA_CXX[@]}"})
LIBS=()
if [[ $MODE == --engine ]]; then
  CAAS_SRC=${CAAS_SRC:-$DIR/../../CaaS-LSM}
  if [[ -z ${CAAS_LIB:-} ]]; then
    : "${CAAS_BUILD:?set CAAS_BUILD to the matching current RocksDB build (or set CAAS_LIB)}"
    LIBS=(-L"$CAAS_BUILD" -Wl,-rpath,"$CAAS_BUILD" -lrocksdb)
  else
    LIBS=("$CAAS_LIB")
  fi
  ARGS+=(-DMIGRATION_OWNERSHIP_WITH_ROCKSDB -I"$CAAS_SRC/include")
fi
echo "[build] $MODE; artifacts: $RUN"
"$CXX" "${ARGS[@]}" "$DIR/migration_ownership_test.cc" ${LIBS[@]+"${LIBS[@]}"} \
  ${EXTRA_LINK[@]+"${EXTRA_LINK[@]}"} -o "$RUN/migration_ownership_test"
if [[ $MODE == --engine ]]; then
  # This test exercises local compaction. Some fork revisions install a remote
  # service unconditionally; an absent local socket triggers its local fallback.
  PRO_CP_ADDR="unix:$RUN/no-procp.sock" \
    "$RUN/migration_ownership_test" "$RUN/engine_dbs" | tee "$RUN/results.log"
else
  "$RUN/migration_ownership_test" | tee "$RUN/results.log"
fi
