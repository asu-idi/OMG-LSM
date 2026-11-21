#!/usr/bin/env bash
# migagent/regression.sh -- [migagent 2026-10-20] compatibility regression of the
# library-mode change to serverclient/server_main.cc:
#   (1) vanilla userclient (+ serverclient where librocksdb is available) built from the BASE commit and from
#       this tree; tools/test_migration_protocol.py run with BOTH userclients -> identical outputs (modulo the
#       unittest timing line);
#   (2) `g++ -E` of the VANILLA serverclient/server_main.cc (no -DMIGAGENT_LIB), base vs tree, compared as a
#       whitespace-normalised token stream with __LINE__ pinned. Two runs:
#         -DHAVE_IBVERBS  = the lab build (a stub infiniband/verbs.h stands in for libibverbs-dev) -> the GATE
#         (no verbs)      = informational: a BASE tree does not compile without verbs at all (SelWindowInfo /
#                           SelWindowedStats sat inside the HAVE_IBVERBS block; this tree moves the block's
#                           #endif above them), so the only extra tokens are those two definitions.
#   BASE=26e2d5a CAAS_SRC=/home/user/caas-lsm CAAS_BUILD=/home/user/caas-lsm/build migagent/regression.sh
set -u
DIR="$(cd "$(dirname "$0")/.." && pwd)"
BASE=${BASE:-26e2d5a}
CAAS_SRC=${CAAS_SRC:?set CAAS_SRC to the engine source}
CAAS_BUILD=${CAAS_BUILD:?set CAAS_BUILD to the engine build}
OUT=${OUT:-$DIR/build}
R=$OUT/regression
CXX=${CXX:-g++}
fail=0
rm -rf "$R"; mkdir -p "$R"
echo "=== base worktree ($BASE) -> $R/base"
git -C "$DIR" worktree prune
git -C "$DIR" worktree add -q --detach "$R/base" "$BASE" || { echo "cannot create the base worktree"; exit 2; }

build_vanilla() {   # $1 = tree, $2 = out dir, $3 = label
  local T=$1 O=$2 L=$3
  mkdir -p "$O"
  echo "--- [$L] userclient (pure g++)"
  $CXX -std=c++17 -O2 -I"$T" -I"$T/userclient" "$T/userclient/client_main.cc" -lpthread -o "$O/userclient" || return 1
  echo "--- [$L] serverclient (vanilla, no RDMA): compile"
  if ! $CXX -std=c++17 -O2 -c -I"$T/common" -I"$CAAS_SRC/include" "$T/serverclient/server_main.cc" \
       -o "$O/server_main.o" 2> "$O/serverclient.err"; then
    echo "    serverclient did NOT compile: $(grep -m1 -oE "error: [^;]*" "$O/serverclient.err")"
    echo "    (expected for the base tree without libibverbs: SelWindowInfo lived inside #ifdef HAVE_IBVERBS)"
    return 2
  fi
  if [ -f "$CAAS_BUILD/librocksdb.so" ]; then
    # Informational: a WITH_HDFS=OFF fork has no rocksdb::GetHdfsIoBytes (env_hdfs plugin), which the vanilla
    # StatsDumper references, so the vanilla binary links only against a WITH_HDFS=ON tree (the lab).
    if $CXX -std=c++17 -O2 "$O/server_main.o" "$T/common/rdma_peer.cc" "$T/common/rdma_arena.cc" -I"$T/common" \
         -I"$CAAS_SRC/include" -L"$CAAS_BUILD" -lrocksdb -Wl,-rpath,"$CAAS_BUILD" -Wl,--allow-shlib-undefined \
         -lpthread -ldl -o "$O/serverclient" 2> "$O/serverclient.link.err"; then
      echo "    serverclient linked (rocksdb=$CAAS_BUILD)"
    else
      echo "    serverclient link against $CAAS_BUILD: $(grep -oE "undefined reference to .*" "$O/serverclient.link.err" | sort -u | tr '\n' ' ')(informational: needs a WITH_HDFS=ON fork)"
    fi
  fi
  return 0
}
build_vanilla "$R/base" "$R/out_base" base; rc_base=$?
build_vanilla "$DIR" "$R/out_tree" tree; rc_tree=$?
[ $rc_base -le 2 ] && [ -x "$R/out_base/userclient" ] || { echo "FAIL: base userclient did not build"; fail=1; }
[ $rc_tree -eq 0 ] || { echo "FAIL: tree vanilla build rc=$rc_tree"; fail=1; }

echo "=== tools/test_migration_protocol.py with both userclients"
norm() { sed -E 's/Ran ([0-9]+) tests? in [0-9.]+s/Ran \1 tests in Xs/' "$1" | grep -v '^$'; }
for v in base tree; do
  [ -x "$R/out_$v/userclient" ] || continue
  mkdir -p "$R/scratch_$v"
  python3 "$DIR/tools/test_migration_protocol.py" --client "$R/out_$v/userclient" --scratch "$R/scratch_$v" \
    > "$R/proto_$v.txt" 2>&1; echo "    [$v] rc=$?  $(grep -E '^(OK|FAILED)' "$R/proto_$v.txt" | head -1)"
done
if [ -f "$R/proto_base.txt" ] && [ -f "$R/proto_tree.txt" ]; then
  if diff <(norm "$R/proto_base.txt") <(norm "$R/proto_tree.txt") > "$R/proto.diff"; then
    echo "PASS: protocol test outputs identical (base vs tree)"
  else
    echo "FAIL: protocol test outputs differ:"; head -20 "$R/proto.diff"; fail=1
  fi
fi

echo "=== preprocessed vanilla server_main.cc, base vs tree"
STUB=$R/verbs_stub; mkdir -p "$STUB/infiniband" "$STUB/rdma"
: > "$STUB/infiniband/verbs.h"; : > "$STUB/rdma/rdma_cma.h"
pp() {   # $1 tree, $2 out, $3.. extra flags: token stream, whitespace-normalised, __LINE__ pinned
  local T=$1 O=$2; shift 2
  $CXX -std=c++17 -E -P -Wno-builtin-macro-redefined -D__LINE__=0 "$@" -I"$T/common" -I"$CAAS_SRC/include" -I"$STUB" \
    "$T/serverclient/server_main.cc" 2> "$O.err" | sed -E 's/[[:space:]]+/ /g; s/^ //; s/ $//' \
    | sed "s#$T/serverclient/server_main.cc#<server_main.cc>#g" | grep -v '^$' > "$O"   # [2026-10-24] __FILE__ (assert messages) names the checkout path
}
pp "$R/base" "$R/pp_base_verbs.txt" -DHAVE_IBVERBS
pp "$DIR"    "$R/pp_tree_verbs.txt" -DHAVE_IBVERBS
if cmp -s "$R/pp_base_verbs.txt" "$R/pp_tree_verbs.txt"; then
  echo "PASS: -DHAVE_IBVERBS preprocessed vanilla token streams identical ($(wc -l < "$R/pp_tree_verbs.txt") lines)"
else
  echo "FAIL: -DHAVE_IBVERBS preprocessed vanilla token streams differ:"; diff "$R/pp_base_verbs.txt" "$R/pp_tree_verbs.txt" | head -30; fail=1
fi
pp "$R/base" "$R/pp_base_noverbs.txt"
pp "$DIR"    "$R/pp_tree_noverbs.txt"
if cmp -s "$R/pp_base_noverbs.txt" "$R/pp_tree_noverbs.txt"; then
  echo "INFO: no-verbs preprocessed streams identical"
else
  echo "INFO: no-verbs preprocessed streams differ by $(diff "$R/pp_base_noverbs.txt" "$R/pp_tree_noverbs.txt" | grep -c '^>') added / $(diff "$R/pp_base_noverbs.txt" "$R/pp_tree_noverbs.txt" | grep -c '^<') removed lines (expected: SelWindowInfo/SelWindowedStats now visible without verbs; base did not compile there):"
  diff "$R/pp_base_noverbs.txt" "$R/pp_tree_noverbs.txt" | grep '^[<>]' | cut -c1-110 | head -8
fi
git -C "$DIR" worktree remove --force "$R/base" 2>/dev/null || true
echo "REGRESSION $([ $fail -eq 0 ] && echo PASS || echo FAIL)"
exit $fail
