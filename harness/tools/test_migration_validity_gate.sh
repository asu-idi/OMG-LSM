#!/usr/bin/env bash
# Exercise the actual run_group.sh helper without running cluster setup or SSH.
set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
# Keep scratch under the workspace, including when TMPDIR points outside it.
SCRATCH_ROOT=${MIGRATION_GATE_TEST_SCRATCH:-$ROOT/../exp_out/_scratch}
mkdir -p "$SCRATCH_ROOT"
TEST_DIR=$(mktemp -d "$SCRATCH_ROOT/migration_validity_gate.XXXXXX")
trap 'rm -rf -- "$TEST_DIR"' EXIT
sed -n '/^migration_validity_gate() {$/,/^}$/p' "$ROOT/run/run_group.sh" > "$TEST_DIR/gate.sh"
source "$TEST_DIR/gate.sh"
declare -F migration_validity_gate >/dev/null
# [rename 2026-10-10] the rename-relink gate is a second standalone function (kept OUTSIDE
# migration_validity_gate so the extraction above is unaffected); extracted the same way.
sed -n '/^relink_rename_gate() {$/,/^}$/p' "$ROOT/run/run_group.sh" > "$TEST_DIR/rename_gate.sh"
source "$TEST_DIR/rename_gate.sh"
declare -F relink_rename_gate >/dev/null

case_id=0
check_case() {
  local transport="$1" message="$2" expected="$3" reason="${4:-coordinator-ABORT}" migen="${5:-1}"
  case_id=$((case_id + 1))
  local out="$TEST_DIR/${case_id}_$transport"
  local gout="$out/G6"
  mkdir -p "$gout"
  printf '%s\n' "$message" > "$gout/run.log"
  local status=0
  MIG_COPY_TRANSPORT="$transport" migration_validity_gate "$gout" "$out" G6 sst_all "$migen" \
    > "$out/gate.log" || status=$?
  if [ "$status" -ne "$expected" ]; then
    echo "FAIL: $transport case $case_id returned $status, expected $expected" >&2
    exit 1
  fi
  if [ "$expected" -eq 0 ]; then
    [ ! -e "$gout/MIGRATION_INVALID" ] && [ ! -e "$out/INVALID" ]
  else
    [ -s "$gout/MIGRATION_INVALID" ] && [ -s "$out/INVALID" ]
    grep -qF "MIGRATION_INVALID group=G6 transfer=sst_all failed: $reason" \
      "$gout/MIGRATION_INVALID"
    grep -qF "MIGRATION_INVALID group=G6 transfer=sst_all failed: $reason" \
      "$out/INVALID"
  fi
}

for transport in tcp rdma; do
  check_case "$transport" '[mig] g=[0,1024) 0->1 transfer=sst_all window=1.0s' 0
  check_case "$transport" '[mig] ABORTING migration (ABORT_EXPORT) — ownership stays at src' 1
  check_case "$transport" '[mig] migration aborted; this run is INVALID' 1
  # [integrate 2026-10-09] stopgo aborts that never print '[mig] ABORTING', and a migrating
  # group's driver that exits non-zero (positive evidence only; baselines are not affected).
  check_case "$transport" '[stopgo] ★ABORT (ABORT_PAUSE_DST) — resuming both servers' 1
  check_case "$transport" '[run_group] userclient exit=1' 1 userclient-exit-1
  check_case "$transport" '[run_group] userclient exit=0' 0
  check_case "$transport" '[run_group] userclient exit=1' 0 coordinator-ABORT 0
done
echo "PASS: migration validity gate (clean, export abort, abort summary, stopgo abort, driver exit; TCP and RDMA)"

# [rename 2026-10-10] relink_rename_gate: fabricate the artifacts of a G5 rename cell (src=s0, dst=s1).
# Each case starts from a CLEAN cell (both banners, the src P0_wait_compaction row, a clean run.log) and
# perturbs ONE thing; expected = the gate's return code; on failure the sentinel must name the reason.
banner='[cache-policy] MIG_CACHE_POLICY=meta  (ship_meta=1 block_cache_handoff=0) arena=0 push_src=arena select=off relink_mode=rename'
rename_case() {
  local label="$1" expected="$2" reason="${3:-}" phase="${4:-1}" srv0_extra="${5:-}" srv1_extra="${6:-}" \
        run_extra="${7:-}" with_row="${8:-1}" with_banner1="${9:-1}" with_dst_row="${10:-1}"
  case_id=$((case_id + 1))
  local out="$TEST_DIR/${case_id}_rename_$label"
  local gout="$out/G5"
  mkdir -p "$gout"
  { echo "$banner"; [ -n "$srv0_extra" ] && printf '%s\n' "$srv0_extra"; } > "$gout/srv_s0.log"
  { [ "$with_banner1" = 1 ] && echo "$banner"; [ -n "$srv1_extra" ] && printf '%s\n' "$srv1_extra"; } > "$gout/srv_s1.log"
  { echo 'ts_ms,shard,mech,role,phase,seq,t0_us,dur_us,bytes,items'
    [ "$with_row" = 1 ] && echo '1760000000000,0,relink,src,P0_wait_compaction,0,1000,250000,0,3'
    echo '1760000000000,0,relink,src,P1_classify,0,251000,900,0,1200'; } > "$gout/migphase_s0.csv"
  # [bulk rename 2026-10-10] the dst's rows: P3b_register always, P3b_rename (the parallel hdfsRename pass) unless withheld
  { echo 'ts_ms,shard,mech,role,phase,seq,t0_us,dur_us,bytes,items'
    echo '1760000000000,1,relink,dst,P3b_register,0,260000,90000,1234567890,1200'
    [ "$with_dst_row" = 1 ] && echo '1760000000000,1,relink,dst,P3b_rename,0,260000,61000,0,1200'; } > "$gout/migphase_s1.csv"
  { echo '[mig] g=[8000000,15750000) 1->0 transfer=relink window=1.0s'; [ -n "$run_extra" ] && printf '%s\n' "$run_extra"; } > "$gout/run.log"
  local status=0
  relink_rename_gate "$gout" "$out" G5 relink 0 1 "$phase" > "$out/gate.log" || status=$?
  if [ "$status" -ne "$expected" ]; then
    echo "FAIL: rename case $case_id ($label) returned $status, expected $expected" >&2
    cat "$out/gate.log" >&2
    exit 1
  fi
  if [ "$expected" -eq 0 ]; then
    [ ! -e "$gout/RELINK_RENAME_INVALID" ] && [ ! -e "$out/INVALID" ]
    grep -qF "[G5] relink-rename: OK" "$out/gate.log"
  else
    [ -s "$gout/RELINK_RENAME_INVALID" ] && [ -s "$out/INVALID" ]
    grep -qF "RELINK_RENAME_INVALID group=G5 transfer=relink failed:" "$gout/RELINK_RENAME_INVALID"
    grep -qF "$reason" "$gout/RELINK_RENAME_INVALID"
    grep -qF "$reason" "$out/INVALID"
  fi
}
#           label              exp reason                        phase srv0_extra                                                          srv1_extra                                                           run_extra                                           row banner1
# [rename fix 2026-10-10] a negated grep under `set -e` never aborts (`! cmd` is exempt), so spell the check out
no_line() {  # $1 pattern $2 file: the gate log must NOT contain the pattern
  if grep -q "$1" "$2"; then echo "FAIL: unexpected '$1' in $2" >&2; cat "$2" >&2; exit 1; fi
}
rename_case clean               0
no_line 'WARNING no P3b_rename' "$TEST_DIR/${case_id}_rename_clean/gate.log"   # the row is there: no advisory line
# [rename fix 2026-10-10] the src-drop failure AFTER the dst acked the register: the export still acks st=0 (the dst
# holds the only copy -> SETOWN(1) proceeds), so run.log has NO coordinator ABORT; the cell is INVALID from the
# src marker alone.
rename_case src_unregister      1 'integrity(srv_s0.log)'        1 '[relink] ★RENAME_INVALID src unregister skipped being_compacted files (dropped=10 skipped_busy=2 skipped_gone=0 of 12): the src MANIFEST still names paths the dst renamed away -- the dst acked the register and holds the only copy, so the export still acks st=0 (dst SETOWN(1) proceeds; cell INVALID, src MANIFEST needs cleanup)'
# [rename fix 2026-10-11] skipped_gone>0 at the src drop is a ★RENAME_INVALID marker too (the pause invariant)
rename_case src_unregister_gone 1 'integrity(srv_s0.log)'        1 '[relink] ★RENAME_INVALID src unregister skipped already-gone files (dropped=11 skipped_busy=0 skipped_gone=1 of 12): the pause invariant did not hold (a file left the src Version during the export) -- the dst acked the register and holds the only copy, so the export still acks st=0 (dst SETOWN(1) proceeds; cell INVALID, src MANIFEST needs cleanup)'
# [rename fix 2026-10-11] the src found the coordinator conn dead right before the batch register (its watchdog
# tripped during the wait): nothing registered; run.log carries the pin-held abort too, so both members name it
rename_case src_coord_gone      1 'integrity(srv_s0.log) coordinator-ABORT' 1 '[relink] ★RENAME_INVALID coordinator control connection is gone (EOF/reset on the OP_MIG_EXPORT conn: its stopgo watchdog tripped during the compaction wait?) -- ABORTING relink before any registration (12 files stay at the src, ownership stays at src)' '' '[mig] ABORTING migration (ABORT_EXPORT_PIN_HELD) — no MOVED publish, src keeps ownership (no SETOWN(0)); dst control conn stays OPEN so the import pin holds until exit; run INVALID'
rename_case src_extract         1 'integrity(srv_s0.log)'        1 '[relink] ★RENAME_INVALID L0 copy-extract: SstFileReader open /kg/s1/000123.sst: IO error -- ABORTING relink before any registration (ownership stays at src)'
# [rename fix 2026-10-10] the register request went out, no status byte came back (src answers st=2, dst pin kept)
rename_case src_lost_ack        1 'integrity(srv_s0.log)'        1 '[relink] ★RENAME_INVALID batch-register RPC lost its reply after the request was sent: the dst may hold the only copy of 12 renamed files -- export FAILED with st=2 (register state unknown; the coordinator must keep the dst pin)'
rename_case dst_envelope        1 'integrity(srv_s1.log)'        1 ''                                                                  '[relink] ★RENAME_INVALID unsupported batch-register envelope version=1 flags=2 (rename flag, but this dst runs relink_mode=inplace)'
# [rename fix 2026-10-10] the reverse skew: a rename-mode dst refused an in-place envelope (opcode 12/19 or 21 without bit 1)
rename_case dst_envelope_rev    1 'integrity(srv_s1.log)'        1 ''                                                                  '[relink] ★RENAME_INVALID unsupported batch-register envelope op=12 (in-place envelope, but this dst runs relink_mode=rename)'
rename_case dst_rename_fail     1 'integrity(srv_s1.log)'        1 ''                                                                  '[relink] ★RENAME_INVALID RegisterExternalFilesInPlace(12 files) failed: IO error: RenameFile /kg/s1/000123.sst -> /kg/s0/000777.sst failed'
# [rename fix 2026-10-10] the dst's rename-back line (RegisterInPlaceStats::rename_back_failed surfaced on stderr): the
# only line the 'RenameFile.*fail' alternative is for -- the engine's own rename-back error goes to the RocksDB LOG
rename_case dst_rename_back     1 'integrity(srv_s1.log)'        1 ''                                                                  '[relink] RenameFile rename-back failed for 2 of 12 files: each sits at /kg/s1/<num>.sst untracked by any MANIFEST while the src MANIFEST still names its old path (paths in this DB LOG)'
rename_case src_unreg_engine    1 'integrity(srv_s0.log)'        1 '[relink] UnregisterFilesInPlace(12 files) failed: IO error: MANIFEST'
rename_case both_logs           1 'integrity(srv_s0.log) integrity(srv_s1.log)' 1 '[relink] ★RENAME_INVALID PauseBackgroundWork failed: x' '[relink] unsupported batch-register envelope version=1 flags=2'
rename_case no_wait_row         1 'P0_wait_compaction'           1 '' '' '' 0
rename_case no_wait_row_phase0  0 ''                             0 '' '' '' 0
# [bulk rename 2026-10-10] [rename fix 2026-10-10] no dst P3b_rename row is ADVISORY: the cell stays valid under PHASE=1
# (a '★WARNING no P3b_rename row' line, no `why` member -- an older engine must not cost a clean cell its DONE) and
# is silent under PHASE=0
rename_case no_rename_row       0 ''                             1 '' '' '' 1 1 0
grep -q 'WARNING no P3b_rename row' "$TEST_DIR/${case_id}_rename_no_rename_row/gate.log"
rename_case no_rename_row_phase0 0 ''                            0 '' '' '' 1 1 0
no_line 'WARNING no P3b_rename' "$TEST_DIR/${case_id}_rename_no_rename_row_phase0/gate.log"
rename_case no_banner_dst       1 'banner(s1)'                   1 '' '' '' 1 0
rename_case coordinator_abort   1 'coordinator-ABORT'            1 '' '' '[mig] ABORTING migration (ABORT_EXPORT) — ownership stays at src'
# an in-place marker that must NOT trip the rename gate (the ordinary skip line of a busy src is not a failure)
rename_case inplace_skip_line   0 ''                             1 '[relink] UnregisterFilesInPlace: dropped=1170 skipped_being_compacted=65 skipped_already_gone=0 (of 1235)'
# [rename fix 2026-10-11] restart receipts: a launch banner AFTER the first migration line of that log = the
# serverclient restarted inside/after the window (src: after its '[stopgo] PAUSED'; dst: after it rename-registered)
rename_case restart_src_in_window 1 'restart(s0)'               1 "[stopgo] PAUSED (foreground drained in 0.3ms; 0 op(s) parked at the boundary)
$banner"
rename_case restart_dst_after   1 'restart(s1)'                  1 '' "[relink] dst: rename-registered 12 files into /kg/s1 (12 renamed in 61.0 ms on 12 threads)
$banner"
# ... but a second banner BEFORE any migration line is start_shards' pre-LOAD readiness restart: benign
rename_case restart_pre_load    0 ''                             1 "$banner"
# the two other coordinator-abort patterns of migration_validity_gate (a stopgo abort never prints 'ABORTING';
# the exit-time summary covers INVALID-but-completed runs such as ★RELINK_MODE_SKEW / truncated inventory)
rename_case stopgo_abort_runlog 1 'coordinator-ABORT'            1 '' '' '[stopgo] ★ABORT (ABORT_PAUSE_DST) — resuming both servers via fresh conns, reverting to normal routing (ownership stays at src)'
rename_case invalid_summary_runlog 1 'coordinator-ABORT'         1 '' '' '[mig] migration aborted; this run is INVALID'
echo "PASS: relink rename gate (clean, src unregister-after-ack busy/gone/extract/pause/lost-ack/coordinator-gone markers, dst envelope skew both ways, dst rename + rename-back failure, engine failures on both sides, missing P0 row with PHASE=1/0, missing dst P3b_rename row advisory with PHASE=1/0, missing dst banner, coordinator abort x3 patterns, restart inside/after the window on src/dst vs pre-LOAD restart, in-place skip line ignored)"
