#!/usr/bin/env bash
# [trace-replay 2026-10-17] End-to-end WORKLOAD=trace against two in-memory mock shards on localhost
# (tools/mock_kv_server.py) -- no cluster, no HDFS. Exercises the real userclient binary:
#   LOAD : writes exactly the trace's LOAD records (hole keys never sent);
#   RUN A: trace replay, get_pipeline=1, scan_split=0;
#   RUN B: trace replay, get_pipeline=4, scan_split=4;
# then checks: per-pool op counts against the --trace_rate share, per-record scan bytes EQUAL between
# the split and unsplit runs, zero GET misses, the periodic '[trace] t=' cursor line, and that only
# trace keys ever reached the servers.
#   UC=path/to/userclient RUN_S=25 bash tools/run_trace_mock_e2e.sh
set -euo pipefail
DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
UC=${UC:-$DIR/build/userclient}
RUN_S=${RUN_S:-25}
TRACE_RATE=${TRACE_RATE:-3000}
OUT=${OUT:-$(mktemp -d "${TMPDIR:-/tmp}/trace_e2e.XXXXXX")}
PY=python3
echo "[e2e] out=$OUT uc=$UC run_s=$RUN_S"
[ -x "$UC" ] || { echo "[e2e] userclient not found at $UC (build it or pass UC=)"; exit 1; }

$PY "$DIR/tools/make_synth_rtrace.py" --out "$OUT/synth.rtrace" --key_space 20000
$PY "$DIR/tools/mock_kv_server.py" --port 7301 --stats "$OUT/s0.json" >"$OUT/m0.log" 2>&1 & M0=$!
$PY "$DIR/tools/mock_kv_server.py" --port 7302 --stats "$OUT/s1.json" >"$OUT/m1.log" 2>&1 & M1=$!
trap 'kill $M0 $M1 2>/dev/null || true' EXIT
sleep 1
SH="127.0.0.1:7301,127.0.0.1:7302"
COMMON="--mode=keyrange --shards=$SH --key_space=20000 --value_size=0 --workload=trace --trace_file=$OUT/synth.rtrace"

echo "[e2e] LOAD"
$UC $COMMON --phase=load --threads=4 --pipeline=64 >"$OUT/load.log" 2>&1
sleep 1   # let the mocks flush a stats snapshot
cp "$OUT/s0.json" "$OUT/s0.load.json"; cp "$OUT/s1.json" "$OUT/s1.load.json"

run_one() {  # $1=tag $2=get_pipeline $3=scan_split
  echo "[e2e] RUN $1 (get_pipeline=$2 scan_split=$3)"
  $UC $COMMON --phase=run --run_seconds=$RUN_S --trace_rate=$TRACE_RATE --trace_status_s=10 \
    --put_threads=2 --put_pipeline=1 --scan_threads=2 --scan_pipeline=1 \
    --get_threads=2 --get_pipeline=$2 --scan_split=$3 --read_op=scan \
    --out_dir="$OUT/run_$1" >"$OUT/run_$1.log" 2>&1
  sleep 1
  cp "$OUT/s0.json" "$OUT/s0.$1.json"; cp "$OUT/s1.json" "$OUT/s1.$1.json"
}
mkdir -p "$OUT/run_A" "$OUT/run_B"
run_one A 1 0
run_one B 4 4

$PY - "$OUT" "$RUN_S" "$TRACE_RATE" <<'PYEOF'
import json, re, struct, sys
out, run_s, rate = sys.argv[1], float(sys.argv[2]), int(sys.argv[3])
fail = []

def rd(p):
    with open(p) as f: return json.load(f)

# the trace itself is the ground truth
raw = open(out + "/synth.rtrace", "rb").read()
ks, n_put, n_get, n_scan, n_load = struct.unpack("<QQQQQ", raw[8:48])
recs = [struct.unpack("<QII", raw[64+16*i:80+16*i]) for i in range(n_put+n_get+n_scan+n_load)]
put_r, get_r = recs[:n_put], recs[n_put:n_put+n_get]
scan_r = recs[n_put+n_get:n_put+n_get+n_scan]
load_r = recs[n_put+n_get+n_scan:]
load_keys = set(k for k, a, b in load_r)
put_keys = set(k for k, a, b in put_r)

# 1) LOAD wrote exactly the LOAD records; no hole key reached the servers
la = rd(out+"/s0.load.json"); lb = rd(out+"/s1.load.json")
wrote = set(la["keys_put"]) | set(lb["keys_put"])
if wrote != load_keys:
    fail.append("LOAD keys != LOAD records (extra=%d missing=%d)" % (len(wrote-load_keys), len(load_keys-wrote)))
nload_ops = la["stats"]["put"] + lb["stats"]["put"]
if nload_ops != n_load:
    fail.append("LOAD op count %d != n_load %d" % (nload_ops, n_load))
print("check 1: LOAD wrote exactly the %d LOAD records, keys match exactly -> %s"
      % (n_load, "OK" if wrote == load_keys and nload_ops == n_load else "FAIL"))

# 2) per-pool op counts vs the trace_rate share (parse the client's (n=...) lines)
tot = n_put + n_get + n_scan
exp = {"put": rate*n_put/tot*run_s, "scan": rate*n_scan/tot*run_s, "get": rate*n_get/tot*run_s}
for tag in ("A", "B"):
    log = open(out+"/run_%s.log" % tag).read()
    got = {p: int(re.search(r"(\d+) %s/s\s+\(n=(\d+)\)" % p, log).group(2)) for p in ("put", "scan", "get")}
    for p in ("put", "scan", "get"):
        lo, hi = 0.85*exp[p], 1.10*exp[p]
        ok = lo <= got[p] <= hi
        print("check 2: run %s %4s ops=%6d expected~%6.0f (rate share) -> %s" % (tag, p, got[p], exp[p], "OK" if ok else "FAIL"))
        if not ok: fail.append("run %s %s ops %d outside [%d,%d]" % (tag, p, got[p], lo, hi))
    if "[trace] trace_rate=%d" % rate not in log:
        fail.append("run %s: missing '[trace] trace_rate=' line" % tag)

# 3) per-record scan bytes: split (B) == unsplit (A). Scan ranges are disjoint blocks of 50, so a
#    sub-request maps to its record by lo//50; the first sub (lo==50r) appears once per occurrence.
#    The mock's scan_subs log is cumulative over its lifetime, so each run's subs are the SLICE
#    between its surrounding snapshots (LOAD does no scans; run A = [0:lenA); run B = [lenA:lenB)).
def per_record(subs):
    tot, occ = {}, {}
    for lo, hi, plen in subs:
        r = lo // 50
        tot[r] = tot.get(r, 0) + plen
        if lo == 50*r: occ[r] = occ.get(r, 0) + 1
    return {r: tot[r]/occ[r] for r in tot if occ.get(r)}
subs_all_a = rd(out+"/s0.A.json")["scan_subs"]
subs_all_b = rd(out+"/s0.B.json")["scan_subs"]
subs_run_a = subs_all_a
subs_run_b = subs_all_b[len(subs_all_a):]
pa = per_record(subs_run_a); pb_ = per_record(subs_run_b)
both = sorted(set(pa) & set(pb_))
bad = [r for r in both if abs(pa[r]-pb_[r]) > 1e-9]
print("check 3: scan bytes per record, split vs unsplit: %d records compared, %d differ -> %s"
      % (len(both), len(bad), "OK" if both and not bad else "FAIL"))
if not both: fail.append("no scan records in common between runs")
if bad: fail.append("split vs unsplit scan bytes differ for records %s" % bad[:5])

# 4) split actually split: with scan_split=4 EVERY run-B sub-range is <= 4 keys, and there are
#    more sub-requests per op than in run A (which sent one per scan).
subs_b, subs_a = len(subs_run_b), len(subs_run_a)
all4 = all(hi-lo <= 4 for lo, hi, plen in subs_run_b)
print("check 4: run B sub-scans=%d (run A %d), every sub-range <= 4 keys: %s -> %s"
      % (subs_b, subs_a, all4, "OK" if all4 and subs_b > subs_a else "FAIL"))
if not (all4 and subs_b > subs_a): fail.append("scan_split=4 did not bound the sub-ranges")

# 5) GET misses zero; RUN keys stay within the trace's keys (no holes invented)
for tag in ("A", "B"):
    for s in ("s0", "s1"):
        st = rd(out+"/%s.%s.json" % (s, tag))["stats"]
        if st["get_miss"]: fail.append("run %s %s: %d GET misses" % (tag, s, st["get_miss"]))
final = rd(out+"/s0.B.json"); final2 = rd(out+"/s1.B.json")
allk = set(final["keys_put"]) | set(final2["keys_put"])
if not allk <= (load_keys | put_keys):
    fail.append("keys outside the trace reached the servers: %s" % sorted(allk - (load_keys | put_keys))[:5])
print("check 5: GET misses == 0 in both runs; every server key is a trace key -> %s"
      % ("OK" if not any("GET miss" in f or "outside the trace" in f for f in fail) else "FAIL"))

# 6) the periodic cursor line printed and is sane
for tag in ("A", "B"):
    lines = [l for l in open(out+"/run_%s.log" % tag) if l.startswith("[trace] t=")]
    ok = False
    if lines:
        m = re.match(r"\[trace\] t=(\d+) put=(\d+)/(\d+) pass=(\d+) pos=(\d+) \| get=(\d+)/(\d+) pass=(\d+) pos=(\d+) \| scan=(\d+)/(\d+) pass=(\d+) pos=(\d+)", lines[-1])
        if m:
            v = list(map(int, m.groups()))
            ok = v[1] < v[2] and v[5] < v[6] and v[9] < v[10] and v[3] >= 1 and v[7] >= 1 and v[11] >= 1
    print("check 6: run %s '[trace] t=' lines=%d, last line sane -> %s" % (tag, len(lines), "OK" if ok else "FAIL"))
    if not ok: fail.append("run %s: missing/garbled [trace] t= line" % tag)

if fail:
    print("\nE2E FAIL:"); [print("  - " + f) for f in fail]; sys.exit(1)
print("\nE2E PASS (LOAD exact, rate shares, split==unsplit bytes, bounded sub-scans, 0 misses, cursor line)")
PYEOF
