#!/usr/bin/env bash
# [trace-order 2026-10-20] End-to-end --trace_order=1 against two in-memory mock shards on localhost
# (tools/mock_kv_server.py) -- no cluster, no HDFS. Uses the DEPENDENT synthetic traces of
# tools/make_synth_rtrace.py --dep (every request: PUT k_r then GET k_r in one stream, plus a GET of a
# loaded key, every 5th a SCAN, and in v2 every 3rd an expected-miss PROBE of a never-written key).
# Every cell runs on its OWN fresh mock pair + LOAD (an earlier cell's PUTs would make later '0 empties'
# checks vacuous). The dependent trace carries 200 filler PUTs so the pool-mode inversion is structural.
#   P1: pool replay (--trace_order=0) of the dependent v1 -> EMPTY GETs appear (the regression the
#       ordered mode exists for: the GET cursor reads k_r before the PUT cursor wrote it)
#   O1: ordered replay of the dependent v1 (pos-merged, stream = hash(key)) -> 0 empties
#   O2: ordered replay of the dependent v2, 4 workers -> 0 unexpected empties, every probe missed,
#       mock get_miss == probes, '[trace] t=' cursor + wrap lines present
#   O3: ordered replay of v2 with ONE worker, --trace_pipeline=1 and --scan_split=2 -> same invariants, scans split
#   O5: ordered replay of v2 with 3 workers and --trace_pipeline=8 -> same invariants
#   [race empties 2026-10-21] verdict paths of the empty-GET split (client: OrdUnacked), each against a FAULTY mock:
#   R1: dep v2x (request r GETs the key request r-1 wrote from another stream) vs a mock that delays every RUN PUT by
#       20 ms -> GETs overtake those PUTs: race empties > 0, NO unexplained empties ('empty responses: none'),
#       mock get_miss == probes + race empties
#   L1: dep v2 vs a mock that drops every LOADed key % 7 == 0 (a truncated LOAD) -> unexplained empties, race empties 0
#   L2: dep v2x vs a mock that acks but loses every RUN PUT key % 5 == 0 (a lost acknowledged write) -> unexplained empties
#   O4 (EXTRA_V2=<file> [EXTRA_KS=<key_space>]): ordered replay of a converter-made RTRACE v2 (e.g.
#       llm_kv_trace/out/<cfg>/kvcache_<cfg>.rtrace): LOAD it, replay at EXTRA_RATE ops/s, expect 0
#       unexpected empties, probes missed == mock get_miss, no unexpected probe hits.
#   UC=path/to/userclient RUN_S=12 bash tools/run_trace_order_mock_e2e.sh
set -euo pipefail
DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
UC=${UC:-$DIR/build/userclient}
RUN_S=${RUN_S:-12}
RATE=${RATE:-3000}
OUT=${OUT:-$(mktemp -d "${TMPDIR:-/tmp}/trace_order_e2e.XXXXXX")}
mkdir -p "$OUT"; OUT=$(cd "$OUT" && pwd)
PY=python3
P0=${PORT_BASE:-$((20000 + RANDOM % 20000))}; P1=$((P0+1))   # random base: concurrent runs must not collide
echo "[e2e-order] out=$OUT uc=$UC run_s=$RUN_S rate=$RATE ports=$P0,$P1"
[ -x "$UC" ] || { echo "[e2e-order] userclient not found at $UC (build it or pass UC=)"; exit 1; }

$PY "$DIR/tools/make_synth_rtrace.py" --out "$OUT/dep_v1.rtrace" --dep v1
$PY "$DIR/tools/make_synth_rtrace.py" --out "$OUT/dep_v2.rtrace" --dep v2
$PY "$DIR/tools/make_synth_rtrace.py" --out "$OUT/dep_v2x.rtrace" --dep v2x
MOCKS=""
trap 'kill $MOCKS 2>/dev/null || true' EXIT
# the mock rewrites its stats file every 0.5 s, but one dump of a big store (a converter LOAD is
# >1M keys) takes longer than that: wait until two reads 1.5 s apart agree before snapshotting.
wait_stable() {  # $1.. = stats files
  local prev cur i
  for i in $(seq 1 40); do
    prev=$(cat "$@" 2>/dev/null | $PY -c 'import sys,json; print(sum(json.loads(l)["stats"]["get"]+json.loads(l)["stats"]["put"] for l in sys.stdin.read().replace("}{","}\n{").splitlines() if l.strip()))' 2>/dev/null || echo x)
    sleep 1.5
    cur=$(cat "$@" 2>/dev/null | $PY -c 'import sys,json; print(sum(json.loads(l)["stats"]["get"]+json.loads(l)["stats"]["put"] for l in sys.stdin.read().replace("}{","}\n{").splitlines() if l.strip()))' 2>/dev/null || echo y)
    [ "$prev" = "$cur" ] && return 0
  done
  echo "[e2e-order] WARN: mock stats did not stabilize"; return 0
}
# Every RUN cell gets its OWN fresh mock pair and its own LOAD (review 2026-10-20: a shared store
# that an earlier cell already filled makes every later '0 empties' check vacuous).
CELL=0
wait_listen() {  # $1=port $2=mock log -- the mock must be accepting before the client connects
  local i
  for i in $(seq 1 50); do
    $PY -c 'import socket,sys; s=socket.socket(); s.settimeout(0.2); s.connect(("127.0.0.1", int(sys.argv[1]))); s.close()' "$1" 2>/dev/null && return 0
    sleep 0.1
  done
  echo "[e2e-order] FATAL: mock on port $1 not listening (log: $2):"; tail -3 "$2"; exit 1
}
cell_start() {  # $1=tag $2=load file [$3=mock fault flags] -> sets SH (shards) and snapshots <tag>.load
  CELL=$((CELL+1)); local a=$((P0 + 2*CELL)); local b=$((a+1))
  # shellcheck disable=SC2086
  $PY "$DIR/tools/mock_kv_server.py" --port $a --stats "$OUT/$1.s0.json" ${3:-} >"$OUT/$1.m0.log" 2>&1 & MOCKS="$MOCKS $!"
  # shellcheck disable=SC2086
  $PY "$DIR/tools/mock_kv_server.py" --port $b --stats "$OUT/$1.s1.json" ${3:-} >"$OUT/$1.m1.log" 2>&1 & MOCKS="$MOCKS $!"
  wait_listen $a "$OUT/$1.m0.log"; wait_listen $b "$OUT/$1.m1.log"
  SH="127.0.0.1:$a,127.0.0.1:$b"
  COMMON="--mode=keyrange --shards=$SH --key_space=20000 --value_size=0 --workload=trace"
  $UC $COMMON --trace_file="$2" --phase=load --threads=4 --pipeline=64 >"$OUT/$1.load.log" 2>&1
  wait_stable "$OUT/$1.s0.json" "$OUT/$1.s1.json"
  cp "$OUT/$1.s0.json" "$OUT/$1.s0.load.json"; cp "$OUT/$1.s1.json" "$OUT/$1.s1.load.json"
}
cell_end() {  # $1=tag
  wait_stable "$OUT/$1.s0.json" "$OUT/$1.s1.json"
  cp "$OUT/$1.s0.json" "$OUT/$1.s0.run.json"; cp "$OUT/$1.s1.json" "$OUT/$1.s1.run.json"
}
run_pool() {  # $1=tag $2=file
  echo "[e2e-order] RUN $1: POOL replay of $(basename $2) (fresh store)"
  cell_start $1 "$2"; mkdir -p "$OUT/run_$1"
  $UC $COMMON --trace_file="$2" --phase=run --run_seconds=$RUN_S --trace_rate=$RATE --trace_status_s=5 \
    --put_threads=2 --put_pipeline=1 --scan_threads=2 --scan_pipeline=1 --get_threads=2 --get_pipeline=1 \
    --read_op=scan --out_dir="$OUT/run_$1" >"$OUT/run_$1.log" 2>&1 || { echo "  userclient exit=$?"; }
  cell_end $1
}
run_ord() {  # $1=tag $2=file $3=workers $4=extra flags [$5=mock fault flags]
  echo "[e2e-order] RUN $1: ORDERED replay of $(basename $2) workers=$3 $4 ${5:+(mock: $5) }(fresh store)"
  cell_start $1 "$2" "${5:-}"; mkdir -p "$OUT/run_$1"
  $UC $COMMON --trace_file="$2" --phase=run --run_seconds=$RUN_S --trace_rate=$RATE --trace_status_s=5 \
    --trace_order=1 --trace_workers=$3 $4 --out_dir="$OUT/run_$1" >"$OUT/run_$1.log" 2>&1 || { echo "  userclient exit=$?"; }
  cell_end $1
}
run_pool P1 "$OUT/dep_v1.rtrace"
run_ord  O1 "$OUT/dep_v1.rtrace" 4 ""
run_ord  O2 "$OUT/dep_v2.rtrace" 4 ""
run_ord  O3 "$OUT/dep_v2.rtrace" 1 "--scan_split=2 --trace_pipeline=1"
run_ord  O5 "$OUT/dep_v2.rtrace" 3 "--trace_pipeline=8"
run_ord  R1 "$OUT/dep_v2x.rtrace" 4 "" "--put_delay_ms 20"
run_ord  L1 "$OUT/dep_v2.rtrace" 4 "" "--drop_load_mod 7"
run_ord  L2 "$OUT/dep_v2x.rtrace" 4 "" "--lose_put_mod 5"

EXTRA_TAG=""
if [ -n "${EXTRA_V2:-}" ]; then
  EXTRA_KS=${EXTRA_KS:-$($PY - "$EXTRA_V2" <<'PYEOF'
import struct, sys
with open(sys.argv[1], "rb") as f:
    m = f.read(8); print(struct.unpack("<Q", f.read(8))[0])
PYEOF
)}
  EXTRA_RATE=${EXTRA_RATE:-20000}
  EXTRA_W=${EXTRA_W:-8}
  Q0=$((P0+2*(CELL+1))); Q1=$((Q0+1))
  $PY "$DIR/tools/mock_kv_server.py" --port $Q0 --stats "$OUT/x0.json" >"$OUT/x0.log" 2>&1 & X0=$!
  $PY "$DIR/tools/mock_kv_server.py" --port $Q1 --stats "$OUT/x1.json" >"$OUT/x1.log" 2>&1 & X1=$!
  MOCKS="$MOCKS $X0 $X1"
  wait_listen $Q0 "$OUT/x0.log"; wait_listen $Q1 "$OUT/x1.log"
  XCOMMON="--mode=keyrange --shards=127.0.0.1:$Q0,127.0.0.1:$Q1 --key_space=$EXTRA_KS --value_size=0 --workload=trace --trace_file=$EXTRA_V2"
  echo "[e2e-order] O4: LOAD $(basename $EXTRA_V2) (key_space $EXTRA_KS)"
  $UC $XCOMMON --phase=load --threads=8 --pipeline=256 >"$OUT/load_O4.log" 2>&1
  wait_stable "$OUT/x0.json" "$OUT/x1.json"; cp "$OUT/x0.json" "$OUT/x0.load.json"; cp "$OUT/x1.json" "$OUT/x1.load.json"
  echo "[e2e-order] O4: ORDERED replay at $EXTRA_RATE ops/s, workers=$EXTRA_W"
  mkdir -p "$OUT/run_O4"
  $UC $XCOMMON --phase=run --run_seconds=$RUN_S --trace_rate=$EXTRA_RATE --trace_status_s=5 --trace_order=1 \
    --trace_workers=$EXTRA_W --out_dir="$OUT/run_O4" >"$OUT/run_O4.log" 2>&1 || { echo "  userclient exit=$?"; }
  wait_stable "$OUT/x0.json" "$OUT/x1.json"; cp "$OUT/x0.json" "$OUT/x0.O4.json"; cp "$OUT/x1.json" "$OUT/x1.O4.json"
  EXTRA_TAG=O4
fi

$PY - "$OUT" "$RUN_S" "$RATE" "$EXTRA_TAG" <<'PYEOF'
import json, re, struct, sys
out, run_s, rate, extra = sys.argv[1], float(sys.argv[2]), int(sys.argv[3]), sys.argv[4]
fail = []
def rd(p):
    with open(p) as f: return json.load(f)
def log(tag): return open(out + "/run_%s.log" % tag).read()
def stat(tag, when, key):
    return sum(rd(out + "/%s.%s.%s.json" % (tag, s, when))["stats"][key] for s in ("s0", "s1"))
cells = ["P1", "O1", "O2", "O3", "O5", "R1", "L1", "L2"]
delta = {t: {k: stat(t, "run", k) - stat(t, "load", k) for k in ("get", "get_miss", "put", "scan_sub")} for t in cells}
def empties(tag):
    m = re.search(r"GET returned no value : (\d+)", log(tag))
    return int(m.group(1)) if m else 0
def races(tag):
    m = re.search(r"\[trace\] race empties: (\d+)", log(tag))
    return int(m.group(1)) if m else None
def probes(tag):
    m = re.search(r"expected-miss probes: missed=(\d+) unexpectedly-hit=(\d+)", log(tag))
    return (int(m.group(1)), int(m.group(2))) if m else (None, None)
def ops_n(tag, p):
    m = re.search(r"(\d+) %s/s\s+\(n=(\d+)\)" % p, log(tag))
    return int(m.group(2)) if m else 0

# P1: the pool replay shows empties (the regression) -- structurally, thanks to the filler PUTs
e = empties("P1")
ok = e >= 1000 and delta["P1"]["get_miss"] == e
print("check P1 (pool, dep v1, fresh store): client empties=%d mock get_miss=%d -> %s" % (e, delta["P1"]["get_miss"], "OK" if ok else "FAIL"))
if not ok: fail.append("P1: pool replay produced too few empties (%d) or client/mock disagree -- the regression test cannot discriminate" % e)
if "[trace] trace_rate=%d" % rate not in log("P1"): fail.append("P1: missing '[trace] trace_rate=' line")

# O1/O2/O3/O5: ordered on a FRESH store => no unexpected empties; probes all missed; mock misses == probes
for tag in ("O1", "O2", "O3", "O5"):
    L = log(tag)
    e = empties(tag)
    pm, ph = probes(tag)
    ok = e == 0 and "empty responses: none" in L and pm is not None and ph == 0 and delta[tag]["get_miss"] == pm
    if tag == "O1": ok = ok and pm == 0
    if tag in ("O2", "O3", "O5"): ok = ok and pm > 0
    if "==== REQ" not in L: fail.append(tag + ": missing the REQ (request latency) section")
    print("check %s (ordered): empties=%d probes missed=%s unexpectedly-hit=%s mock get_miss=%d gets=%d puts=%d scan_subs=%d -> %s"
          % (tag, e, pm, ph, delta[tag]["get_miss"], delta[tag]["get"], delta[tag]["put"], delta[tag]["scan_sub"], "OK" if ok else "FAIL"))
    if not ok: fail.append("%s: ordered replay invariants broken (empties=%d probes=%s/%s mock_miss=%d)" % (tag, e, pm, ph, delta[tag]["get_miss"]))
    if "[trace] order=1" not in L: fail.append(tag + ": missing '[trace] order=1' line")
    lines = [l for l in L.splitlines() if l.startswith("[trace] t=")]
    sane = bool(lines) and re.match(r"\[trace\] t=\d+ ops=\d+/\d+ pass=\d+ pos=\d+ \(issued=\d+ dispatched=\d+ lead=\d+ queue_stalls=\d+ dropped=\d+\)", lines[-1]) is not None
    print("check %s: '[trace] t=' lines=%d last sane=%s wraps=%d" % (tag, len(lines), sane, L.count("[trace] ops wrapped")))
    if not sane: fail.append(tag + ": missing/garbled '[trace] t=' line")
    if "[trace] ops wrapped: pass 2" not in L: fail.append(tag + ": no wrap line (RUN too short?)")
    # achieved ops within the offered rate (open loop, loopback): 0.8..1.05 of rate*run_s
    n = ops_n(tag, "put") + ops_n(tag, "get") + ops_n(tag, "scan")
    lo, hi = 0.80 * rate * run_s, 1.05 * rate * run_s
    print("check %s: achieved ops=%d (expected ~%d) -> %s" % (tag, n, rate * run_s, "OK" if lo <= n <= hi else "FAIL"))
    if not (lo <= n <= hi): fail.append("%s: achieved ops %d outside [%d,%d]" % (tag, n, lo, hi))
# [race empties] R1: a cross-session race is booked as race empties, never as unexplained empties
L = log("R1"); e = empties("R1"); r = races("R1"); pm, ph = probes("R1")
ok = (e == 0 and "empty responses: none" in L and r is not None and r > 0 and pm is not None and ph == 0
      and delta["R1"]["get_miss"] == pm + r)
print("check R1 (race: delayed PUTs, cross-stream GETs): unexplained=%d race=%s probes missed=%s mock get_miss=%d -> %s"
      % (e, r, pm, delta["R1"]["get_miss"], "OK" if ok else "FAIL"))
if not ok: fail.append("R1: race empties not separated from unexplained ones (unexplained=%d race=%s mock_miss=%d probes=%s)" % (e, r, delta["R1"]["get_miss"], pm))
# L1: a truncated LOAD is data loss: unexplained empties, never race empties (no PUT of a LOADed key is ever pending)
L = log("L1"); e = empties("L1"); r = races("L1")
dropped = sum(rd(out + "/L1.%s.load.json" % s)["stats"]["dropped"] for s in ("s0", "s1"))
ok = e > 0 and "EMPTY RESPONSES" in L and r == 0 and dropped > 0
print("check L1 (truncated LOAD, %d keys dropped): unexplained=%d race=%s -> %s" % (dropped, e, r, "OK" if ok else "FAIL"))
if not ok: fail.append("L1: a truncated LOAD was not reported as unexplained empties (unexplained=%d race=%s)" % (e, r))
# L2: an acknowledged-then-lost write is data loss: unexplained empties
L = log("L2"); e = empties("L2"); r = races("L2")
lost = sum(rd(out + "/L2.%s.run.json" % s)["stats"]["dropped"] for s in ("s0", "s1"))
ok = e > 0 and "EMPTY RESPONSES" in L and lost > 0
print("check L2 (acked PUTs lost, %d): unexplained=%d race=%s -> %s" % (lost, e, r, "OK" if ok else "FAIL"))
if not ok: fail.append("L2: lost acknowledged writes were not reported as unexplained empties (unexplained=%d race=%s)" % (e, r))
for tag in ("O1", "O2", "O3", "O5"):
    if races(tag) != 0: fail.append("%s: race empties %s on a clean mock (expected 0)" % (tag, races(tag)))

# O3 split scans: every mock sub-scan range of run O3 is <= 2 keys wide (fresh store: all subs are O3's)
o3 = rd(out + "/O3.s0.run.json")["scan_subs"] + rd(out + "/O3.s1.run.json")["scan_subs"]
all2 = all(hi - lo <= 2 for lo, hi, plen in o3)
print("check O3: scan_split=2 -> %d sub-scans, all <= 2 keys: %s -> %s" % (len(o3), all2, "OK" if all2 and o3 else "FAIL"))
if not (all2 and o3): fail.append("O3: scan_split=2 not honored by the ordered worker")
# every key that reached the mocks is a trace key
raw = open(out + "/dep_v2.rtrace", "rb").read()
ks, n_ops, n_load = struct.unpack("<QQQ", raw[8:32])
keys = set(struct.unpack_from("<Q", raw, 48 + 24 * i)[0] for i in range(n_ops))
keys |= set(struct.unpack_from("<Q", raw, 48 + 24 * n_ops + 16 * i)[0] for i in range(n_load))
got = set(rd(out + "/O3.s0.run.json")["keys_put"]) | set(rd(out + "/O3.s1.run.json")["keys_put"])
print("check keys: every server key is a trace key -> %s" % ("OK" if got <= keys else "FAIL"))
if not got <= keys: fail.append("keys outside the trace reached the servers")

if extra:
    L = log(extra)
    e = empties(extra); pm, ph = probes(extra)
    mm = sum(rd(out + "/x%d.%s.json" % (i, extra))["stats"]["get_miss"] - rd(out + "/x%d.load.json" % i)["stats"]["get_miss"] for i in (0, 1))
    n = ops_n(extra, "put") + ops_n(extra, "get") + ops_n(extra, "scan")
    ok = e == 0 and pm is not None and ph == 0 and mm == pm
    print("check O4 (converter v2): empties=%d probes missed=%s unexpectedly-hit=%s mock get_miss=%d ops=%d -> %s" % (e, pm, ph, mm, n, "OK" if ok else "FAIL"))
    if not ok: fail.append("O4: converter trace replay broke the invariants")

if fail:
    print("\nE2E-ORDER FAIL:"); [print("  - " + f) for f in fail]; sys.exit(1)
print("\nE2E-ORDER PASS (fresh store per cell: pool mode shows the empties, ordered mode shows none; probes all missed; cursor/wrap lines; split scans; REQ section; race empties vs truncated LOAD vs lost acked writes)")
PYEOF
