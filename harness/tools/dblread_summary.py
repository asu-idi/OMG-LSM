#!/usr/bin/env python3
"""dblread_summary.py <cell dir = .../migration_mechanism_*/G?> [...]
[dbl-read v2 2026-10-30] Live-migration read/write overhead of one cell, from files every cell writes with the dbl-read v2 build:
  GET  double reads: client run.log "relink GET miss repair" / "copy GET miss redirect" (attempts = second reads) + the servers'
       kgstats dbl_get_* counters (cumulative; bytes = RocksDB block_read_byte of each flagged request = storage bytes)
  SCAN double reads: client "relink SCAN double-read: ops= extra_sub_requests=" + "SCAN redirect" + kgstats dbl_scan_*
  PUT  catch-up: migration_breakdown.csv catchup_keys / catchup_mb / catchup_secs / catchup_rounds / final_drain_keys
Definitions (per op):
  double reads      = second reads issued (GET: repair hops / redirects; SCAN: the extra sub-request of a relink pair + redirects)
  wasted bytes      = storage bytes read by a side whose answer was not used: GET reads that found nothing (first or hop;
                      every key exists in this harness, so a not-found read is wasted by construction); SCAN: the side of a relink
                      pair that returned the smaller payload (inside the window the destination filters keys it does not own yet)
  useful bytes      = storage bytes of the side whose answer was used for those double-read ops (GET: hops that found the
                      key; SCAN: the destination side of a pair, a redirect that returned rows)
  read amplification RA = (wasted + useful) / useful   (undefined when the useful side was served from cache/memtable: 0 bytes)
GET reads issued inside the relink window that hit on the first try are flagged too ("first found"); they are not double reads
and are reported only as context. Prints one block per cell; --tsv FILE appends a row per cell x op.
"""
import csv, os, re, sys


def f(x):
    try: return float(x)
    except (TypeError, ValueError): return 0.0


def kg_delta(g, shard, cols):
    p = os.path.join(g, f"kgstats_s{shard}.csv")
    if not os.path.exists(p): return {c: 0.0 for c in cols}
    rows = list(csv.DictReader(open(p)))
    if not rows or cols[0] not in rows[0]: return None   # pre-v2 build
    return {c: f(rows[-1][c]) - f(rows[0][c]) for c in cols}


def grab(text, pat, n=2):
    m = re.search(pat, text)
    return tuple(int(m.group(i + 1)) for i in range(n)) if m else (0,) * n


def main():
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    tsv = sys.argv[sys.argv.index("--tsv") + 1] if "--tsv" in sys.argv else None
    if tsv in args: args.remove(tsv)
    out = []
    for g in args:
        d = os.path.dirname(g.rstrip("/")); cfg = open(os.path.join(d, "RUN_CONFIG.txt"), errors="replace").read() if os.path.exists(os.path.join(d, "RUN_CONFIG.txt")) else ""
        m = re.search(r"src_shard=(\d+) dst_shard=(\d+)", cfg); src, dst = (int(m.group(1)), int(m.group(2))) if m else (1, 0)
        log = open(os.path.join(g, "run.log"), errors="replace").read()
        B = {r["phase"]: f(r["seconds"]) for r in csv.DictReader(open(os.path.join(g, "migration_breakdown.csv")))} if os.path.exists(os.path.join(g, "migration_breakdown.csv")) else {}
        gcols = ["dbl_get_first_n", "dbl_get_first_found", "dbl_get_first_found_b", "dbl_get_first_miss_b",
                 "dbl_get_hop_n", "dbl_get_hop_found", "dbl_get_hop_found_b", "dbl_get_hop_miss_b",
                 "dbl_scan_first_n", "dbl_scan_first_b", "dbl_scan_first_payload", "dbl_scan_hop_n", "dbl_scan_hop_b", "dbl_scan_hop_payload"]
        K = {s: kg_delta(g, s, gcols) for s in (src, dst)}
        print(f"=== {g}  (src s{src}, dst s{dst}, window {B.get('window_end_s', 0) - B.get('window_start_s', 0):.2f} s)")
        if any(v is None for v in K.values()):
            print("   kgstats has no dbl_* columns (server built before dbl-read v2): only the client counts below"); K = None
        # ---- GET
        rep = grab(log, r"relink GET miss repair: attempts=(\d+) recovered=(\d+)")
        red = grab(log, r"copy GET miss redirect: attempts=(\d+) recovered=(\d+)")
        hops = rep[0] + red[0]
        line = f"   GET  double reads (second reads) {hops:,}  (relink repair {rep[0]:,} / recovered {rep[1]:,}; copy redirect {red[0]:,} / {red[1]:,})"
        if K:
            T = {c: K[src][c] + K[dst][c] for c in gcols}
            wasted = T["dbl_get_first_miss_b"] + T["dbl_get_hop_miss_b"]; useful = T["dbl_get_hop_found_b"]
            ra = (wasted + useful) / useful if useful > 0 else float("nan")
            line += (f"\n        server: first-side flagged {T['dbl_get_first_n']:,.0f} (found {T['dbl_get_first_found']:,.0f}), hops {T['dbl_get_hop_n']:,.0f} "
                     f"(found {T['dbl_get_hop_found']:,.0f})\n        storage bytes: wasted {wasted/1e6:,.2f} MB (first-miss {T['dbl_get_first_miss_b']/1e6:,.2f} + hop-miss "
                     f"{T['dbl_get_hop_miss_b']/1e6:,.2f}), useful (hops that found) {useful/1e6:,.2f} MB -> RA {ra:.2f}; first-try hits in the window "
                     f"read {T['dbl_get_first_found_b']/1e6:,.2f} MB (not double reads)")
            out.append([g, "get", hops, f"{wasted:.0f}", f"{useful:.0f}", f"{ra:.3f}"])
        print(line)
        # ---- SCAN
        sd = grab(log, r"relink SCAN double-read: ops=(\d+) extra_sub_requests=(\d+)")
        sr = grab(log, r"SCAN redirect: attempts=(\d+) recovered=(\d+)")
        line = f"   SCAN double reads {sd[1] + sr[0]:,}  (relink pairs: ops {sd[0]:,}, extra sub-requests {sd[1]:,}; redirect {sr[0]:,} / recovered {sr[1]:,})"
        if K:
            # [v2 fix 2026-10-30] which side of a relink-window SCAN pair is useful is decided by what it RETURNED, not by its role: the
            # destination drops every key it does not own yet (read-time ownership filter), so inside the window it can read many
            # storage bytes and return almost nothing, while the source returns the rows (mdf: dst 23.8 MB read -> 0.40 MB returned,
            # src 2.9 MB read -> 8.2 MB returned). Useful = the side that returned the larger payload; wasted = the other side.
            sb, db = K[src]["dbl_scan_first_b"], K[dst]["dbl_scan_first_b"]
            sp, dp = K[src]["dbl_scan_first_payload"], K[dst]["dbl_scan_first_payload"]
            use_src = sp >= dp
            us_b = (sb if use_src else db) + K[src]["dbl_scan_hop_b"] + K[dst]["dbl_scan_hop_b"]
            ws_b = db if use_src else sb
            ra = (ws_b + us_b) / us_b if us_b > 0 else float("nan")
            line += (f"\n        storage bytes read: src {sb/1e6:,.2f} MB (returned {sp/1e6:,.2f} MB), dst {db/1e6:,.2f} MB (returned {dp/1e6:,.2f} MB); "
                     f"useful side = {'src' if use_src else 'dst'} -> wasted {ws_b/1e6:,.2f} MB, useful {us_b/1e6:,.2f} MB, RA {ra:.2f}")
            out.append([g, "scan", sd[1] + sr[0], f"{ws_b:.0f}", f"{us_b:.0f}", f"{ra:.3f}"])
        print(line)
        empt = grab(log, r"SCAN returned no rows : (\d+)", 1)[0]; gempt = grab(log, r"GET returned no value : (\d+)", 1)[0]
        print(f"   empties left: GET {gempt:,}  SCAN {empt:,}")
        # ---- PUT catch-up
        if B.get("catchup_rounds", 0) or B.get("catchup_keys", 0):
            put_rate = f(re.search(r"throughput = (\d+) put/s", log).group(1)) if re.search(r"throughput = (\d+) put/s", log) else 0
            win = B.get("window_end_s", 0) - B.get("window_start_s", 0)
            print(f"   PUT  catch-up: {B.get('catchup_rounds', 0):.0f} round(s), {B.get('catchup_keys', 0):,.0f} keys = {B.get('catchup_mb', 0):,.1f} MB replayed in "
                  f"{B.get('catchup_secs', 0):.1f} s (+ final drain {B.get('final_drain_keys', 0):,.0f} keys); every replayed key was also written at the source "
                  f"-> {B.get('catchup_keys', 0):,.0f} extra writes = {B.get('catchup_keys', 0) / max(1.0, put_rate * win) * 100:.1f} % of the "
                  f"{put_rate * win:,.0f} PUTs issued during the window")
            out.append([g, "put_catchup", int(B.get("catchup_keys", 0)), f"{B.get('catchup_mb', 0) * 1e6:.0f}", "", ""])
        else:
            print("   PUT  catch-up: none (relink: the memtable slice moves as a block, no replay)")
    if tsv and out:
        new = not os.path.exists(tsv)
        with open(tsv, "a", newline="") as fh:
            w = csv.writer(fh, delimiter="\t")
            if new: w.writerow(["cell", "op", "double_reads_or_keys", "wasted_bytes", "useful_bytes", "ra"])
            w.writerows(out)


if __name__ == "__main__":
    main()
