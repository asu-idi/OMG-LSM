#!/usr/bin/env python3
"""dblread_ra.py <cell dir = .../migration_mechanism_*/G?>  [--csv out.csv]
[dbl-read 2026-10-30] Read amplification of the live-migration double reads, from what every cell already writes once the
harness runs with the OP_FLAG_DBL build:
  dblread_ops.csv          the client's one line per double-read event: kind, [lo,hi), first_shard/first_n, second_shard/second_n,
                           winner (kinds: get_relink / get_relink_wait = relink-window GET repair hops, get_redirect = copy
                           stale-route redirect, scan_dbl = relink-window src+dst scan pair merged by key, scan_redirect)
  gpsamples_s<N>.csv       server GET probes; a flagged request is always sampled (dbl=1): blk_read_bytes = bytes the engine read
  spsamples_s<N>.csv       from storage for THAT request (RocksDB PerfContext block_read_byte), found / n_keys, key or lo/hi
For each event the two sides' storage bytes are looked up (same shard, same key or range, |dt| <= JOIN_S), and
  RA = (bytes_first + bytes_second) / bytes_winner        (winner = the side whose answer was used; dst for scan_dbl)
A side that is served from the block cache / memtable reads 0 storage bytes: RA is then undefined for that event and it is
reported separately ("useful side had no storage I/O"). Sides without a matching sample (the unflagged FIRST request of a
stale-route redirect, which the old owner refused before any read, or a scan the 1/N sampler skipped) count as 0 bytes and are
flagged in the coverage line. Output: one summary per kind + totals; --csv writes the per-event table.
"""
import csv, os, sys, bisect
JOIN_S = 2.0


def f(x):
    try: return float(x)
    except (TypeError, ValueError): return 0.0


def load_samples(g):
    """{(shard, 'get'|'scan'): sorted [(ts, key_or_lo, hi, bytes, dbl)]}"""
    out = {}
    for s in (0, 1, 2, 3):
        for kind, fn, keycol in (("get", f"gpsamples_s{s}.csv", "key"), ("scan", f"spsamples_s{s}.csv", "lo_key")):
            p = os.path.join(g, fn)
            if not os.path.exists(p): continue
            rows = []
            with open(p) as fh:
                rd = csv.DictReader(fh)
                if rd.fieldnames is None or "blk_read_bytes" not in rd.fieldnames: continue   # pre-flag build: nothing usable
                for r in rd:
                    rows.append((f(r["ts"]), int(f(r[keycol])), int(f(r.get("hi_key", 0))), f(r["blk_read_bytes"]), int(f(r.get("dbl", 0)))))
            rows.sort(); out[(s, kind)] = rows
    return out


def lookup(S, shard, kind, ts, lo, hi):
    rows = S.get((shard, kind))
    if not rows: return None
    ts_list = [r[0] for r in rows]
    i = bisect.bisect_left(ts_list, ts - JOIN_S); j = bisect.bisect_right(ts_list, ts + JOIN_S)
    best = None
    for r in rows[i:j]:
        if r[1] != lo: continue
        if kind == "scan" and r[2] and r[2] != hi: continue
        if best is None or abs(r[0] - ts) < abs(best[0] - ts): best = r
    return best


def main():
    if len(sys.argv) < 2: print(__doc__); sys.exit(2)
    g = sys.argv[1]; out_csv = sys.argv[sys.argv.index("--csv") + 1] if "--csv" in sys.argv else None
    ev_path = os.path.join(g, "dblread_ops.csv")
    if not os.path.exists(ev_path): print(f"{g}: no dblread_ops.csv (client built before the dbl-read commit, or no double reads)"); return
    S = load_samples(g)
    events = list(csv.DictReader(open(ev_path)))
    rows_out = []; agg = {}
    for e in events:
        kind = e["kind"]; k = "get" if kind.startswith("get") else "scan"
        lo, hi, ts = int(e["lo"]), int(e["hi"]), f(e["ts"])
        a, b, w = int(e["first_shard"]), int(e["second_shard"]), int(e["winner"])
        sa = lookup(S, a, k, ts, lo, hi); sb = lookup(S, b, k, ts, lo, hi)
        ba = sa[3] if sa else 0.0; bb = sb[3] if sb else 0.0
        bw = ba if w == a else (bb if w == b else 0.0)
        ra = (ba + bb) / bw if bw > 0 else None
        A = agg.setdefault(kind, dict(n=0, matched_a=0, matched_b=0, tot=0.0, useful=0.0, no_useful_io=0, no_winner=0, ras=[]))
        A["n"] += 1; A["matched_a"] += sa is not None; A["matched_b"] += sb is not None
        A["tot"] += ba + bb; A["useful"] += bw
        if w < 0: A["no_winner"] += 1
        elif bw == 0: A["no_useful_io"] += 1
        else: A["ras"].append(ra)
        rows_out.append([e["ts"], kind, lo, hi, a, e["first_n"], f"{ba:.0f}", b, e["second_n"], f"{bb:.0f}", w, "" if ra is None else f"{ra:.3f}"])
    print(f"{g}: {len(events)} double-read events")
    print(f"{'kind':16s} {'n':>7s} {'sampled 1st/2nd':>16s} {'sum bytes both':>15s} {'useful bytes':>13s} {'RA (sum)':>9s} {'RA p50':>7s} {'RA p99':>7s} {'useful=0 I/O':>13s} {'no winner':>10s}")
    for kind, A in sorted(agg.items()):
        ras = sorted(A["ras"]); p = lambda q: (ras[min(len(ras) - 1, int(q * len(ras)))] if ras else float("nan"))
        ra_sum = A["tot"] / A["useful"] if A["useful"] > 0 else float("nan")
        print(f"{kind:16s} {A['n']:7d} {A['matched_a']:7d}/{A['matched_b']:<8d} {A['tot']/1e6:12.1f} MB {A['useful']/1e6:10.1f} MB {ra_sum:9.2f} {p(0.5):7.2f} {p(0.99):7.2f} {A['no_useful_io']:13d} {A['no_winner']:10d}")
    if out_csv:
        with open(out_csv, "w", newline="") as fh:
            w = csv.writer(fh); w.writerow(["ts", "kind", "lo", "hi", "first_shard", "first_n", "first_bytes", "second_shard", "second_n", "second_bytes", "winner", "ra"]); w.writerows(rows_out)
        print("wrote", out_csv)


if __name__ == "__main__":
    main()
