#!/usr/bin/env python3
"""N staggered copies of a single-copy RTRACE, each copy a contiguous key block on a chosen side.

Copy-local key = the single-copy key with the lower/upper hole removed (k if k < half else k - half + slots_lower).
Copies listed in --sides (e.g. "1,1,1,0"): side 1 copies fill the upper half from KS/2 in order, side 0 copies the lower
half from 0. Copy i's request stream is rotated by i*L/N (staggered start) and the copies are interleaved round-robin,
so the merged stream keeps every copy's own order. LOAD = each copy's single-copy LOAD (the trace-start state).
Writes <out>.rtrace and <out>.objects.csv (one row per (copy, object): obj = <copy>:<id>, side, base, ...).
"""
import argparse, csv, struct
REC = struct.Struct("<QII"); HDR = struct.Struct("<8sQQQQQQQ")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rtrace", required=True); ap.add_argument("--objects", required=True)
    ap.add_argument("--sides", required=True, help="comma list, one per copy: 1 = upper half (s1), 0 = lower (s0)")
    ap.add_argument("--out", required=True)
    # [2026-10-22] --stagger 0: every active copy starts at the trace start. A staggered copy replays from i*L/N but is
    # LOADed with the trace-start state, so objects created before its start point are missing when it reads them
    # (e.g. IBM036: 66 % of the objects are created inside the trace). Default 1 = staggered.
    ap.add_argument("--stagger", type=int, choices=(0, 1), default=1)
    a = ap.parse_args()
    buf = open(a.rtrace, "rb").read()
    _, ks, np_, ng, ns, nl, _, _ = HDR.unpack_from(buf, 0)
    half = ks // 2
    off = 64
    def arr(n):
        nonlocal off
        out = list(REC.iter_unpack(buf[off:off + 16 * n])); off += 16 * n; return out
    puts, gets, scans, load = arr(np_), arr(ng), arr(ns), arr(nl)
    objs = list(csv.DictReader(open(a.objects)))
    slots_lower = max((int(r["base"]) + int(r["nmax"]) + 1 for r in objs if int(r["side"]) == 0), default=0)
    S = slots_lower + sum(int(r["nmax"]) + 1 for r in objs if int(r["side"]) == 1)
    local = lambda k: k if k < half else k - half + slots_lower
    # [2026-10-17] a trailing "L" marks a load-only copy: its keys are loaded (data in the DB) but it issues no requests
    # (an idle tenant), e.g. "1,1,1,1,1,1,0L,0L" = 6 active copies on s1, 2 idle copies on s0 (mixgraph/nutanix-like:
    # the destination's own data is cold, so its cache is free for the moved range).
    toks = a.sides.split(",")
    sides = [int(x.rstrip("L")) for x in toks]
    active = [i for i, x in enumerate(toks) if not x.endswith("L")]
    N = len(sides)
    need = max(sides.count(0), sides.count(1)) * S
    ks2 = 1024
    while ks2 < 2 * need:
        ks2 *= 2
    half2 = ks2 // 2
    base, cnt = [], [0, 0]
    for s in sides:
        base.append((half2 if s else 0) + cnt[s] * S); cnt[s] += 1
    # one merged single-copy stream in trace order: (pos, type, key, aux)
    import heapq
    one = list(heapq.merge(((p, 0, k, v) for k, v, p in puts), ((p, 1, k, 0) for k, _, p in gets),
                           ((p, 2, k, l) for k, l, p in scans)))
    L = len(one)
    out = [bytearray(), bytearray(), bytearray()]; cnts = [0, 0, 0]
    NA = len(active)
    for j in range(L):
        for r, i in enumerate(active):                      # only active copies issue requests; staggered among them
            _, t, k, v = one[(j + a.stagger * r * L // NA) % L]
            out[t] += REC.pack(base[i] + local(k), v, j * NA + r); cnts[t] += 1
    ld = bytearray(); nld = 0
    for i in sorted(range(N), key=lambda i: base[i]):
        for k, v, _ in load:
            ld += REC.pack(base[i] + local(k), v, 0); nld += 1
    with open(a.out + ".rtrace", "wb") as w:
        w.write(HDR.pack(b"RTRACE01", ks2, cnts[0], cnts[1], cnts[2], nld, 0, 0))
        for b in out: w.write(b)
        w.write(ld)
    with open(a.out + ".objects.csv", "w", newline="") as f:
        wr = csv.writer(f); wr.writerow(list(objs[0].keys()))
        for i in range(N):
            for r in objs:
                r2 = dict(r); r2["obj"] = f"{i}:{r['obj']}"; r2["side"] = sides[i]
                r2["base"] = base[i] + local(int(r["base"]))
                if i not in active:                          # idle copy: data only, no requests
                    for k2 in r2:
                        if k2.startswith("seg_"):
                            r2[k2] = 0
                wr.writerow(list(r2.values()))
    print(f"copies={N} sides={sides} active={active} copy_slots={S} KS={ks2} copy bases={base} ops/pass={sum(cnts)} load={nld}")


if __name__ == "__main__":
    main()
