#!/usr/bin/env python3
"""[trace-replay 2026-10-17] Write a small synthetic RTRACE v1 for harness smoke
tests -- the mock e2e here, or a first WORKLOAD=trace cluster smoke before the real converter output
is around. Deterministic; sized so a laptop/loopback run finishes in seconds.

Layout (key_space 20000, holes by construction):
  LOAD: 1800 records, keys 3j+2 (j<1800)   -> the loaded band [2, 5399]; every 97th value is 1 MiB,
        the rest cycle 64/300/1024/4096 B (~40 MiB total).
  SCAN: 120 records, DISJOINT unique ranges [50r, 50r + 1 + (7r % 50)) inside the loaded band --
        disjoint so the e2e can map every sub-request back to its record by lo // 50.
  GET : 600 records, keys 3*((7j) % 1800)+2 -- always loaded keys => get_miss must stay 0.
  PUT : 400 records, keys 10000 + (11j % 10000) -- OUTSIDE the loaded/scanned band, so RUN-phase
        PUTs never change what a scan reads (the split-vs-unsplit byte comparison stays exact);
        every 101st value is 1 MiB, the rest cycle 128/2048/65536 B.

[trace-order 2026-10-20] --dep v1|v2 writes a DEPENDENT trace instead (tools/run_trace_order_mock_e2e.sh):
  LOAD : the same 1800 records as above.
  200 filler PUTs first (keys 12000.., pos 0, never read): in the pool replay they hold the PUT cursor
        back by ~200 PUTs, so the GET cursor reaches every GET k_r BEFORE the PUT k_r lands -- a
        structural inversion, not a timing race (review 2026-10-20).
  then R requests, each in ONE of 37 streams (r % 37), with TWO pos values so the v1 pos-merge tie rule
        (equal pos => GET before PUT) can never put the dependent GET ahead of its PUT:
        pos 2r+1: PUT k_r (fresh key 10000 + r, 64 B)
        pos 2r+2: GET k_r (hit expected) -> GET loaded key (hit expected) -> every 5th request a SCAN of
                  4 loaded keys -> (v2 only) every 3rd request an expected-miss PROBE GET (arg=1; key
                  19000 + r % 1000, never written).
  [race empties 2026-10-21] --dep v2x: as v2, but request r GETs k_{r-1} -- the key the PREVIOUS request wrote from ANOTHER
  stream ((r-1) % 37) -- instead of its own k_r. Ordered replay keeps only same-stream order, so against a mock that delays
  PUTs (--put_delay_ms) that GET can overtake the PUT: the client must book it as a race empty, never as data loss.
  The ordered replay must see 0 unexpected empties (every GET k_r follows its PUT in its own stream);
  the pool replay reads k_r from an independent cursor before the PUT lands and shows empties -- the
  regression the ordered mode exists for.
"""
import argparse
import struct

MAGIC = b"RTRACE01"
MAGIC2 = b"RTRACE02"


def recs_bytes(recs):
    return b"".join(struct.pack("<QII", k, a, b) for (k, a, b) in recs)


def op_rec(key, arg, pos, stream, op):
    return struct.pack("<QIIIB3x", key, arg, pos, stream, op)


def write_dep(out, ks, version, n_req, cross=False, put_bytes=64):
    load = [(3 * j + 2, 1048576 if j % 97 == 0 else [64, 300, 1024, 4096][j % 4], 0) for j in range(1800)]
    ops = []  # (key, arg, pos, stream, op)  op 1=PUT 2=GET 3=SCAN
    for j in range(200):                                   # filler PUTs (pool-mode cursor lag)
        ops.append((12000 + j, 64, 0, 0, 1))
    for r in range(n_req):
        st = r % 37
        k = 10000 + r
        ops.append((k, put_bytes, 2 * r + 1, st, 1))   # [send-reap 2026-10-28] --dep_put_bytes: large PUTs for the deadlock test
        ops.append((k - 1 if (cross and r > 0) else k, 0, 2 * r + 2, st, 2))   # v2x: the previous request's key
        ops.append((3 * ((7 * r) % 1800) + 2, 0, 2 * r + 2, st, 2))
        if r % 5 == 0:
            ops.append((50 * (r % 36), 4, 2 * r + 2, st, 3))
        if version == 2 and r % 3 == 0:
            ops.append((19000 + (r % 1000), 1, 2 * r + 2, st, 2))   # expected-miss probe (never written)
    assert n_req <= 2000
    with open(out, "wb") as f:
        if version == 2:
            f.write(MAGIC2 + struct.pack("<QQQQQ", ks, len(ops), len(load), 0, 0))
            for (key, arg, pos, stream, op) in ops:
                f.write(op_rec(key, arg, pos, stream, op))
            f.write(recs_bytes(load))
        else:
            put = [(k, a, p) for (k, a, p, s_, o) in ops if o == 1]
            get = [(k, 0, p) for (k, a, p, s_, o) in ops if o == 2]
            scan = [(k, a, p) for (k, a, p, s_, o) in ops if o == 3]
            f.write(MAGIC + struct.pack("<QQQQQQQ", ks, len(put), len(get), len(scan), len(load), 0, 0))
            f.write(recs_bytes(put)); f.write(recs_bytes(get)); f.write(recs_bytes(scan)); f.write(recs_bytes(load))
    n_probe = sum(1 for o in ops if o[4] == 2 and o[1] == 1)
    print("wrote %s (dep v%d%s): ks=%d requests=%d ops=%d (put=%d get=%d probe=%d scan=%d) load=%d"
          % (out, version, "x" if cross else "", ks, n_req, len(ops), sum(1 for o in ops if o[4] == 1), sum(1 for o in ops if o[4] == 2),
             n_probe, sum(1 for o in ops if o[4] == 3), len(load)))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--key_space", type=int, default=20000)
    ap.add_argument("--dep", choices=["v1", "v2", "v2x"], default=None,
                    help="[trace-order] write the DEPENDENT trace (PUT k then GET k per request) in this format")
    ap.add_argument("--dep_requests", type=int, default=2000)
    ap.add_argument("--dep_put_bytes", type=int, default=64, help="[send-reap] value size of the dependent PUTs (default 64)")
    args = ap.parse_args()
    ks = args.key_space
    assert ks >= 20000, "the synthetic layout assumes key_space >= 20000"
    if args.dep:
        write_dep(args.out, ks, 1 if args.dep == "v1" else 2, args.dep_requests, cross=args.dep == "v2x", put_bytes=args.dep_put_bytes)
        return

    load = [(3 * j + 2, 1048576 if j % 97 == 0 else [64, 300, 1024, 4096][j % 4], 0) for j in range(1800)]
    scan = [(50 * r, 1 + (7 * r) % 50, r) for r in range(120)]
    get = [(3 * ((7 * j) % 1800) + 2, 0, j) for j in range(600)]
    put = [(10000 + (11 * j) % 10000, 1048576 if j % 101 == 0 else [128, 2048, 65536][j % 3], j) for j in range(400)]

    hdr = MAGIC + struct.pack("<QQQQQQQ", ks, len(put), len(get), len(scan), len(load), 0, 0)
    with open(args.out, "wb") as f:
        f.write(hdr)
        f.write(recs_bytes(put))
        f.write(recs_bytes(get))
        f.write(recs_bytes(scan))
        f.write(recs_bytes(load))
    print("wrote %s: ks=%d put=%d get=%d scan=%d load=%d" % (args.out, ks, len(put), len(get), len(scan), len(load)))


if __name__ == "__main__":
    main()
