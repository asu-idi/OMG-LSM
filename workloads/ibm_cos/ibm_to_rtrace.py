#!/usr/bin/env python3
"""IBM COS raw trace (SNIA 36305 .tgz) -> RTRACE v1 for the userclient's --workload=trace.

Mapping (the metadata key is co-located behind the object's chunks, '<id>:m'):
  object <id> of size S -> n = max(1, ceil(S / 1 MiB)) chunk keys (chunk c holds min(1 MiB, S - c MiB) bytes) + 1 meta key
  GET  inside one chunk          -> GET  chunk c0
  GET  over chunks c0..c1 (c1>c0) -> SCAN [chunk c0, chunk c1] (scan_len = c1 - c0 + 1)
  HEAD                            -> GET  meta key
  PUT/COPY S                      -> PUT every chunk (its size), then PUT meta (200 B)
  DELETE                          -> dropped (not replayed; counted)
  initial state: every object whose first request is a read existed before the trace (loaded with that request's size),
  updated by the PUT/COPY/DELETE rows before the segment start.
Integer keys: objects in hex order; object o gets ids [base, base + n_max(o)] (chunks, then meta at base + n_max).
Objects whose id sorts below --split-hex live in the lower half [0, KS/2) (shard s0 under the router's even split), the
rest start at KS/2 (s1). KS = the smallest power of two that holds the larger half twice.
Only the request rows with index in [seg_lo*N, seg_hi*N) are emitted (the steady read phase, looped).

Outputs in --out: <name>.rtrace, objects.csv (per object: layout + state at the segment start + segment counts),
summary.json. Format of .rtrace ("RTRACE v1"): harness/userclient/workload/trace.h.
"""
import argparse, csv, json, os, shutil, struct, subprocess, sys, time
from collections import Counter

CHUNK = 1 << 20
OPS = {b"REST.GET.OBJECT": "GET", b"REST.HEAD.OBJECT": "HEAD", b"REST.PUT.OBJECT": "PUT",
       b"REST.COPY.OBJECT": "COPY", b"REST.DELETE.OBJECT": "DELETE"}
REC = struct.Struct("<QII")
HDR = struct.Struct("<8sQQQQQQQ")


def chunks_of(size):
    return max(1, -(-size // CHUNK))


def chunk_size(size, c):
    return max(0, min(CHUNK, size - c * CHUNK))


def rec_size(size, c):
    # [2026-10-17] the userclient rejects value_size 0 (trace.h validation); a zero-byte object/chunk is written as 1 byte
    return max(1, chunk_size(size, c))


def rows(tgz):
    unzip = subprocess.Popen([shutil.which("pigz") or "gzip", "-dc", tgz], stdout=subprocess.PIPE)
    untar = subprocess.Popen(["tar", "xO"], stdin=unzip.stdout, stdout=subprocess.PIPE, bufsize=1 << 20)
    unzip.stdout.close()
    for raw in untar.stdout:
        f = raw.split()
        if f:
            yield f
    if untar.wait() or unzip.wait():
        raise RuntimeError(f"{tgz}: decompression failed")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--tgz", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--name", default="ibm053")
    ap.add_argument("--seg-lo", type=float, default=0.40)
    ap.add_argument("--seg-hi", type=float, default=0.90)
    ap.add_argument("--split-hex", default="40", help="objects with id < this hex prefix go to the lower half (s0)")
    ap.add_argument("--meta-bytes", type=int, default=200)
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    t0 = time.time()

    # ---- pass 1: object universe, loaded sizes, max chunk count, row count ----
    first = {}            # obj -> loaded size (first request is a read) or None (first request is a write/delete)
    nmax = {}             # obj -> max chunks over every size seen
    n = 0
    raw_ops = Counter()
    for f in rows(a.tgz):
        op = OPS.get(f[1])
        if op is None:
            raise ValueError(f"unknown op {f[1]!r} at row {n}")
        obj = f[2].decode()
        raw_ops[op] += 1
        if op in ("GET", "HEAD", "PUT", "COPY"):
            size = int(f[3])
            c = chunks_of(size)
            if c > nmax.get(obj, 0):
                nmax[obj] = c
        if obj not in first:
            first[obj] = int(f[3]) if op in ("GET", "HEAD") else None
        if obj not in nmax:
            nmax[obj] = 1
        n += 1
    S0, S1 = int(a.seg_lo * n), int(a.seg_hi * n)
    print(f"[pass1] rows={n} objects={len(first)} ops={dict(raw_ops)} segment=[{S0},{S1}) ({time.time()-t0:.0f}s)", flush=True)

    # ---- layout ----
    objs = sorted(first)
    lower = [o for o in objs if o < a.split_hex]
    upper = [o for o in objs if o >= a.split_hex]
    slots_lo = sum(nmax[o] + 1 for o in lower)
    slots_hi = sum(nmax[o] + 1 for o in upper)
    ks = 1024
    while ks < 2 * max(slots_lo, slots_hi):
        ks *= 2
    half = ks // 2
    base = {}
    nxt = 0
    for o in lower:
        base[o] = nxt; nxt += nmax[o] + 1
    nxt = half
    for o in upper:
        base[o] = nxt; nxt += nmax[o] + 1
    meta = lambda o: base[o] + nmax[o]
    print(f"[layout] KS={ks} half={half} lower: {len(lower)} objects {slots_lo} keys; upper: {len(upper)} objects {slots_hi} keys", flush=True)

    # ---- pass 2: state at S0, segment records ----
    state = {o: s for o, s in first.items() if s is not None}   # obj -> current size (pre-existing objects)
    puts, gets, scans = bytearray(), bytearray(), bytearray()
    np_ = ng = ns = 0
    load_state = None
    seg = {}   # obj -> [head, get, scans, scan_chunks, scan_bytes, get_bytes, put_ops, put_bytes]
    notes = Counter()
    i = 0
    for f in rows(a.tgz):
        if i == S0:
            load_state = dict(state)
        if i >= S1:
            break
        op = OPS[f[1]]; obj = f[2].decode()
        if i < S0:
            if op in ("PUT", "COPY"):
                state[obj] = int(f[3])
            elif op == "DELETE":
                state.pop(obj, None)
            i += 1
            continue
        pos = i - S0
        st = seg.setdefault(obj, [0, 0, 0, 0, 0, 0, 0, 0])
        b = base[obj]; nm = nmax[obj]
        if op == "GET":
            size, start, end = int(f[3]), int(f[4]), int(f[5])
            last = max(0, min(end, size - 1)) if size else 0
            c0, c1 = start // CHUNK, max(start, last) // CHUNK
            if size == 0:
                c0 = c1 = 0
            if c1 > nm - 1:
                notes["clamp_c1"] += 1; c1 = nm - 1
            if c0 > c1:
                notes["clamp_c0"] += 1; c0 = c1
            if c1 > c0:
                scans += REC.pack(b + c0, c1 - c0 + 1, pos); ns += 1
                st[2] += 1; st[3] += c1 - c0 + 1
                st[4] += sum(chunk_size(size, c) for c in range(c0, c1 + 1))
            else:
                gets += REC.pack(b + c0, 0, pos); ng += 1
                st[1] += 1; st[5] += chunk_size(size, c0)
        elif op == "HEAD":
            gets += REC.pack(meta(obj), 0, pos); ng += 1
            st[0] += 1; st[5] += a.meta_bytes
        elif op in ("PUT", "COPY"):
            size = int(f[3])
            for c in range(chunks_of(size)):
                v = rec_size(size, c)
                puts += REC.pack(b + c, v, pos); np_ += 1
                st[7] += v
            puts += REC.pack(meta(obj), a.meta_bytes, pos); np_ += 1
            st[6] += 1; st[7] += a.meta_bytes
        else:
            notes["delete_dropped"] += 1
        i += 1
    if load_state is None:
        load_state = dict(state)

    # ---- LOAD records (state at S0), sorted by key ----
    load = bytearray(); nl = 0; load_bytes = [0, 0]; load_keys = [0, 0]
    for o in objs:                       # objs is hex order == id order within each half; lower half first
        size = load_state.get(o)
        if size is None:
            continue
        side = 0 if o < a.split_hex else 1
        for c in range(chunks_of(size)):
            v = rec_size(size, c)
            load += REC.pack(base[o] + c, v, 0); nl += 1
            load_bytes[side] += v; load_keys[side] += 1
        load += REC.pack(meta(o), a.meta_bytes, 0); nl += 1
        load_bytes[side] += a.meta_bytes; load_keys[side] += 1

    path = os.path.join(a.out, f"{a.name}.rtrace")
    with open(path + ".tmp", "wb") as w:
        w.write(HDR.pack(b"RTRACE01", ks, np_, ng, ns, nl, 0, 0))
        w.write(puts); w.write(gets); w.write(scans); w.write(load)
    os.replace(path + ".tmp", path)
    assert os.path.getsize(path) == 64 + 16 * (np_ + ng + ns + nl)

    with open(os.path.join(a.out, "objects.csv"), "w", newline="") as fo:
        wr = csv.writer(fo)
        wr.writerow(["obj", "side", "base", "nmax", "load_bytes", "seg_head", "seg_get", "seg_scans", "seg_scan_chunks",
                     "seg_scan_bytes", "seg_get_bytes", "seg_put_ops", "seg_put_bytes"])
        for o in objs:
            size = load_state.get(o)
            lb = (sum(chunk_size(size, c) for c in range(chunks_of(size))) + a.meta_bytes) if size is not None else 0
            st = seg.get(o, [0] * 8)
            wr.writerow([o, 0 if o < a.split_hex else 1, base[o], nmax[o], lb] + st)

    side_req = [Counter(), Counter()]
    side_bytes = [Counter(), Counter()]
    for o, st in seg.items():
        s = 0 if o < a.split_hex else 1
        side_req[s].update(head=st[0], get=st[1], scan=st[2], put=st[6])
        side_bytes[s].update(scan=st[4], get=st[5], put=st[7])
    summ = dict(
        source=a.tgz, rows=n, objects=len(objs), raw_ops=dict(raw_ops), segment=[S0, S1], key_space=ks, half=half,
        split_hex=a.split_hex, objects_lower=len(lower), objects_upper=len(upper), slots_lower=slots_lo, slots_upper=slots_hi,
        n_put=np_, n_get=ng, n_scan=ns, n_load=nl, load_keys=load_keys, load_bytes=load_bytes,
        segment_requests=[dict(c) for c in side_req], segment_bytes=[dict(c) for c in side_bytes],
        segment_kv_ops=np_ + ng + ns, notes=dict(notes), rtrace=path, rtrace_bytes=os.path.getsize(path),
        seconds=round(time.time() - t0, 1))
    with open(os.path.join(a.out, "summary.json"), "w") as fs:
        json.dump(summ, fs, indent=1)
    print(json.dumps(summ, indent=1), flush=True)


if __name__ == "__main__":
    main()
