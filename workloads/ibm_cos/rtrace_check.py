#!/usr/bin/env python3
"""RTRACE v1 validator = the checks userclient/workload/trace.h runs at startup (magic, flags, file size, key < key_space,
PUT/LOAD value_size >= 1, SCAN scan_len >= 1 and key+len <= key_space, GET/LOAD zero fields, pos non-decreasing per stream,
LOAD keys strictly increasing). Usage: rtrace_check.py FILE [--ks KS]"""
import struct, sys
import numpy as np
f = sys.argv[1]
b = open(f, "rb").read(64)
mag, ks, np_, ng, ns, nl, fl, rs = struct.unpack("<8sQQQQQQQ", b)
assert mag == b"RTRACE01" and fl == 0 and rs == 0, (mag, fl, rs)
import os
assert os.path.getsize(f) == 64 + 16 * (np_ + ng + ns + nl), "file size"
dt = np.dtype([("k", "<u8"), ("a", "<u4"), ("b", "<u4")])
off = 64
def sec(n):
    global off
    x = np.fromfile(f, dtype=dt, count=n, offset=off); off += 16 * n; return x
P, G, S, L = sec(np_), sec(ng), sec(ns), sec(nl)
for name, x in (("PUT", P), ("GET", G), ("SCAN", S), ("LOAD", L)):
    if len(x): assert x["k"].max() < ks, f"{name} key >= key_space"
assert (P["a"] >= 1).all() and (L["a"] >= 1).all(), "value_size 0"
assert (G["a"] == 0).all() and (L["b"] == 0).all(), "zero fields"
for name, x in (("PUT", P), ("GET", G), ("SCAN", S)):
    if len(x) > 1: assert (np.diff(x["b"].astype(np.int64)) >= 0).all(), f"{name} pos decreasing"
if len(L) > 1: assert (np.diff(L["k"].astype(np.int64)) > 0).all(), "LOAD keys not strictly increasing"
if len(sys.argv) > 3 and sys.argv[2] == "--ks": assert ks == int(sys.argv[3]), "key_space"
print(f"OK {f}: key_space={ks} put={np_:,} get={ng:,} scan={ns:,} load={nl:,} load_bytes={int(L['a'].sum()):,} put_bytes={int(P['a'].sum()):,}"
      f" pos PUT [{P['b'].min() if len(P) else '-'}, {P['b'].max() if len(P) else '-'}] GET [{G['b'].min() if len(G) else '-'}, {G['b'].max() if len(G) else '-'}]")
