"""RTRACE writers and validators.

v1 (TRACE_REPLAY.md, trace-replay-1017): 64-byte header "RTRACE01", then PUT/GET/SCAN/LOAD arrays of
16-byte records {u64 key; u32 a; u32 b}.

v2: 48-byte header, ONE op array in replay order, then LOAD records.
    off  0: char   magic[8]  = "RTRACE02"
    off  8: uint64 key_space
    off 16: uint64 n_ops
    off 24: uint64 n_load
    off 32: uint64 flags = 0
    off 40: uint64 reserved = 0
    off 48: OP   [n_ops] : { u64 key; u32 arg; u32 pos; u32 stream; u8 op; u8 pad[3] }   (24 B)
            op 1 = PUT (arg = value_size >= 1), 2 = GET (arg 0 = hit expected, 1 = the first-miss
            probe, i.e. an expected empty), 3 = SCAN (arg = scan_len >= 1); pos = request index,
            non-decreasing; stream = affinity id (ops of one stream are replayed in order).
    then LOAD [n_load] : { u64 key; u32 value_size; u32 zero }  key strictly increasing (as v1).
The op array is streamed (the request count is not known up front), so the header is patched at close.
"""
import os
import struct

import numpy as np

OP_PUT, OP_GET, OP_SCAN = 1, 2, 3
OP_DTYPE = np.dtype([("key", "<u8"), ("arg", "<u4"), ("pos", "<u4"), ("stream", "<u4"),
                     ("op", "u1"), ("pad", "u1", (3,))])
LOAD_DTYPE = np.dtype([("key", "<u8"), ("vs", "<u4"), ("zero", "<u4")])
V1_DTYPE = LOAD_DTYPE  # {key, a, b}
assert OP_DTYPE.itemsize == 24 and LOAD_DTYPE.itemsize == 16
MAGIC1 = b"RTRACE01"
MAGIC2 = b"RTRACE02"
HDR2 = 48
HDR1 = 64


def _check_sorted(keys, last):
    if len(keys) == 0:
        return last
    if int(keys[0]) <= last or (len(keys) > 1 and not np.all(keys[1:] > keys[:-1])):
        raise ValueError("LOAD keys must be strictly increasing")
    return int(keys[-1])


def _load_recs(keys, value_size):
    out = np.empty(len(keys), dtype=LOAD_DTYPE)
    out["key"] = keys
    out["vs"] = value_size
    out["zero"] = 0
    return out


class RtraceV2Writer:
    def __init__(self, path, key_space):
        self.path = path
        self.key_space = int(key_space)
        self.f = open(path, "wb")
        self.f.write(b"\0" * HDR2)
        self.n_ops = 0
        self.n_load = 0
        self.last_load_key = -1
        self.in_load = False

    def write_ops(self, recs):
        if self.in_load:
            raise RuntimeError("ops after LOAD")
        if len(recs):
            recs = np.ascontiguousarray(recs, dtype=OP_DTYPE)
            self.f.write(recs.tobytes())
            self.n_ops += len(recs)

    def write_load(self, keys, value_size):
        """keys: sorted u64 array, strictly increasing across ALL calls."""
        self.in_load = True
        keys = np.asarray(keys, dtype=np.uint64)
        self.last_load_key = _check_sorted(keys, self.last_load_key)
        if len(keys):
            self.f.write(_load_recs(keys, value_size).tobytes())
            self.n_load += len(keys)

    def close(self):
        self.f.seek(0)
        self.f.write(MAGIC2 + struct.pack("<QQQQQ", self.key_space, self.n_ops, self.n_load, 0, 0))
        self.f.close()


class RtraceV1Writer:
    """Buffers PUT/GET/SCAN records in temp files (they are produced interleaved) and assembles the
    four-array layout at close. v1 cannot carry the GET probe flag: probes become plain GETs."""

    def __init__(self, path, key_space):
        self.path = path
        self.key_space = int(key_space)
        self.names = ("put", "get", "scan", "load")
        self.tmp = {k: open(path + ".%s.tmp" % k, "wb") for k in self.names}
        self.n = {k: 0 for k in self.names}
        self.last_load_key = -1

    def write_ops(self, recs):
        recs = np.ascontiguousarray(recs, dtype=OP_DTYPE)
        for code, name in ((OP_PUT, "put"), (OP_GET, "get"), (OP_SCAN, "scan")):
            sel = recs[recs["op"] == code]
            if len(sel) == 0:
                continue
            out = np.empty(len(sel), dtype=V1_DTYPE)
            out["key"] = sel["key"]
            out["vs"] = 0 if code == OP_GET else sel["arg"]
            out["zero"] = sel["pos"]
            self.tmp[name].write(out.tobytes())
            self.n[name] += len(sel)

    def write_load(self, keys, value_size):
        keys = np.asarray(keys, dtype=np.uint64)
        self.last_load_key = _check_sorted(keys, self.last_load_key)
        if len(keys):
            self.tmp["load"].write(_load_recs(keys, value_size).tobytes())
            self.n["load"] += len(keys)

    def close(self):
        for f in self.tmp.values():
            f.close()
        with open(self.path, "wb") as out:
            out.write(MAGIC1 + struct.pack("<QQQQQQQ", self.key_space, self.n["put"], self.n["get"],
                                           self.n["scan"], self.n["load"], 0, 0))
            for name in self.names:
                p = self.path + ".%s.tmp" % name
                with open(p, "rb") as f:
                    while True:
                        b = f.read(1 << 24)
                        if not b:
                            break
                        out.write(b)
                os.remove(p)


def read_header(path):
    with open(path, "rb") as f:
        magic = f.read(8)
        if magic == MAGIC2:
            ks, n_ops, n_load, flags, res = struct.unpack("<QQQQQ", f.read(40))
            return {"version": 2, "key_space": ks, "n_ops": n_ops, "n_load": n_load, "flags": flags, "reserved": res}
        if magic == MAGIC1:
            ks, np_, ng, ns, nl, flags, res = struct.unpack("<QQQQQQQ", f.read(56))
            return {"version": 1, "key_space": ks, "n_put": np_, "n_get": ng, "n_scan": ns, "n_load": nl,
                    "flags": flags, "reserved": res}
        raise ValueError("bad magic %r" % magic)


def validate(path, expect_key_space=None, chunk=1 << 20):
    """Python twin of the client's startup validation (trace.h). Raises ValueError on the first
    violation; returns the header dict (+ op counts for v2)."""
    h = read_header(path)
    size = os.path.getsize(path)
    ks = h["key_space"]
    if h["flags"] != 0 or h["reserved"] != 0:
        raise ValueError("flags/reserved != 0")
    if expect_key_space is not None and ks != expect_key_space:
        raise ValueError("key_space %d != expected %d" % (ks, expect_key_space))
    if h["version"] == 2:
        want = HDR2 + 24 * h["n_ops"] + 16 * h["n_load"]
        if size != want:
            raise ValueError("file size %d != %d" % (size, want))
        last_pos = 0
        counts = {OP_PUT: 0, OP_GET: 0, OP_SCAN: 0}
        probes = 0
        with open(path, "rb") as f:
            f.seek(HDR2)
            left = h["n_ops"]
            while left:
                n = min(chunk, left)
                a = np.frombuffer(f.read(24 * n), dtype=OP_DTYPE)
                if not np.all(a["key"] < ks):
                    raise ValueError("op key >= key_space")
                if np.any(a["pad"] != 0):
                    raise ValueError("op pad != 0")
                ops = a["op"]
                if not np.all((ops >= 1) & (ops <= 3)):
                    raise ValueError("op code out of range")
                put = a[ops == OP_PUT]
                if np.any(put["arg"] == 0):
                    raise ValueError("PUT value_size == 0")
                get = a[ops == OP_GET]
                if np.any(get["arg"] > 1):
                    raise ValueError("GET arg must be 0 or 1")
                probes += int(np.count_nonzero(get["arg"] == 1))
                sc = a[ops == OP_SCAN]
                if np.any(sc["arg"] == 0) or np.any(sc["key"].astype(np.uint64) + sc["arg"] > ks):
                    raise ValueError("SCAN len == 0 or past key_space")
                pos = a["pos"]
                if pos[0] < last_pos or (len(pos) > 1 and np.any(pos[1:] < pos[:-1])):
                    raise ValueError("pos decreases")
                last_pos = int(pos[-1])
                for c in counts:
                    counts[c] += int(np.count_nonzero(ops == c))
                left -= n
            _validate_load(f, h["n_load"], ks, chunk)
        h["counts"] = {"put": counts[OP_PUT], "get": counts[OP_GET], "scan": counts[OP_SCAN], "probes": probes}
        return h
    want = HDR1 + 16 * (h["n_put"] + h["n_get"] + h["n_scan"] + h["n_load"])
    if size != want:
        raise ValueError("file size %d != %d" % (size, want))
    with open(path, "rb") as f:
        f.seek(HDR1)
        for name, n in (("put", h["n_put"]), ("get", h["n_get"]), ("scan", h["n_scan"])):
            last_pos = 0
            left = n
            while left:
                m = min(chunk, left)
                a = np.frombuffer(f.read(16 * m), dtype=V1_DTYPE)
                if not np.all(a["key"] < ks):
                    raise ValueError(name + " key >= key_space")
                if name == "put" and np.any(a["vs"] == 0):
                    raise ValueError("PUT value_size == 0")
                if name == "get" and np.any(a["vs"] != 0):
                    raise ValueError("GET zero field != 0")
                if name == "scan" and (np.any(a["vs"] == 0) or np.any(a["key"].astype(np.uint64) + a["vs"] > ks)):
                    raise ValueError("SCAN len")
                pos = a["zero"]
                if pos[0] < last_pos or (len(pos) > 1 and np.any(pos[1:] < pos[:-1])):
                    raise ValueError(name + " pos decreases")
                last_pos = int(pos[-1])
                left -= m
        _validate_load(f, h["n_load"], ks, chunk)
    return h


def _validate_load(f, n_load, ks, chunk):
    prev = -1
    left = n_load
    while left:
        m = min(chunk, left)
        a = np.frombuffer(f.read(16 * m), dtype=LOAD_DTYPE)
        if not np.all(a["key"] < ks):
            raise ValueError("LOAD key >= key_space")
        if np.any(a["vs"] == 0):
            raise ValueError("LOAD value_size == 0")
        if np.any(a["zero"] != 0):
            raise ValueError("LOAD zero != 0")
        k = a["key"].astype(np.int64)
        if k[0] <= prev or (len(k) > 1 and np.any(k[1:] <= k[:-1])):
            raise ValueError("LOAD keys not strictly increasing")
        prev = int(k[-1])
        left -= m


def read_ops_v2(path):
    h = read_header(path)
    with open(path, "rb") as f:
        f.seek(HDR2)
        ops = np.frombuffer(f.read(24 * h["n_ops"]), dtype=OP_DTYPE).copy()
        load = np.frombuffer(f.read(16 * h["n_load"]), dtype=LOAD_DTYPE).copy()
    return h, ops, load


def read_v1(path):
    h = read_header(path)
    with open(path, "rb") as f:
        f.seek(HDR1)
        arrs = {}
        for name in ("put", "get", "scan", "load"):
            n = h["n_" + name]
            arrs[name] = np.frombuffer(f.read(16 * n), dtype=V1_DTYPE).copy()
    return h, arrs
