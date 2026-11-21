#!/usr/bin/env python3
"""[trace-replay 2026-10-17] In-memory mock of the serverclient's client-facing wire ops, for
running the real userclient (LOAD + a no-migration RUN) on localhost with no cluster.

Implements exactly what such a run sends (common/wire.h):
  OP_PUT  = 1 : [1][key u64][vlen u32] + value            -> [st u8] (0 = ok)
  OP_SCAN = 2 : [2][lo u64][hi u64][limit u32]            -> [plen u32] + {key u64, vlen u32, value}*
  OP_GET  = 13: [13][key u64]                             -> [st u8][vlen u32][value] (st=1 => miss)
Values are not stored (only their lengths); responses carry b'x' * vlen, which the client never
inspects. Little-endian, like the C++ side.

Stats (written atomically to --stats every 0.5 s and at exit) let the e2e harness verify the replay:
  keys_put     : every key ever PUT (sorted list)       -> LOAD wrote exactly the LOAD records
  get_miss     : GETs for absent keys                   -> must stay 0 in the e2e
  scan_subs    : one [lo, hi, plen] triple per OP_SCAN  -> per-record byte totals, split vs unsplit
  put/get/scan_sub/put_bytes/scan_bytes/get_bytes counters

[race empties 2026-10-21] fault switches for the verdict tests (tools/run_trace_order_mock_e2e.sh). "RUN" = after the first
GET this mock served (a LOAD sends PUTs only):
  --put_delay_ms D  : in the RUN, sleep D ms before applying (and acking) each PUT -> another session's GET of that key can
                      overtake it (a cross-session race; the client must book it as a race empty, not as data loss)
  --drop_load_mod M : before the RUN, ack but do not store PUTs whose key % M == 0 (a truncated LOAD)
  --lose_put_mod M  : in the RUN, ack but do not store PUTs whose key % M == 0 (an acknowledged write that was lost)
  stats["dropped"] counts the PUTs acked without being stored.
"""
import argparse
import bisect
import json
import os
import socket
import struct
import threading
import time

FAULTS = {"put_delay_ms": 0.0, "drop_load_mod": 0, "lose_put_mod": 0}


class Store:
    def __init__(self):
        self.lock = threading.Lock()
        self.vlen = {}
        self.sorted_keys = []
        self.stats = {"put": 0, "get": 0, "get_miss": 0, "scan_sub": 0,
                      "put_bytes": 0, "get_bytes": 0, "scan_bytes": 0, "dropped": 0}
        self.run_started = False
        self.scan_subs = []  # [lo, hi, plen] per OP_SCAN (capped)

    def put(self, key, vlen):
        with self.lock:
            if key not in self.vlen:
                bisect.insort(self.sorted_keys, key)
            self.vlen[key] = vlen
            self.stats["put"] += 1
            self.stats["put_bytes"] += vlen

    def drop(self):
        with self.lock:
            self.stats["dropped"] += 1

    def get(self, key):
        with self.lock:
            self.run_started = True
            v = self.vlen.get(key)
            self.stats["get"] += 1
            if v is None:
                self.stats["get_miss"] += 1
            else:
                self.stats["get_bytes"] += v
            return v

    def scan(self, lo, hi, limit):
        with self.lock:
            i = bisect.bisect_left(self.sorted_keys, lo)
            j = bisect.bisect_left(self.sorted_keys, hi)
            keys = self.sorted_keys[i:j][:limit]
            recs = [(k, self.vlen[k]) for k in keys]
            plen = sum(12 + v for _, v in recs)
            self.stats["scan_sub"] += 1
            self.stats["scan_bytes"] += plen
            if len(self.scan_subs) < 500000:
                self.scan_subs.append([lo, hi, plen])
            return recs, plen

    def snapshot(self):
        with self.lock:
            return {"stats": dict(self.stats),
                    "keys_put": list(self.sorted_keys),
                    "scan_subs": [list(s) for s in self.scan_subs]}


def recv_n(c, n):
    buf = b""
    while len(buf) < n:
        d = c.recv(n - len(buf))
        if not d:
            return None
        buf += d
    return buf


def serve_conn(c, store):
    c.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    try:
        while True:
            op = recv_n(c, 1)
            if op is None:
                return
            op = op[0]
            if op == 1:  # PUT
                h = recv_n(c, 12)
                if h is None:
                    return
                key, vlen = struct.unpack("<QI", h)
                if vlen and recv_n(c, vlen) is None:
                    return
                run = store.run_started
                if run and FAULTS["put_delay_ms"] > 0:
                    time.sleep(FAULTS["put_delay_ms"] / 1000.0)
                if ((not run and FAULTS["drop_load_mod"] and key % FAULTS["drop_load_mod"] == 0) or
                        (run and FAULTS["lose_put_mod"] and key % FAULTS["lose_put_mod"] == 0)):
                    store.drop()
                else:
                    store.put(key, vlen)
                c.sendall(b"\x00")
            elif op == 13:  # GET
                h = recv_n(c, 8)
                if h is None:
                    return
                (key,) = struct.unpack("<Q", h)
                v = store.get(key)
                if v is None:
                    c.sendall(struct.pack("<BI", 1, 0))
                else:
                    c.sendall(struct.pack("<BI", 0, v) + b"x" * v)
            elif op == 2:  # SCAN
                h = recv_n(c, 20)
                if h is None:
                    return
                lo, hi, limit = struct.unpack("<QQI", h)
                recs, plen = store.scan(lo, hi, limit)
                out = [struct.pack("<I", plen)]
                for k, v in recs:
                    out.append(struct.pack("<QI", k, v))
                    out.append(b"x" * v)
                c.sendall(b"".join(out))
            else:
                raise RuntimeError("mock_kv_server: unexpected op %d (only PUT/GET/SCAN are mocked)" % op)
    finally:
        c.close()


def dump_stats(store, path):
    snap = store.snapshot()
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(snap, f)
    os.replace(tmp, path)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--stats", required=True)
    ap.add_argument("--put_delay_ms", type=float, default=0.0)
    ap.add_argument("--drop_load_mod", type=int, default=0)
    ap.add_argument("--lose_put_mod", type=int, default=0)
    args = ap.parse_args()
    FAULTS.update(put_delay_ms=args.put_delay_ms, drop_load_mod=args.drop_load_mod, lose_put_mod=args.lose_put_mod)
    store = Store()
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", args.port))
    srv.listen(1024)

    def dumper():
        while True:
            time.sleep(0.5)
            dump_stats(store, args.stats)

    threading.Thread(target=dumper, daemon=True).start()
    print("[mock] listening on 127.0.0.1:%d stats=%s" % (args.port, args.stats), flush=True)
    while True:
        c, _ = srv.accept()
        threading.Thread(target=serve_conn, args=(c, store), daemon=True).start()


if __name__ == "__main__":
    main()
