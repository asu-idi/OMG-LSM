#!/usr/bin/env python3
"""[live arm barrier 2026-10-28] Reproduce the live-copy lost-update hole and check --live_arm_barrier closes it.

The real userclient runs a LIVE key-iteration migration against two in-process TCP shard doubles:
  shard 1 = the source: once the RUN starts it applies (and acks) each PUT only after --put_delay_ms, a stand-in
            for a source write stall, so PUTs routed before the arm are still in flight when the export arrives;
  shard 0 = the destination.
EXPORT (transfer=iter) copies the source's keys of the group into the destination AT ITS ARRIVAL: that is the
export snapshot. Catch-up PUTs and every post-flip op reach the destination over the normal wire.
Invariant: every key of the moved group the source ever applied is at the destination when the run ends.
  barrier off: the PUTs in flight at the arm apply at the source after the snapshot and go missing. The test
               FAILS if nothing goes missing here: it would then be blind to the fix as well.
  barrier on : nothing missing, '[mig] live arm barrier:' reports > 0 PUTs, ph_live_arm_barrier is booked.
Both the ordered trace replay (what the paper cells use) and the YCSB PUT pool are exercised.
Usage: python3 tools/test_live_arm_barrier.py [--client build/userclient] [--keep]
Scratch output goes under build/ (ignored by git). No RocksDB, cluster or third-party package needed.
"""

import argparse
import bisect
import os
from pathlib import Path
import re
import shutil
import socket
import struct
import subprocess
import sys
import threading
import time

OP_PUT, OP_SCAN, OP_EXPORT, OP_SETOWN, OP_GET, OP_PREPARE = 1, 2, 4, 5, 13, 29
XFER_ITER = 0
REPO = Path(__file__).resolve().parent.parent


def recv_n(c, n):
    buf = bytearray()
    while len(buf) < n:
        d = c.recv(n - len(buf))
        if not d:
            return None
        buf.extend(d)
    return bytes(buf)


class Store:
    def __init__(self):
        self.lock = threading.Lock()
        self.vlen = {}
        self.keys = []  # sorted

    def put(self, key, vlen):
        with self.lock:
            if key not in self.vlen:
                bisect.insort(self.keys, key)
            self.vlen[key] = vlen

    def get(self, key):
        with self.lock:
            return self.vlen.get(key)

    def scan(self, lo, hi, limit):
        with self.lock:
            i, j = bisect.bisect_left(self.keys, lo), bisect.bisect_left(self.keys, hi)
            return [(k, self.vlen[k]) for k in self.keys[i:j][:limit]]

    def range_keys(self, lo, hi):
        with self.lock:
            i, j = bisect.bisect_left(self.keys, lo), bisect.bisect_left(self.keys, hi)
            return list(self.keys[i:j])


class Cluster:
    """Shard i listens on its own port; EXPORT on the source writes straight into the destination's Store."""

    def __init__(self, src, dst, put_delay_ms, get_delay_ms=0.0, big_get_bytes=0):
        self.src, self.dst = src, dst
        self.stores = [Store(), Store()]
        self.put_delay = put_delay_ms / 1000.0
        self.delaying = False  # set once the LOAD is over
        self.get_delay = get_delay_ms / 1000.0  # source GETs of the group, RUN only (pre-flip GETs straddle the drop)
        self.dropped = None    # (lo, hi) once the source got SETOWN(0): its GETs of the group then miss (read-time ownership)
        self.big_get = big_get_bytes  # [send-reap] every GET hit answers this many bytes (a large-object workload)
        self.lock = threading.Lock()
        self.events, self.errors = [], []
        self.listeners, self.ports = [], []
        for shard in (0, 1):
            ls = socket.socket()
            ls.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            ls.bind(("127.0.0.1", 0))
            ls.listen(1024)
            ls.settimeout(0.1)
            self.listeners.append(ls)
            self.ports.append(ls.getsockname()[1])
        self.stop = threading.Event()
        self.threads = [threading.Thread(target=self.accept, args=(s,), daemon=True) for s in (0, 1)]
        for t in self.threads:
            t.start()

    def event(self, tag):
        with self.lock:
            self.events.append((time.monotonic(), tag))

    def accept(self, shard):
        while not self.stop.is_set():
            try:
                c, _ = self.listeners[shard].accept()
            except socket.timeout:
                continue
            except OSError:
                return
            threading.Thread(target=self.serve, args=(shard, c), daemon=True).start()

    def read_group(self, c):
        kind = recv_n(c, 1)[0]
        if kind != 0:
            raise AssertionError(f"unexpected group kind {kind}")
        return struct.unpack("<QQ", recv_n(c, 16))

    def serve(self, shard, c):
        c.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        st = self.stores[shard]
        try:
            while True:
                op = recv_n(c, 1)
                if op is None:
                    return
                op = op[0]
                if op == OP_PUT:
                    key, vlen = struct.unpack("<QI", recv_n(c, 12))
                    if vlen and recv_n(c, vlen) is None:
                        return
                    if shard == self.src and self.delaying and self.put_delay > 0:
                        time.sleep(self.put_delay)
                    st.put(key, vlen)
                    c.sendall(b"\x00")
                elif op == OP_GET:
                    (key,) = struct.unpack("<Q", recv_n(c, 8))
                    if shard == self.src and self.delaying and self.get_delay > 0:
                        time.sleep(self.get_delay)
                    d = self.dropped
                    v = None if (shard == self.src and d and d[0] <= key < d[1]) else st.get(key)
                    if v is not None and self.big_get:
                        v = self.big_get
                    c.sendall(struct.pack("<BI", 1, 0) if v is None else struct.pack("<BI", 0, v) + b"x" * v)
                elif op == OP_SCAN:
                    lo, hi, limit = struct.unpack("<QQI", recv_n(c, 20))
                    recs = st.scan(lo, hi, limit)
                    out = [struct.pack("<I", sum(12 + v for _, v in recs))]
                    for k, v in recs:
                        out.append(struct.pack("<QI", k, v) + b"x" * v)
                    c.sendall(b"".join(out))
                elif op == OP_PREPARE:
                    self.read_group(c)
                    if shard != self.dst:
                        raise AssertionError("PREPARE sent to the source")
                    self.event("prepare")
                    c.sendall(b"\x00")
                elif op == OP_EXPORT:
                    lo, hi = self.read_group(c)
                    transfer = recv_n(c, 1)[0]
                    (hl,) = struct.unpack("<H", recv_n(c, 2))
                    recv_n(c, hl + 2 + 4)  # host, port, batch_kb
                    if shard != self.src or transfer != XFER_ITER:
                        raise AssertionError(f"EXPORT on shard {shard} transfer {transfer}")
                    snap = [(k, st.get(k)) for k in st.range_keys(lo, hi)]  # the export snapshot
                    self.event(f"export_snapshot {len(snap)}")
                    for k, v in snap:
                        self.stores[self.dst].put(k, v)
                    c.sendall(b"\x00")
                elif op == OP_SETOWN:
                    gain = recv_n(c, 1)[0]
                    g = self.read_group(c)
                    if not gain and shard == self.src:
                        self.dropped = g
                    self.event("gain" if gain else "drop")
                    c.sendall(b"\x00")
                else:
                    raise AssertionError(f"unexpected opcode {op} on shard {shard}")
        except Exception as exc:  # noqa: BLE001 -- reported by the checker
            with self.lock:
                self.errors.append(f"shard {shard}: {exc!r}")
        finally:
            c.close()

    def close(self):
        self.stop.set()
        for ls in self.listeners:
            ls.close()


def run_cell(client, scratch, tag, mode, barrier, put_delay_ms, lo, hi, get_delay_ms=0.0, extra=()):
    out = scratch / tag
    out.mkdir(parents=True)
    cl = Cluster(src=1, dst=0, put_delay_ms=put_delay_ms, get_delay_ms=get_delay_ms)
    try:
        common = [f"--shards=127.0.0.1:{cl.ports[0]},127.0.0.1:{cl.ports[1]}", "--mode=keyrange", "--key_space=20000"]
        if mode == "ordered":
            trace = scratch / "dep_v2.rtrace"
            common += ["--value_size=0", "--workload=trace", f"--trace_file={trace}"]
            load = subprocess.run([str(client)] + common + ["--phase=load", "--threads=4", "--pipeline=64"],
                                  cwd=out, capture_output=True, text=True, timeout=60)
            if load.returncode != 0:
                raise AssertionError(f"{tag}: LOAD failed\n{load.stdout}{load.stderr}")
            run_args = ["--trace_rate=1000", "--trace_status_s=5", "--trace_order=1", "--trace_workers=16"]
        else:
            common += ["--value_size=64", "--workload=ycsb", "--ycsb_dist=uniform"]
            run_args = ["--put_threads=8", "--put_pipeline=4", "--target_put_rate=300",
                        "--get_threads=0", "--scan_threads=0"]
        cl.delaying = True
        cmd = [str(client)] + common + ["--phase=run", "--run_seconds=5", f"--out_dir={out}",
                                        "--migrate_enable=1", "--migrate_at_s=2", "--migrate_src=1",
                                        "--migrate_dst=0", f"--migrate_kg={lo}:{hi}", "--transfer=iter",
                                        f"--migrate_log={out / 'migration.log'}"] + run_args
        if barrier:
            cmd.append("--live_arm_barrier=1")
        cmd += list(extra)
        res = subprocess.run(cmd, cwd=out, capture_output=True, text=True, timeout=120,
                             env=dict(os.environ, MIG_RELINK_MODE=""))
        (out / "run.log").write_text(res.stdout + res.stderr)
        time.sleep(0.3)  # the shard threads finish their last replies
        src_keys = set(cl.stores[1].range_keys(lo, hi))
        dst_keys = set(cl.stores[0].range_keys(lo, hi))
        return res, src_keys, dst_keys, cl.errors, cl.events
    finally:
        cl.close()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--client", default=str(REPO / "build" / "userclient"))
    ap.add_argument("--put_delay_ms", type=float, default=20.0)
    ap.add_argument("--keep", action="store_true", help="keep the scratch folder")
    args = ap.parse_args()
    client = Path(args.client).resolve()
    scratch = REPO / "build" / "_test_live_arm_barrier"
    shutil.rmtree(scratch, ignore_errors=True)
    scratch.mkdir(parents=True)
    subprocess.run([sys.executable, str(REPO / "tools" / "make_synth_rtrace.py"), "--out", str(scratch / "dep_v2.rtrace"),
                    "--dep", "v2"], check=True, capture_output=True)
    fails = []
    for mode in ("ordered", "pool"):
        lo, hi = 10000, 20000   # shard 1's half under --mode=keyrange
        for barrier in (False, True):
            tag = f"{mode}_{'on' if barrier else 'off'}"
            res, src_keys, dst_keys, errors, events = run_cell(client, scratch, tag, mode, barrier,
                                                               args.put_delay_ms, lo, hi)
            log = res.stdout + res.stderr
            lost = sorted(src_keys - dst_keys)
            bline = re.search(r"^\[mig\] live arm barrier:.*$", log, re.M)
            empt = re.search(r"GET empties by phase\s*:.*$", log, re.M)
            moved = re.search(r"\[mig\] g=\[.*$", log, re.M)
            brk = scratch / tag / "migration_breakdown.csv"
            booked = brk.exists() and "ph_live_arm_barrier," in brk.read_text()
            print(f"{tag:12s} rc={res.returncode} src keys={len(src_keys)} dst keys={len(dst_keys)} LOST={len(lost)}"
                  f"{' e.g. ' + str(lost[:5]) if lost else ''}")
            print(f"{'':12s} {bline.group(0) if bline else '(no barrier line)'}")
            print(f"{'':12s} {moved.group(0) if moved else '(no [mig] g= line)'}"
                  f"{' | ' + empt.group(0) if empt else ''}")
            if res.returncode != 0:
                fails.append(f"{tag}: client exit {res.returncode} (see {scratch / tag / 'run.log'})")
            if errors:
                fails.append(f"{tag}: shard errors {errors[:3]}")
            if not moved:
                fails.append(f"{tag}: the migration did not complete")
            if not any(t.startswith("export_snapshot") for _, t in events):
                fails.append(f"{tag}: no export reached the source")
            if barrier:
                if lost:
                    fails.append(f"{tag}: {len(lost)} key(s) lost WITH the barrier")
                if not bline or "all acknowledged" not in bline.group(0):
                    fails.append(f"{tag}: barrier line missing or not all acknowledged")
                elif int(re.search(r"barrier: (\d+) PUT", bline.group(0)).group(1)) == 0:
                    fails.append(f"{tag}: the barrier saw 0 PUTs in flight (the test did not stress it)")
                if not booked:
                    fails.append(f"{tag}: ph_live_arm_barrier not in migration_breakdown.csv")
            else:
                if not lost:
                    fails.append(f"{tag}: nothing lost WITHOUT the barrier -- the test cannot see the hole")
                if bline or booked:
                    fails.append(f"{tag}: barrier output with the flag off")
    # [live src drop delay 2026-10-28] source GETs of the group take 20 ms, so GETs routed there before the flip are still
    # queued when the coordinator sends SETOWN(0); the source then refuses them (read-time ownership) -> empty. Barrier on.
    # [live copy redirect 2026-10-28] the third case keeps the immediate drop but re-reads a stale-route miss at the new owner.
    for delay, redirect in ((0, 0), (1, 0), (0, 1)):
        tag = f"drop_delay{delay}" + ("_redirect" if redirect else "")
        res, src_keys, dst_keys, errors, events = run_cell(client, scratch, tag, "ordered", True, 0.0, 10000, 20000,
                                                           get_delay_ms=20.0,
                                                           extra=([f"--live_src_drop_delay_s={delay}"] if delay else [])
                                                                 + (["--live_copy_redirect=1"] if redirect else []))
        log = res.stdout + res.stderr
        m = re.search(r"GET returned no value : (\d+)", log)
        empt = int(m.group(1)) if m else 0
        traced = re.findall(r"^\[empty-get\] .*shard=(\d+)", log, re.M)
        dline = re.search(r"^\[mig\] live source drop delayed.*$", log, re.M)
        rline = re.search(r"^copy GET miss redirect: attempts=(\d+) recovered=(\d+)", log, re.M)
        print(f"{tag:20s} rc={res.returncode} empty GETs={empt} traced shards={sorted(set(traced))} lost={len(src_keys - dst_keys)}"
              f" | {dline.group(0) if dline else (rline.group(0) if rline else '(no delay / redirect line)')}")
        if res.returncode != 0:
            fails.append(f"{tag}: client exit {res.returncode}")
        if errors:
            fails.append(f"{tag}: shard errors {errors[:3]}")
        if redirect:
            if empt:
                fails.append(f"{tag}: {empt} empty GET(s) WITH the redirect")
            if not rline or int(rline.group(1)) == 0 or rline.group(1) != rline.group(2):
                fails.append(f"{tag}: redirect line missing, 0 attempts or not all recovered: {rline.group(0) if rline else None}")
        elif delay == 0:
            if empt == 0:
                fails.append(f"{tag}: no empty GET without the delay -- the test cannot see the straddling GETs")
            if empt and traced and set(traced) != {"1"}:
                fails.append(f"{tag}: empties not served by the source: {set(traced)}")
            if empt and not traced:
                fails.append(f"{tag}: empties without [empty-get] lines")
        else:
            if empt:
                fails.append(f"{tag}: {empt} empty GET(s) WITH the drop delay")
            if not dline:
                fails.append(f"{tag}: no '[mig] live source drop delayed' line")
    print("RESULT", "PASS" if not fails else "FAIL:\n  " + "\n  ".join(fails))
    if not args.keep and not fails:
        shutil.rmtree(scratch, ignore_errors=True)
    return 0 if not fails else 1


if __name__ == "__main__":
    sys.exit(main())
