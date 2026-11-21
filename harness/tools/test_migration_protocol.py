#!/usr/bin/env python3
"""Exercise the real userclient's copy handoff against tiny TCP shard doubles.

Usage: python3 tools/test_migration_protocol.py [--client build/userclient]
All temporary client output stays under the repository's ignored build/ tree.
No RocksDB, data files, cluster nodes, or third-party packages are required.
"""

import argparse
import os
from pathlib import Path
import socket
import struct
import subprocess
import tempfile
import threading
import time
import unittest


OP_EXPORT = 4
OP_SETOWN = 5
OP_PREPARE = 29  # [integrate 2026-10-09] 28 = OP_MIG_GETSEQ_RELINK on origin/main


def read_exact(conn, size):
    data = bytearray()
    while len(data) < size:
        chunk = conn.recv(size - len(data))
        if not chunk:
            raise EOFError("connection closed mid-request")
        data.extend(chunk)
    return bytes(data)


def read_group(conn):
    kind = read_exact(conn, 1)[0]
    if kind != 0:
        raise AssertionError(f"unexpected group kind {kind}")
    group = struct.unpack("=QQ", read_exact(conn, 16))
    if group != (0, 16):
        raise AssertionError(f"unexpected group {group}")


class ProtocolCase:
    def __init__(self, failure):
        self.failure = failure
        self.lock = threading.Lock()
        self.events = []
        self.errors = []
        self.prepared = None
        self.prepare_acked = False
        self.gain_attempted = False  # [own-before-add 2026-10-10] a nacked gain allows ONE retry
        self.gain_acked = False
        self.closed = set()

    def record(self, tag, connection):
        with self.lock:
            self.events.append((tag, connection))

    def handle(self, shard, conn, connection):
        try:
            while True:
                opcode = conn.recv(1)
                if not opcode:
                    break
                if opcode[0] == OP_PREPARE:
                    if shard != 1:
                        raise AssertionError("PREPARE was sent to source")
                    read_group(conn)
                    with self.lock:
                        if self.prepared is not None:
                            raise AssertionError("duplicate PREPARE")
                        self.prepared = connection
                        self.events.append(("prepare", connection))
                    # Deliberately delay the ACK to expose fire-and-forget PREPARE.
                    time.sleep(0.03)
                    with self.lock:
                        if any(tag == "export" for tag, _ in self.events):
                            raise AssertionError("EXPORT preceded PREPARE acknowledgement")
                        if self.failure == "prepare_disconnect":
                            break
                        self.prepare_acked = self.failure != "prepare"
                        self.events.append(("prepare_ack", connection))
                    conn.sendall(bytes([0 if self.prepare_acked else 1]))
                elif opcode[0] == OP_EXPORT:
                    if shard != 0:
                        raise AssertionError("EXPORT was sent to destination")
                    read_group(conn)
                    transfer = read_exact(conn, 1)[0]
                    if transfer != 5:  # XFER_SST_ALL_1W
                        raise AssertionError(f"unexpected transfer {transfer}")
                    host_size = struct.unpack("=H", read_exact(conn, 2))[0]
                    read_exact(conn, host_size + 2 + 4)  # host, port, batch_kb
                    with self.lock:
                        self.events.append(("export", connection))
                        if not self.prepare_acked or self.prepared in self.closed:
                            raise AssertionError("EXPORT has no live acknowledged import pin")
                    conn.sendall(bytes([1 if self.failure == "export" else 0]))
                elif opcode[0] == OP_SETOWN:
                    gain = read_exact(conn, 1)[0]
                    read_group(conn)
                    with self.lock:
                        if gain:
                            # [own-before-add 2026-10-10] a gain that was nacked / lost its reply
                            # is retried ONCE on a fresh conn while the pin conn stays open.
                            retry = (connection != self.prepared and self.gain_attempted
                                     and not self.gain_acked)
                            self.events.append(("gain_retry" if retry else "gain", connection))
                            if shard != 1:
                                raise AssertionError("SETOWN gain was sent to source")
                            if not retry and connection != self.prepared:
                                raise AssertionError("SETOWN did not reuse the PREPARE connection")
                            if not self.prepare_acked:
                                raise AssertionError("SETOWN has no acknowledged import pin")
                            if retry:
                                # 'gain' (nack): the pin conn must still be open at the retry;
                                # 'gain_disconnect': the fake itself dropped it, nothing to check.
                                if self.failure == "gain" and self.prepared in self.closed:
                                    raise AssertionError("retry gain after the pin was released")
                            elif connection in self.closed:
                                raise AssertionError("SETOWN has no live import pin")
                            self.gain_attempted = True
                            if self.failure == "gain_disconnect":
                                break
                            self.gain_acked = self.failure != "gain"
                            self.events.append(("gain_ack", connection))
                            status = 0 if self.gain_acked else 1
                        else:
                            self.events.append(("drop", connection))
                            if shard != 0 or not self.gain_acked:
                                raise AssertionError("source drop preceded destination gain ACK")
                            status = 0
                    conn.sendall(bytes([status]))
                else:
                    raise AssertionError(f"unexpected opcode {opcode[0]} on shard {shard}")
        except Exception as exc:
            with self.lock:
                self.errors.append(f"{connection}: {exc}")
        finally:
            conn.close()
            with self.lock:
                self.closed.add(connection)
                self.events.append(("close", connection))


class FakeShard:
    def __init__(self, shard, case):
        self.shard = shard
        self.case = case
        self.listener = socket.socket()
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen()
        self.listener.settimeout(0.1)
        self.port = self.listener.getsockname()[1]
        self.stop = threading.Event()
        self.workers = []
        self.thread = threading.Thread(target=self.accept, daemon=True)
        self.thread.start()

    def accept(self):
        while not self.stop.is_set():
            try:
                conn, _ = self.listener.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            conn.settimeout(3)
            connection = (self.shard, len(self.workers))
            worker = threading.Thread(
                target=self.case.handle, args=(self.shard, conn, connection), daemon=True
            )
            self.workers.append(worker)
            worker.start()

    def close(self):
        self.stop.set()
        self.listener.close()
        self.thread.join(timeout=1)
        for worker in self.workers:
            worker.join(timeout=4)


class MigrationProtocolTest(unittest.TestCase):
    client = None
    scratch = None

    def run_case(self, failure=None, multi=False):
        case = ProtocolCase(failure)
        src, dst = FakeShard(0, case), FakeShard(1, case)
        try:
            with tempfile.TemporaryDirectory(prefix="migration_protocol_", dir=self.scratch) as path:
                out = Path(path)
                command = [
                    str(self.client),
                    f"--shards=127.0.0.1:{src.port},127.0.0.1:{dst.port}",
                    "--workload=ycsb", "--key_space=32", "--mode=keyrange",
                    "--put_threads=0", "--scan_threads=0", "--get_threads=0",
                    "--run_seconds=0.2", "--migrate_enable=1", "--migrate_at_s=0.01",
                    "--migrate_src=0", "--migrate_dst=1", "--migrate_kg=0:16",
                    "--transfer=sst_all", f"--out_dir={out}",
                    f"--migrate_log={out / 'migration.log'}",
                ]
                if multi:
                    command += ["--migrate_plan=0:16:1,0:16:1", "--migrate_plan_gap_s=0.01"]
                # [rename fix 2026-10-11] an exported MIG_RELINK_MODE (relink/smoke_relink.sh exports
                # it) must not leak into the client's --relink_mode default: scrubbed here.
                result = subprocess.run(command, cwd=out, capture_output=True, text=True, timeout=8,
                                        env=dict(os.environ, MIG_RELINK_MODE=''))
                self.assertEqual(result.returncode, 0 if failure is None else 2,
                                 result.stdout + result.stderr)
                states = (out / "migration.log").read_text()
        finally:
            src.close()
            dst.close()
        self.assertEqual(case.errors, [], f"events={case.events}; errors={case.errors}")
        tags = [tag for tag, _ in case.events]
        self.assertEqual(tags.count("prepare"), 1)
        self.assertEqual(tags[0], "prepare")  # [own-before-add 2026-10-10] the FIRST wire op
        self.assertIn(case.prepared, case.closed, "destination control connection leaked")
        if failure in ("gain", "gain_disconnect"):
            # [own-before-add 2026-10-10] one retry on a fresh conn, then fatal (no drop, no MOVED).
            self.assertEqual(tags.count("gain_retry"), 1)
            self.assertEqual(tags.count("gain"), 1)
        if failure == "gain":
            # nack: the pin conn outlives the retry; it is closed only by the coordinator's exit
            # (gain_disconnect: the fake dropped the pin conn itself, so no ordering to check).
            pin_close = case.events.index(("close", case.prepared))
            self.assertLess(tags.index("gain_retry"), pin_close)
        if failure is None:
            self.assertEqual(tags.count("export"), 1)
            self.assertEqual(tags.count("gain"), 1)
            self.assertEqual(tags.count("drop"), 1)
            self.assertLess(tags.index("prepare_ack"), tags.index("export"))
            self.assertLess(tags.index("gain_ack"), tags.index("drop"))
            self.assertIn("MOVED ", states)
            self.assertIn("DONE ", states)
        else:
            self.assertNotIn("drop", tags)
            self.assertNotIn("MOVED ", states)
            self.assertNotIn("DONE ", states)
            self.assertIn("ABORT_", states)
            if failure.startswith("prepare"):
                self.assertNotIn("export", tags)
            if failure in ("prepare", "prepare_disconnect", "export"):
                self.assertNotIn("gain", tags)

    def test_success_retains_import_through_commit(self):
        self.run_case()

    def test_prepare_rejection_prevents_export(self):
        self.run_case("prepare")

    def test_aborted_plan_stops_before_next_migration(self):
        self.run_case("prepare", multi=True)

    def test_prepare_disconnect_prevents_export(self):
        self.run_case("prepare_disconnect")

    def test_export_failure_prevents_commit(self):
        self.run_case("export")

    def test_gain_rejection_prevents_commit(self):
        self.run_case("gain")

    def test_gain_disconnect_prevents_commit(self):
        self.run_case("gain_disconnect")


if __name__ == "__main__":
    root = Path(__file__).resolve().parents[1]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--client", type=Path, default=root / "build/userclient")
    parser.add_argument("--scratch", type=Path, default=root / "build")
    args = parser.parse_args()
    MigrationProtocolTest.client = args.client.resolve()
    MigrationProtocolTest.scratch = args.scratch.resolve()
    MigrationProtocolTest.scratch.mkdir(parents=True, exist_ok=True)
    unittest.main(argv=[__file__], verbosity=2)
