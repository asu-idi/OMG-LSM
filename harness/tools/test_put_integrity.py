#!/usr/bin/env python3
"""Exercise the real userclient against successful and failing TCP PUT peers."""
import argparse
from pathlib import Path
import re
import socket
import struct
import subprocess
import tempfile
import threading
import unittest

CLIENT = None
SCRATCH = Path(__file__).resolve().parents[1] / "exp_out/_scratch/put_integrity"


def receive(sock, count):
    result = bytearray()
    while len(result) < count:
        data = sock.recv(count - len(result))
        if not data:
            return None
        result.extend(data)
    return result


class PutIntegrityTest(unittest.TestCase):
    def exercise(self, reply):
        SCRATCH.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=SCRATCH) as directory, socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen()
            listener.settimeout(5)
            received = []
            errors = []

            def server():
                try:
                    sock, _ = listener.accept()
                    with sock:
                        sock.settimeout(5)
                        while True:
                            header = receive(sock, 13)
                            if header is None:
                                return
                            op, key, size = struct.unpack("<BQI", header)
                            assert op == 1 and key < 256 and size == 64
                            assert receive(sock, size) == b"x" * size
                            received.append(key)
                            if reply is None:
                                return
                            sock.sendall(bytes([reply]))
                except (BrokenPipeError, ConnectionResetError):
                    pass  # The failing client intentionally exits immediately.
                except Exception as error:
                    errors.append(error)

            worker = threading.Thread(target=server, daemon=True)
            worker.start()
            result = subprocess.run([
                str(CLIENT), "--phase=run", "--workload=ycsb", "--ycsb_dist=uniform",
                "--key_space=256", "--value_size=64", "--seed=42", "--num_shards=1",
                "--shards=127.0.0.1:" + str(listener.getsockname()[1]),
                "--put_threads=1", "--put_pipeline=8", "--get_threads=0", "--scan_threads=0",
                "--target_put_rate=0", "--run_seconds=0.25", "--migrate_enable=0",
                "--strict_put_errors=1", "--out_dir=" + directory,
            ], text=True, capture_output=True, timeout=10)
            worker.join(6)
            self.assertFalse(worker.is_alive())
            self.assertEqual(errors, [])
            self.assertTrue(received)
            return result, received

    def test_success_only_counts_acknowledged_puts(self):
        result, keys = self.exercise(0)
        self.assertEqual(result.returncode, 0, result.stderr)
        marker = re.search(r"PUT integrity: success=(\d+) errors=0", result.stdout)
        self.assertIsNotNone(marker)
        self.assertEqual(int(marker[1]), len(keys))
        self.assertGreater(len(set(keys)), 16)

    def test_nonzero_database_ack_invalidates_measurement(self):
        result, _ = self.exercise(1)
        self.assertEqual(result.returncode, 3)
        self.assertIn("errors=1 operation=db_put", result.stderr)
        self.assertNotIn("PUT integrity: success=", result.stdout)

    def test_disconnected_peer_invalidates_measurement(self):
        result, _ = self.exercise(None)
        self.assertEqual(result.returncode, 3)
        self.assertIn("PUT integrity: errors=1", result.stderr)
        self.assertNotIn("PUT integrity: success=", result.stdout)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--client", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, default=SCRATCH)
    args = parser.parse_args()
    CLIENT = args.client.resolve()
    SCRATCH = args.work_dir.resolve()
    unittest.main(argv=[__file__])
