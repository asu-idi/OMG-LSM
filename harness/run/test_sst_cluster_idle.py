#!/usr/bin/env python3
"""Validate cluster idle inventory with isolated /proc-shaped fixtures."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

from sst_cluster_idle import IDLE_CODE, remote_snapshot

SCRATCH = Path(os.environ.get("SST_TEST_TMPDIR", str(
    Path(__file__).resolve().parents[1] / "exp_out/_scratch/cluster_idle_tests"))).resolve()


class ClusterIdleTest(unittest.TestCase):
    def setUp(self):
        SCRATCH.mkdir(parents=True, exist_ok=True)
        self.temp = tempfile.TemporaryDirectory(dir=SCRATCH)
        self.proc = Path(self.temp.name)

    def tearDown(self):
        self.temp.cleanup()

    def process(self, pid, comm, argv, start=100, state="S"):
        directory = self.proc / str(pid)
        directory.mkdir(exist_ok=True)
        (directory / "comm").write_text(comm + "\n")
        (directory / "cmdline").write_bytes(b"\0".join(arg.encode() for arg in argv) + b"\0")
        # Linux stat fields 3..22; ')' within comm exercises the rsplit parser.
        fields = [state] + ["0"] * 18 + [str(start)]
        (directory / "stat").write_text(f"{pid} ({comm}) " + " ".join(fields) + "\n")
        return directory

    def test_binary_and_python_script_positions(self):
        self.process(10, "db_bench", ["/build/db_bench", "--benchmarks=fillrandom"])
        self.process(11, "serverclient", ["/build/serverclient"])
        self.process(12, "userclient", ["/build/userclient"])
        self.process(13, "python3", ["python3", "/checkout/run/prepare_sst_latency.py"])
        self.process(14, "python3", ["/usr/bin/python3", "-B", "/checkout/run/build_sst_latency_node.py"])
        self.process(15, "python3.10", ["/usr/bin/python3.10", "/checkout/run/build_sst_latency_node.py"])
        rows = remote_snapshot(self.proc)
        self.assertEqual([row["pid"] for row in rows], list(range(10, 16)))
        self.assertEqual([row["name"] for row in rows], ["db_bench", "serverclient", "userclient",
                         "prepare_sst_latency.py", "build_sst_latency_node.py", "build_sst_latency_node.py"])
        self.assertTrue(all(row["start_ticks"] == "100" for row in rows))

    def test_mixgraph_parent_keeps_transition_gap_busy(self):
        self.process(16, "python3", ["python3", "/other/experiment/mixgraph_runner.py", "--phase=load"])
        self.assertEqual(remote_snapshot(self.proc), [
            {"pid": 16, "name": "mixgraph_runner.py", "start_ticks": "100"}])

    def test_probe_text_and_unrelated_script_arguments_never_match(self):
        self.process(20, "python3", ["python3", "-c", IDLE_CODE, "{}"])
        self.process(21, "ssh", ["ssh", "node-a", "python3 /root/prepare_sst_latency.py"])
        self.process(22, "python3", ["python3", "other.py", "/root/build_sst_latency_node.py"])
        self.process(23, "python3", ["python3", "-B", "-c", "prepare_sst_latency.py"])
        self.process(24, "bash", ["bash", "-c", "db_bench"])
        self.process(25, "grep", ["grep", "serverclient"])
        self.assertEqual(remote_snapshot(self.proc), [])

    def test_zombie_and_current_pid_exclusion(self):
        self.process(30, "db_bench", ["db_bench"], state="Z")
        self.process(os.getpid(), "python3", ["python3", "/run/prepare_sst_latency.py"])
        self.assertEqual(remote_snapshot(self.proc, exclude_pids=(os.getpid(),)), [])
        self.assertEqual(remote_snapshot(self.proc)[0]["pid"], os.getpid())

    def test_reused_pid_has_distinct_start_identity(self):
        self.process(40, "db_bench", ["db_bench"], start=120)
        before = remote_snapshot(self.proc)
        self.process(40, "db_bench", ["db_bench"], start=900)
        after = remote_snapshot(self.proc)
        self.assertEqual(before[0]["pid"], after[0]["pid"])
        self.assertNotEqual(before[0]["start_ticks"], after[0]["start_ticks"])

    def test_disappearing_process_and_malformed_known_stat(self):
        vanished = self.process(50, "db_bench", ["db_bench"])
        (vanished / "stat").unlink()
        malformed = self.process(51, "serverclient", ["serverclient"])
        (malformed / "stat").write_text("partial")
        self.assertEqual(remote_snapshot(self.proc), [
            {"pid": 51, "name": "serverclient", "start_ticks": None, "state": "unreadable"}])

    def test_matched_process_permission_denied_remains_busy(self):
        directory = self.process(60, "db_bench", ["db_bench"])
        original = Path.read_text

        def read(path, *args, **kwargs):
            if path == directory / "stat":
                raise PermissionError("denied")
            return original(path, *args, **kwargs)

        with mock.patch.object(Path, "read_text", read):
            rows = remote_snapshot(self.proc)
        self.assertEqual(rows, [{"pid": 60, "name": "db_bench", "start_ticks": None, "state": "unreadable"}])

    def test_remote_source_runs_without_checkout_imports(self):
        self.process(70, "db_bench", ["db_bench"], start=777)
        self.process(71, "userclient", ["userclient"])
        result = subprocess.run([sys.executable, "-c", IDLE_CODE,
                                 json.dumps({"proc_root": str(self.proc), "exclude_pids": [71]})],
                                cwd=self.proc, text=True, capture_output=True, check=True)
        self.assertEqual(json.loads(result.stdout), [{"pid": 70, "name": "db_bench", "start_ticks": "777"}])


if __name__ == "__main__":
    unittest.main()
