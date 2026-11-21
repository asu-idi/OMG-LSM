#!/usr/bin/env python3
"""LOAD may finish before a CSA creates files; emitted failures stay fatal."""
import argparse
import json
from pathlib import Path
import tempfile
import unittest

from sst_latency import audit_trace, remote
from sst_publication import PublicationIndex, apply_publication_gate

SCRATCH = None


class LoadGateTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(dir=SCRATCH)
        self.path = Path(self.temporary.name) / "trace.jsonl"

    def tearDown(self):
        self.temporary.cleanup()

    def write(self, rows):
        self.path.write_text("".join(json.dumps(row) + "\n" for row in rows))

    def test_csa_without_output_is_allowed_and_reported(self):
        for present in (False, True):
            with self.subTest(trace_present=present):
                if present:
                    self.write([])
                result = remote("trace_audit", {
                    "path": str(self.path), "expected_origin": "compaction",
                    "allow_no_output": True,
                })
                self.assertTrue(result["valid"])
                self.assertTrue(result["no_output_yet"])
                self.assertEqual(result["successful_files"], 0)
                self.assertEqual(result["trace_present"], present)

    def test_cn_without_output_remains_invalid_by_default(self):
        result = remote("trace_audit", {
            "path": str(self.path), "expected_origin": "flush",
        })
        self.assertFalse(result["valid"])
        self.assertFalse(result["no_output_yet"])
        self.write([])
        self.assertFalse(audit_trace(self.path, "flush", allow_no_output=False)["valid"])

    def test_allow_no_output_does_not_hide_file_or_rpc_failure(self):
        base = dict(pid=10, scope_id=1, path="/test/1.sst", origin="compaction")
        opened = dict(base, event="file_open")
        paired = [opened,
                  dict(base, event="file_close", open_ok=True, io_ok=True,
                       close_ok=True, own_attempted=True, own_ok=False,
                       close_kind="explicit", bytes=1024),
                  dict(base, event="build_result", success=True, empty=False, bytes=1024),
                  dict(base, event="scope_end", success_known=True, success=True)]
        cases = {
            "unfinished_file": [opened],
            "failed_own": paired,
            "failed_rpc_without_file": [dict(pid=10, event="ownership_rpc",
                                              op="NotifyCreate", success=False)],
            "failed_scope_without_file": [dict(base, event="scope_end",
                                                success_known=True, success=False)],
        }
        for name, rows in cases.items():
            with self.subTest(case=name):
                self.write(rows)
                result = audit_trace(self.path, "compaction", allow_no_output=True)
                self.assertFalse(result["valid"])
                self.assertFalse(result["no_output_yet"])

    def test_new_csa_load_joins_cn_publication_without_initial_own(self):
        base = dict(schema=1, pid=10, scope_id=1, path="/test/job/1.sst", origin="compaction")
        self.write([dict(base, event="file_open"),
                    dict(base, event="file_close", open_ok=True, io_ok=True, close_ok=True,
                         own_attempted=False, own_ok=False, own_rpc_ns=0,
                         close_kind="explicit", bytes=1024),
                    dict(base, event="build_result", success=True, empty=False, bytes=1024),
                    dict(base, event="scope_end", success_known=True, success=True)])
        physical = remote("trace_audit", {"path": str(self.path), "expected_origin": "compaction",
                                          "ownership_protocol": "final_path_batch",
                                          "require_publication": False})
        self.assertTrue(physical["valid"])
        self.assertFalse(apply_publication_gate(physical, PublicationIndex([]), False)["valid"])
        proof = PublicationIndex([
            dict(event="file_rename", src="/test/job/1.sst", path="/test/2.sst", pid=20),
            dict(event="ownership_publication", phase="prepared", path="/test/2.sst", pid=20),
            dict(event="ownership_publication", phase="published", path="/test/2.sst", pid=20)])
        published = apply_publication_gate(physical, proof, False)
        self.assertTrue(published["valid"])
        self.assertEqual(published["expected_origin_files"], 1)

    def test_new_protocol_release_failure_still_fails_load_gate(self):
        self.write([dict(schema=1, pid=10, event="ownership_rpc", op="RequestDelete", success=False)])
        result = audit_trace(self.path, "compaction", allow_no_output=True,
                             ownership_protocol="final_path_batch")
        self.assertFalse(result["valid"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--work-dir", type=Path, required=True)
    args, remaining = parser.parse_known_args()
    args.work_dir.mkdir(parents=True, exist_ok=True)
    SCRATCH = args.work_dir
    unittest.main(argv=[__file__] + remaining)
