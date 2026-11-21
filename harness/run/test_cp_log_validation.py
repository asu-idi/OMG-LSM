#!/usr/bin/env python3
"""Keep namespace/error checks strict despite concurrent CP stdout records."""
import json
import unittest

import site_config
from sst_latency import cp_issues, ownership_rpc_path_issues


PREFIX = "/sst_latency_fillrandom_1006_1/fillrandom"
# Actual Oct 9 output: one handler's timestamp and fields interrupt another's.
INTERLEAVED = """Fri Oct  9 21:04:28 2026
[storage] NotifyCreate path=Fri Oct  9 21:04:28 2026
/sst_latency_fillrandom_1006_1/fillrandom/s0/000235.sst[storage] NotifyCreate path=/sst_latency_fillrandom_1006_1/fillrandom/s1/000240.sst shard= shard=01 refcount= refcount=1 (durable batch)
1 (durable batch)
[storage] NotifyCreate path=1/sst_latency_fillrandom_1006_1/fillrandom/s0/000252.sst (durable batch)
[storage] NotifyCreate path=[storage] NotifyCreate path=/sst_latency_fillrandom_1006_1/fillrandom/s0/001379.sst shard=/sst_latency_fillrandom_1006_1/fillrandom/s1/001343.sst0 shard= refcount=1 refcount=11 (durable batch)
"""


class CpLogValidationTest(unittest.TestCase):
    def test_real_interleaved_stdout_is_diagnostic_not_foreign_path(self):
        diagnostics = {}
        self.assertEqual([], cp_issues(INTERLEAVED, PREFIX, diagnostics))
        self.assertEqual(5, diagnostics["complete_absolute_sst_paths"])
        self.assertEqual(3, diagnostics["ambiguous_path_fields"])
        self.assertEqual(["1" + PREFIX + "/s0/000252.sst", "Fri", "[storage]"],
                         diagnostics["ambiguous_path_samples"])

    def test_foreign_path_still_fails_with_interleaved_prefix(self):
        text = INTERLEAVED + "[storage] RequestDelete path=Fri Oct 9\n/foreign/s0/1.sst shard=0"
        self.assertIn("CP received a foreign experiment path: /foreign/s0/1.sst",
                      cp_issues(text, PREFIX))

    def test_prefix_collision_is_foreign(self):
        path = PREFIX + "_other/s0/1.sst"
        self.assertEqual(["CP received a foreign experiment path: " + path],
                         cp_issues("path=" + path, PREFIX))

    def test_nested_expected_prefix_is_foreign(self):
        path = "/foreign" + PREFIX + "/s0/1.sst"
        self.assertTrue(cp_issues("path=" + path, PREFIX))

    def test_noncanonical_log_paths_fail(self):
        for suffix in ("/../other/1.sst", "/./s0/1.sst", "//s0/1.sst"):
            with self.subTest(suffix=suffix):
                self.assertTrue(cp_issues("path=" + PREFIX + suffix, PREFIX))

    def test_no_complete_path_does_not_silently_pass(self):
        self.assertEqual(["CP log has path fields but no complete absolute SST path"],
                         cp_issues("[storage] NotifyCreate path=Fri", PREFIX))

    def test_unrelated_absolute_non_sst_paths_are_ignored(self):
        state_dir = site_config.NODE_ROOT / "cp"
        self.assertEqual([], cp_issues(f"state_dir={state_dir} path=" + PREFIX + "/s0/1.sst", PREFIX))

    def test_all_existing_error_guards_survive_interleaving(self):
        for marker, message in (
                ("★UNTRACKED", "CP log contains ★UNTRACKED"),
                ("★DUP", "CP log contains ★DUP"),
                ("hdfsConnect FAILED", "CP log contains hdfsConnect FAILED"),
                ("requeued=12", "CP GC had failed physical deletions"),
                ("untracked_deletes=1", "CP reported untracked releases")):
            with self.subTest(marker=marker):
                self.assertIn(message, cp_issues(INTERLEAVED + marker, PREFIX))

    def test_zero_error_counters_are_ok(self):
        self.assertEqual([], cp_issues(INTERLEAVED + " requeued=0 untracked_deletes=0", PREFIX))

    def test_structured_paths_are_checked_exactly_without_repair(self):
        self.assertEqual([], cp_issues(INTERLEAVED, PREFIX,
                                      structured_paths=[PREFIX + "/s0/1.sst"]))
        for path in ("/foreign/s0/1.sst", PREFIX + "_other/s0/1.sst",
                     "1" + PREFIX + "/s0/1.sst", PREFIX + "/../other/1.sst"):
            with self.subTest(path=path):
                issues = cp_issues(INTERLEAVED, PREFIX, structured_paths=[path])
                self.assertTrue(any("ownership trace contains" in item for item in issues))

    def test_foreign_release_without_birth_is_rejected_in_every_phase(self):
        # The stdout record is interleaved; all visible complete paths are
        # local. A release can still target a foreign SST without any local
        # birth/publication counterpart, before, during, or after RUN.
        self.assertEqual([], cp_issues(INTERLEAVED, PREFIX))
        for wall_us in (1, 1000000, 9000000000000000):
            with self.subTest(wall_us=wall_us):
                rows = [dict(schema=1, event="ownership_rpc", op="RequestDelete",
                             path="/foreign/s0/released.sst", success=True,
                             wall_us=wall_us)]
                issues = ownership_rpc_path_issues(json.dumps(rows[0]) + "\n", PREFIX)
                self.assertEqual(1, len(issues))
                self.assertIn("/foreign/s0/released.sst", issues[0])

    def test_all_rpc_operations_require_exact_structured_namespace(self):
        for op in ("NotifyCreateBatch", "RequestDelete", "AbortUnpublished", "RecoverReferences"):
            with self.subTest(op=op):
                row = dict(schema=1, event="ownership_rpc", op=op,
                           path=PREFIX + "/s0/1.sst", success=True)
                self.assertEqual([], ownership_rpc_path_issues(json.dumps(row), PREFIX))
                row["path"] = PREFIX + "_foreign/s0/1.sst"
                self.assertTrue(ownership_rpc_path_issues(json.dumps(row), PREFIX))
                del row["path"]
                self.assertTrue(ownership_rpc_path_issues(json.dumps(row), PREFIX))


if __name__ == "__main__":
    unittest.main()
