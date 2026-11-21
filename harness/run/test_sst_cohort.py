#!/usr/bin/env python3
"""Check that cohort drain waits for slow main files but ignores later births."""
import argparse
import json
from pathlib import Path
import tempfile
import unittest

from sst_latency import audit_cohort
from sst_publication import PublicationIndex, apply_publication_gate

SCRATCH = None


class CohortTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(dir=SCRATCH)
        self.path = Path(self.temporary.name) / "trace.jsonl"
        self.rows = []

    def tearDown(self):
        self.temporary.cleanup()

    def file(self, number, opened, duration_ms=20, unfinished=False, own_ok=True):
        base = dict(schema=1, pid=10, scope_id=number, path=f"/test/{number}.sst",
                    wall_us=opened, origin="compaction")
        self.rows.append(dict(base, event="file_open"))
        if unfinished:
            return
        finished = dict(base, wall_us=opened + int(duration_ms * 1000))
        self.rows.extend([
            dict(finished, event="file_close", start_wall_us=opened,
                 open_to_close_ns=int(duration_ms * 1e6), own_rpc_ns=1000,
                 open_start_ns=1000000000, close_end_ns=1000000000 + int(duration_ms * 1e6),
                 own_attempted=True, own_ok=own_ok, open_ok=True, io_ok=True,
                 close_ok=True, close_kind="explicit", bytes=1024),
            dict(finished, event="build_result", success=True, empty=False, bytes=1024),
            dict(finished, event="scope_end", success_known=True, success=True),
        ])

    def audit(self, **kwargs):
        self.path.write_text("".join(json.dumps(row) + "\n" for row in self.rows))
        return audit_cohort(self.path, 1000000, 2000000, **kwargs)

    def test_completed_late_main_file_is_retained(self):
        self.file(1, 1500000, duration_ms=2000)
        result = self.audit()
        self.assertTrue(result["complete"])
        self.assertEqual(result["successful_files"], 1)

    def test_unfinished_main_file_keeps_gate_pending(self):
        self.file(1, 1500000, unfinished=True)
        result = self.audit()
        self.assertTrue(result["valid"])
        self.assertFalse(result["complete"])
        self.assertEqual(result["pending"][0]["missing"], ["file_close", "build_result", "scope_end"])

    def test_unfinished_later_file_is_diagnostic(self):
        self.file(1, 1500000)
        self.file(2, 2500000, unfinished=True)
        result = self.audit()
        self.assertTrue(result["complete"])
        self.assertEqual(result["selected_files"], 1)
        self.assertEqual(result["outside_incomplete_files"], 1)

    def test_failed_own_aborts_even_when_scope_is_still_pending(self):
        self.file(1, 1500000, own_ok=False)
        self.rows = self.rows[:2]
        self.assertFalse(self.audit()["valid"])

    def test_live_partial_tail_retries_but_finalized_trace_fails(self):
        self.file(1, 1500000)
        self.audit()
        with self.path.open("a") as output:
            output.write('{"schema":1,"event":')
        live = audit_cohort(self.path, 1000000, 2000000, allow_partial_tail=True)
        self.assertTrue(live["valid"])
        self.assertFalse(live["complete"])
        self.assertTrue(live["partial_tail"])
        self.assertFalse(audit_cohort(self.path, 1000000, 2000000)["valid"])

    def test_clock_shift_and_all_phase_rpc_failures(self):
        self.file(1, 2500000)
        result = self.audit(shift_us=-1000000)
        self.assertEqual(result["successful_files"], 1)
        self.rows.append(dict(schema=1, pid=10, event="ownership_rpc", path="/test/later.sst",
                              wall_us=5000000, op="NotifyCreate", success=False))
        self.assertFalse(self.audit(shift_us=-1000000)["valid"])

    def test_new_protocol_waits_for_cross_host_final_publication(self):
        self.file(1, 1500000)
        self.rows[1].update(own_attempted=False, own_ok=False, own_rpc_ns=0)
        physical = self.audit(ownership_protocol="final_path_batch", require_publication=False)
        self.assertTrue(physical["complete"])
        index_rows = [dict(event="file_rename", src="/test/1.sst", path="/final/9.sst", pid=20)]
        pending = apply_publication_gate(physical, PublicationIndex(index_rows), True)
        self.assertTrue(pending["valid"])
        self.assertFalse(pending["complete"])
        self.assertEqual(pending["successful_files"], 0)
        for phase in ("prepared", "published"):
            index_rows.append(dict(event="ownership_publication", phase=phase,
                                   path="/final/9.sst", pid=20))
        done = apply_publication_gate(physical, PublicationIndex(index_rows), True)
        self.assertTrue(done["complete"])
        self.assertEqual(done["successful_files"], 1)
        index_rows.append(dict(event="ownership_publication", phase="uncertain",
                               path="/final/9.sst", pid=20))
        self.assertFalse(apply_publication_gate(physical, PublicationIndex(index_rows), True)["valid"])

    def test_new_protocol_does_not_fail_a_successfully_retried_batch(self):
        self.file(1, 1500000)
        self.rows[1].update(own_attempted=False, own_ok=False, own_rpc_ns=0)
        for attempt, ok in enumerate((False, True), 1):
            self.rows.append(dict(schema=1, pid=10, event="ownership_rpc", path="/test/1.sst",
                                  wall_us=1600000, op="NotifyCreateBatch", files=1, success=ok,
                                  operation_id="retry-1", attempt=attempt, terminal=ok))
        for phase in ("prepared", "published"):
            self.rows.append(dict(schema=1, pid=10, event="ownership_publication", path="/test/1.sst",
                                  wall_us=1700000, phase=phase))
        result = self.audit(ownership_protocol="final_path_batch")
        self.assertTrue(result["complete"], result)
        self.assertEqual(len(result["ownership_rpc_failures"]), 1)

    def test_multiple_rename_sources_cannot_share_one_final_file(self):
        index = PublicationIndex([
            dict(event="file_rename", src="/a.sst", path="/b.sst", pid=20),
            dict(event="file_rename", src="/c.sst", path="/b.sst", pid=20),
            dict(event="ownership_publication", phase="prepared", path="/b.sst", pid=20),
            dict(event="ownership_publication", phase="published", path="/b.sst", pid=20)])
        self.assertEqual(index.check("/a.sst")["state"], "failed")

    def test_retry_without_terminal_stays_pending_then_terminal_failure_is_fatal(self):
        self.file(1, 1500000)
        self.rows[1].update(own_attempted=False, own_ok=False, own_rpc_ns=0)
        self.rows.append(dict(schema=1, pid=10, event="ownership_rpc", path="/test/1.sst",
                              wall_us=1600000, op="NotifyCreateBatch", files=1, success=False,
                              operation_id="retry-1", attempt=1, terminal=False))
        result = self.audit(ownership_protocol="final_path_batch", require_publication=False)
        self.assertTrue(result["valid"])
        self.assertFalse(result["complete"])
        self.assertTrue(any('terminal' in row['reason'] for row in result['pending']))
        self.rows.append(dict(schema=1, pid=10, event="ownership_rpc", path="/test/1.sst",
                              wall_us=1700000, op="NotifyCreateBatch", files=1, success=False,
                              operation_id="retry-1", attempt=2, terminal=True))
        result = self.audit(ownership_protocol="final_path_batch", require_publication=False)
        self.assertFalse(result["valid"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--work-dir", type=Path, required=True)
    args = parser.parse_args()
    args.work_dir.mkdir(parents=True, exist_ok=True)
    SCRATCH = str(args.work_dir.resolve())
    unittest.main(argv=["test_sst_cohort.py"])
