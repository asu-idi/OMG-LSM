#!/usr/bin/env python3
"""Validate cohort selection, censor detection, and per-file weighting."""
import argparse
import json
from pathlib import Path
import tempfile
import unittest

import analyze_sst_latency as analysis
import site_config

SCRATCH = None
# Node octets of the cluster (cluster.env); the analyzer takes them from the cell layout.
DRIVER, CN, SN = site_config.DRIVER, site_config.CN_A, site_config.SN_HOSTS[0]


class AnalysisTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(dir=SCRATCH)
        self.cell = Path(self.temporary.name)
        (self.cell / f'host{DRIVER}').mkdir(exist_ok=True)
        (self.cell / f'host{CN}').mkdir(exist_ok=True)
        (self.cell / f'host{DRIVER}/run_anchor.csv').write_text(
            'phase,event,wall_us,duration_us,put_ops,get_ops,scan_ops\n'
            'run,start,1000000,0,0,0,0\n'
            'run,planned_deadline,2000000,1000000,0,0,0\n'
            'run,end,3000000,2000000,0,0,0\n')
        self.rows = []

    def tearDown(self):
        self.temporary.cleanup()

    def file(self, number, start, duration_ms, origin='flush', success=True, empty=False, unfinished=False):
        base = dict(schema=1, pid=10, scope_id=number, path=f'/test/{number}.sst',
                    wall_us=start, origin=origin)
        self.rows.append(dict(base, event='file_open'))
        if unfinished:
            return
        self.rows += [dict(base, event='file_close', start_wall_us=start,
                           open_to_close_ns=int(duration_ms * 1e6), own_rpc_ns=1000,
                           open_start_ns=1000000000, close_end_ns=1000000000 + int(duration_ms * 1e6),
                           own_attempted=True, own_ok=True, open_ok=success, io_ok=success,
                           close_ok=success, close_kind='explicit', bytes=1024,
                           first_output_preopen_ns=None),
                      dict(base, event='build_result', success=success, empty=empty, bytes=1024),
                      dict(base, event='scope_end', success_known=True, success=success)]

    def analyze(self):
        (self.cell / f'host{CN}/trace.jsonl').write_text(''.join(json.dumps(r) + '\n' for r in self.rows))
        return analysis.analyze_cell(self.cell)

    def test_birth_cohort_retains_slow_completion_and_weights_files(self):
        self.file(1, 1100000, 2000, 'compaction')  # Finishes after the deadline.
        self.file(2, 1200000, 10)
        self.file(3, 1300000, 20)
        self.file(4, 900000, 500)  # Opened before RUN, completed inside: excluded.
        result, samples = self.analyze()
        self.assertTrue(result['valid'])
        self.assertEqual(len(samples), 3)
        self.assertEqual(result['completed_after_deadline'], 1)
        self.assertAlmostEqual(result['groups']['combined']['sst_ms']['mean'], 2030 / 3)
        self.assertEqual(result['groups']['combined']['sst_ms']['p50'], 20)

    def test_unfinished_file_invalidates_instead_of_disappearing(self):
        self.file(1, 1500000, 20, unfinished=True)
        result, _ = self.analyze()
        self.assertFalse(result['valid'])
        self.assertTrue(any('unfinished' in r['reason'] for r in result['issues']))

    def test_failed_empty_open_is_failure(self):
        self.file(1, 1500000, 20, success=False, empty=True)
        result, _ = self.analyze()
        self.assertFalse(result['valid'])
        self.assertTrue(any('failed' in r['reason'] for r in result['issues']))

    def test_clock_offsets_define_driver_window(self):
        (self.cell / 'clock_offsets.json').write_text(json.dumps([
            dict(host=CN, offset_us=1000000, uncertainty_us=100),
            dict(host=DRIVER, offset_us=0, uncertainty_us=100)]))
        self.file(1, 2500000, 20)  # Sender is 1 s ahead: actually inside RUN.
        self.file(2, 2500000, 30, 'compaction')
        result, samples = self.analyze()
        self.assertTrue(result['valid'])
        self.assertEqual(len(samples), 2)
        self.assertEqual(samples[0]['start_wall_us'], 1500000)
        # The reference clock is the host whose directory holds the RUN anchor.
        self.assertEqual(result['clock_alignment']['reference_host'], DRIVER)
        (self.cell / 'clock_offsets.json').write_text(json.dumps([
            dict(host=CN, offset_us=1000000, uncertainty_us=100)]))
        with self.assertRaisesRegex(ValueError, 'missing driver clock offset'):
            self.analyze()

    def final_protocol(self):
        (self.cell / 'plan.json').write_text(json.dumps({'ownership_protocol': 'final_path_batch'}))
        for row in self.rows:
            if row['event'] == 'file_close':
                row.update(own_attempted=False, own_ok=False, own_rpc_ns=0)

    def publication(self, path, phase, wall_us=2500000):
        return dict(schema=1, pid=20, event='ownership_publication',
                    path=path, phase=phase, wall_us=wall_us)

    def test_final_protocol_joins_csa_rename_and_retains_retry_attempts(self):
        self.file(1, 1100000, 10)
        self.file(2, 1200000, 2000, 'compaction')
        self.final_protocol()
        csa = [row for row in self.rows if row['origin'] == 'compaction']
        self.rows = [row for row in self.rows if row['origin'] == 'flush']
        (self.cell / f'host{SN}').mkdir(exist_ok=True)
        (self.cell / f'host{SN}/csa_trace.jsonl').write_text(''.join(json.dumps(row) + '\n' for row in csa))
        self.rows.append(dict(schema=1, pid=20, event='file_rename', src='/test/2.sst',
                              path='/test/final2.sst', wall_us=3300000))
        for path in ('/test/1.sst', '/test/final2.sst'):
            self.rows.extend(self.publication(path, phase) for phase in ('prepared', 'published'))
        for attempt, ok in enumerate((False, True), 1):
            self.rows.append(dict(schema=1, pid=20, event='ownership_rpc',
                                  op='NotifyCreateBatch', path='/test/1.sst', files=2,
                                  success=ok, duration_ns=1000000, wall_us=1500000,
                                  operation_id="retry-1", attempt=attempt, terminal=ok))
        result, samples = self.analyze()
        self.assertTrue(result['valid'], result['issues'])
        self.assertEqual(len(samples), 2)
        self.assertEqual({s['final_path'] for s in samples}, {'/test/1.sst', '/test/final2.sst'})
        self.assertEqual(result['groups']['combined']['initial_own_ms']['n'], 0)
        rpc = result['ownership_rpc_emitted_during_run']['NotifyCreateBatch']
        self.assertEqual((rpc['attempts'], rpc['failed'], rpc['attempted_file_entries']), (2, 1, 4))
        self.assertEqual(result['completed_after_deadline'], 1)

    def test_final_protocol_missing_or_uncertain_publication_is_not_silently_excluded(self):
        for phase in (None, 'uncertain', 'aborted'):
            with self.subTest(phase=phase):
                self.rows = []
                self.file(1, 1100000, 10)
                self.file(2, 1200000, 20, 'compaction')
                self.final_protocol()
                self.rows += [self.publication('/test/1.sst', 'prepared'),
                              self.publication('/test/1.sst', 'published'),
                              self.publication('/test/2.sst', 'prepared')]
                if phase:
                    self.rows.append(self.publication('/test/2.sst', phase))
                result, samples = self.analyze()
                self.assertFalse(result['valid'])
                self.assertEqual(len(samples), 1)
                self.assertTrue(any('publication' in issue['reason'] for issue in result['issues']))

    def test_final_protocol_rejects_publish_before_prepare(self):
        self.file(1, 1100000, 10)
        self.file(2, 1200000, 20, 'compaction')
        self.final_protocol()
        for path in ('/test/1.sst', '/test/2.sst'):
            self.rows += [self.publication(path, 'published'), self.publication(path, 'prepared')]
        result, _ = self.analyze()
        self.assertFalse(result['valid'])
        self.assertTrue(any('out-of-order' in issue['reason'] for issue in result['issues']))


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--work-dir', type=Path, required=True)
    args = parser.parse_args()
    args.work_dir.mkdir(parents=True, exist_ok=True)
    SCRATCH = str(args.work_dir.resolve())
    unittest.main(argv=['test_analyze_sst_latency.py'])
