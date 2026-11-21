#!/usr/bin/env python3
"""Validate network-attempt accounting, burst bins, and read-only comparison."""
import json
import os
from pathlib import Path
import tempfile
import unittest

import analyze_sst_latency as analysis
import plot_ownership_workloads as plot


class MetricsTest(unittest.TestCase):
    def setUp(self):
        scratch = Path(os.environ.get('TMPDIR', Path(__file__).resolve().parents[1] / '.test_tmp'))
        scratch.mkdir(parents=True, exist_ok=True)
        self.temp = tempfile.TemporaryDirectory(dir=scratch.resolve())
        self.root = Path(self.temp.name).resolve()

    def tearDown(self):
        self.temp.cleanup()

    def cell(self, path, final=False, incomplete=False):
        (path / 'host53').mkdir(parents=True)
        (path / 'host71').mkdir()
        (path / 'host71/run_anchor.csv').write_text(
            'phase,event,wall_us\nrun,start,1000000\nrun,planned_deadline,601000000\nrun,end,602000000\n')
        (path / 'clock_offsets.json').write_text(json.dumps([
            dict(host='53', offset_us=1000000, uncertainty_us=100),
            *[dict(host=host, offset_us=0, uncertainty_us=100) for host in ('54', '71', '87', '88')]]))
        for host in ('54', '87', '88'):
            (path / f'host{host}').mkdir()
            (path / f'host{host}/sst_empty.jsonl').write_text('')
        (path / 'plan.json').write_text(json.dumps({
            'ownership_protocol': 'final_path_batch' if final else 'own_at_open',
            'migration_enabled': False}))
        rows = []
        for number, origin, elapsed in ((1, 'flush', 10), (2, 'compaction', 700000)):
            base = dict(schema=1, pid=1, scope_id=number, path=f'/run/s0/{number}.sst',
                        wall_us=2500000, origin=origin)
            rows.append(dict(base, event='file_open'))
            if incomplete and number == 2:
                continue
            rows += [dict(base, event='file_close', start_wall_us=2500000,
                          open_to_close_ns=elapsed * 1000000, own_rpc_ns=0 if final else 1000,
                          open_start_ns=1000, close_end_ns=1000 + elapsed * 1000000,
                          own_attempted=not final, own_ok=not final, open_ok=True, io_ok=True,
                          close_ok=True, close_kind='explicit', bytes=1024,
                          first_output_preopen_ns=None),
                     dict(base, event='build_result', success=True, empty=False, bytes=1024),
                     dict(base, event='scope_end', success_known=True, success=True)]
            if final:
                for phase in ('prepared', 'published'):
                    rows.append(dict(schema=1, pid=1, event='ownership_publication',
                                     wall_us=702000000, path=base['path'], phase=phase))
        rpcbase = dict(schema=1, pid=1, event='ownership_rpc', path='/run/s0/1.sst',
                       duration_ns=1000000, wall_us=2500000)
        if final:
            for attempt, success in ((1, False), (2, True)):
                rows.append(dict(rpcbase, op='NotifyCreateBatch', files=128,
                                 operation_id='batch', attempt=attempt, terminal=success,
                                 success=success))
        else:
            rows.extend(dict(rpcbase, op=op, files=1, success=True)
                        for op in ('NotifyCreate', 'NotifyCreate(rename)'))
        rows.append(dict(rpcbase, op='RequestDelete', files=1, success=True))
        # Timestamp belongs to the following interval, so this RPC is excluded.
        rows.append(dict(rpcbase, op='RequestDelete', files=1, success=True, wall_us=602000000))
        (path / 'host53/sst_cn53.jsonl').write_text(''.join(json.dumps(r) + '\n' for r in rows))
        return path

    def test_batch_and_retry_count_as_attempts_not_files(self):
        cell = self.cell(self.root / 'fillrandom', final=True)
        (cell / 'host53/srv_s0.resources.jsonl').write_text('{"cpu_ticks": 7}\n')
        a, samples = analysis.analyze_cell(cell, write_outputs=False)
        self.assertTrue(a['valid'], a['issues'])
        m = plot.summarize_cell(cell, a, samples)
        own = m['groups']['own']
        self.assertEqual((own['calls'], own['attempted_file_entries'], own['failed_attempts']), (2, 256, 1))
        self.assertAlmostEqual(own['calls_per_second'], 2 / 600)
        self.assertEqual(m['groups']['release']['calls'], 1)
        self.assertEqual(own['one_second_bins']['peak_per_second'], 2)
        self.assertEqual(own['one_second_bins']['p99_per_second'], 0)
        self.assertEqual(m['by_owner_cn']['53']['own']['calls'], 2)
        self.assertEqual(m['by_caller_host']['53']['own']['calls'], 2)
        self.assertEqual(m['sst']['combined']['files'], 2)
        self.assertEqual(a['completed_after_deadline'], 1)

    def test_legacy_rename_operations_are_counted(self):
        cell = self.cell(self.root / 'nutanix')
        a, s = analysis.analyze_cell(cell, write_outputs=False)
        m = plot.summarize_cell(cell, a, s)
        self.assertEqual(m['groups']['own']['calls'], 2)
        self.assertEqual(m['groups']['release']['calls'], 1)
        self.assertEqual(plot.operation_group('RequestDelete(rename)'), 'release')
        self.assertEqual(plot.operation_group('AbortUnpublished'), 'other')

    def test_bins_include_idle_time_boundaries_and_partial_bin(self):
        b = plot.binned_rate([100, 1000100, 2100100], 100, 2500100)
        self.assertEqual(b['counts'], [1, 1, 1])
        self.assertEqual(b['durations_s'], [1, 1, .5])
        self.assertEqual(b['peak_per_second'], 2)
        with self.assertRaises(ValueError):
            plot.binned_rate([2500100], 100, 2500100)

    def test_cdf_pools_files_instead_of_averaging_origin_curves(self):
        samples = [dict(sst_ms=10, origin='flush'), dict(sst_ms=20, origin='flush'),
                   dict(sst_ms=1000, origin='compaction')]
        x, y = analysis.cdf_points(samples)
        self.assertEqual(x[1:], [10, 20, 1000])
        self.assertEqual(y, [0., 100 / 3, 200 / 3, 100.])
        self.assertEqual(analysis.cdf_points(samples, 'compaction')[1], [0., 100.])

    def test_comparison_preserves_baseline_and_exact_protocol_metadata(self):
        old = self.root / 'old' / 'data'
        for name in ('nutanix', 'mixgraph'):
            self.cell(old / name)
        (old / 'source_revisions.json').write_text(json.dumps({'53': {'engine': {'revision': 'a' * 40}}}))
        (old / 'ownership_rpc_rate.pdf').write_bytes(b'historical figure')
        new = self.root / 'new'
        self.cell(new / 'fillrandom', final=True)
        before = {str(p): p.read_bytes() for p in old.rglob('*') if p.is_file()}
        metrics, rates = plot.compare(new, self.root / 'old', render=False)
        self.assertEqual(len(rates), 6)
        self.assertEqual(before, {str(p): p.read_bytes() for p in old.rglob('*') if p.is_file()})
        self.assertEqual(metrics['workloads']['nutanix']['ownership_protocol'], 'own_at_open')
        self.assertEqual(metrics['workloads']['fillrandom']['ownership_protocol'], 'final_path_batch')
        self.assertEqual(metrics['workloads']['nutanix']['source_revisions']['53']['engine']['revision'], 'a' * 40)
        self.assertFalse((old / 'nutanix/sst_analysis.json').exists())

    def test_comparison_fails_for_incomplete_birth_cohort(self):
        old = self.root / 'old'
        for name in ('nutanix', 'mixgraph'):
            self.cell(old / name)
        new = self.root / 'new'
        self.cell(new / 'fillrandom', final=True, incomplete=True)
        with self.assertRaisesRegex(ValueError, 'incomplete'):
            plot.compare(new, old, render=False)
        self.assertFalse((new / 'ownership_rpc_rate.json').exists())

    def test_unknown_path_never_assigned_arbitrarily(self):
        self.assertEqual(plot.cn_for_path('/run/s1/job/42.sst'), '54')
        self.assertEqual(plot.cn_for_path('/run/s2/42.sst'), 'unattributed')
        self.assertEqual(plot.cn_for_path('/s0/nested/s1/42.sst'), 'unattributed')

    def test_root_analysis_includes_reused_baseline_and_fillrandom_only_plan(self):
        plan = self.root / 'plan.json'
        plan.write_text(json.dumps({'executed_workloads': ['mixgraph'], 'reused_nutanix': '/old/nutanix'}))
        self.assertEqual(analysis.workload_names(self.root), ['nutanix', 'mixgraph'])
        plan.write_text(json.dumps({'executed_workloads': ['fillrandom']}))
        self.assertEqual(analysis.workload_names(self.root), ['fillrandom'])
        (self.root / 'CELLS_DONE.json').write_text(json.dumps({'workloads': ['nutanix', 'mixgraph']}))
        self.assertEqual(analysis.workload_names(self.root), ['nutanix', 'mixgraph'])


if __name__ == '__main__':
    unittest.main()
