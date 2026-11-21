#!/usr/bin/env python3
"""Check that queued, dropped, or drained work cannot satisfy the async goal."""
from copy import deepcopy
from pathlib import Path
from types import SimpleNamespace
import unittest

from aggregate_distributed import aggregate
from aggregate_distributed_test import fixture
from async_capacity import RATES, assess, command


def measured(rate=1200000):
    clients, before, after = fixture(processes_per_node=8)
    result = aggregate(clients, before, after, 8000)
    result['config']['rpc_qps'] = rate
    result['mutations']['successful_mutations_per_s_window'] = rate
    for row in [result] + result['clients']:
        row['latency']['scheduled_to_complete_lifecycle'].update(p99_ms=.9, p99_9_ms=4.5)
    for row in result['clients']:
        row['target_rpc_qps'] = rate / 32
        row['successful_mutations_per_s_window'] = rate / 32
    return result


class AsyncCapacityTest(unittest.TestCase):
    def test_success_requires_absolute_successful_window_rate(self):
        low = assess(measured(800000), {'infrastructure_ok': True})
        self.assertTrue(low['slo_met'])
        self.assertFalse(low['million_goal_met'])
        self.assertTrue(assess(measured(), {'infrastructure_ok': True})['million_goal_met'])

    def test_single_process_tail_cannot_hide_in_pooled_cdf(self):
        result = measured()
        result['clients'][7]['latency']['scheduled_to_complete_lifecycle']['p99_9_ms'] = 6
        observed = assess(result, {'infrastructure_ok': True})
        self.assertFalse(observed['million_goal_met'])
        self.assertIn('client_7:lifecycle_p99_9_above_5ms', observed['reasons'])

    def test_generator_queue_time_cannot_hide_in_fast_rpc_rtt(self):
        result = measured()
        result['latency']['rpc_rtt']['p99_ms'] = .1
        result['latency']['scheduled_to_complete_lifecycle']['p99_ms'] = 1.1
        self.assertFalse(assess(result, {'infrastructure_ok': True})['slo_met'])

    def test_even_one_missed_or_rejected_job_fails_without_aborting_series(self):
        for key in ('schedule_missed_jobs', 'capacity_rejected_jobs'):
            result = measured()
            result['clients'][0]['workload_accounting'][key] = 1
            observed = assess(result, {'infrastructure_ok': True})
            self.assertFalse(observed['slo_met'])
            self.assertFalse(observed['fatal'])

    def test_drain_success_does_not_repair_window_shortfall(self):
        result = measured()
        result['mutations']['successful_mutations_per_s_window'] = 999999
        result['rpc']['successful_drain'] = 999999999
        self.assertFalse(assess(result, {'infrastructure_ok': True})['million_goal_met'])

    def test_invalid_infrastructure_and_missing_clients_are_fatal(self):
        self.assertTrue(assess(measured(), {'infrastructure_ok': False})['fatal'])
        result = measured()
        result['clients'].pop()
        self.assertTrue(assess(result, {'infrastructure_ok': True})['fatal'])
        result = measured()
        result['valid'] = False
        self.assertTrue(assess(result, {'infrastructure_ok': True})['fatal'])

    def test_legacy_qos_is_not_used_and_input_is_unchanged(self):
        result = measured()
        result['qos_met'] = False
        original = deepcopy(result)
        self.assertTrue(assess(result, {'infrastructure_ok': True})['million_goal_met'])
        self.assertEqual(result, original)

    def test_commands_fix_configuration_and_repeat_million_targets(self):
        args = SimpleNamespace(duration=20, repo='repo', ssh_config='config',
                               known_hosts='hosts', ssh_control_dir='control',
                               client_hosts='g1,g2,g3,g4', server_ssh='srv', target='srv:58071',
                               event_profile='profile.json')
        normal = command(args, Path('output'), 1200000)
        smoke = command(args, Path('output'), 10000, True)
        for option in ('--server-api=async', '--server-cq-count=16', '--server-cq-threads=32',
                       '--server-request-slots=4096', '--modes=striped_id', '--batches=1',
                       '--partitions=64', '--client-processes-per-node=8', '--max-inflight=256'):
            self.assertIn(option, normal)
            self.assertIn(option, smoke)
        for option in ('--client-hosts=g1,g2,g3,g4', '--server-ssh=srv', '--target=srv:58071',
                       '--event-profile=profile.json'):
            self.assertIn(option, normal)
        self.assertIn('--prefill-files=800000', normal)
        self.assertIn('--prefill-files=3200', smoke)
        self.assertEqual(len(RATES), 10)
        self.assertEqual(RATES.count(1000000), 3)
        self.assertEqual(RATES.count(1200000), 3)


if __name__ == '__main__':
    unittest.main()
