#!/usr/bin/env python3
"""Capacity search must never report generator failure as CP saturation."""
from copy import deepcopy
import unittest

from aggregate_distributed import aggregate
from aggregate_distributed_test import fixture
from capacity_ramp import CapacitySearch, classify


def result_fixture():
    clients, before, after = fixture()
    return aggregate(clients, before, after, 1000)


class ClassificationTest(unittest.TestCase):
    def test_single_slow_generator_cannot_hide_in_global_percentile(self):
        result = result_fixture()
        result['clients'][0]['latency']['generator_start_lag']['p99_ms'] = 2
        self.assertEqual(classify(result, {'infrastructure_ok': True})['classification'], 'generator_limited')

    def test_delivered_request_latency_is_cp_path_overload(self):
        result = result_fixture()
        result['clients'][2]['latency']['rpc_rtt']['p99_ms'] = 11
        self.assertEqual(classify(result, {'infrastructure_ok': True})['classification'], 'cp_path_overload')

    def test_tiny_window_end_miss_tolerated_without_mutating_strict_qos(self):
        result = result_fixture()
        result['qos_met'] = False
        for row in result['clients']:
            row['workload_accounting']['schedule_missed_jobs'] = 1
        original = deepcopy(result)
        observed = classify(result, {'infrastructure_ok': True})
        self.assertEqual(observed['classification'], 'pass')
        self.assertFalse(observed['raw_qos_met'])
        self.assertEqual(result, original)
        result['clients'][0]['workload_accounting']['schedule_missed_jobs'] = 2
        self.assertEqual(classify(result, {'infrastructure_ok': True})['classification'], 'generator_limited')

    def test_network_infrastructure_failure_is_not_capacity_evidence(self):
        self.assertEqual(classify(result_fixture(), {'infrastructure_ok': False})['classification'], 'invalid')

    def test_delivered_transport_errors_are_not_reported_as_success(self):
        result = result_fixture()
        result['valid'] = False
        result['rpc']['grpc_errors'] = 1
        self.assertEqual(classify(result, {'infrastructure_ok': True})['classification'], 'transport_errors')
        result['server']['delta']['invalid'] = 1
        self.assertEqual(classify(result, {'infrastructure_ok': True})['classification'], 'invalid')

    def test_grpc_error_cannot_hide_start_barrier_or_accounting_failure(self):
        result = result_fixture()
        result['valid'] = False
        result['rpc']['grpc_errors'] = 1
        result['errors'] = ['client_start_spread_exceeds_limit']
        self.assertEqual(classify(result, {'infrastructure_ok': True})['classification'], 'invalid')

    def test_failed_rpc_reserved_release_pool_mismatch_is_inconclusive(self):
        result = result_fixture()
        result['valid'] = False
        result['rpc'].update(grpc_errors=1, app_errors=1)
        result['workload_accounting']['pool_underflows'] = 1
        result['errors'] = ['client_0:live_pool_differs_from_ACK_accounting',
                            'client_0:failed_jobs_or_pool_underflow', 'nonzero client exit']
        self.assertEqual(classify(result, {'infrastructure_ok': True})['classification'], 'pool_underflow')
        result['rpc']['app_errors'] = 2
        self.assertEqual(classify(result, {'infrastructure_ok': True})['classification'], 'invalid')


class SearchTest(unittest.TestCase):
    @staticmethod
    def fake_trial(callback):
        def trial(rate, processes, phase):
            return {'classification': callback(rate, phase),
                    'successful_mutations_per_s_window': rate * 256,
                    'actual_completed_rpcps_window': rate}
        return trial

    def test_bracket_requires_three_passes_two_failures_and_fixed_configuration(self):
        trial = self.fake_trial(lambda rate, phase: 'pass' if rate <= 4000 else 'cp_path_overload')
        result = CapacitySearch(trial, refinement_rounds=0).run()
        self.assertEqual(result['status'], 'confirmed_service_boundary')
        self.assertEqual(result['confirmed_passing_rpc_qps'], 4000)
        self.assertEqual(result['confirmed_overload_rpc_qps'], 8000)
        self.assertEqual(sum(row['rpc_qps'] == 4000 for row in result['history']), 3)
        self.assertEqual(sum(row['rpc_qps'] == 8000 for row in result['history']), 3)
        self.assertEqual(result['overload_probe']['target_rpc_qps'], 16000)
        self.assertEqual({row['processes_per_node'] for row in result['history']}, {8})
        self.assertEqual({row['mode'] for row in result['history']}, {'striped_id'})
        self.assertFalse(result['absolute_throughput_maximum_claimed'])

    def test_generator_limit_preserves_confirmed_lower_bound_without_noop_or_escalation(self):
        trial = self.fake_trial(lambda rate, phase: 'pass' if rate <= 4000 else 'generator_limited')
        result = CapacitySearch(trial).run()
        self.assertEqual(result['status'], 'unresolved')
        self.assertEqual(result['stop_reason'], 'generator_limited')
        self.assertEqual(result['confirmed_passing_rpc_qps'], 4000)
        self.assertIsNone(result['confirmed_overload_rpc_qps'])
        self.assertEqual({row['mode'] for row in result['history']}, {'striped_id'})
        self.assertEqual({row['processes_per_node'] for row in result['history']}, {8})

    def test_configured_rate_guard_is_not_server_maximum(self):
        result = CapacitySearch(self.fake_trial(lambda rate, phase: 'pass'), max_rate=2000).run()
        self.assertEqual(result['status'], 'unresolved')
        self.assertEqual(result['stop_reason'], 'configured_rate_guard_reached')
        self.assertEqual(result['confirmed_passing_rpc_qps'], 2000)
        self.assertIsNone(result['confirmed_overload_rpc_qps'])

    def test_transport_error_stops_unresolved_and_cannot_confirm_overload(self):
        trial = self.fake_trial(lambda rate, phase: 'pass' if rate <= 2000 else 'transport_errors')
        result = CapacitySearch(trial).run()
        self.assertEqual(result['status'], 'unresolved')
        self.assertEqual(result['stop_reason'], 'transport_errors')
        self.assertEqual(result['confirmed_passing_rpc_qps'], 2000)
        self.assertIsNone(result['confirmed_overload_rpc_qps'])

    def test_backoff_from_transport_guard_finds_valid_latency_boundary(self):
        trial = self.fake_trial(lambda rate, phase: 'pass' if rate < 2800 else
                                'cp_path_overload' if rate < 4000 else 'transport_errors')
        result = CapacitySearch(trial, probe_overload=False).run()
        self.assertEqual(result['status'], 'confirmed_service_boundary')
        self.assertLess(result['confirmed_passing_rpc_qps'], 2800)
        self.assertGreaterEqual(result['confirmed_overload_rpc_qps'], 2800)
        self.assertEqual(result['upper_search_guard_rpc_qps'], 4000)
        self.assertEqual(result['upper_search_guard_reason'], 'transport_errors')
        self.assertFalse(result['upper_search_guard_is_cp_capacity_evidence'])
        self.assertIn('recover_boundary', {row['phase'] for row in result['history']})

    def test_invalid_reference_result_preserves_partial_history(self):
        trial = self.fake_trial(lambda rate, phase: 'pass' if rate == 1000 else 'invalid')
        result = CapacitySearch(trial).run()
        self.assertEqual(result['status'], 'invalid')
        self.assertEqual(result['stop_reason'], 'invalid_trial')
        self.assertEqual(len(result['history']), 2)
        self.assertIsNone(result['confirmed_overload_rpc_qps'])

    def test_first_rate_already_overloaded_searches_down_to_actual_pass(self):
        trial = self.fake_trial(lambda rate, phase: 'pass' if rate <= 250 else 'cp_path_overload')
        result = CapacitySearch(trial, refinement_rounds=0, probe_overload=False).run()
        self.assertEqual(result['confirmed_passing_rpc_qps'], 250)
        self.assertEqual(result['confirmed_overload_rpc_qps'], 500)

    def test_refinement_narrows_bracket_without_changing_configuration(self):
        trial = self.fake_trial(lambda rate, phase: 'pass' if rate <= 5000 else 'cp_path_overload')
        result = CapacitySearch(trial, refinement_rounds=3, probe_overload=False).run()
        self.assertEqual(result['status'], 'confirmed_service_boundary')
        self.assertLessEqual(result['confirmed_passing_rpc_qps'], 5000)
        self.assertGreater(result['confirmed_overload_rpc_qps'], 5000)
        self.assertLess(result['confirmed_overload_rpc_qps'] / result['confirmed_passing_rpc_qps'], 1.10)

    def test_budget_exhaustion_does_not_invent_a_confirmed_boundary(self):
        result = CapacitySearch(self.fake_trial(lambda rate, phase: 'pass'), max_trials=3).run()
        self.assertEqual(len(result['history']), 3)
        self.assertEqual(result['status'], 'unresolved')
        self.assertEqual(result['stop_reason'], 'trial_budget_reached')
        self.assertIsNone(result['confirmed_passing_rpc_qps'])

    def test_non_monotonic_probe_does_not_claim_stable_boundary(self):
        trial = self.fake_trial(lambda rate, phase: 'pass' if rate <= 4000 or phase == 'overload_probe' else 'cp_path_overload')
        result = CapacitySearch(trial, refinement_rounds=0).run()
        self.assertEqual(result['status'], 'unresolved')
        self.assertEqual(result['stop_reason'], 'non_monotonic_overload_probe')


if __name__ == '__main__':
    unittest.main()
