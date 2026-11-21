#!/usr/bin/env python3
"""Distributed aggregation checks for errors that single-client tests miss."""

from copy import deepcopy
import json
from pathlib import Path
import tempfile
import unittest

from aggregate_distributed import aggregate, merge_histograms
from summarize import cell_name, inspect_cell


def histogram(buckets):
    return merge_histograms([{"samples": sum(count for _, count in buckets),
                              "max_ns": buckets[-1][0] if buckets else 0,
                              "buckets": buckets}])


def fixture(mode="striped_id", processes_per_node=1):
    partitions = 0 if mode == "noop" else 64
    clients = []
    count = 4 * processes_per_node
    for index in range(count):
        clients.append({
            "valid": True, "capacity_met": True, "errors": [],
            "config": {"distributed": True, "rpc_qps": 250, "duration_s": 1,
                       "batch": 4, "workload": "empirical", "logical_shards": 1024,
                       "channels": 8, "cq_threads": 8, "max_inflight": 4096,
                       "deadline_ms": 2000, "prefill_files": 1000, "run_id": 100 + index,
                       "own_weight": 3854, "release_weight": 3636},
            "server": {"mode": mode, "partitions": partitions},
            "workload_accounting": {
                "offered_jobs": 250, "offered_expected_rpcs": 250,
                "offered_owns": 514, "offered_releases": 486,
                "admitted_jobs": 250, "admitted_expected_rpcs": 250,
                "admitted_owns": 514, "admitted_releases": 486,
                "rejected_jobs": 0, "capacity_rejected_jobs": 0,
                "schedule_missed_jobs": 0, "pool_underflows": 0,
                "completed_jobs": 250, "failed_jobs": 0},
            "rpc": {"started_window": 250, "completed_window": 250,
                    "successful_window": 250, "started_drain": 0,
                    "completed_drain": 0, "successful_drain": 0,
                    "grpc_errors": 0, "app_errors": 0, "duplicates": 0,
                    "missing": 0, "invalid": 0},
            "mutations": {"applied_window": 1000, "applied_drain": 0,
                          "own_applied_window": 514, "release_applied_window": 486,
                          "own_applied_drain": 0, "release_applied_drain": 0,
                          "own_applied_total": 514, "release_applied_total": 486},
            "latency": {"rpc_rtt": histogram([[1000000, 250]]),
                        "scheduled_to_complete_lifecycle": histogram([[1200000, 250]]),
                        "generator_start_lag": histogram([[100000, 250]])},
            "timing": {"drain_s": 0.01, "start_lateness_ms": index * 0.01},
            "client_resources": {"user_cpu_s": 0.1, "system_cpu_s": 0.02},
            "setup": {"prefill_batches": 1, "prefill_mutations": 1000},
            "correctness": {"client_live_pool": 1028}})
        if processes_per_node > 1:
            clients[-1]["config"].update({"client_processes_per_node": processes_per_node,
                                         "generator_host": ("53", "54", "87", "88")[index // processes_per_node],
                                         "generator_process_index": index % processes_per_node})
    initial = {"files": 0 if mode == "noop" else count * 1000,
               "refs": 0 if mode == "noop" else count * 1000,
               "batches": count, "mutations": count * 1000, "registered": count * 1000,
               "unregistered": 0, "duplicates": 0, "missing": 0,
               "invalid": 0, "gc_decisions": 0, "lock_wait_ns": 10,
               "lock_hold_ns": 20, "handler_ns": 30, "rss_kb": 1024,
               "user_cpu_s": 0.2, "system_cpu_s": 0.1}
    final = {**initial, "files": 0 if mode == "noop" else count * 1028,
             "refs": 0 if mode == "noop" else count * 1028,
             "batches": count * 251, "mutations": count * 2000, "registered": count * 1514,
             "unregistered": count * 486, "gc_decisions": 0 if mode == "noop" else count * 486,
             "lock_wait_ns": 20, "lock_hold_ns": 40, "handler_ns": 60,
             "rss_kb": 2048, "user_cpu_s": 1.2, "system_cpu_s": 0.3}
    before = {"mode": mode, "partitions": partitions, "snapshot": initial}
    after = {"mode": mode, "partitions": partitions, "snapshot": final,
             "elapsed_since_before_s": 6.5}
    return clients, before, after


class AggregateDistributedTest(unittest.TestCase):
    def test_four_clients_sum_N_and_mutations_global_CP_only_once(self):
        clients, before, after = fixture()
        result = aggregate(clients, before, after, 1000)
        self.assertEqual(result["errors"], [])
        self.assertEqual(result["classification"], "pass")
        self.assertEqual(result["rpc"]["actual_completed_rpcps_window"], 1000)
        self.assertEqual(result["mutations"]["successful_mutations_per_s_window"], 4000)
        self.assertEqual(result["server"]["delta"]["batches"], 1000)
        self.assertEqual(result["server"]["after"]["files"], 4112)
        self.assertEqual(result["config"]["prefill_files"], 4000)
        self.assertEqual(result["config"]["run_ids"], [100, 101, 102, 103])
        self.assertEqual(result["latency"]["rpc_rtt"]["samples"], 1000)
        self.assertAlmostEqual(result["server"]["metrics"]["avg_cpu_cores_global_snapshot_interval"], 1.2 / 6.5)

    def test_noop_has_no_table_and_zero_partitions(self):
        clients, before, after = fixture("noop")
        result = aggregate(clients, before, after, 1000)
        self.assertTrue(result["valid"], result["errors"])
        self.assertEqual(result["server"]["after"]["files"], 0)
        self.assertEqual(result["server"]["delta"]["registered"], 2056)
        self.assertEqual(result["server"]["delta"]["gc_decisions"], 0)

    def test_eight_processes_two_per_host_preserve_N_over_4_and_one_CP(self):
        clients, before, after = fixture(processes_per_node=2)
        result = aggregate(clients, before, after, 2000, expected_client_count=8)
        self.assertEqual(result["errors"], [])
        self.assertEqual(result["classification"], "pass")
        self.assertEqual(result["config"]["client_count"], 8)
        self.assertEqual(result["config"]["client_processes_per_node"], 2)
        self.assertEqual(result["config"]["generator_hosts"], ["53", "54", "87", "88"])
        self.assertEqual(result["config"]["generator_host_basis"], "reported")
        self.assertEqual(result["rpc"]["actual_completed_rpcps_window"], 2000)
        self.assertEqual(result["server"]["delta"]["batches"], 2000)
        self.assertEqual(result["server"]["after"]["files"], 8224)
        self.assertEqual(result["latency"]["rpc_rtt"]["samples"], 2000)
        self.assertEqual(len(result["hosts"]), 4)
        for host in result["hosts"]:
            self.assertEqual(host["client_count"], 2)
            self.assertEqual(host["target_rpc_qps"], 500)
            self.assertEqual(host["rpc"]["actual_completed_rpcps_window"], 500)
            self.assertEqual(host["latency"]["rpc_rtt"]["samples"], 500)
            self.assertTrue(host["qos_met"])

    def test_larger_process_counts_remain_four_physical_hosts(self):
        for processes in (4, 8):
            with self.subTest(processes_per_node=processes):
                clients, before, after = fixture(processes_per_node=processes)
                result = aggregate(clients, before, after, 1000 * processes,
                                   expected_client_count=4 * processes)
                self.assertTrue(result["valid"], result["errors"])
                self.assertEqual(len(result["hosts"]), 4)
                self.assertEqual(result["server"]["delta"]["batches"], 1000 * processes)
                self.assertTrue(all(host["client_count"] == processes for host in result["hosts"]))

    def test_wrong_physical_node_assignment_invalid_despite_matching_global_counters(self):
        clients, before, after = fixture(processes_per_node=2)
        clients[2]["config"]["generator_host"] = "53"
        result = aggregate(clients, before, after, 2000)
        self.assertFalse(result["valid"])
        self.assertIn("host_53:process_count_expected_2", result["errors"])
        self.assertIn("host_54:target_differs_from_N_over_4", result["errors"])
        self.assertIn("host_53:process_indices_must_cover_0_to_p_minus_1", result["errors"])

    def test_same_host_total_cannot_hide_wrong_per_process_targets(self):
        clients, before, after = fixture(processes_per_node=2)
        clients[0]["config"]["rpc_qps"] = 125
        clients[1]["config"]["rpc_qps"] = 375
        result = aggregate(clients, before, after, 2000)
        self.assertFalse(result["valid"])
        self.assertIn("client_target_differs_from_N_over_4p", result["errors"])
        self.assertNotIn("sum_client_targets_differs_from_total", result["errors"])

    def test_one_slow_process_not_hidden_by_host_or_global_percentiles(self):
        clients, before, after = fixture(processes_per_node=2)
        clients[0]["latency"]["generator_start_lag"] = histogram([[100000, 247], [2000000, 3]])
        result = aggregate(clients, before, after, 2000)
        self.assertTrue(result["valid"], result["errors"])
        self.assertEqual(result["latency"]["generator_start_lag"]["p99_ms"], 0.1)
        host = result["hosts"][0]
        self.assertEqual(host["latency"]["generator_start_lag"]["p99_ms"], 0.1)
        self.assertFalse(host["qos_met"])
        self.assertFalse(result["qos_met"])
        self.assertIn("host_53:client_0:generator_p99_lag_above_limit", result["threshold_reasons"])

    def test_multiple_processes_require_explicit_host_and_process_metadata(self):
        clients, before, after = fixture(processes_per_node=2)
        del clients[0]["config"]["generator_host"]
        del clients[1]["config"]["generator_process_index"]
        result = aggregate(clients, before, after, 2000)
        self.assertFalse(result["valid"])
        self.assertIn("missing_or_invalid_generator_host", result["errors"])
        self.assertIn("client_1:invalid_generator_process_index", result["errors"])

    def test_top_level_host_metadata_supported_for_legacy_runner(self):
        clients, before, after = fixture()
        for host, client in zip(("53", "54", "87", "88"), clients):
            client["generator_host"] = host
        result = aggregate(clients, before, after, 1000)
        self.assertTrue(result["valid"], result["errors"])
        self.assertEqual(result["config"]["generator_host_basis"], "reported")
        self.assertEqual(result["config"]["generator_hosts"], ["53", "54", "87", "88"])

    def test_missing_process_cannot_be_reinterpreted_as_smaller_experiment(self):
        clients, before, after = fixture(processes_per_node=2)
        result = aggregate(clients[:-1], before, after, 2000, expected_client_count=8)
        self.assertFalse(result["valid"])
        self.assertIn("client_count_expected_8", result["errors"])
        self.assertIn("host_88:process_count_expected_2", result["errors"])

    def test_aggregate_capacity_flag_stays_strict_about_boundary_miss(self):
        clients, before, after = fixture(processes_per_node=2)
        client = clients[0]
        client["capacity_met"] = False
        for key in ("offered_jobs", "offered_expected_rpcs", "rejected_jobs", "schedule_missed_jobs"):
            client["workload_accounting"][key] += 1
        result = aggregate(clients, before, after, 2000)
        self.assertTrue(result["valid"], result["errors"])
        self.assertFalse(result["capacity_met"])
        self.assertIn("generator_schedule_missed", result["threshold_reasons"])

    def test_duplicate_path_namespaces_invalid_even_if_counters_match(self):
        clients, before, after = fixture()
        clients[1]["config"]["run_id"] = clients[0]["config"]["run_id"]
        result = aggregate(clients, before, after, 1000)
        self.assertFalse(result["valid"])
        self.assertIn("duplicate_client_run_id", result["errors"])

    def test_missing_client_does_not_become_smaller_valid_experiment(self):
        clients, before, after = fixture()
        result = aggregate(clients[:3], before, after, 750)
        self.assertFalse(result["valid"])
        self.assertIn("client_count_expected_4", result["errors"])

    def test_global_server_ACK_mismatch_invalid(self):
        clients, before, after = fixture()
        after["snapshot"]["batches"] += 1
        after["snapshot"]["registered"] += 4
        result = aggregate(clients, before, after, 1000)
        self.assertFalse(result["valid"])
        self.assertIn("global_batches_differs_from_ACK_accounting", result["errors"])
        self.assertIn("global_registered_differs_from_ACK_accounting", result["errors"])

    def test_percentiles_merge_counts_instead_of_averaging_percentiles(self):
        histograms = [histogram([[1000000, 98], [100000000, 2]])]
        histograms += [histogram([[1000000, 100]]) for _ in range(3)]
        mean_p99 = sum(h["p99_ms"] for h in histograms) / 4
        merged = merge_histograms(histograms)
        self.assertEqual(mean_p99, 25.75)
        self.assertEqual(merged["p99_ms"], 1)
        self.assertEqual(merged["samples"], 400)

    def test_p99_9_uses_exact_nearest_rank_across_boundary(self):
        # At 1000 samples rank 999 excludes the final outlier; at 1001 samples
        # ceil(999 * 1001 / 1000) is 1000 and must include the slower bucket.
        exact = histogram([[1000000, 999], [5000000, 1]])
        fractional = histogram([[1000000, 999], [5000000, 2]])
        self.assertEqual(exact["p99_9_ms"], 1)
        self.assertEqual(fractional["p99_ms"], 1)
        self.assertEqual(fractional["p99_9_ms"], 5)

    def test_p99_9_is_recomputed_from_merged_samples(self):
        histograms = [histogram([[1000000, 998], [5000000, 1], [100000000, 1]])]
        histograms += [histogram([[1000000, 1000]]) for _ in range(3)]
        merged = merge_histograms(histograms)
        self.assertEqual(histograms[0]["p99_9_ms"], 5)
        self.assertEqual(merged["p99_9_ms"], 1)

    def test_p99_9_empty_and_overflow_histograms(self):
        self.assertEqual(histogram([])["p99_9_ms"], 0)
        merged = merge_histograms([{"samples": 1, "max_ns": 1234567,
                                    "buckets": [[2**64 - 1, 1]]}])
        self.assertEqual(merged["p99_9_ms"], 1.234567)

    def test_p99_9_preserves_lifecycle_at_every_aggregation_level(self):
        clients, before, after = fixture()
        result = aggregate(clients, before, after, 1000)
        rows = [result] + result["clients"] + result["hosts"]
        for row in rows:
            self.assertEqual(row["latency"]["rpc_rtt"]["p99_9_ms"], 1)
            self.assertEqual(row["latency"]["scheduled_to_complete_lifecycle"]["p99_9_ms"], 1.2)
            self.assertEqual(row["latency"]["generator_start_lag"]["p99_9_ms"], 0.1)

    def test_bad_single_generator_cannot_hide_in_aggregate_percentile(self):
        clients, before, after = fixture()
        clients[0]["latency"]["generator_start_lag"] = histogram([[100000, 245], [2000000, 5]])
        result = aggregate(clients, before, after, 1000)
        self.assertTrue(result["valid"], result["errors"])
        self.assertEqual(result["latency"]["generator_start_lag"]["p99_ms"], 0.1)
        self.assertFalse(result["qos_met"])
        self.assertEqual(result["classification"], "threshold_fail")
        self.assertIn("client_0:generator_p99_lag_above_limit", result["threshold_reasons"])

    def test_start_spread_uses_normalized_lateness_not_raw_host_epochs(self):
        clients, before, after = fixture()
        for index, client in enumerate(clients):
            client["timing"]["actual_start_unix_us"] = 10000000000 + index * 1000000
        self.assertTrue(aggregate(clients, before, after, 1000)["valid"])
        clients[3]["timing"]["start_lateness_ms"] = 6
        result = aggregate(clients, before, after, 1000)
        self.assertIn("client_start_spread_exceeds_limit", result["errors"])

    def test_histogram_sample_corruption_is_rejected(self):
        clients, before, after = fixture()
        clients[0]["latency"]["rpc_rtt"]["samples"] -= 1
        with self.assertRaisesRegex(ValueError, "differs from samples"):
            aggregate(clients, before, after, 1000)

    def test_input_is_not_modified(self):
        clients, before, after = fixture()
        original = deepcopy((clients, before, after))
        aggregate(clients, before, after, 1000)
        self.assertEqual((clients, before, after), original)

    def test_summary_checks_each_client_and_uses_global_CPU_interval(self):
        clients, before, after = fixture()
        clients[0]["latency"]["generator_start_lag"] = histogram([[100000, 245], [2000000, 5]])
        result = aggregate(clients, before, after, 1000)
        cell = {"index": 0, "mode": "striped_id", "batch": 4,
                "workload": "empirical", "rpc_qps": 1000, "repeat": 0}
        build = Path(__file__).parent / "build"
        build.mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="aggregate_test_", dir=build) as tmp:
            root = Path(tmp)
            directory = root / cell_name(cell)
            directory.mkdir()
            (directory / "result.json").write_text(json.dumps(result))
            (directory / "status.json").write_text(json.dumps({"client_exit_code": 0,
                                                               "infrastructure_ok": True,
                                                               "carrier_flaps": {}}))
            record = inspect_cell(root, cell, 10.0, 1.0)
            self.assertEqual(record["classification"], "threshold_fail")
            self.assertIn("client_0:generator_p99_lag_above_limit", record["reasons"])
            self.assertAlmostEqual(record["metrics"]["server_avg_cpu_cores_measured_interval"], 1.2 / 6.5)
            # A custom summary lag threshold must also apply to each client.
            relaxed = inspect_cell(root, cell, 10.0, 3.0)
            self.assertEqual(relaxed["classification"], "pass")

    def test_summary_marks_missing_client_result_invalid_without_inventing_metrics(self):
        cell = {"index": 0, "mode": "striped_id", "batch": 4,
                "workload": "empirical", "rpc_qps": 1000, "repeat": 0}
        result = {"incomplete": True, "valid": False, "capacity_met": False,
                  "config": cell, "server": {"mode": "striped_id"},
                  "errors": ["one or more clients exited without result JSON"],
                  "available_clients": 3}
        build = Path(__file__).parent / "build"
        build.mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="aggregate_test_", dir=build) as tmp:
            root = Path(tmp)
            directory = root / cell_name(cell)
            directory.mkdir()
            (directory / "result.json").write_text(json.dumps(result))
            (directory / "status.json").write_text(json.dumps({"client_exit_code": 2,
                                                               "infrastructure_ok": True,
                                                               "carrier_flaps": {}}))
            record = inspect_cell(root, cell, 10.0, 1.0)
            self.assertEqual(record["classification"], "invalid")
            self.assertIn("incomplete_client_results", record["reasons"])
            self.assertNotIn("metrics", record)

    def test_summary_accepts_eight_processes_and_reports_four_hosts(self):
        clients, before, after = fixture(processes_per_node=2)
        result = aggregate(clients, before, after, 2000)
        cell = {"index": 0, "mode": "striped_id", "batch": 4,
                "workload": "empirical", "rpc_qps": 2000, "repeat": 0}
        build = Path(__file__).parent / "build"
        build.mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="aggregate_test_", dir=build) as tmp:
            root = Path(tmp)
            directory = root / cell_name(cell)
            directory.mkdir()
            (directory / "result.json").write_text(json.dumps(result))
            (directory / "status.json").write_text(json.dumps({"client_exit_code": 0,
                                                               "infrastructure_ok": True,
                                                               "carrier_flaps": {}}))
            record = inspect_cell(root, cell, 10.0, 1.0)
            self.assertEqual(record["classification"], "pass", record)
            self.assertEqual(record["client_processes_per_node"], 2)
            self.assertEqual(len(record["distributed_clients"]), 8)
            self.assertEqual(len(record["distributed_hosts"]), 4)
            self.assertTrue(all(host["target_rpc_qps"] == 500 for host in record["distributed_hosts"]))


if __name__ == "__main__":
    unittest.main()
