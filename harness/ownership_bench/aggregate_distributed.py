#!/usr/bin/env python3
"""Validate and merge one four-host empirical ownership benchmark cell.

Client counters describe independent path namespaces. CP counters are read once
after all prefills and once after all client processes drain; they must never be
added across clients. Histogram percentiles are recomputed from bucket counts.
"""

import argparse
from collections import Counter
import json
import math
from pathlib import Path


HOST_COUNT = 4
HISTOGRAMS = ("rpc_rtt", "scheduled_to_complete_lifecycle", "generator_start_lag")
COUNTERS = ("batches", "mutations", "registered", "unregistered", "duplicates",
            "missing", "invalid", "gc_decisions", "lock_wait_ns", "lock_hold_ns",
            "handler_ns")
RPC_COUNTS = ("started_window", "completed_window", "successful_window",
              "started_drain", "completed_drain", "successful_drain", "grpc_errors",
              "app_errors", "duplicates", "missing", "invalid")
JOB_COUNTS = ("offered_jobs", "offered_expected_rpcs", "offered_owns",
              "offered_releases", "admitted_jobs", "admitted_expected_rpcs",
              "admitted_owns", "admitted_releases", "rejected_jobs",
              "capacity_rejected_jobs", "schedule_missed_jobs", "pool_underflows",
              "completed_jobs", "failed_jobs")
MUTATION_COUNTS = ("applied_window", "applied_drain", "own_applied_window",
                   "release_applied_window", "own_applied_drain",
                   "release_applied_drain", "own_applied_total", "release_applied_total")


def number(value, label, *, positive=False, integer=False, nonnegative=True):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(label + " must be numeric")
    if not math.isfinite(value):
        raise ValueError(label + " must be finite")
    if (positive and value <= 0) or (nonnegative and value < 0):
        raise ValueError(label + " has an invalid sign")
    if integer and (not isinstance(value, int) or value < 0):
        raise ValueError(label + " must be a nonnegative integer")
    return value


def metric(obj, key, *, integer=False, positive=False):
    try:
        return number(obj[key], key, integer=integer, positive=positive)
    except (KeyError, TypeError) as error:
        raise ValueError("missing metric: " + key) from error


def merge_histograms(histograms):
    """Merge raw sparse buckets, rejecting truncated or inconsistent samples."""
    counts = Counter()
    maximum = 0
    for histogram in histograms:
        samples = metric(histogram, "samples", integer=True)
        max_ns = metric(histogram, "max_ns", integer=True)
        buckets = histogram.get("buckets")
        if not isinstance(buckets, list):
            raise ValueError("histogram requires raw sparse buckets")
        previous = -1
        observed = 0
        for pair in buckets:
            if not isinstance(pair, list) or len(pair) != 2:
                raise ValueError("histogram bucket must be [upper_ns, count]")
            upper = number(pair[0], "upper_ns", integer=True)
            count = number(pair[1], "bucket count", integer=True, positive=True)
            if upper <= previous:
                raise ValueError("histogram buckets must have increasing unique bounds")
            previous = upper
            counts[upper] += count
            observed += count
        if observed != samples or (not samples and max_ns != 0):
            raise ValueError("histogram bucket count differs from samples")
        if samples and max_ns > previous:
            raise ValueError("histogram maximum exceeds final bucket bound")
        maximum = max(maximum, max_ns)
    buckets = sorted(counts.items())
    samples = sum(counts.values())

    def quantile(numerator, denominator=100):
        if not samples:
            return 0.0
        # Exact nearest rank also for fractional percentiles such as p99.9.
        rank = (numerator * samples + denominator - 1) // denominator
        seen = 0
        for upper, count in buckets:
            seen += count
            if seen >= rank:
                # The C++ histogram uses the actual maximum for its overflow bin.
                return (maximum if upper == 2**64 - 1 else upper) / 1e6
        raise AssertionError("histogram rank exceeds sample count")

    return {"samples": samples, "p50_ms": quantile(50), "p95_ms": quantile(95),
            "p99_ms": quantile(99), "p99_9_ms": quantile(999, 1000),
            "max_ms": maximum / 1e6,
            "max_ns": maximum, "buckets": [list(pair) for pair in buckets]}


def qos_reasons(rpc, jobs, latency, target):
    reasons = []
    if jobs["schedule_missed_jobs"]:
        reasons.append("generator_schedule_missed")
    if jobs["capacity_rejected_jobs"]:
        reasons.append("rejected_inflight_jobs")
    if rpc["actual_completed_rpcps_window"] < 0.99 * target:
        reasons.append("completed_rpcps_below_99_percent")
    if not latency["rpc_rtt"]["samples"] or not latency["generator_start_lag"]["samples"]:
        reasons.append("no_latency_samples")
    if latency["rpc_rtt"]["p99_ms"] > 10.0:
        reasons.append("rpc_p99_above_limit")
    if latency["generator_start_lag"]["p99_ms"] > 1.0:
        reasons.append("generator_p99_lag_above_limit")
    return reasons


def aggregate(results, before, after, total_rpc_qps, max_start_spread_ms=5.0,
              expected_client_count=None):
    """Return a JSON-compatible global result; malformed input raises ValueError.

    Semantic failures are recorded in ``errors``/``valid``. QoS failures are
    separate in ``threshold_reasons``/``qos_met``. Exactly four hosts, each at
    N/4, are required; each runs the same number p of processes at N/(4p).
    ``config.client_processes_per_node`` defaults to one for legacy results.
    Host/process metadata may live in config or at the result root. Optional
    ``expected_client_count`` is an additional controller count assertion.
    Optional ``after.elapsed_since_before_s`` is the controller
    monotonic duration bracketing the two global Inspect calls (including gate
    setup and drain); its CPU metric is explicitly named for that interval.
    """
    number(total_rpc_qps, "total_rpc_qps", positive=True)
    number(max_start_spread_ms, "max_start_spread_ms")
    if not isinstance(results, list) or not results:
        raise ValueError("results must contain client results")
    errors = []
    try:
        configs = [result["config"] for result in results]
        mode = before["mode"]
        partitions = metric(before, "partitions", integer=True)
        first = configs[0]
        processes_per_node = number(first.get("client_processes_per_node", 1),
                                    "client_processes_per_node", positive=True, integer=True)
        client_count = HOST_COUNT * processes_per_node
        duration = metric(first, "duration_s", positive=True)
        batch = metric(first, "batch", integer=True, positive=True)
        own_weight = metric(first, "own_weight", integer=True, positive=True)
        release_weight = metric(first, "release_weight", integer=True, positive=True)
        run_ids = [metric(config, "run_id", integer=True) for config in configs]
        targets = [metric(config, "rpc_qps", positive=True) for config in configs]
        prefills = [metric(config, "prefill_files", integer=True) for config in configs]
        previous = before["snapshot"]
        current = after["snapshot"]
    except (KeyError, TypeError) as error:
        raise ValueError("missing result configuration/global snapshot") from error
    if expected_client_count is not None:
        number(expected_client_count, "expected_client_count", positive=True, integer=True)
        if expected_client_count != client_count:
            errors.append("expected_client_count_differs_from_config")
    if len(results) != client_count:
        errors.append(f"client_count_expected_{client_count}")

    host_labels = [config.get("generator_host", result.get("generator_host"))
                   for result, config in zip(results, configs)]
    process_indices = [config.get("generator_process_index", result.get("generator_process_index"))
                       for result, config in zip(results, configs)]
    inferred_hosts = all(host is None for host in host_labels) and processes_per_node == 1
    if inferred_hosts:
        # Early four-process local smoke results did not include host metadata.
        # Preserve their readability without inventing physical host evidence.
        host_labels = [f"legacy_client_{index}" for index in range(len(results))]
    elif any(not isinstance(host, str) or not host for host in host_labels):
        errors.append("missing_or_invalid_generator_host")
        host_labels = [host if isinstance(host, str) and host else f"missing_host_{index}"
                       for index, host in enumerate(host_labels)]
    for index, process_index in enumerate(process_indices):
        if process_index is None and processes_per_node == 1:
            process_indices[index] = 0
        elif (isinstance(process_index, bool) or not isinstance(process_index, int) or
              process_index < 0 or process_index >= processes_per_node):
            errors.append(f"client_{index}:invalid_generator_process_index")
            process_indices[index] = None
    hosts = sorted(set(host_labels))
    if len(hosts) != HOST_COUNT:
        errors.append("generator_host_count_expected_4")
    host_counts = Counter(host_labels)
    for host in hosts:
        if host_counts[host] != processes_per_node:
            errors.append(f"host_{host}:process_count_expected_{processes_per_node}")
        indices = [process_indices[index] for index, label in enumerate(host_labels) if label == host]
        if set(indices) != set(range(processes_per_node)) or len(indices) != len(set(indices)):
            errors.append(f"host_{host}:process_indices_must_cover_0_to_p_minus_1")
        host_target = sum(target for label, target in zip(host_labels, targets) if label == host)
        if not math.isclose(host_target, total_rpc_qps / HOST_COUNT, rel_tol=1e-9, abs_tol=1e-9):
            errors.append(f"host_{host}:target_differs_from_N_over_4")
    if mode not in ("noop", "global_path", "striped_path", "striped_id"):
        raise ValueError("unknown server mode")
    if after.get("mode") != mode or after.get("partitions") != partitions:
        errors.append("global_server_mode_or_partitions_changed")
    if len(set(run_ids)) != len(run_ids):
        errors.append("duplicate_client_run_id")
    if not math.isclose(sum(targets), total_rpc_qps, rel_tol=1e-9, abs_tol=1e-9):
        errors.append("sum_client_targets_differs_from_total")
    if any(not math.isclose(target, total_rpc_qps / client_count, rel_tol=1e-9,
                            abs_tol=1e-9) for target in targets):
        errors.append("client_target_differs_from_N_over_4" if processes_per_node == 1 else
                      "client_target_differs_from_N_over_4p")
    shared = ("duration_s", "batch", "workload", "own_weight", "release_weight",
              "logical_shards", "channels", "cq_threads", "max_inflight", "deadline_ms")
    for index, (config, result) in enumerate(zip(configs, results)):
        if config.get("distributed") is not True:
            errors.append(f"client_{index}:not_distributed")
        if config.get("client_processes_per_node", 1) != processes_per_node:
            errors.append(f"client_{index}:processes_per_node_mismatch")
        if config.get("workload") != "empirical":
            errors.append(f"client_{index}:requires_empirical_workload")
        if any(config.get(key) != first.get(key) for key in shared):
            errors.append(f"client_{index}:configuration_mismatch")
        if (result.get("server", {}).get("mode") != mode or
                result.get("server", {}).get("partitions") != partitions):
            errors.append(f"client_{index}:server_mode_or_partitions_mismatch")

    delta = {}
    for key in COUNTERS + ("user_cpu_s", "system_cpu_s"):
        integral = key not in ("user_cpu_s", "system_cpu_s")
        delta[key] = metric(current, key, integer=integral) - metric(previous, key, integer=integral)
        if delta[key] < 0:
            errors.append("global_server_counter_decreased:" + key)
    delta["rss_kb_delta"] = (metric(current, "rss_kb", integer=True) -
                               metric(previous, "rss_kb", integer=True))
    for snapshot in (previous, current):
        for key in ("files", "refs"):
            metric(snapshot, key, integer=True)
    rpc = Counter()
    jobs = Counter()
    mutations = Counter()
    histograms = {key: [] for key in HISTOGRAMS}
    client_rows = []
    latenesses = []
    max_drain = 0.0
    prefill_batches = 0
    prefill_mutations = 0
    client_user_s = client_system_s = 0.0

    for index, (result, config, target, prefill) in enumerate(zip(results, configs, targets, prefills)):
        label = f"client_{index}"
        local_errors = []
        try:
            local_rpc = {key: metric(result["rpc"], key, integer=True) for key in RPC_COUNTS}
            local_jobs = {key: metric(result["workload_accounting"], key, integer=True)
                          for key in JOB_COUNTS}
            local_mutations = {key: metric(result["mutations"], key, integer=True)
                               for key in MUTATION_COUNTS}
            latency = {key: merge_histograms([result["latency"][key]]) for key in HISTOGRAMS}
            drain = metric(result["timing"], "drain_s")
            lateness = number(result["timing"]["start_lateness_ms"], "start_lateness_ms",
                              nonnegative=False)
            client_duration = metric(config, "duration_s", positive=True)
            local_cpu_user = metric(result["client_resources"], "user_cpu_s")
            local_cpu_system = metric(result["client_resources"], "system_cpu_s")
            prefill_batches += metric(result["setup"], "prefill_batches", integer=True)
            prefill_mutations += metric(result["setup"], "prefill_mutations", integer=True)
            live_pool = metric(result["correctness"], "client_live_pool", integer=True)
        except (KeyError, TypeError) as error:
            raise ValueError(label + ": missing client result field") from error
        if result.get("valid") is not True:
            local_errors.append("client_local_validation_failed")
        if any(local_rpc[key] for key in ("grpc_errors", "app_errors", "duplicates", "missing", "invalid")):
            local_errors.append("rpc_or_application_errors")
        if local_jobs["failed_jobs"] or local_jobs["pool_underflows"]:
            local_errors.append("failed_jobs_or_pool_underflow")
        if local_jobs["offered_jobs"] != local_jobs["admitted_jobs"] + local_jobs["rejected_jobs"]:
            local_errors.append("offered_job_accounting_mismatch")
        if local_jobs["rejected_jobs"] != (local_jobs["schedule_missed_jobs"] +
                                            local_jobs["capacity_rejected_jobs"]):
            local_errors.append("rejected_job_accounting_mismatch")
        if (local_jobs["completed_jobs"] + local_jobs["failed_jobs"] != local_jobs["admitted_jobs"] or
                local_jobs["offered_expected_rpcs"] != local_jobs["offered_jobs"] or
                local_jobs["admitted_expected_rpcs"] != local_jobs["admitted_jobs"]):
            local_errors.append("empirical_job_accounting_mismatch")
        if result.get("capacity_met") is not (local_jobs["rejected_jobs"] == 0):
            local_errors.append("capacity_flag_accounting_mismatch")
        for phase in ("window", "drain"):
            if local_rpc["successful_" + phase] > local_rpc["completed_" + phase]:
                local_errors.append("successful_rpc_exceeds_completed")
            if local_mutations["applied_" + phase] != (
                    local_mutations["own_applied_" + phase] +
                    local_mutations["release_applied_" + phase]):
                local_errors.append("mutation_phase_accounting_mismatch")
        for action in ("own", "release"):
            if local_mutations[action + "_applied_total"] != (
                    local_mutations[action + "_applied_window"] +
                    local_mutations[action + "_applied_drain"]):
                local_errors.append("mutation_total_accounting_mismatch")
        completed = local_rpc["completed_window"] + local_rpc["completed_drain"]
        started = local_rpc["started_window"] + local_rpc["started_drain"]
        if completed != started:
            local_errors.append("started_rpc_did_not_drain")
        if latency["rpc_rtt"]["samples"] != completed:
            local_errors.append("rpc_histogram_sample_count_mismatch")
        if latency["generator_start_lag"]["samples"] != started:
            local_errors.append("generator_histogram_sample_count_mismatch")
        if latency["scheduled_to_complete_lifecycle"]["samples"] != local_jobs["admitted_jobs"]:
            local_errors.append("lifecycle_histogram_sample_count_mismatch")
        expected_live = prefill + local_mutations["own_applied_total"] - local_mutations["release_applied_total"]
        if live_pool != expected_live:
            local_errors.append("live_pool_differs_from_ACK_accounting")
        local_rpc["actual_started_rpcps_window"] = local_rpc["started_window"] / client_duration
        local_rpc["actual_completed_rpcps_window"] = local_rpc["completed_window"] / client_duration
        reasons = qos_reasons(local_rpc, local_jobs, latency, target)
        errors.extend(label + ":" + error for error in local_errors)
        client_rows.append({"index": index, "run_id": config["run_id"], "target_rpc_qps": target,
                            "generator_host": host_labels[index],
                            "generator_process_index": process_indices[index],
                            "valid": not local_errors, "errors": local_errors,
                            "reported_errors": result.get("errors", []),
                            "qos_met": not reasons, "threshold_reasons": reasons,
                            "rpc": local_rpc, "workload_accounting": local_jobs,
                            "latency": latency, "start_lateness_ms": lateness,
                            "completion_fraction": local_rpc["actual_completed_rpcps_window"] / target,
                            "successful_mutations_per_s_window": local_mutations["applied_window"] / client_duration,
                            "user_cpu_s": local_cpu_user, "system_cpu_s": local_cpu_system,
                            "avg_cpu_cores_timed_plus_drain": (local_cpu_user + local_cpu_system) / (client_duration + drain)})
        rpc.update({key: local_rpc[key] for key in RPC_COUNTS})
        jobs.update(local_jobs)
        mutations.update(local_mutations)
        for key in HISTOGRAMS:
            histograms[key].append(latency[key])
        latenesses.append(lateness)
        max_drain = max(max_drain, drain)
        client_user_s += local_cpu_user
        client_system_s += local_cpu_system

    total_prefill = sum(prefills)
    if prefill_mutations != total_prefill:
        errors.append("prefill_client_mutations_mismatch")
    expected_prefill = 0 if mode == "noop" else total_prefill
    expected_files = (0 if mode == "noop" else total_prefill + mutations["own_applied_total"] -
                      mutations["release_applied_total"])
    for key in ("files", "refs"):
        if previous[key] != expected_prefill:
            errors.append("global_prefill_" + key + "_mismatch")
        if current[key] != expected_files:
            errors.append("global_final_" + key + "_mismatch")
    for key, expected in (("batches", prefill_batches), ("mutations", total_prefill),
                          ("registered", total_prefill), ("unregistered", 0),
                          ("duplicates", 0), ("missing", 0), ("invalid", 0), ("gc_decisions", 0)):
        if previous[key] != expected:
            errors.append("global_prefill_" + key + "_mismatch")
    for key, expected in (("batches", rpc["successful_window"] + rpc["successful_drain"]),
                          ("mutations", mutations["applied_window"] + mutations["applied_drain"]),
                          ("registered", mutations["own_applied_total"]),
                          ("unregistered", mutations["release_applied_total"]),
                          ("gc_decisions", 0 if mode == "noop" else mutations["release_applied_total"]),
                          ("duplicates", 0), ("missing", 0), ("invalid", 0)):
        if delta[key] != expected:
            errors.append("global_" + key + "_differs_from_ACK_accounting")
    start_spread = max(latenesses) - min(latenesses)
    if start_spread > max_start_spread_ms:
        errors.append("client_start_spread_exceeds_limit")

    latency = {key: merge_histograms(histograms[key]) for key in HISTOGRAMS}
    latency["percentile_method"] = "merged raw fixed ~5% logarithmic ns buckets, upper bounds"
    rpc["actual_started_rpcps_window"] = rpc["started_window"] / duration
    rpc["actual_completed_rpcps_window"] = rpc["completed_window"] / duration
    rpc["actual_completed_rpcps_drain"] = rpc["completed_drain"] / max_drain if max_drain else 0.0
    jobs["offered_expected_rpcps"] = jobs["offered_expected_rpcs"] / duration
    mutations["successful_mutations_per_s_window"] = mutations["applied_window"] / duration
    mutations["successful_mutations_per_s_total"] = (mutations["applied_window"] + mutations["applied_drain"]) / (duration + max_drain)
    for key, numerator, denominator in (
            ("offered_own_fraction", jobs["offered_owns"], jobs["offered_owns"] + jobs["offered_releases"]),
            ("achieved_own_fraction", mutations["own_applied_total"], mutations["own_applied_total"] + mutations["release_applied_total"]),
            ("achieved_own_fraction_window", mutations["own_applied_window"], mutations["applied_window"])):
        mutations[key] = numerator / denominator if denominator else 0.0
    threshold_reasons = qos_reasons(rpc, jobs, latency, total_rpc_qps)
    for row in client_rows:
        threshold_reasons.extend(f"client_{row['index']}:" + reason for reason in row["threshold_reasons"])
    host_rows = []
    for host in hosts:
        rows = [row for row in client_rows if row["generator_host"] == host]
        host_rpc = {key: sum(row["rpc"][key] for row in rows) for key in RPC_COUNTS}
        for key in ("actual_started_rpcps_window", "actual_completed_rpcps_window"):
            host_rpc[key] = sum(row["rpc"][key] for row in rows)
        host_jobs = {key: sum(row["workload_accounting"][key] for row in rows) for key in JOB_COUNTS}
        host_latency = {key: merge_histograms([row["latency"][key] for row in rows])
                        for key in HISTOGRAMS}
        host_target = sum(row["target_rpc_qps"] for row in rows)
        reasons = qos_reasons(host_rpc, host_jobs, host_latency, total_rpc_qps / HOST_COUNT)
        reasons.extend(f"client_{row['index']}:" + reason
                       for row in rows for reason in row["threshold_reasons"])
        threshold_reasons.extend(f"host_{host}:" + reason for reason in reasons)
        host_rows.append({"generator_host": host, "client_indices": [row["index"] for row in rows],
                          "client_count": len(rows), "target_rpc_qps": host_target,
                          "expected_target_rpc_qps": total_rpc_qps / HOST_COUNT,
                          "valid": all(row["valid"] for row in rows),
                          "qos_met": not reasons, "threshold_reasons": reasons,
                          "completion_fraction": host_rpc["actual_completed_rpcps_window"] /
                                                 (total_rpc_qps / HOST_COUNT),
                          "rpc": host_rpc, "workload_accounting": host_jobs, "latency": host_latency,
                          "successful_mutations_per_s_window": sum(
                              row["successful_mutations_per_s_window"] for row in rows),
                          "user_cpu_s": sum(row["user_cpu_s"] for row in rows),
                          "system_cpu_s": sum(row["system_cpu_s"] for row in rows),
                          "sum_process_avg_cpu_cores_timed_plus_drain": sum(
                              row["avg_cpu_cores_timed_plus_drain"] for row in rows)})
    elapsed = after.get("elapsed_since_before_s")
    if elapsed is not None:
        number(elapsed, "elapsed_since_before_s", positive=True)
    server_metrics = {"rss_after_mb": current["rss_kb"] / 1024,
                      "cpu_s_global_snapshot_interval": delta["user_cpu_s"] + delta["system_cpu_s"],
                      "snapshot_interval_s": elapsed,
                      "avg_cpu_cores_global_snapshot_interval": (
                          (delta["user_cpu_s"] + delta["system_cpu_s"]) / elapsed if elapsed else None)}
    total_time = duration + max_drain
    return {"schema_version": 3, "aggregation": "four_hosts_common_window",
            "scope": "in-memory ownership benchmark; noop is diagnostic only; no HDFS deletion or durability",
            "valid": not errors, "capacity_met": jobs["rejected_jobs"] == 0,
            "qos_met": not threshold_reasons,
            "classification": "invalid" if errors else "threshold_fail" if threshold_reasons else "pass",
            "errors": errors, "threshold_reasons": threshold_reasons,
            "config": {**first, "rpc_qps": total_rpc_qps, "prefill_files": total_prefill,
                       "run_id": None, "run_ids": run_ids, "client_count": len(results),
                       "client_processes_per_node": processes_per_node,
                       "generator_host": None, "generator_process_index": None,
                       "generator_hosts": hosts,
                       "generator_host_basis": "inferred_legacy_client_positions" if inferred_hosts else "reported",
                       "per_client_rpc_qps": targets, "per_client_prefill_files": prefills},
            "thresholds": {"expected_clients": client_count, "expected_hosts": HOST_COUNT,
                           "max_rpc_p99_ms": 10.0,
                           "max_generator_p99_lag_ms": 1.0, "min_completion_fraction": 0.99,
                           "rejected_jobs": 0, "max_start_spread_ms": max_start_spread_ms,
                           "each_client_must_meet_qos": True, "each_host_must_meet_qos": True},
            "workload_accounting": dict(jobs), "rpc": dict(rpc), "mutations": dict(mutations),
            "latency": latency,
            "timing": {"scheduled_window_s": duration, "drain_s": max_drain,
                       "total_s": total_time, "start_spread_ms": start_spread,
                       "start_spread_basis": "client start_lateness_ms relative to clock-adjusted common barrier",
                       "server_snapshot_interval_s": elapsed},
            "client_resources": {"user_cpu_s": client_user_s, "system_cpu_s": client_system_s,
                                 "scope": "sum of all client process CPU times"},
            "setup": {"prefill_batches": prefill_batches, "prefill_mutations": prefill_mutations},
            "server": {"mode": mode, "partitions": partitions, "before": previous,
                       "after": current, "delta": delta, "metrics": server_metrics,
                       "scope": "one CP; quiescent global snapshots, never summed across clients"},
            "correctness": {"scope": "global_after_all_clients_drained",
                            "expected_final_files": expected_files, "final_files": current["files"],
                            "expected_final_refs": expected_files, "final_refs": current["refs"]},
            "clients": client_rows, "hosts": host_rows}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", nargs="+", type=Path)
    parser.add_argument("--before", required=True, type=Path)
    parser.add_argument("--after", required=True, type=Path)
    parser.add_argument("--total-rpc-qps", required=True, type=float)
    parser.add_argument("--max-start-spread-ms", default=5.0, type=float)
    parser.add_argument("--expected-client-count", type=int)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    try:
        result = aggregate([json.loads(path.read_text()) for path in args.results],
                           json.loads(args.before.read_text()), json.loads(args.after.read_text()),
                           args.total_rpc_qps, args.max_start_spread_ms, args.expected_client_count)
    except (OSError, ValueError, TypeError) as error:
        parser.error(str(error))
    serialized = json.dumps(result, indent=2, allow_nan=False) + "\n"
    if args.output:
        args.output.write_text(serialized)
    else:
        print(serialized, end="")
    return 0 if result["valid"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
