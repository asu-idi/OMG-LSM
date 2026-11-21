#!/usr/bin/env python3
"""Summarize single/distributed ownership experiments without extrapolating capacity."""

import argparse
from collections import Counter, defaultdict
import json
import math
from pathlib import Path


def number(data, *keys):
    value = data
    for key in keys:
        value = value[key]
    if isinstance(value, bool) or not isinstance(value, (float, int)) or not math.isfinite(value):
        raise ValueError("invalid numeric field " + ".".join(keys))
    return float(value)


def read_json(path):
    with path.open() as file:
        return json.load(file)


def cell_name(cell):
    return "{index:04d}_{mode}_b{batch}_{workload}_q{rpc_qps:g}_r{repeat}".format(**cell)


def inspect_cell(root, cell, latency_ms, max_lag_ms):
    name = cell_name(cell)
    directory = root / name
    record = {"name": name, **cell, "classification": None, "reasons": []}
    if (directory / "ERROR").exists():
        record["error_text"] = (directory / "ERROR").read_text().strip()
        record["reasons"].append("runner_error")
    missing = [file for file in ("status.json", "result.json") if not (directory / file).is_file()]
    if missing:
        record["missing_files"] = missing
        record["reasons"].append("missing_result_or_status")
        record["classification"] = "error" if "runner_error" in record["reasons"] else "missing"
        return record
    try:
        status = read_json(directory / "status.json")
        result = read_json(directory / "result.json")
        if not isinstance(status, dict) or not isinstance(result, dict):
            raise ValueError("status/result root must be objects")
        config = result["config"]
        if (config["workload"] != cell["workload"] or
            int(number(config, "batch")) != cell["batch"] or
            not math.isclose(number(config, "rpc_qps"), cell["rpc_qps"], rel_tol=1e-9)):
            record["reasons"].append("result_config_differs_from_plan")
        if result["server"]["mode"] != cell["mode"]:
            record["reasons"].append("result_mode_differs_from_plan")
        if result.get("incomplete") is True:
            record.update({"valid": False, "capacity_met": False,
                           "client_exit_code": status["client_exit_code"],
                           "infrastructure_ok": status["infrastructure_ok"] is True,
                           "client_errors": result.get("errors", []),
                           "available_clients": result.get("available_clients", 0)})
            record["reasons"] += ["invalid_result", "incomplete_client_results"]
            if record["client_exit_code"] != 0:
                record["reasons"].append("nonzero_client_exit")
            if not record["infrastructure_ok"]:
                record["reasons"].append("infrastructure_failure")
            record["classification"] = ("error" if "runner_error" in record["reasons"] else
                                         "infrastructure" if not record["infrastructure_ok"] else "invalid")
            return record
        requested = float(cell["rpc_qps"])
        completed = number(result, "rpc", "actual_completed_rpcps_window")
        mutation_rate = number(result, "mutations", "successful_mutations_per_s_window")
        p99 = number(result, "latency", "rpc_rtt", "p99_ms")
        p99_lag = number(result, "latency", "generator_start_lag", "p99_ms")
        rpc_samples = number(result, "latency", "rpc_rtt", "samples")
        lag_samples = number(result, "latency", "generator_start_lag", "samples")
        rejected = number(result, "workload_accounting", "rejected_jobs")
        missed = result['workload_accounting'].get('schedule_missed_jobs', 0)
        inflight_rejected = result['workload_accounting'].get('capacity_rejected_jobs', rejected - missed)
        cpu_s = number(result, "server", "delta", "user_cpu_s") + number(
            result, "server", "delta", "system_cpu_s")
        elapsed_s = number(result, "timing", "total_s")
        distributed = result.get("aggregation") in ("four_generators_common_window", "four_hosts_common_window")
        server_elapsed_s = (number(result, "timing", "server_snapshot_interval_s")
                            if distributed else elapsed_s)
        rss_mb = number(result, "server", "after", "rss_kb") / 1024
        if min(requested, elapsed_s, server_elapsed_s) <= 0 or min(
                completed, mutation_rate, cpu_s, rss_mb, p99, p99_lag,
                rpc_samples, lag_samples, rejected) < 0:
            raise ValueError("negative metric or nonpositive duration/rate")
        record["metrics"] = {
            "completion_fraction": completed / requested,
            "actual_completed_rpcps_window": completed,
            "successful_mutations_per_s_window": mutation_rate,
            "rpc_p99_ms": p99, "generator_p99_lag_ms": p99_lag,
            "server_avg_cpu_cores_measured_interval": cpu_s / server_elapsed_s,
            "server_cpu_measurement_interval_s": server_elapsed_s,
            "server_cpu_measurement_scope": ("global snapshots including barrier setup and drain"
                                             if distributed else "timed window plus drain"),
            "server_rss_after_mb": rss_mb,
            "schedule_missed_jobs": missed,
            "capacity_rejected_jobs": inflight_rejected,
            "client_avg_cpu_cores_timed_plus_drain": (
                number(result, 'client_resources', 'user_cpu_s') +
                number(result, 'client_resources', 'system_cpu_s')) / elapsed_s,
        }
        if not distributed:
            # Preserve the original field only where its interval name is true.
            record["metrics"]["server_avg_cpu_cores_timed_plus_drain"] = cpu_s / elapsed_s
        record["client_exit_code"] = status["client_exit_code"]
        flaps = status.get("carrier_flaps", {})
        if not isinstance(flaps, dict):
            raise ValueError("invalid carrier_flaps")
        record["infrastructure_ok"] = status["infrastructure_ok"] is True and not any(
            flaps.values())
        record["valid"] = result["valid"] is True
        record["capacity_met"] = result["capacity_met"] is True
        if record["client_exit_code"] != 0:
            record["reasons"].append("nonzero_client_exit")
        if not record["infrastructure_ok"]:
            record["reasons"].append("infrastructure_failure")
        if not record["valid"]:
            record["reasons"].append("invalid_result")
            record["client_errors"] = result.get("errors", [])
        if missed:
            record["reasons"].append("generator_schedule_missed")
        if inflight_rejected:
            record["reasons"].append("rejected_inflight_jobs")
        if (not record["capacity_met"] or rejected != 0) and not (missed or inflight_rejected):
            record["reasons"].append("rejected_jobs")
        if rpc_samples < 1 or lag_samples < 1:
            record["reasons"].append("no_latency_samples")
        if completed < requested * 0.99:
            record["reasons"].append("completed_rpcps_below_99_percent")
        if p99 > latency_ms:
            record["reasons"].append("rpc_p99_above_limit")
        if p99_lag > max_lag_ms:
            record["reasons"].append("generator_p99_lag_above_limit")
        if distributed:
            clients = result["clients"]
            processes_per_node = config.get("client_processes_per_node", 1)
            expected_clients = 4 * processes_per_node
            if (isinstance(processes_per_node, bool) or not isinstance(processes_per_node, int) or
                    processes_per_node < 1 or not isinstance(clients, list) or
                    len(clients) != expected_clients):
                raise ValueError("distributed result requires 4 * processes_per_node client summaries")
            record["client_processes_per_node"] = processes_per_node
            record["client_count"] = len(clients)
            record["distributed_clients"] = []
            for index, client in enumerate(clients):
                client_target = number(client, "target_rpc_qps")
                client_rate = number(client, "rpc", "actual_completed_rpcps_window")
                client_p99 = number(client, "latency", "rpc_rtt", "p99_ms")
                client_lag = number(client, "latency", "generator_start_lag", "p99_ms")
                if client_target <= 0 or min(client_rate, client_p99, client_lag) < 0:
                    raise ValueError("invalid distributed client metric")
                prefix = f"client_{index}:"
                if client_rate < client_target * 0.99:
                    record["reasons"].append(prefix + "completed_rpcps_below_99_percent")
                if client_p99 > latency_ms:
                    record["reasons"].append(prefix + "rpc_p99_above_limit")
                if client_lag > max_lag_ms:
                    record["reasons"].append(prefix + "generator_p99_lag_above_limit")
                if (number(client, "latency", "rpc_rtt", "samples") < 1 or
                        number(client, "latency", "generator_start_lag", "samples") < 1):
                    record["reasons"].append(prefix + "no_latency_samples")
                record["distributed_clients"].append({
                    "index": index, "run_id": client["run_id"],
                    "generator_host": client.get("generator_host"),
                    "generator_process_index": client.get("generator_process_index"),
                    "target_rpc_qps": client_target, "actual_completed_rpcps_window": client_rate,
                    "rpc_p99_ms": client_p99, "generator_p99_lag_ms": client_lag})
            if result.get("aggregation") == "four_hosts_common_window":
                hosts = result["hosts"]
                if not isinstance(hosts, list) or len(hosts) != 4:
                    raise ValueError("distributed result requires four host summaries")
                record["distributed_hosts"] = []
                for host in hosts:
                    host_name = host["generator_host"]
                    host_target = number(host, "target_rpc_qps")
                    host_rate = number(host, "rpc", "actual_completed_rpcps_window")
                    host_p99 = number(host, "latency", "rpc_rtt", "p99_ms")
                    host_lag = number(host, "latency", "generator_start_lag", "p99_ms")
                    if host_target <= 0 or min(host_rate, host_p99, host_lag) < 0:
                        raise ValueError("invalid distributed host metric")
                    prefix = f"host_{host_name}:"
                    if host_rate < host_target * 0.99:
                        record["reasons"].append(prefix + "completed_rpcps_below_99_percent")
                    if host_p99 > latency_ms:
                        record["reasons"].append(prefix + "rpc_p99_above_limit")
                    if host_lag > max_lag_ms:
                        record["reasons"].append(prefix + "generator_p99_lag_above_limit")
                    record["distributed_hosts"].append({
                        "generator_host": host_name, "client_count": host["client_count"],
                        "target_rpc_qps": host_target, "actual_completed_rpcps_window": host_rate,
                        "rpc_p99_ms": host_p99, "generator_p99_lag_ms": host_lag})
    except (KeyError, ValueError, TypeError, json.JSONDecodeError, OSError) as error:
        record["reasons"].append("unreadable_or_incompatible_result")
        record["error_text"] = str(error)
    if ("runner_error" in record["reasons"] or
        "unreadable_or_incompatible_result" in record["reasons"] or
        ("nonzero_client_exit" in record["reasons"] and record.get("valid"))):
        record["classification"] = "error"
    elif "infrastructure_failure" in record["reasons"]:
        record["classification"] = "infrastructure"
    elif ("invalid_result" in record["reasons"] or "nonzero_client_exit" in record["reasons"] or
          "result_config_differs_from_plan" in record["reasons"] or
          "result_mode_differs_from_plan" in record["reasons"]):
        record["classification"] = "invalid"
    elif record["reasons"]:
        record["classification"] = "threshold_fail"
    else:
        record["classification"] = "pass"
    return record


def summarize(root, latency_ms, max_lag_ms):
    plan = read_json(root / "plan.json")
    cells = plan["cells"]
    records = [inspect_cell(root, cell, latency_ms, max_lag_ms) for cell in cells]
    counts = Counter(record["classification"] for record in records)
    missing = [{"name": r["name"], "missing_files": r["missing_files"]}
               for r in records if "missing_files" in r]
    errors = [{"name": r["name"], "reasons": r["reasons"],
               "message": r.get("error_text", "")}
              for r in records if r["classification"] == "error"]
    done_path = root / "DONE"
    failed_path = root / "FAILED"
    done = None
    if done_path.exists():
        try:
            done = read_json(done_path)
        except (OSError, ValueError, json.JSONDecodeError) as error:
            done = {"parse_error": str(error)}
    failed = failed_path.read_text().strip() if failed_path.exists() else None
    done_matches_plan = isinstance(done, dict) and done.get("cells") == len(cells)
    if failed is not None:
        run_state = "FAILED"
    elif not done_path.exists():
        run_state = "INCOMPLETE"
    elif not done_matches_plan:
        run_state = "DONE_MISMATCH"
    elif done.get("failed_cells", 0):
        run_state = "DONE_WITH_FAILED_CELLS"
    else:
        run_state = "DONE"
    groups = defaultdict(lambda: defaultdict(list))
    for record in records:
        group = (record["mode"], record["batch"], record["workload"])
        groups[group][record["rpc_qps"]].append(record)
    rows = []
    for (mode, batch, workload), rates in sorted(groups.items()):
        all_pass_rates = [rate for rate, records_at_rate in rates.items()
                          if all(record["classification"] == "pass" for record in records_at_rate)]
        row = {"mode": mode, "batch": batch, "workload": workload,
               "tested_rates_rpcps": sorted(rates),
               "highest_all_repeats_passed_tested_rpcps": max(all_pass_rates) if all_pass_rates else None}
        if all_pass_rates:
            chosen = rates[max(all_pass_rates)]
            row["repeats_at_highest_tested_rate"] = len(chosen)
            row["conservative_metrics_across_repeats"] = {
                "min_actual_completed_rpcps_window": min(
                    r["metrics"]["actual_completed_rpcps_window"] for r in chosen),
                "min_successful_mutations_per_s_window": min(
                    r["metrics"]["successful_mutations_per_s_window"] for r in chosen),
                "max_rpc_p99_ms": max(r["metrics"]["rpc_p99_ms"] for r in chosen),
                "max_generator_p99_lag_ms": max(r["metrics"]["generator_p99_lag_ms"] for r in chosen),
                "max_server_avg_cpu_cores_measured_interval": max(
                    r["metrics"]["server_avg_cpu_cores_measured_interval"] for r in chosen),
                "max_server_rss_after_mb": max(r["metrics"]["server_rss_after_mb"] for r in chosen),
                "max_client_avg_cpu_cores_timed_plus_drain": max(
                    r['metrics']['client_avg_cpu_cores_timed_plus_drain'] for r in chosen),
            }
            if all("server_avg_cpu_cores_timed_plus_drain" in r["metrics"] for r in chosen):
                row["conservative_metrics_across_repeats"]["max_server_avg_cpu_cores_timed_plus_drain"] = max(
                    r["metrics"]["server_avg_cpu_cores_timed_plus_drain"] for r in chosen)
        rows.append(row)
    return {"schema_version": 1, "experiment_dir": str(root),
            "scope": "highest tested and repeated QPS meeting thresholds; noop is a wire/handler floor; not actual production CP capacity",
            "thresholds": {"valid_required": True, "infrastructure_ok_required": True,
                           "rejected_jobs": 0, "min_completion_fraction": 0.99,
                           "max_rpc_p99_ms": latency_ms, "max_generator_p99_lag_ms": max_lag_ms,
                           "distributed_each_client_must_meet_qos": True},
            "run_status": {"done_present": done_path.exists(), "done": done,
                           "done_matches_plan": done_matches_plan, "state": run_state,
                           "failed_text": failed,
                           "planned_cells": len(cells)},
            "classification_counts": dict(sorted(counts.items())),
            "failure_reason_counts": dict(sorted(Counter(
                reason for record in records for reason in record["reasons"]).items())),
            "missing_cells": missing, "error_cells": errors,
            "groups": rows, "cells": records}


def print_table(summary):
    status = summary["run_status"]
    print("run:", status["state"],
          "planned", status["planned_cells"], "classified", summary["classification_counts"])
    if status["failed_text"]:
        print("runner FAILED:", status["failed_text"])
    if summary["missing_cells"]:
        print("missing cells:", ", ".join(r["name"] for r in summary["missing_cells"]))
    if summary["error_cells"]:
        print("error cells:", ", ".join(r["name"] for r in summary["error_cells"]))
    if summary["failure_reason_counts"]:
        print("failure reasons:", summary["failure_reason_counts"])
    print("mode           batch workload    tested QPS*  min RPC/s  min mut/s  max p99 ms  max CPU cores  max RSS MiB")
    for row in summary["groups"]:
        metrics = row.get("conservative_metrics_across_repeats")
        if metrics:
            line = (f"{row['highest_all_repeats_passed_tested_rpcps']:10g}  "
                    f"{metrics['min_actual_completed_rpcps_window']:9.1f}  "
                    f"{metrics['min_successful_mutations_per_s_window']:9.1f}  "
                    f"{metrics['max_rpc_p99_ms']:10.3f}  "
                    f"{metrics['max_server_avg_cpu_cores_measured_interval']:13.2f}  "
                    f"{metrics['max_server_rss_after_mb']:11.1f}")
        else:
            line = "         -           -          -           -              -            -"
        print(f"{row['mode']:<14} {row['batch']:>5} {row['workload']:<11} {line}")
    print("* Highest tested rate whose every planned repeat passed; no interpolation or production capacity claim. noop is a wire/handler floor.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path", type=Path, help="runner output directory containing plan.json")
    parser.add_argument("--latency-ms", type=float, default=10.0)
    parser.add_argument("--max-lag-ms", type=float, default=1.0)
    parser.add_argument("--output", type=Path, help="optional summary.json path")
    args = parser.parse_args()
    if not math.isfinite(args.latency_ms) or not math.isfinite(args.max_lag_ms) or min(
            args.latency_ms, args.max_lag_ms) <= 0:
        parser.error("latency and lag limits must be positive finite values")
    try:
        summary = summarize(args.path.resolve(), args.latency_ms, args.max_lag_ms)
    except (OSError, ValueError, KeyError, TypeError, json.JSONDecodeError) as error:
        parser.error(str(error))
    print_table(summary)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(summary, indent=2) + "\n")


if __name__ == "__main__":
    main()
