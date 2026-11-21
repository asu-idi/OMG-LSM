#!/usr/bin/env python3
"""Real LSM workloads, ownership enabled, no migration; isolated trace runner.

Run on compute node A under setsid/nohup. Source deployment is git-only. Remote helpers
below are invoked from this SAME deployed script; only JSON launch specifications
travel over SSH. A fresh HDFS namespace is required and is never deleted here.
Nodes come from cluster.env (run/site_config.py): the shards run on OMG_CN_A and
OMG_CN_B, the ProCP and the measured client on OMG_DRIVER, one CSA on each SN_HOSTS.
"""
import argparse
import base64
import concurrent.futures
import csv
import json
import os
from pathlib import Path
import re
import resource
import shlex
import signal
import shutil
import socket
import struct
import subprocess
import sys
import time

import site_config
from sst_publication import (FINAL, LEGACY, PublicationIndex, apply_publication_gate,
                             protocol_for, publication_rows, rpc_attempt_issues)


PROFILES = {
    "nutanix": dict(key_space=262144, value_size=131072, workload="ycsb",
                    ycsb_dist="zipfian", zipf_theta=0.9, key_clusters=2,
                    put_threads=256, put_pipeline=1, get_threads=256,
                    scan_threads=16, target_put_rate=1995, target_get_rate=1435,
                    target_scan_rate=70, keygroup_align_groups=128,
                    l0_bucket_count=8, max_bg_jobs=8,
                    source="migration_mechanism_0924_cs16g3500t_1"),
    "mixgraph": dict(key_space=4000000, value_size=16384, workload="mixgraph",
                     keyrange_num=30, key_clusters=1,
                     put_threads=8, put_pipeline=4, get_threads=64,
                     scan_threads=16, target_put_rate=850, target_get_rate=5000,
                     target_scan_rate=180, keygroup_align_groups=64,
                     l0_bucket_count=64, max_bg_jobs=64,
                     source="migration_mechanism_1004_mgfullcold_2"),
    "fillrandom": dict(key_space=4000000, value_size=16384, workload="ycsb",
                       ycsb_dist="uniform", key_clusters=1,
                       put_threads=64, put_pipeline=32, get_threads=0,
                       scan_threads=0, target_put_rate=0, target_get_rate=0,
                       target_scan_rate=0, keygroup_align_groups=64,
                       l0_bucket_count=64, max_bg_jobs=64, seed=42,
                       strict_put_errors=1, initial_state="empty",
                       source="uniform random PUT stress into a fresh empty DB; bounded key space, no pacing"),
}
DEFAULT_WORKLOADS = ("nutanix", "mixgraph")


def profiles_for(args):
    """Keep historical presets fixed; explicit overrides affect only FillRandom."""
    profiles = {name: dict(profile) for name, profile in PROFILES.items()}
    for key in ("put_threads", "put_pipeline", "seed"):
        value = getattr(args, "fillrandom_" + key, None)
        if value is not None:
            profiles["fillrandom"][key] = value
    return profiles


def put_integrity_issues(text, profile):
    if not profile.get("strict_put_errors"):
        return []
    markers = re.findall(r"^PUT integrity: success=(\d+) errors=(\d+)\s*$", text, re.MULTILINE)
    if len(markers) != 1:
        return ["strict PUT integrity marker missing or duplicated"]
    successful, errors = map(int, markers[0])
    if successful <= 0 or errors:
        return ["strict PUT integrity failed: success=%d errors=%d" % (successful, errors)]
    return []

# Nodes by the last octet of their data-network address. The driver runs the ProCP
# and the userclient; its clock defines the RUN window (the cohort's reference).
CNS = (site_config.CN_A, site_config.CN_B)
DRIVER = site_config.DRIVER
SNS = site_config.SN_HOSTS
HOSTS = site_config.ALL_NODES
TRACE_HOSTS = tuple((host, "cn") for host in CNS) + tuple((host, "csa") for host in SNS)


def dump(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_name(path.name + ".tmp")
    temp.write_text(json.dumps(value, indent=2) + "\n")
    temp.replace(path)


def now_us():
    return time.time_ns() // 1000


def proc_identity(pid):
    try:
        fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        if fields[0] == "Z":
            return None
        return {"pid": pid, "start_ticks": fields[19],
                "exe": os.readlink(f"/proc/{pid}/exe")}
    except (OSError, ValueError):
        return None


def audit_trace(path, expected_origin=None, allow_no_output=False,
                ownership_protocol="auto", require_publication=True):
    """Real LOAD integration gate, performed after the background drain."""
    files, scopes, failures, local_publication, rpc_rows = {}, {}, [], [], []
    path = Path(path)
    if not path.is_file():
        no_output_yet = allow_no_output and not path.exists()
        return {"valid": no_output_yet, "issues": [] if no_output_yet else ["trace missing"],
                "successful_files": 0, "expected_origin": expected_origin,
                "expected_origin_files": 0, "no_output_yet": no_output_yet,
                "trace_present": False}
    with path.open() as stream:
        for line in stream:
            row = json.loads(line)
            scope = (row["pid"], row.get("scope_id", 0))
            event = row["event"]
            if event in ("ownership_publication", "file_rename"):
                local_publication.append(dict(row, trace_file=str(path)))
            elif event == "scope_end":
                scopes[scope] = row
            elif event == "ownership_rpc":
                rpc_rows.append(row)
            elif event in ("file_open", "file_close", "build_result"):
                key = scope + (row["path"],)
                events = files.setdefault(key, {})
                if event in events:
                    failures.append("duplicate " + event + ": " + row["path"])
                events[event] = row
    ownership_protocol = protocol_for(local_publication, ownership_protocol)
    rpc_issues, rpc_pending = rpc_attempt_issues(rpc_rows, ownership_protocol)
    failures.extend(rpc_issues + rpc_pending)
    successful, expected, completed_paths = 0, 0, []
    for key, events in files.items():
        if not all(k in events for k in ("file_open", "file_close", "build_result")):
            failures.append("unfinished file: " + key[-1])
            continue
        close, build = events["file_close"], events["build_result"]
        scope = scopes.get(key[:2])
        if scope is None:
            failures.append("unfinished scope: " + key[-1])
        if build["empty"]:
            if not build["success"] or not all(close[k] for k in ("open_ok", "io_ok", "close_ok")):
                failures.append("empty output creation failed: " + key[-1])
            continue
        if not build["success"] or not all(close[k] for k in ("open_ok", "io_ok", "close_ok")):
            failures.append("file create/ownership failed: " + key[-1])
        elif ownership_protocol == LEGACY and not (close["own_attempted"] and close["own_ok"]):
            failures.append("initial ownership registration absent or failed: " + key[-1])
        elif ownership_protocol == FINAL and (close["own_attempted"] or close["own_rpc_ns"] != 0):
            failures.append("unexpected own-at-open in final-path protocol: " + key[-1])
        elif close["close_kind"] != "explicit" or close["bytes"] != build["bytes"]:
            failures.append("file close/byte mismatch: " + key[-1])
        elif scope and scope["success_known"] and not scope["success"]:
            failures.append("producer scope failed: " + key[-1])
        else:
            successful += 1
            completed_paths.append({"path": key[-1], "origin": close["origin"]})
            expected += close["origin"] == expected_origin
    if not files:
        for scope in scopes.values():
            if scope.get("success_known") and not scope["success"]:
                failures.append("producer scope failed before any file output")
    no_output_yet = allow_no_output and not files and not failures
    if not no_output_yet and (successful == 0 or (expected_origin and expected == 0)):
        failures.append("no successful " + str(expected_origin or "SST") + " output")
    result = {"valid": not failures, "issues": failures, "successful_files": successful,
              "expected_origin": expected_origin, "expected_origin_files": expected,
              "no_output_yet": no_output_yet, "trace_present": True,
              "completed_paths": completed_paths, "ownership_protocol": ownership_protocol}
    if ownership_protocol == FINAL and require_publication:
        result = apply_publication_gate(result, PublicationIndex(local_publication), False)
    return result


def run_anchor_window(text):
    import io

    rows = [row for row in csv.DictReader(io.StringIO(text)) if row.get("phase") == "run"]
    values = {event: [int(row["wall_us"]) for row in rows if row["event"] == event]
              for event in ("start", "planned_deadline", "end")}
    if any(len(times) != 1 for times in values.values()):
        raise ValueError("expected one RUN start, planned deadline, and end anchor")
    start, deadline, end = (values[event][0] for event in ("start", "planned_deadline", "end"))
    if not start < deadline <= end:
        raise ValueError("invalid RUN anchor ordering")
    return start, deadline, end


def cohort_clock_shifts(path, hosts=HOSTS, reference=DRIVER):
    best = {}
    for row in json.loads(Path(path).read_text()):
        host = str(row["host"])
        if host not in best or row["uncertainty_us"] < best[host]["uncertainty_us"]:
            best[host] = row
    if any(host not in best for host in tuple(hosts) + (reference,)):
        raise ValueError("missing trace/driver clock offsets")
    return {host: best[reference]["offset_us"] - best[host]["offset_us"] for host in hosts}


def audit_cohort(path, start, deadline, shift_us=0, allow_partial_tail=False,
                 ownership_protocol="auto", require_publication=True):
    """Audit main-window file births; unrelated later output cannot hold the gate."""
    import collections
    import hashlib

    path = Path(path)
    issues, pending, outside = [], [], []
    files = collections.defaultdict(lambda: collections.defaultdict(list))
    scopes = collections.defaultdict(list)
    rpc_failures, partial_tail, local_publication, rpc_rows = [], False, [], []
    if not path.is_file():
        return {"valid": True, "complete": False, "selected_files": 0, "successful_files": 0,
                "origins": {}, "issues": [], "pending": [{"reason": "trace missing"}],
                "signature": None, "partial_tail": False, "ownership_rpc_failures": [],
                "outside_incomplete_files": 0, "outside_incomplete": []}
    lines = path.read_text().splitlines(keepends=True)
    for index, line in enumerate(lines):
        if not line.strip():
            continue
        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            if allow_partial_tail and index == len(lines) - 1 and not line.endswith("\n"):
                partial_tail = True
                break
            issues.append({"reason": "incomplete or invalid trace record", "line": index + 1})
            continue
        if row.get("schema") != 1:
            issues.append({"reason": "unknown trace schema", "line": index + 1})
            continue
        identity = (row["pid"], row.get("scope_id", 0))
        event = row["event"]
        if event in ("ownership_publication", "file_rename"):
            local_publication.append(dict(row, trace_file=str(path)))
        elif event == "scope_end":
            scopes[identity].append(row)
        elif event == "ownership_rpc":
            rpc_rows.append(row)
            if not row["success"]:
                rpc_failures.append(row)
        elif event in ("file_open", "file_close", "build_result"):
            files[identity + (row["path"],)][event].append(row)
    ownership_protocol = protocol_for(local_publication, ownership_protocol)
    rpc_issues, rpc_pending = rpc_attempt_issues(rpc_rows, ownership_protocol)
    issues.extend(rpc_issues)
    pending.extend(rpc_pending)

    selected, successful, empty_outputs, completed_paths = [], 0, 0, []
    origins = collections.Counter()
    for identity, events in files.items():
        opens, closes, builds = (events[event] for event in ("file_open", "file_close", "build_result"))
        opened = (closes[0]["start_wall_us"] if closes else opens[0]["wall_us"] if opens else None)
        opened = opened + shift_us if opened is not None else None
        scoped = scopes[identity[:2]]
        missing = [event for event in ("file_open", "file_close", "build_result") if not events[event]]
        if not scoped:
            missing.append("scope_end")
        receipt = {"pid": identity[0], "scope_id": identity[1], "path": identity[2]}
        if opened is None or not start <= opened < deadline:
            if missing:
                outside.append(dict(receipt, missing=missing))
            continue
        selected.append(identity)
        if any(len(events[event]) > 1 for event in ("file_open", "file_close", "build_result")) or len(scoped) > 1:
            issues.append(dict(receipt, reason="duplicate file/scope event"))
            continue
        close = closes[0] if closes else None
        build = builds[0] if builds else None
        scope = scoped[0] if scoped else None
        failed = ((close and (not all(close[k] for k in ("open_ok", "io_ok", "close_ok")) or
                             (ownership_protocol == LEGACY and close["own_attempted"] and not close["own_ok"]))) or
                  (build and not build["success"]) or
                  (scope and (not scope["success_known"] or not scope["success"])))
        if failed:
            issues.append(dict(receipt, reason="file or producer failed/unknown"))
            continue
        if missing:
            pending.append(dict(receipt, missing=missing, opened_wall_us=opened))
            continue
        if build["empty"]:
            empty_outputs += 1
            continue
        if close["close_kind"] != "explicit" or (ownership_protocol == LEGACY and
                (not close["own_attempted"] or not close["own_ok"])):
            issues.append(dict(receipt, reason="explicit close or initial own absent/failed"))
            continue
        if ownership_protocol == FINAL and (close["own_attempted"] or close["own_rpc_ns"] != 0):
            issues.append(dict(receipt, reason="unexpected own-at-open in final-path protocol"))
            continue
        elapsed, own = close["open_to_close_ns"], close["own_rpc_ns"]
        if (close["bytes"] != build["bytes"] or
                close["close_end_ns"] - close["open_start_ns"] != elapsed or
                not opens[0]["origin"] == close["origin"] == build["origin"] == scope["origin"] or
                close["origin"] not in ("flush", "compaction") or elapsed <= 0 or own < 0 or own > elapsed):
            issues.append(dict(receipt, reason="inconsistent file bytes, origin, or timing"))
            continue
        successful += 1
        completed_paths.append({"path": identity[-1], "origin": close["origin"]})
        origins[close["origin"]] += 1
    signature = hashlib.sha256(json.dumps(sorted(selected), separators=(",", ":")).encode()).hexdigest()
    result = {"valid": not issues, "complete": not issues and not pending and not partial_tail,
            "selected_files": len(selected), "successful_files": successful, "empty_outputs": empty_outputs,
            "origins": dict(origins), "issues": issues, "pending": pending, "signature": signature,
            "partial_tail": partial_tail, "ownership_rpc_failures": rpc_failures,
            "outside_incomplete_files": len(outside), "outside_incomplete": outside,
            "completed_paths": completed_paths, "ownership_protocol": ownership_protocol}
    if ownership_protocol == FINAL and require_publication:
        result = apply_publication_gate(result, PublicationIndex(local_publication), True)
    return result


def cp_issues(text, expected_prefix=None, diagnostics=None, structured_paths=()):
    """Check CP errors and namespaces without treating interleaved stdout as CSV.

    Concurrent CP handlers can insert a timestamp or another record between
    ``path=`` and its value. Complete absolute SST paths remain useful evidence,
    but malformed field tokens are diagnostics, not file names. Structured
    publication/birth/RPC paths are checked separately and are never repaired.
    """
    problems = []
    for token in ("★UNTRACKED", "★DUP", "hdfsConnect FAILED"):
        if token in text:
            problems.append("CP log contains " + token)
    if re.search(r"\brequeued=[1-9][0-9]*\b", text):
        problems.append("CP GC had failed physical deletions")
    if re.search(r"\buntracked_deletes=[1-9][0-9]*\b", text):
        problems.append("CP reported untracked releases")
    # A non-greedy suffix also separates an SST path from an immediately
    # interleaved [storage] record or shard/refcount field.
    path_pattern = r"/[^\s\[\]<>\"'=,:;]*?\.sst"
    paths = set(re.findall(path_pattern, text))
    fields = re.findall(r"\bpath=(\S+)", text)
    malformed = [value for value in fields if not re.fullmatch(path_pattern, value)]
    if diagnostics is not None:
        diagnostics.update(source="interleavable CP stdout",
                           complete_absolute_sst_paths=len(paths),
                           path_fields=len(fields),
                           ambiguous_path_fields=len(malformed),
                           ambiguous_path_samples=sorted(set(malformed))[:20],
                           namespace_proof="complete log paths plus structured SST birth, publication, and ownership RPC paths")
    if fields and not paths:
        problems.append("CP log has path fields but no complete absolute SST path")
    if expected_prefix:
        boundary = expected_prefix.rstrip("/") + "/"

        def in_namespace(path):
            return (isinstance(path, str) and path.startswith(boundary) and
                    path.endswith(".sst") and "//" not in path and
                    "/../" not in path and "/./" not in path and "\\" not in path)

        for path in sorted(paths):
            if not in_namespace(path):
                problems.append("CP received a foreign experiment path: " + path)
                break
        for path in structured_paths:
            if not in_namespace(path):
                problems.append("ownership trace contains a foreign or noncanonical SST path: " + str(path))
                break
    return problems


def ownership_rpc_path_issues(trace_text, expected_prefix):
    """Validate every recorded RPC path, including release outside RUN/cohort.

    A release need not have a birth or publication record in the selected
    cohort. Its structured path must independently belong to this cell, even
    when the corresponding CP stdout record cannot be reconstructed.
    """
    rows = (json.loads(line) for line in trace_text.splitlines() if line.strip())
    return cp_issues("", expected_prefix, structured_paths=(
        row.get("path") for row in rows if row.get("event") == "ownership_rpc"))


def runtime_env(engine_build):
    env = os.environ.copy()
    # These switches are presence-sensitive; even a literal "0" enables unsafe
    # fallback deletion. Every process receives only the explicit cell settings.
    for key in ("STORAGE_CP_UNTRACKED_DELETE", "STORAGE_CP_UNSAFE_DELETE_ON_RPC_FAIL",
                "SST_CREATION_TRACE", "CSA_ADDR", "PRO_CP_ADDR", "STORAGE_CP_ADDR",
                "STORAGE_CP_SHARD", "STORAGE_CP_STATE_DIR"):
        env.pop(key, None)
    # This node's JDK, Hadoop and HDFS user (a node's cluster.env may probe for them).
    site_config.require()
    jdk, hadoop = site_config.JAVA_HOME, site_config.HADOOP_HOME
    env.update(JAVA_HOME=str(jdk), HADOOP_HOME=str(hadoop), HADOOP_USER_NAME=site_config.HDFS_USER,
               LD_LIBRARY_PATH=f"{engine_build}:{jdk}/lib/server:{jdk}/lib:{hadoop}/lib/native")
    cp = subprocess.run([f"{hadoop}/bin/hadoop", "classpath", "--glob"],
                        env=env, text=True, capture_output=True, timeout=60, check=True)
    env["CLASSPATH"] = cp.stdout.strip()
    return env


def process_resources(pid):
    """Raw Linux counters; compute rates from deltas, never from process age."""
    row = {"wall_us": now_us(), "monotonic_ns": time.monotonic_ns(), "pid": pid,
           "clock_ticks_per_second": os.sysconf("SC_CLK_TCK"),
           "logical_cpus": os.cpu_count()}
    try:
        fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        row.update(user_ticks=int(fields[11]), system_ticks=int(fields[12]),
                   start_ticks=int(fields[19]), rss_pages=int(fields[21]),
                   page_size=os.sysconf("SC_PAGE_SIZE"))
    except (OSError, ValueError, IndexError) as error:
        row["process_error"] = str(error)
    for key, path in (("process_io", f"/proc/{pid}/io"), ("host_cpu", "/proc/stat"),
                      ("host_network", "/proc/net/dev"), ("host_load", "/proc/loadavg"),
                      ("host_memory", "/proc/meminfo")):
        try:
            text = Path(path).read_text()
            if key == "host_cpu":
                text = "\n".join(line for line in text.splitlines() if line.startswith("cpu"))
            elif key == "host_memory":
                text = "\n".join(line for line in text.splitlines()
                                 if line.startswith(("MemTotal:", "MemAvailable:")))
            row[key] = text
        except OSError as error:
            row[key + "_error"] = str(error)
    return row


def wait_with_resources(proc, spec):
    interval = spec.get("resource_sample_seconds", 0)
    if not interval:
        return proc.wait()
    path = Path(spec["log"]).with_suffix(".resources.jsonl")
    with path.open("a", buffering=1) as stream:
        while True:
            stream.write(json.dumps(process_resources(proc.pid)) + "\n")
            try:
                return proc.wait(timeout=interval)
            except subprocess.TimeoutExpired:
                pass


def child(spec):
    """Detached supervisor records terminal status even if the executable fails."""
    log = Path(spec["log"])
    log.parent.mkdir(parents=True, exist_ok=True)
    started = now_us()
    try:
        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        resource.setrlimit(resource.RLIMIT_NOFILE,
                           (min(65536, hard) if hard != resource.RLIM_INFINITY else 65536, hard))
        env = runtime_env(spec["engine_build"])
        env.update({k: str(v) for k, v in spec.get("env", {}).items()})
        if "STORAGE_CP_STATE_DIR" in spec.get("env", {}):
            # A fresh cell receives its own durable journal, never a shared default.
            Path(env["STORAGE_CP_STATE_DIR"]).mkdir(parents=True, exist_ok=False)
        for arg in spec["argv"]:
            if arg.startswith("--out_dir="):
                Path(arg.split("=", 1)[1]).mkdir(parents=True, exist_ok=False)
        with log.open("ab", buffering=0) as output:
            proc = subprocess.Popen(spec["argv"], cwd=spec["cwd"], env=env,
                                    stdin=subprocess.DEVNULL, stdout=output, stderr=output)
            ident = proc_identity(proc.pid)
            dump(spec["state"], dict(spec=spec, identity=ident, started_wall_us=started))
            code = wait_with_resources(proc, spec)
        dump(spec["done"], dict(exit_code=code, started_wall_us=started,
                                ended_wall_us=now_us()))
    except BaseException as exc:
        dump(spec["done"], dict(exit_code=125, error=repr(exc),
                                started_wall_us=started, ended_wall_us=now_us()))
        raise


def remote(action, payload):
    if action == "preflight":
        for exe in payload["executables"]:
            if not os.access(exe, os.X_OK):
                raise RuntimeError("missing executable: " + exe)
        for addr, port in payload["ports"]:
            with socket.socket() as sock:
                sock.bind((addr, port))  # Refuse occupied ports; never stop another experiment.
        return {"host": socket.gethostname(), "wall_us": now_us(),
                "free_bytes": os.statvfs(payload["experiment"]).f_bavail * os.statvfs(payload["experiment"]).f_frsize,
                "experiment_revision": subprocess.check_output(
                    ["git", "-C", payload["experiment"], "rev-parse", "HEAD"], text=True).strip()}
    if action == "clock":
        return {"wall_us": now_us()}
    if action == "trace_audit":
        return audit_trace(payload["path"], payload.get("expected_origin"),
                           allow_no_output=payload.get("allow_no_output", False),
                           ownership_protocol=payload.get("ownership_protocol", "auto"),
                           require_publication=payload.get("require_publication", True))
    if action == "cohort_audit":
        return audit_cohort(payload["path"], payload["start"], payload["deadline"],
                            payload.get("shift_us", 0), allow_partial_tail=True,
                            ownership_protocol=payload.get("ownership_protocol", "auto"),
                            require_publication=payload.get("require_publication", True))
    if action == "publication_snapshot":
        return publication_rows(payload["path"], allow_partial_tail=True)
    if action == "launch":
        spec = payload
        for p in (spec["state"], spec["done"], spec["log"]):
            if Path(p).exists():
                raise RuntimeError("refusing stale/reused process artifact: " + p)
        Path(spec["state"]).parent.mkdir(parents=True, exist_ok=True)
        encoded = base64.urlsafe_b64encode(json.dumps(spec).encode()).decode()
        with open(spec["log"] + ".supervisor", "ab", buffering=0) as output:
            proc = subprocess.Popen(["setsid", "nohup", sys.executable, __file__,
                                     "_child", encoded], stdin=subprocess.DEVNULL,
                                    stdout=output, stderr=output, close_fds=True)
        return {"supervisor_pid": proc.pid}
    if action == "status":
        state = Path(payload["state"])
        done = Path(payload["done"])
        result = {"alive": False, "done": json.loads(done.read_text()) if done.exists() else None}
        if state.exists():
            data = json.loads(state.read_text())
            ident = data.get("identity")
            result.update(state=data, alive=bool(ident and proc_identity(ident["pid"]) == ident))
        return result
    if action == "stop":
        state = Path(payload["state"])
        if not state.exists():
            return {"stopped": False, "reason": "no state"}
        ident = json.loads(state.read_text()).get("identity")
        if not ident or proc_identity(ident["pid"]) != ident:
            return {"stopped": False, "reason": "already exited or identity changed"}
        os.kill(ident["pid"], signal.SIGTERM)
        for _ in range(100):
            if proc_identity(ident["pid"]) != ident:
                return {"stopped": True, "signal": "TERM"}
            time.sleep(0.1)
        if proc_identity(ident["pid"]) == ident:
            os.kill(ident["pid"], signal.SIGKILL)
        return {"stopped": True, "signal": "KILL"}
    if action == "read":
        path = Path(payload["path"])
        if not path.exists():
            return {"exists": False}
        if payload.get("csv_last"):
            with path.open() as stream:
                rows = csv.DictReader(stream)
                row = None
                for row in rows:
                    pass
            return {"exists": True, "row": row, "mtime": path.stat().st_mtime}
        data = path.read_text(errors="replace")
        return {"exists": True, "text": data[-payload.get("max_bytes", 1000000):]}
    if action == "hdfs_fresh":
        env = runtime_env(payload["engine_build"])
        base = [env["HADOOP_HOME"] + "/bin/hdfs", "dfs"]
        uri = payload["uri"]
        probe = subprocess.run(base + ["-test", "-e", uri], env=env, capture_output=True, timeout=90)
        if probe.returncode != 1:
            raise RuntimeError(f"HDFS namespace must be fresh, test rc={probe.returncode}: {uri}")
        subprocess.run(base + ["-mkdir", "-p", uri], env=env, check=True, timeout=90)
        return {"created": uri}
    if action == "hdfs_logs":
        env = runtime_env(payload["engine_build"])
        base = [env["HADOOP_HOME"] + "/bin/hdfs", "dfs"]
        target = Path(payload["directory"])
        target.mkdir(parents=True, exist_ok=True)
        receipts = []
        for i, uri in enumerate(payload["uris"]):
            # Glob is interpreted by HDFS, never the local shell.
            dest = target / f"s{i}"
            dest.mkdir(exist_ok=True)
            result = subprocess.run(base + ["-get", uri + "/LOG*", str(dest)],
                                    env=env, text=True, capture_output=True, timeout=180)
            receipts.append({"uri": uri, "exit_code": result.returncode, "stderr": result.stderr})
        dump(target / "collection.json", receipts)
        return receipts
    raise ValueError(action)


class Runner:
    def __init__(self, args, plan):
        self.a, self.plan = args, plan
        self.out = Path(args.output).resolve()
        self.script = args.experiment + "/run/sst_latency.py"
        self.ssh = ["ssh", "-F", args.ssh_config, "-o", "BatchMode=yes", "-o", "ConnectTimeout=20",
                    "-o", "StrictHostKeyChecking=yes", "-o", "ControlMaster=auto",
                    "-o", "ControlPersist=600", "-o", f"ControlPath={args.control_dir}/%C"]
        if args.known_hosts:
            self.ssh += ["-o", "UserKnownHostsFile=" + args.known_hosts]
        Path(args.control_dir).mkdir(mode=0o700, parents=True, exist_ok=True)
        self.running = []
        self.sample_resources = False

    def call(self, host, action, payload, timeout=240):
        encoded = base64.urlsafe_b64encode(json.dumps(payload).encode()).decode()
        # The deployed checkout has no cluster.env; the remote side reads its own at the shared path.
        cmd = shlex.join(site_config.remote_command(["python3", self.script, "_remote", action, encoded]))
        result = subprocess.run(self.ssh + [site_config.host(host), cmd],
                                capture_output=True, text=True, timeout=timeout)
        if result.returncode:
            raise RuntimeError(f"host {host} {action}: {result.stderr[-5000:]} {result.stdout[-1000:]}")
        return json.loads(result.stdout)

    def batch(self, tasks):
        with concurrent.futures.ThreadPoolExecutor(max_workers=5) as pool:
            futures = [pool.submit(self.call, *task) for task in tasks]
            return [f.result() for f in futures]

    def log(self, event, **values):
        row = dict(event=event, wall_us=now_us(), **values)
        print(json.dumps(row), flush=True)
        with (self.out / "progress.jsonl").open("a") as stream:
            stream.write(json.dumps(row) + "\n")

    def launch(self, host, directory, name, argv, env):
        spec = dict(argv=argv, env=env, cwd=self.a.experiment,
                    engine_build=self.plan["engine_builds"][host], log=f"{directory}/{name}.log",
                    state=f"{directory}/{name}.state.json", done=f"{directory}/{name}.done.json")
        if self.sample_resources:
            spec["resource_sample_seconds"] = 5
        self.call(host, "launch", spec)
        self.running.append((host, spec))
        return spec

    def wait_process(self, host, spec, budget):
        deadline = time.monotonic() + budget
        while time.monotonic() < deadline:
            status = self.call(host, "status", spec)
            if status["done"]:
                if status["done"]["exit_code"] != 0:
                    raise RuntimeError(f"{spec['argv'][0]} failed: {status['done']}")
                return status["done"]
            self.log("waiting", host=host, process=Path(spec["log"]).stem,
                     remaining_s=round(deadline-time.monotonic()))
            time.sleep(15)
        raise RuntimeError("process deadline: " + spec["log"])

    def wait_ready(self, host, port, spec, expected, budget=120):
        deadline = time.monotonic() + budget
        while time.monotonic() < deadline:
            status = self.call(host, "status", spec)
            if status["done"]:
                raise RuntimeError("daemon exited: " + spec["log"])
            data = self.call(host, "read", {"path": spec["log"]})
            if all(s in data.get("text", "") for s in expected):
                try:
                    with socket.create_connection((site_config.host(host), port), timeout=2):
                        return
                except OSError:
                    pass
            time.sleep(2)
        raise RuntimeError("daemon not ready: " + spec["log"])

    def flush(self, profile, phase):
        def one(host):
            started = now_us()
            with socket.create_connection((site_config.host(host), self.a.cn_port), timeout=600) as sock:
                # Existing OP_MIG_FLUSH invokes only DB::Flush(wait=true); no export/relink.
                sock.sendall(struct.pack("<BQQ", 3, 0, profile["key_space"]))
                if sock.recv(1) != b"\0":
                    raise RuntimeError("explicit flush failed at " + host)
            return {"host": host, "start_wall_us": started, "end_wall_us": now_us()}
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            receipt = list(pool.map(one, CNS))
        self.log("explicit_flush", phase=phase, hosts=receipt)

    def drain(self, directory, phase):
        started = time.monotonic()
        deadline = started + self.a.drain_timeout
        quiet, snapshots = 0, []
        while time.monotonic() < deadline:
            rows = self.batch([(h, "read", {"path": f"{directory}/kgstats_s{i}.csv", "csv_last": True})
                               for i, h in enumerate(CNS)])
            good = True
            for data in rows:
                r = data.get("row")
                good = good and bool(r) and time.time() - data.get("mtime", 0) < 20
                if r:
                    good = good and float(r["running_comp"]) == 0 and float(r["running_flush"]) == 0
                    good = good and float(r["immut_memt"]) == 0 and float(r["pending_comp_bytes"]) < 256 * 1048576
            quiet = quiet + 1 if good else 0
            snapshots.append(dict(wall_us=now_us(), rows=rows, quiet=quiet))
            self.log("drain", workload=Path(directory).name, phase=phase, quiet=quiet,
                     elapsed_s=round(time.monotonic() - started),
                     remaining_s=max(0, round(deadline - time.monotonic())),
                     rows=[x.get("row") for x in rows])
            if quiet >= 3:
                return {"quiescent": True, "snapshots": snapshots}
            time.sleep(5)
        dump(self.out / Path(directory).name / ("drain_" + phase + "_failed.json"),
             {"quiescent": False, "timeout_seconds": self.a.drain_timeout, "snapshots": snapshots})
        raise RuntimeError("background drain did not reach quiescence: " + phase)

    def publication_index(self, directory):
        rows = self.batch([(host, "publication_snapshot", {"path": f"{directory}/sst_{role}{host}.jsonl"})
                          for host, role in TRACE_HOSTS])
        return PublicationIndex([row for group in rows for row in group])

    def wait_cohort(self, directory, name):
        anchor = self.call(DRIVER, "read", {"path": directory + "/run_anchor.csv"})
        if not anchor.get("exists"):
            raise RuntimeError("missing RUN wall-clock anchors")
        start, deadline_wall, end = run_anchor_window(anchor["text"])
        shifts = cohort_clock_shifts(self.out / "clock_offsets.json")
        timeout = getattr(self.a, "cohort_drain_timeout", self.a.drain_timeout)
        started, stable, previous = time.monotonic(), 0, None
        deadline = started + timeout
        snapshots = []
        hosts = TRACE_HOSTS
        while time.monotonic() < deadline:
            audits = self.batch([(host, "cohort_audit", {"path": f"{directory}/sst_{role}{host}.jsonl",
                                 "start": start, "deadline": deadline_wall, "shift_us": shifts[host],
                                 "ownership_protocol": self.plan.get("ownership_protocol", LEGACY),
                                 "require_publication": False})
                                 for host, role in hosts])
            if self.plan.get("ownership_protocol") == FINAL:
                index = self.publication_index(directory)
                audits = [apply_publication_gate(audit, index, True) for audit in audits]
            rows = self.batch([(host, "read", {"path": f"{directory}/kgstats_s{i}.csv", "csv_last": True})
                               for i, host in enumerate(CNS)])
            signature = tuple((audit["signature"], audit["selected_files"]) for audit in audits)
            count = sum(audit["successful_files"] for audit in audits)
            complete = all(audit["complete"] for audit in audits) and count > 0
            stable = stable + 1 if complete and signature == previous else 1 if complete else 0
            previous = signature
            snapshot = dict(wall_us=now_us(), stable_polls=stable,
                            audits=dict(zip((host for host, _ in hosts),
                                ({key: value for key, value in audit.items()
                                  if key not in ("completed_paths", "publication_proofs")}
                                 for audit in audits))),
                            background_rows=[row.get("row") for row in rows])
            snapshots.append(snapshot)
            origins = {origin: sum(audit["origins"].get(origin, 0) for audit in audits)
                       for origin in ("flush", "compaction")}
            receipt = dict(mode="main_cohort", complete=complete, stable_polls=stable,
                           timeout_seconds=timeout, elapsed_seconds=time.monotonic() - started,
                           start_wall_us=start, planned_deadline_wall_us=deadline_wall,
                           driver_end_wall_us=end, successful_files=count, origins=origins,
                           selected_files=sum(audit["selected_files"] for audit in audits),
                           snapshots=snapshots)
            dump(self.out / name / "cohort_progress.json", receipt)
            self.log("cohort_drain", workload=name, complete=complete, stable_polls=stable,
                     successful_files=count, origins=origins,
                     pending_files=sum(len(audit["pending"]) for audit in audits),
                     elapsed_s=round(time.monotonic() - started),
                     remaining_s=max(0, round(deadline - time.monotonic())),
                     rows=snapshot["background_rows"])
            if any(not audit["valid"] for audit in audits):
                dump(self.out / name / "cohort_failed.json", receipt)
                raise RuntimeError("main SST cohort audit failed: " + json.dumps(snapshot["audits"]))
            if stable >= 2:
                return receipt
            time.sleep(5)
        dump(self.out / name / "cohort_failed.json", receipt)
        raise RuntimeError("main SST cohort did not complete before timeout: " + name)

    def collect(self, name, directory):
        import tempfile

        dest = self.out / name
        dest.mkdir(exist_ok=True)
        errors = []
        for host in HOSTS:
            target = dest / ("host" + host)
            try:
                # Legacy scp rejects a remote basename of ".". Copy the named
                # directory into staging, then merge its contents into hostN;
                # retries keep the same layout and cannot nest another cell dir.
                with tempfile.TemporaryDirectory(prefix=".collect-host" + host + "-",
                                                 dir=dest) as staging:
                    result = subprocess.run(["scp", "-r"] + self.ssh[1:] +
                                            [f"{site_config.host(host)}:{directory.rstrip('/')}", staging],
                                            text=True, capture_output=True, timeout=240)
                    if result.returncode:
                        raise RuntimeError(result.stderr)
                    copied = Path(staging) / Path(directory).name
                    if not copied.is_dir():
                        raise RuntimeError("scp did not produce expected directory: " + str(copied))
                    shutil.copytree(copied, target, dirs_exist_ok=True)
            except Exception as exc:
                # Preserve other hosts' evidence even when one host is missing
                # or unreachable after a failed workload.
                errors.append(f"collect host{host}: {exc}")
        # The analyzer reads recursively; preserve one copy of each trace/anchor.
        if (self.out / "clock_offsets.json").exists():
            shutil.copy2(self.out / "clock_offsets.json", dest / "clock_offsets.json")
        if errors:
            raise RuntimeError("; ".join(errors))

    def stop_all(self):
        errors = []
        # Clients first, then CNs, CSAs and finally CP (reverse launch order).
        for host, spec in reversed(self.running):
            try:
                self.call(host, "stop", spec)
            except Exception as exc:
                errors.append(str(exc))
        self.running.clear()
        if errors:
            self.log("cleanup_errors", errors=errors)

    def cell(self, name):
        profile = self.plan["workloads"][name]
        self.sample_resources = profile.get("initial_state") == "empty"
        directory = self.a.remote_root + "/" + name
        cpaddr = f"{site_config.host(DRIVER)}:{self.a.cp_port}"
        dbprefix = self.a.hdfs_prefix + "/" + name
        out = self.out / name
        out.mkdir(exist_ok=True)
        dump(out / "profile.json", profile)
        dump(out / "plan.json", dict(self.plan, workload=name, profile=profile))
        self.log("cell_start", workload=name)
        common_env = {"PRO_CP_ADDR": cpaddr}
        cp = self.launch(DRIVER, directory, "procp", [self.plan["engine_builds"][DRIVER] + "/procp_server"],
                         dict(common_env, PROCP_MAX_ACCUMULATION=1024,
                              STORAGE_CP_STATE_DIR=directory + "/storage_cp_state"))
        cp_ready = ["ProCP knobs:", f"pro_cp_address={cpaddr} (from PRO_CP_ADDR)", "Server listening on"]
        if self.plan.get("ownership_protocol") == FINAL:
            cp_ready.append("durable registry READY state_dir=" + directory + "/storage_cp_state")
        self.wait_ready(DRIVER, self.a.cp_port, cp, cp_ready)
        for host in SNS:
            csa = self.launch(host, directory, "csa_" + host,
                              [self.plan["engine_builds"][host] + "/csa_server", host],
                              dict(common_env, STORAGE_CP_ADDR=cpaddr, STORAGE_CP_SHARD=host,
                                   CSA_ADDR=f"{site_config.host(host)}:{self.a.csa_port}", CSA_MAX_CONCURRENT_TASKS=16,
                                   SST_CREATION_TRACE=f"{directory}/sst_csa{host}.jsonl"))
            self.wait_ready(host, self.a.csa_port, csa,
                            ["CSA knobs:", f"pro_cp_address={cpaddr} (from PRO_CP_ADDR)", "Server listening on"])
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            text = self.call(DRIVER, "read", {"path": cp["log"]}).get("text", "")
            if text.count("Register CSA") >= len(SNS):
                break
            time.sleep(2)
        else:
            raise RuntimeError("every CSA must register with the dedicated CP")
        shards = ",".join(f"{site_config.host(host)}:{self.a.cn_port}" for host in CNS)
        base = [f"--config={self.a.experiment}/experiment.conf", f"--shards={shards}",
                f"--num_shards={len(CNS)}", "--mode=keyrange", f"--key_space={profile['key_space']}",
                f"--value_size={profile['value_size']}"]
        for i, host in enumerate(CNS):
            args = [self.a.experiment + "/build/serverclient"] + base + [
                f"--port={self.a.cn_port}", f"--db_path={dbprefix}/s{i}", f"--shard_index={i}",
                "--keygroup_aligned_sst=1", "--remote_compaction=1", "--parallel_split_flush=16",
                "--max_subcompactions=8", "--write_buffer_mb=1024", "--max_write_buffer_number=4",
                "--cache_mb=2048", "--trace_compaction=1", f"--trace_csv={directory}/comptrace_s{i}.csv",
                "--trace_phase=1", f"--phase_csv={directory}/migphase_s{i}.csv",
                f"--stats_csv={directory}/kgstats_s{i}.csv", "--stopgo=0"]
            args += [f"--{k}={profile[k]}" for k in ("keygroup_align_groups", "l0_bucket_count", "max_bg_jobs")]
            if profile.get("strict_put_errors"):
                args.append("--strict_put_errors=1")
            spec = self.launch(host, directory, f"srv_s{i}", args,
                               dict(common_env, STORAGE_CP_ADDR=cpaddr, STORAGE_CP_SHARD=i,
                                    SST_CREATION_TRACE=f"{directory}/sst_cn{host}.jsonl",
                                    MIG_WARMUP=0, MIG_CACHE_POLICY="meta", MIG_CACHE_SELECT="off",
                                    MIG_CACHE_PUSH_SRC="arena", MIG_CACHE_ARENA=0,
                                    MIG_MEMTABLE_TRANSPORT="tcp", MIG_CACHE_TRANSPORT="tcp",
                                    MIG_COPY_TRANSPORT="tcp"))
            self.wait_ready(host, self.a.cn_port, spec, ["serverclient (raw-TCP)", "remote compaction ON"])
        if profile.get("initial_state") == "empty":
            # hdfs_fresh ran before the CNs opened these paths. No user data is
            # written before the measurement anchor; random keys may repeat.
            dump(out / "initial_state.json", {
                "initial_state": "empty", "preload_skipped": True,
                "load_trace_gate": "not_applicable_no_preload",
                "fresh_namespace": self.a.namenode + self.a.hdfs_prefix,
                "fresh_namespace_receipt": self.plan["fresh_namespace"],
                "key_distribution": "uniform_with_replacement",
                "migration_enabled": False,
            })
            self.log("preload_skipped", workload=name, initial_state="empty")
        else:
            load = self.launch(DRIVER, directory, "load", [self.a.experiment + "/build/userclient"] + base +
                               ["--phase=load", f"--run_anchor_csv={directory}/load_anchor.csv"], common_env)
            load_result = self.wait_process(DRIVER, load, self.a.load_timeout)
            dump(out / "load_process.json", load_result)
            self.flush(profile, "after_load")
            dump(out / "drain_before.json", self.drain(directory, "before_run"))
            trace_tasks = [(host, "trace_audit", {"path": f"{directory}/sst_{role}{host}.jsonl",
                                                "expected_origin": "flush" if role == "cn" else "compaction",
                                                # LOAD may not trigger any remote compaction.
                                                # Any emitted file must still pass the full audit.
                                                "allow_no_output": role == "csa",
                                                "ownership_protocol": self.plan.get("ownership_protocol", LEGACY),
                                                "require_publication": False})
                           for host, role in TRACE_HOSTS]
            trace_gates = self.batch(trace_tasks)
            if self.plan.get("ownership_protocol") == FINAL:
                index = self.publication_index(directory)
                trace_gates = [apply_publication_gate(gate, index, False) for gate in trace_gates]
            dump(out / "load_trace_gate.json", dict(zip((host for host, _ in TRACE_HOSTS), trace_gates)))
            if not all(gate["valid"] for gate in trace_gates):
                raise RuntimeError("LOAD trace integration gate failed: " + json.dumps(trace_gates))
            cp_text = self.call(DRIVER, "read", {"path": cp["log"], "max_bytes": 50000000}).get("text", "")
            cp_diagnostics = {}
            cp_failures = cp_issues(cp_text, dbprefix, diagnostics=cp_diagnostics)
            dump(out / "load_cp_gate.json", dict(problems=cp_failures, diagnostics=cp_diagnostics))
            if cp_failures:
                raise RuntimeError("LOAD CP integration gate failed: " + json.dumps(cp_failures))
            self.log("load_trace_gate_passed", workload=name,
                     successful_files=[gate["successful_files"] for gate in trace_gates])
        workload_keys = ("workload", "ycsb_dist", "zipf_theta", "key_clusters", "keyrange_num",
                         "put_threads", "put_pipeline", "get_threads", "scan_threads", "target_put_rate",
                         "target_get_rate", "target_scan_rate", "seed", "strict_put_errors")
        runargs = [f"--{key}={profile[key]}" for key in workload_keys if key in profile]
        runargs += ["--phase=run", "--migrate_enable=0", "--scan_max=16", "--read_op=scan",
                    "--shard_affinity=0", f"--run_seconds={self.a.seconds}",
                    f"--out_dir={directory}/client", f"--run_anchor_csv={directory}/run_anchor.csv"]
        self.log("measurement_start", workload=name, seconds=self.a.seconds)
        run = self.launch(DRIVER, directory, "run", [self.a.experiment + "/build/userclient"] + base + runargs,
                          common_env)
        result = self.wait_process(DRIVER, run, self.a.seconds * 2 + 600)
        dump(out / "run_process.json", result)
        self.flush(profile, "after_run")
        dump(out / "drain_after.json", self.wait_cohort(directory, name))
        self.call(DRIVER, "hdfs_logs", {"engine_build": self.plan["engine_builds"][DRIVER],
                                        "directory": directory + "/hdfs_logs",
                                        "uris": [self.a.namenode + dbprefix + f"/s{i}" for i in range(len(CNS))]})
        self.stop_all()
        self.collect(name, directory)
        validation = validate_cell(out)
        dump(out / "validation.json", validation)
        if not validation["valid"]:
            raise RuntimeError("cell validation failed: " + json.dumps(validation))
        analyzer = Path(self.a.experiment) / "run/analyze_sst_latency.py"
        if analyzer.exists():
            subprocess.run([sys.executable, str(analyzer), "--cell", str(out)], check=True)
        (out / "DONE").write_text(str(now_us()) + "\n")
        self.log("cell_complete", workload=name)

    def run(self):
        self.out.mkdir(parents=True, exist_ok=True)
        for marker in ("plan.json", "progress.jsonl", *PROFILES, "CELLS_DONE.json"):
            if (self.out / marker).exists():
                raise RuntimeError("refusing to reuse controller artifacts: " + str(self.out / marker))
        dump(self.out / "plan.json", self.plan)
        tasks = []
        for h in HOSTS:
            exes = []
            ports = []
            if h in CNS:
                exes.append(self.a.experiment + "/build/serverclient")
                ports.append((site_config.host(h), self.a.cn_port))
            if h == DRIVER:
                exes += [self.a.experiment + "/build/userclient", self.plan["engine_builds"][h] + "/procp_server"]
                ports.append((site_config.host(h), self.a.cp_port))
            if h in SNS:
                exes.append(self.plan["engine_builds"][h] + "/csa_server")
                ports.append((site_config.host(h), self.a.csa_port))
            tasks.append((h, "preflight", dict(executables=exes, ports=ports, experiment=self.a.experiment)))
        dump(self.out / "preflight.json", self.batch(tasks))
        reused = []
        if self.a.reuse_nutanix:
            source = Path(self.a.reuse_nutanix)
            original_plan = json.loads((source / "plan.json").read_text())
            if original_plan.get("workload") != "nutanix":
                raise RuntimeError("reuse source is not a Nutanix cell")
            destination = self.out / "nutanix"
            shutil.copytree(source, destination)
            self.collect("nutanix", original_plan["remote_root"] + "/nutanix")
            old_clocks = source / "clock_offsets.json"
            if not old_clocks.exists():
                old_clocks = source.parent / "clock_offsets.json"
            shutil.copy2(old_clocks, destination / "clock_offsets.json")
            validation = validate_cell(destination)
            dump(destination / "validation.json", validation)
            if not validation["valid"]:
                raise RuntimeError("reused Nutanix validation failed: " + json.dumps(validation))
            analyzer = Path(self.a.experiment) / "run/analyze_sst_latency.py"
            subprocess.run([sys.executable, str(analyzer), "--cell", str(destination)], check=True)
            dump(destination / "reused_measurement.json", {
                "source_cell": str(source), "source_plan": original_plan,
                "reason": "RUN birth cohort complete; original pipeline timed out waiting for later background work",
                "revalidated_wall_us": now_us(),
            })
            (destination / "DONE").write_text(str(now_us()) + "\n")
            reused.append("nutanix")
            self.log("cell_reused", workload="nutanix", source=str(source))
        self.plan["fresh_namespace"] = self.call(DRIVER, "hdfs_fresh", dict(
            engine_build=self.plan["engine_builds"][DRIVER],
            uri=self.a.namenode + self.a.hdfs_prefix))
        dump(self.out / "fresh_namespace.json", self.plan["fresh_namespace"])
        dump(self.out / "plan.json", self.plan)
        # Midpoint offset + half-round-trip bounds support multi-host wall-clock selection.
        clocks = []
        for h in HOSTS:
            for _ in range(3):
                before = now_us()
                receipt = self.call(h, "clock", {})
                after = now_us()
                clocks.append(dict(host=h, controller_before_us=before, controller_after_us=after,
                                   remote_wall_us=receipt["wall_us"],
                                   offset_us=receipt["wall_us"]-(before+after)/2,
                                   uncertainty_us=(after-before)/2))
        dump(self.out / "clock_offsets.json", clocks)
        for name in self.a.workloads:
            try:
                self.cell(name)
            except BaseException as exc:
                dump(self.out / "INVALID.json", {"workload": name, "error": repr(exc), "wall_us": now_us()})
                self.stop_all()
                try:
                    self.collect(name, self.a.remote_root + "/" + name)
                except Exception as collection_error:
                    self.log("collection_error", error=repr(collection_error))
                raise
        dump(self.out / "CELLS_DONE.json", {"valid": True, "workloads": reused + self.a.workloads,
                                            "ended_wall_us": now_us()})


def validate_cell(out):
    import importlib.util

    out = Path(out)
    problems = []
    driver = out / ("host" + DRIVER)
    run = (driver / "run.log").read_text(errors="replace")
    cp = (driver / "procp.log").read_text(errors="replace")
    plan = json.loads((out / "plan.json").read_text())
    expected_prefix = plan["hdfs_prefix"] + "/" + plan["workload"]
    cp_diagnostics = {}
    problems.extend(cp_issues(cp, expected_prefix, diagnostics=cp_diagnostics))
    profile = plan.get("profile", {})
    problems.extend(put_integrity_issues(run, profile))
    if profile.get("initial_state") == "empty":
        receipt_path = out / "initial_state.json"
        receipt = json.loads(receipt_path.read_text()) if receipt_path.exists() else {}
        namespace = receipt.get("fresh_namespace", "")
        if (receipt.get("initial_state") != "empty" or receipt.get("preload_skipped") is not True or
                receipt.get("load_trace_gate") != "not_applicable_no_preload" or
                not namespace.endswith(plan["hdfs_prefix"]) or
                receipt.get("fresh_namespace_receipt", {}).get("created") != namespace or
                plan.get("fresh_namespace", {}).get("created") != namespace):
            problems.append("fresh empty-state receipt absent or invalid")
        if (driver / "load.log").exists() or (out / "load_process.json").exists():
            problems.append("empty-start workload unexpectedly executed preload")
    if "[mig]" in run or "ABORTING migration" in run:
        problems.append("migration event present")
    if "empty responses: none" not in run:
        problems.append("empty-response validation absent/failed")
    if "NotifyCreate" not in cp or "RequestDelete" not in cp:
        problems.append("CP must observe both own and release")
    if "NotifyLink" in cp:
        problems.append("unexpected ownership link/migration")
    anchor = driver / "run_anchor.csv"
    start, deadline, shifts = None, None, None
    if not anchor.exists():
        problems.append("missing RUN wall-clock anchors")
    else:
        try:
            start, deadline, _ = run_anchor_window(anchor.read_text())
            shifts = cohort_clock_shifts(out / "clock_offsets.json")
        except (OSError, ValueError, KeyError) as error:
            problems.append("RUN anchor/clock validation failed: " + str(error))
    protocol = plan.get("ownership_protocol", "auto")
    trace_paths = [path for path in sorted(out.rglob("*.jsonl"))
                   if not path.name.endswith(".resources.jsonl")]
    publications = [row for path in trace_paths
                    for row in publication_rows(path, trace_name=str(path.relative_to(out)))]
    for path in trace_paths:
        problems.extend(ownership_rpc_path_issues(path.read_text(), expected_prefix))
    cp_diagnostics["ownership_rpc_scope"] = "all recorded phases, including release and post-deadline"
    problems.extend(cp_issues("", expected_prefix, structured_paths=[
        row[key] for row in publications for key in ("src", "path") if key in row]))
    protocol = protocol_for(publications, protocol)
    publication_index = PublicationIndex(publications)
    if protocol == FINAL:
        expected_state = plan["remote_root"] + "/" + plan["workload"] + "/storage_cp_state"
        state_file = driver / "procp.state.json"
        if not state_file.exists():
            problems.append("missing CP launch state with persistent registry directory")
        else:
            cp_launch = json.loads(state_file.read_text())
            if cp_launch.get("spec", {}).get("env", {}).get("STORAGE_CP_STATE_DIR") != expected_state:
                problems.append("CP persistent state directory differs from the isolated cell")
        if "durable registry READY state_dir=" + expected_state not in cp:
            problems.append("CP durable registry readiness missing")
        if not (driver / "storage_cp_state").is_dir():
            problems.append("CP durable registry artifacts not collected")
    traces = []
    for host, name in ((host, role + host) for host, role in TRACE_HOSTS):
        path = out / ("host" + host) / ("sst_" + name + ".jsonl")
        audit = None
        if not path.exists():
            problems.append("no per-file trace: " + name)
        elif shifts is not None:
            try:
                audit = audit_cohort(path, start, deadline, shifts[host],
                                     ownership_protocol=protocol, require_publication=False)
                if protocol == FINAL:
                    audit = apply_publication_gate(audit, publication_index, True)
                problems.extend(cp_issues("", expected_prefix, structured_paths=[
                    item["path"] for item in audit.get("completed_paths", [])]))
                problems.extend(name + ": " + json.dumps(issue) for issue in audit["issues"])
                if not audit["complete"]:
                    problems.append(name + ": main SST cohort incomplete: " + json.dumps(audit["pending"]))
            except (OSError, ValueError, KeyError) as error:
                problems.append(name + ": finalized trace audit failed: " + str(error))
        traces.append(dict(host=host, audit=audit))
        for log in (out / ("host" + host)).glob("*.log"):
            if protocol == LEGACY and re.search(r"\[storage-cp\][^\n]*FAILED", log.read_text(errors="replace")):
                problems.append("ownership RPC failure in " + str(log))
    analysis = None
    try:
        # Use the official file cohort validator; completed fast files cannot
        # silently replace unfinished main files in the CDF denominator.
        spec = importlib.util.spec_from_file_location("sst_latency_analysis",
                                                     Path(__file__).with_name("analyze_sst_latency.py"))
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        analysis, _ = module.analyze_cell(out)
        if not analysis["valid"]:
            problems.extend("primary analyzer: " + json.dumps(issue) for issue in analysis["issues"])
        counted = sum(trace["audit"]["successful_files"] for trace in traces if trace["audit"])
        if analysis["groups"]["combined"]["sst_ms"]["n"] != counted:
            problems.append("cohort gate and primary analyzer file counts differ")
    except (OSError, ValueError, KeyError) as error:
        problems.append("primary analyzer failed: " + str(error))
    return {"valid": not problems, "problems": problems, "traces": traces,
            "cp_log_diagnostics": cp_diagnostics,
            "migration_enabled": False, "ownership_enabled": True,
            "completion_rule": "RUN birth cohort complete; later unfinished outputs are diagnostics",
            "primary_analysis_valid": analysis["valid"] if analysis else False}


def parse_args():
    root = site_config.NODE_ROOT
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--experiment", default=str(root / "sst_latency_1004/experiment"))
    parser.add_argument("--engine-build", default=str(root / "sst_latency_1004/engine/build"))
    parser.add_argument("--engine-build-map", default="{}", help="JSON object of host suffix to absolute build path")
    parser.add_argument("--output", default=str(root / "exp_out/sst_latency_1004_1"))
    parser.add_argument("--remote-root", default=str(root / "sst_latency_runs/1004_1"))
    parser.add_argument("--hdfs-prefix", default="/sst_latency_1004_1")
    parser.add_argument("--namenode", default=site_config.NAMENODE_URI)
    parser.add_argument("--seconds", type=int, default=600)
    parser.add_argument("--workloads", nargs="+", choices=tuple(PROFILES),
                        default=list(DEFAULT_WORKLOADS))
    parser.add_argument("--fillrandom-put-threads", type=int, default=64)
    parser.add_argument("--fillrandom-put-pipeline", type=int, default=32)
    parser.add_argument("--fillrandom-seed", type=int, default=42)
    parser.add_argument("--reuse-nutanix", help="revalidate and collect a completed Nutanix RUN from an earlier cell")
    parser.add_argument("--load-timeout", type=int, default=3600)
    parser.add_argument("--drain-timeout", type=int, default=7200)
    parser.add_argument("--cohort-drain-timeout", type=int, default=1200,
                        help="wait for SSTs opened during RUN, including completions after its deadline")
    parser.add_argument("--cn-port", type=int, default=51051)
    parser.add_argument("--ownership-protocol", choices=(LEGACY, FINAL), default=FINAL)
    parser.add_argument("--cp-port", type=int, default=18120)
    parser.add_argument("--csa-port", type=int, default=18010)
    parser.add_argument("--ssh-config", default=str(site_config.SSH_CONFIG))
    parser.add_argument("--known-hosts", default=str(root / "known_hosts"),
                        help="pinned known_hosts file of the nodes; empty: the ssh configuration's")
    parser.add_argument("--control-dir", default=str(root / "sst_latency_ssh"))
    parser.add_argument("--plan", action="store_true", help="print exact plan, no remote calls or mutations")
    args = parser.parse_args()
    if not re.fullmatch(r"/sst_latency_[A-Za-z0-9_-]+", args.hdfs_prefix):
        parser.error("HDFS prefix must be a fresh /sst_latency_<run> namespace")
    for path in (args.experiment, args.engine_build, args.output, args.remote_root, args.control_dir):
        if not re.fullmatch(r"/[A-Za-z0-9_./-]+", path):
            parser.error("use absolute paths without whitespace or shell syntax")
    if min(args.seconds, args.drain_timeout, args.cohort_drain_timeout, args.load_timeout) <= 0:
        parser.error("seconds and all timeout values must be positive")
    if not 1 <= args.fillrandom_put_threads <= 256 or not 1 <= args.fillrandom_put_pipeline <= 256:
        parser.error("FillRandom threads and pipeline must each be in 1..256")
    if not 0 <= args.fillrandom_seed < 2 ** 64:
        parser.error("FillRandom seed must be an unsigned 64-bit integer")
    if "fillrandom" in args.workloads and args.ownership_protocol != FINAL:
        parser.error("FillRandom requires the final-path ownership protocol")
    if len(args.workloads) != len(set(args.workloads)):
        parser.error("workloads cannot contain duplicates")
    if args.reuse_nutanix:
        if "nutanix" in args.workloads:
            parser.error("reused Nutanix cannot also be executed")
        if not re.fullmatch(re.escape(str(root / "exp_out")) + r"/sst_latency_[A-Za-z0-9_-]+/nutanix",
                            args.reuse_nutanix):
            parser.error("reuse-nutanix must be an existing SST experiment Nutanix cell")
    return args


def main():
    if len(sys.argv) > 1 and sys.argv[1] == "_child":
        child(json.loads(base64.urlsafe_b64decode(sys.argv[2])))
        return
    if len(sys.argv) > 1 and sys.argv[1] == "_remote":
        print(json.dumps(remote(sys.argv[2], json.loads(base64.urlsafe_b64decode(sys.argv[3])))))
        return
    args = parse_args()
    builds = dict.fromkeys(HOSTS, args.engine_build)
    builds.update(json.loads(args.engine_build_map))
    plan = dict(workloads=profiles_for(args), seconds=args.seconds, drain_timeout_seconds=args.drain_timeout,
                cohort_drain_timeout_seconds=args.cohort_drain_timeout,
                load_timeout_seconds=args.load_timeout, migration_enabled=False,
                executed_workloads=args.workloads, reused_nutanix=args.reuse_nutanix,
                ownership_enabled=True, ownership_protocol=args.ownership_protocol,
                storage_cp_state_dirs={name: args.remote_root + "/" + name + "/storage_cp_state"
                                       for name in args.workloads},
                remote_compaction=True, engine_builds=builds,
                engine_common=dict(cache_mb=2048, write_buffer_mb=1024, max_write_buffer_number=4,
                                   parallel_split_flush=16, max_subcompactions=8, csa_tasks=16,
                                   migration_env=dict(MIG_WARMUP=0, MIG_CACHE_POLICY="meta",
                                                      MIG_CACHE_SELECT="off", MIG_CACHE_PUSH_SRC="arena",
                                                      MIG_CACHE_ARENA=0, MIG_MEMTABLE_TRANSPORT="tcp",
                                                      MIG_CACHE_TRANSPORT="tcp", MIG_COPY_TRANSPORT="tcp")),
                cp=f"{site_config.host(DRIVER)}:{args.cp_port}", cn_port=args.cn_port, csa_port=args.csa_port,
                hdfs_prefix=args.hdfs_prefix, output=args.output, remote_root=args.remote_root,
                experiment=args.experiment,
                sample_rule="Primary CDF cohort: successful nonempty SST opened during the RUN window; closes after its deadline are retained through post-run drain. LOAD/drain traces retained separately.")
    if args.plan:
        print(json.dumps(plan, indent=2))
        return
    site_config.require()
    try:
        Runner(args, plan).run()
    except BaseException as exc:
        dump(Path(args.output) / "CONTROLLER_FAILED.json", {"error": repr(exc), "wall_us": now_us()})
        raise


if __name__ == "__main__":
    main()
