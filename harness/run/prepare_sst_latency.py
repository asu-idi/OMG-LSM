#!/usr/bin/env python3
"""Detached pipeline on compute node A: Git deployment, isolated builds, workloads, plots.

The default and --plan-only modes print a plan without changing any files. Pass
--execute only from a detached launcher on compute node A (OMG_CN_A of cluster.env).
Every node clones --engine-repo and --experiment-repo (default: OMG_ENGINE_SRC and
OMG_HARNESS_DIR, the node's own checkouts) at the exact requested revisions.
Existing deployment checkouts must already be clean and at the exact requested
revision; they are never reset.
"""

import argparse
from concurrent.futures import ThreadPoolExecutor
import datetime
import hashlib
import json
import os
import re
from pathlib import Path
import shlex
import subprocess
import sys
import time

import site_config
from sst_cluster_idle import IDLE_CODE


NODES = site_config.ALL_NODES
BRANCH = "main"
# ROOT/<name> is a clone of the repository holding that source; the tree used is
# the clone's subdirectory matching the source's place in its repository.
REPOSITORY_NAMES = ("engine", "experiment")


SYNC_CODE = r'''
import json, os, pathlib, subprocess, sys
a = json.loads(sys.argv[1])
root = pathlib.Path(a["root"])
if root.is_symlink():
    raise RuntimeError("deployment root cannot be a symlink")
root.mkdir(parents=True, exist_ok=True)
env = os.environ.copy()
env["GIT_TERMINAL_PROMPT"] = "0"
try:  # node-local scratch (cluster.env); a node that cannot use it keeps its default TMPDIR
    pathlib.Path(a["tmpdir"]).mkdir(parents=True, exist_ok=True)
    if os.access(a["tmpdir"], os.W_OK):
        env["TMPDIR"] = a["tmpdir"]
except OSError:
    pass
def git(*args):
    return subprocess.check_output(["git", *args], text=True, env=env).strip()
result = {}
for name, url in a["repositories"].items():
    p = root / name
    expected = a["revisions"][name]
    existed = p.exists()
    if existed:
        if p.is_symlink() or not (p / ".git").exists():
            raise RuntimeError(str(p) + " exists but is not a dedicated Git clone")
        actual = git("-C", str(p), "rev-parse", "HEAD")
        if actual != expected:
            raise RuntimeError(str(p) + " has a different HEAD; refusing to reset " + actual)
        if git("-C", str(p), "status", "--porcelain", "--untracked-files=no"):
            raise RuntimeError(str(p) + " contains tracked changes")
        if git("-C", str(p), "remote", "get-url", "origin") != url:
            raise RuntimeError(str(p) + " has an unexpected origin")
    else:
        git("clone", "--no-checkout", "--single-branch", "--branch", a["branches"][name], "--", url, str(p))
    git("-C", str(p), "fetch", "--no-tags", "origin", a["branches"][name])
    git("-C", str(p), "cat-file", "-e", expected + "^{commit}")
    git("-C", str(p), "merge-base", "--is-ancestor", expected, "FETCH_HEAD")
    if not existed:
        git("-C", str(p), "checkout", "--detach", expected)
    if git("-C", str(p), "rev-parse", "HEAD") != expected:
        raise RuntimeError("post-sync revision mismatch")
    if git("-C", str(p), "status", "--porcelain", "--untracked-files=no"):
        raise RuntimeError("post-sync tracked changes")
    tree = p / a["subdirectories"][name]
    if not tree.is_dir():
        raise RuntimeError(str(tree) + " is missing in the clone")
    result[name] = {"revision": expected, "path": str(p), "tree": str(tree), "source": url,
                    "new_clone": not existed, "tmpdir": env.get("TMPDIR")}
print(json.dumps(result))
'''


LAUNCH_CODE = r'''
import json, os, pathlib, subprocess, sys, time
a = json.loads(sys.argv[1]); root = pathlib.Path(a["root"])
pid_file = root / "build.pid"
if pid_file.exists():
    old_pid = int(pid_file.read_text().strip())
    proc = pathlib.Path("/proc") / str(old_pid) / "cmdline"
    if proc.exists() and b"build_sst_latency_node.py" in proc.read_bytes():
        raise RuntimeError("this deployment already has a live node build: " + str(old_pid))
command = ["setsid", "nohup", "python3",
           str(root / "experiment" / a["experiment_subdir"] / "run/build_sst_latency_node.py"),
           "--node", a["node"], "--root", str(root),
           "--engine-revision", a["engine_revision"],
           "--experiment-revision", a["experiment_revision"],
           "--engine-subdir", a["engine_subdir"], "--experiment-subdir", a["experiment_subdir"]]
with (root / "build.log").open("ab", buffering=0) as log:
    p = subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=log,
                         stderr=subprocess.STDOUT, close_fds=True, cwd=str(root))
pid_file.write_text(str(p.pid) + "\n")
result = {"pid": p.pid, "launched_at_ns": time.time_ns(), "command": command,
          "log": str(root / "build.log"), "status_path": str(root / "build_status.json")}
(root / "build_launch.json").write_text(json.dumps(result, indent=2) + "\n")
print(json.dumps(result))
'''


STATUS_CODE = r'''
import json, os, pathlib, sys
a = json.loads(sys.argv[1]); p = pathlib.Path(a["root"]) / "build_status.json"
status = json.loads(p.read_text()) if p.exists() else None
try:
    os.kill(a["pid"], 0)
    alive = True
except ProcessLookupError:
    alive = False
print(json.dumps({"status": status, "alive": alive}))
'''


def now():
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


def sha(value):
    if len(value) != 40 or any(c not in "0123456789abcdef" for c in value):
        raise argparse.ArgumentTypeError("expected a full lowercase Git SHA-1")
    return value


def save(path, value):
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, indent=2) + "\n")
    temporary.replace(path)


def branches_for(args):
    return {name: getattr(args, name + "_branch", None) or getattr(args, "source_branch", BRANCH)
            for name in REPOSITORY_NAMES}


def sources(args):
    """name -> (clone source, subdirectory of the tree), resolved from --engine-repo/--experiment-repo."""
    return getattr(args, "sources", {})


def subdirs(args):
    return {name: sources(args).get(name, ("", ""))[1] for name in REPOSITORY_NAMES}


def trees(args):
    return {name: args.root / name / subdir for name, subdir in subdirs(args).items()}


def subdir_options(args):
    return ["--engine-subdir", subdirs(args)["engine"], "--experiment-subdir", subdirs(args)["experiment"]]


def selected_workloads(args):
    return (["nutanix"] if args.reuse_nutanix else []) + list(args.workloads)


def ssh_control_dir(root):
    # OpenSSH adds a dot and 16 random bytes while binding ControlPath. Linux's
    # sockaddr_un limit is 108 bytes including NUL; long experiment names made
    # ROOT/ssh-control/%C fail before the first remote command. A run-specific,
    # fixed-length sibling directory keeps %C and its temporary suffix bounded.
    tag = hashlib.sha256(str(root).encode()).hexdigest()[:12]
    return site_config.NODE_ROOT / (".sstssh-" + tag)


def control_socket_fits(directory):
    """%C is 40 hex digits; while binding, OpenSSH appends "." and 16 random characters."""
    return len((str(directory / ("0" * 40)) + "." + "0" * 16).encode()) + 1 < 108


def controller_command(args):
    mapping = {node: str(args.root / "build") for node in NODES}
    tag = args.output.name
    experiment = trees(args)["experiment"]
    command = [
        "python3", str(experiment / "run/sst_latency.py"),
        "--experiment", str(experiment),
        "--engine-build", str(args.root / "build"),
        "--engine-build-map", json.dumps(mapping, separators=(",", ":")),
        "--output", str(args.output),
        "--remote-root", str(site_config.NODE_ROOT / "sst_latency_runs" / tag),
        "--hdfs-prefix", "/" + tag,
        "--seconds", str(args.seconds),
        "--ownership-protocol", getattr(args, "ownership_protocol", "final_path_batch"),
        "--drain-timeout", str(args.drain_timeout),
        "--cohort-drain-timeout", str(args.cohort_drain_timeout),
        "--ssh-config", str(args.ssh_config),
        "--known-hosts", str(args.known_hosts),
        "--control-dir", str(ssh_control_dir(args.root)),
    ]
    command += ["--workloads", *args.workloads]
    for option, default in (("put_threads", 64), ("put_pipeline", 32), ("seed", 42)):
        command += ["--fillrandom-" + option.replace("_", "-"),
                    str(getattr(args, "fillrandom_" + option, default))]
    if args.reuse_nutanix:
        command += ["--reuse-nutanix", str(args.reuse_nutanix)]
    return command


def plan(args):
    return {
        "root": str(args.root), "output": str(args.output), "nodes": list(NODES),
        "ssh_control_dir": str(ssh_control_dir(args.root)),
        "idle_policy": "wait for all-node DB workloads and their drivers before preparation and measurement",
        "ownership_protocol": getattr(args, "ownership_protocol", "final_path_batch"),
        "storage_cp_state_policy": "fresh persistent STATE_DIR below each remote workload cell; never shared or removed",
        "source_branches": branches_for(args),
        "repositories": {name: source for name, (source, _) in sources(args).items()},
        "trees": {name: str(path) for name, path in trees(args).items()},
        "selected_workloads": selected_workloads(args),
        "comparison_baseline": str(args.comparison_baseline) if getattr(args, "comparison_baseline", None) else None,
        "verify_ownership_before_run": getattr(args, "verify_ownership_before_run", False),
        "revisions": {"engine": args.engine_revision, "experiment": args.experiment_revision},
        "build_timeout_seconds": args.build_timeout,
        "drain_timeout_seconds": args.drain_timeout,
        "cohort_drain_timeout_seconds": args.cohort_drain_timeout,
        "build_jobs_per_node": 32, "shared_linker": "gold",
        "build_status": {n: str(args.root / "build_status.json") for n in NODES},
        "stages": (["wait_for_cluster_idle", "sync_exact_git_revisions"] +
                   (["verify_ownership_debug_cn_a"] if getattr(args, "verify_ownership_before_run", False) else []) +
                   ["launch_detached_node_builds", "prepare_plot_dependencies", "wait_for_all_builds",
                    "wait_for_cluster_idle", "execute_selected_workloads", "validate_and_plot", "write_DONE"]),
        "controller_command": controller_command(args),
        "analysis_command": ["ANALYSIS_PYTHON", str(trees(args)["experiment"] / "run/analyze_sst_latency.py"),
                             "--root", str(args.output)],
        "analysis_dependency_if_missing": "matplotlib==3.8.4 in ROOT/analysis_venv",
        "ssh_config": str(args.ssh_config), "known_hosts": str(args.known_hosts),
        "source_policy": "Git only; existing mismatching or dirty checkouts are rejected",
    }


class Pipeline:
    def __init__(self, args):
        self.args = args
        self.started = time.monotonic()
        self.state = {"state": "running", "stage": "starting", "pid": os.getpid(),
                      "started_at": now(), "plan": plan(args)}

    def update(self, stage, **fields):
        self.state.update(fields)
        self.state.update({"stage": stage, "updated_at": now(),
                           "elapsed_seconds": time.monotonic() - self.started})
        save(self.args.output / "pipeline_state.json", self.state)
        print(json.dumps({"time": now(), "stage": stage, **fields}), flush=True)

    def remote(self, node, code, payload, timeout=180):
        command = ["python3", "-c", code, json.dumps(payload, separators=(",", ":"))]
        if node != site_config.CN_A:  # this pipeline itself runs on compute node A
            command = [
                "ssh", "-F", str(self.args.ssh_config), "-o", "BatchMode=yes",
                "-o", "ConnectTimeout=20", "-o", "StrictHostKeyChecking=yes",
                "-o", "UserKnownHostsFile=" + str(self.args.known_hosts),
                "-o", "ControlMaster=auto", "-o", "ControlPersist=600",
                "-o", "ControlPath=" + str(ssh_control_dir(self.args.root) / "%C"),
                site_config.host(node), shlex.join(site_config.remote_command(command)),
            ]
        result = subprocess.run(command, text=True, stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE, timeout=timeout)
        # Retain clone/build-launch/SSH diagnostics even if the remote action fails.
        with (self.args.output / ("node" + node + ".log")).open("a") as log:
            log.write(f"\n[{now()}] rc={result.returncode}\n")
            log.write(result.stdout)
            log.write(result.stderr)
        if result.returncode:
            raise RuntimeError(f"node {node} remote step exited {result.returncode}: "
                               + result.stderr[-3000:])
        lines = [line for line in result.stdout.splitlines() if line.strip()]
        return json.loads(lines[-1])

    def parallel(self, function):
        with ThreadPoolExecutor(max_workers=len(NODES)) as pool:
            futures = {node: pool.submit(function, node) for node in NODES}
            return {node: future.result() for node, future in futures.items()}

    def sync(self, node):
        return self.remote(node, SYNC_CODE, {
            "root": str(self.args.root), "node": node, "branches": branches_for(self.args),
            "repositories": {name: source for name, (source, _) in sources(self.args).items()},
            "subdirectories": subdirs(self.args), "tmpdir": str(site_config.LOCAL_TMP),
            "revisions": {"engine": self.args.engine_revision,
                          "experiment": self.args.experiment_revision},
        }, timeout=900)

    def launch(self, node):
        result = self.remote(node, LAUNCH_CODE, {
            "root": str(self.args.root), "node": node,
            "engine_revision": self.args.engine_revision,
            "experiment_revision": self.args.experiment_revision,
            "engine_subdir": subdirs(self.args)["engine"], "experiment_subdir": subdirs(self.args)["experiment"],
        })
        save(self.args.output / "builds" / (node + ".launch.json"), result)
        return result

    def wait_builds(self, launches):
        deadline = self.build_started + self.args.build_timeout
        while True:
            statuses = self.parallel(lambda node: self.remote(node, STATUS_CODE, {
                "root": str(self.args.root), "pid": launches[node]["pid"],
            }))
            ready = []
            for node, result in statuses.items():
                status = result["status"]
                current = status is not None and status.get("pid") == launches[node]["pid"]
                save(self.args.output / "builds" / (node + ".json"), result)
                if current:
                    if status["state"] == "failed":
                        raise RuntimeError(f"node {node} build failed: {status.get('error')}")
                    if status["state"] == "ready":
                        if (status.get("engine_revision") != self.args.engine_revision or
                                status.get("experiment_revision") != self.args.experiment_revision):
                            raise RuntimeError(f"node {node} ready revision mismatch")
                        ready.append(node)
                        continue
                if not result["alive"]:
                    raise RuntimeError(f"node {node} builder exited without a current ready status")
            self.update("building", ready_nodes=ready)
            if len(ready) == len(NODES):
                return
            if time.monotonic() >= deadline:
                raise TimeoutError(f"builds did not finish within {self.args.build_timeout} seconds")
            time.sleep(30)

    def command(self, command, log_name, env=None, timeout=None):
        print("RUN " + shlex.join([str(x) for x in command]), flush=True)
        with (self.args.output / log_name).open("a") as log:
            subprocess.run(command, check=True, stdout=log, stderr=subprocess.STDOUT,
                           env=env, cwd=str(self.args.root), timeout=timeout)

    def analysis_python(self):
        env = os.environ.copy()
        site_config.LOCAL_TMP.mkdir(parents=True, exist_ok=True)
        env.update({"TMPDIR": str(site_config.LOCAL_TMP),
                    "MPLCONFIGDIR": str(self.args.root / "mpl-cache"),
                    "PIP_CACHE_DIR": str(self.args.root / "pip-cache")})
        probe = subprocess.run(["python3", "-c", "import matplotlib"],
                               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, env=env, timeout=30)
        if probe.returncode == 0:
            return "python3", env
        venv = self.args.root / "analysis_venv"
        if not (venv / "bin/python").exists():
            self.command(["python3", "-m", "venv", "--system-site-packages", str(venv)],
                         "dependencies.log", env, timeout=120)
        executable = str(venv / "bin/python")
        probe = subprocess.run([executable, "-c", "import matplotlib"],
                               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, env=env, timeout=30)
        if probe.returncode:
            self.command([executable, "-m", "pip", "install", "--disable-pip-version-check",
                          "matplotlib==3.8.4"], "dependencies.log", env, timeout=600)
        self.command([executable, "-c", "import matplotlib; print(matplotlib.__version__)"],
                     "dependencies.log", env, timeout=30)
        return executable, env

    def verify_ownership(self):
        self.update("verify_ownership_debug_cn_a")
        status_path = self.args.root / "verify_status.json"
        self.command([
            "python3", str(trees(self.args)["experiment"] / "run/build_sst_latency_node.py"),
            "--node", site_config.CN_A, "--root", str(self.args.root),
            "--engine-revision", self.args.engine_revision,
            "--experiment-revision", self.args.experiment_revision, *subdir_options(self.args),
            "--verify-ownership", "--wait-for-idle", "--status-path", str(status_path),
        ], "ownership_verification.log")
        status = json.loads(status_path.read_text())
        if (status.get("state") != "ready" or status.get("node") != site_config.CN_A or
                status.get("engine_revision") != self.args.engine_revision or
                status.get("experiment_revision") != self.args.experiment_revision):
            raise RuntimeError("ownership Debug verification did not produce a matching ready receipt")
        save(self.args.output / "ownership_verification.json", status)

    def wait_for_cluster_idle(self):
        while True:
            snapshots = self.parallel(lambda node: self.remote(node, IDLE_CODE, {
                "exclude_pids": [os.getpid()] if node == site_config.CN_A else [],
            }, timeout=60))
            blockers = {node: rows for node, rows in snapshots.items() if rows}
            if not blockers:
                self.update("cluster_idle", blocking_processes={})
                return
            self.update("waiting_for_cluster_idle", blocking_processes=blockers)
            time.sleep(60)

    def execute(self):
        self.wait_for_cluster_idle()
        self.update("syncing")
        syncs = self.parallel(self.sync)
        save(self.args.output / "source_revisions.json", syncs)
        if getattr(self.args, "verify_ownership_before_run", False):
            self.verify_ownership()
        self.update("launching_builds")
        self.build_started = time.monotonic()
        launches = self.parallel(self.launch)
        self.update("plot_dependencies", build_pids={n: x["pid"] for n, x in launches.items()})
        analysis_python, analysis_env = self.analysis_python()
        self.wait_builds(launches)
        self.wait_for_cluster_idle()
        self.update("workloads")
        self.command(controller_command(self.args), "controller.log")
        cells = json.loads((self.args.output / "CELLS_DONE.json").read_text())
        expected = selected_workloads(self.args)
        if not cells.get("valid") or sorted(cells.get("workloads", [])) != sorted(expected):
            raise RuntimeError("controller completion manifest does not validate exactly the selected workloads")
        self.update("analysis")
        experiment = trees(self.args)["experiment"]
        self.command([analysis_python, str(experiment / "run/analyze_sst_latency.py"),
                      "--root", str(self.args.output)], "analysis.log", analysis_env)
        summary = json.loads((self.args.output / "sst_summary.json").read_text())
        for workload in expected:
            if not summary.get(workload, {}).get("valid"):
                raise RuntimeError(f"root analysis did not validate {workload}")
        for category in ("flush", "compaction", "combined"):
            for extension in ("png", "pdf"):
                figure = self.args.output / f"sst_creation_cdf_{category}.{extension}"
                if not figure.is_file() or figure.stat().st_size == 0:
                    raise RuntimeError(f"missing requested plot: {figure}")
        if getattr(self.args, "comparison_baseline", None):
            self.update("comparison_plots")
            self.command([analysis_python, str(experiment / "run/plot_ownership_workloads.py"),
                          "--root", str(self.args.output),
                          "--baseline", str(self.args.comparison_baseline)],
                         "comparison_plots.log", analysis_env)
            for extension in ("png", "pdf"):
                figure = self.args.output / f"ownership_rpc_rate.{extension}"
                if not figure.is_file() or figure.stat().st_size == 0:
                    raise RuntimeError(f"missing requested comparison plot: {figure}")
        self.update("complete", state="complete", finished_at=now())
        save(self.args.output / "DONE", {"completed_at": now(),
             "engine_revision": self.args.engine_revision,
             "experiment_revision": self.args.experiment_revision,
             "elapsed_seconds": time.monotonic() - self.started})


def main():
    node_root = site_config.NODE_ROOT
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=node_root / "sst_latency_1004")
    parser.add_argument("--output", type=Path, default=node_root / "exp_out/sst_latency_1004_1")
    parser.add_argument("--engine-revision", type=sha, required=True)
    parser.add_argument("--experiment-revision", type=sha, required=True)
    parser.add_argument("--engine-repo", default=str(site_config.ENGINE_SRC),
                        help="engine source every node clones: a local checkout, or a directory inside one "
                             "(its repository is cloned and the tree is the same subdirectory), or a Git URL "
                             "of a repository whose root is the tree; default OMG_ENGINE_SRC")
    parser.add_argument("--experiment-repo", default=str(site_config.HARNESS_DIR),
                        help="harness source every node clones, like --engine-repo; default OMG_HARNESS_DIR")
    parser.add_argument("--source-branch", default=BRANCH)
    parser.add_argument("--engine-branch")
    parser.add_argument("--experiment-branch")
    parser.add_argument("--verify-ownership-before-run", action="store_true",
                        help="require Debug ownership tests on compute node A before release builds "
                             "and workload execution")
    parser.add_argument("--comparison-baseline", type=Path,
                        help="completed historical result root for Nutanix/MixGraph comparison plots")
    parser.add_argument("--fillrandom-put-threads", type=int, default=64)
    parser.add_argument("--fillrandom-put-pipeline", type=int, default=32)
    parser.add_argument("--fillrandom-seed", type=int, default=42)
    parser.add_argument("--ssh-config", type=Path, default=site_config.SSH_CONFIG)
    parser.add_argument("--known-hosts", type=Path, default=node_root / "known_hosts",
                        help="pinned known_hosts file of the nodes' data-network addresses")
    parser.add_argument("--seconds", type=int, default=600)
    parser.add_argument("--ownership-protocol", choices=("own_at_open", "final_path_batch"),
                        default="final_path_batch")
    parser.add_argument("--workloads", nargs="+", choices=("nutanix", "mixgraph", "fillrandom"),
                        default=["nutanix", "mixgraph"])
    parser.add_argument("--reuse-nutanix", type=Path,
                        help="revalidate and reuse a measured Nutanix cell while executing only MixGraph")
    parser.add_argument("--drain-timeout", type=int, default=7200,
                        help="maximum background drain before RUN")
    parser.add_argument("--cohort-drain-timeout", type=int, default=1200,
                        help="maximum wait for files opened during RUN to complete")
    parser.add_argument("--build-timeout", type=int, default=3600)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--plan-only", action="store_true")
    modes.add_argument("--execute", action="store_true")
    args = parser.parse_args()
    if min(args.seconds, args.build_timeout, args.drain_timeout, args.cohort_drain_timeout) <= 0:
        parser.error("--seconds and all timeout values must be positive")
    for branch in branches_for(args).values():
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_./-]*", branch) or ".." in branch:
            parser.error("source branches must be ordinary branch names")
    if any(not location or location.startswith("-") for location in (args.engine_repo, args.experiment_repo)):
        parser.error("--engine-repo and --experiment-repo must be a path or a Git URL")
    args.sources = {name: site_config.source_layout(getattr(args, name + "_repo")) for name in REPOSITORY_NAMES}
    if not 1 <= args.fillrandom_put_threads <= 256 or not 1 <= args.fillrandom_put_pipeline <= 256:
        parser.error("FillRandom threads and pipeline must each be in 1..256")
    if not 0 <= args.fillrandom_seed < 2 ** 64:
        parser.error("FillRandom seed must be an unsigned 64-bit integer")
    if "fillrandom" in args.workloads and args.ownership_protocol != "final_path_batch":
        parser.error("FillRandom requires the final-path ownership protocol")
    if args.comparison_baseline and ("fillrandom" not in args.workloads or
            args.comparison_baseline.parent != node_root / "exp_out" or
            not args.comparison_baseline.name.startswith("sst_latency_")):
        parser.error(f"comparison baseline requires FillRandom and a {node_root}/exp_out/sst_latency_<run> root")
    if len(args.workloads) != len(set(args.workloads)):
        parser.error("workloads cannot contain duplicates")
    if args.reuse_nutanix and args.workloads != ["mixgraph"]:
        parser.error("--reuse-nutanix requires --workloads mixgraph")
    if args.root.parent != node_root or not args.root.name.startswith("sst_latency_"):
        parser.error(f"--root must be {node_root}/sst_latency_<run>")
    if args.output.parent != node_root / "exp_out" or not args.output.name.startswith("sst_latency_"):
        parser.error(f"--output must be {node_root}/exp_out/sst_latency_<run>")
    if not control_socket_fits(ssh_control_dir(args.root)):
        parser.error(f"OMG_NODE_ROOT {node_root} is too long for an ssh ControlPath socket below it")
    if not args.execute:
        print(json.dumps(plan(args), indent=2))
        return 0
    site_config.require()
    if not site_config.is_this_node(site_config.CN_A):
        parser.error(f"--execute must run detached on compute node A ({site_config.host(site_config.CN_A)})")
    # The controller, builders and helpers run from the deployment clones, which hold no cluster.env.
    site_config.export_to_children()
    if not args.ssh_config.is_file() or not args.known_hosts.is_file():
        parser.error("SSH config and pinned known-hosts file are required")
    if (args.output / "DONE").exists():
        parser.error("completed output exists; choose a new output directory")
    if args.output.is_symlink() or args.root.is_symlink():
        parser.error("deployment/output paths cannot be symlinks")
    args.root.mkdir(parents=True, exist_ok=True)
    args.output.mkdir(parents=True, exist_ok=True)
    (args.output / "builds").mkdir(exist_ok=True)
    sockets = ssh_control_dir(args.root)
    sockets.mkdir(mode=0o700, exist_ok=True)
    sockets.chmod(0o700)
    lock = args.root / "pipeline.lock"
    try:
        descriptor = os.open(str(lock), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    except FileExistsError:
        parser.error("pipeline.lock already exists; inspect the previous process before retrying")
    with os.fdopen(descriptor, "w") as handle:
        handle.write(str(os.getpid()) + "\n")
    (args.root / "pipeline.pid").write_text(str(os.getpid()) + "\n")
    (args.output / "pipeline.pid").write_text(str(os.getpid()) + "\n")
    save(args.output / "pipeline_plan.json", plan(args))
    pipeline = Pipeline(args)
    try:
        pipeline.execute()
    except BaseException as error:
        pipeline.update(pipeline.state["stage"], state="failed", error=str(error), finished_at=now())
        raise
    finally:
        lock.unlink()
    return 0


if __name__ == "__main__":
    sys.exit(main())
