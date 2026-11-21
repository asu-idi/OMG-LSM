#!/usr/bin/env python3
"""Plan, launch detached, or inspect the isolated ownership validation on compute node A.

Git deployment is performed separately. No workload is stopped and no other node
is touched. The detached builder waits while serverclient/userclient is active.
Compute node A and the node root come from cluster.env (run/site_config.py).
"""
import argparse
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys

from build_sst_latency_node import add_subdir_arguments, resolve_subdirs, revision
import site_config


def experiment_tree(args):
    return args.root / "experiment" / getattr(args, "experiment_subdir", "")


def command(args):
    result = ["setsid", "nohup", "python3", str(experiment_tree(args) / "run/build_sst_latency_node.py"),
            "--node", site_config.CN_A, "--root", str(args.root), "--engine-revision", args.engine_revision,
            "--experiment-revision", args.experiment_revision,
            "--engine-subdir", getattr(args, "engine_subdir", ""),
            "--experiment-subdir", getattr(args, "experiment_subdir", ""), "--verify-ownership", "--wait-for-idle",
            "--status-path", str(args.root / "verify_status.json")]
    if getattr(args, "promote_main", False):
        result.append("--promote-main")
    return result


def main():
    node_root = site_config.NODE_ROOT
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=node_root / "ownership_publish_1004")
    parser.add_argument("--engine-revision", type=revision)
    parser.add_argument("--experiment-revision", type=revision)
    add_subdir_arguments(parser)
    parser.add_argument("--promote-main", action="store_true",
                        help="after successful verification, promote both exact refs to main")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--execute", action="store_true")
    mode.add_argument("--check", action="store_true")
    args = parser.parse_args()
    if args.root.parent != node_root or not args.root.name.startswith("ownership_publish_"):
        parser.error(f"--root must be {node_root}/ownership_publish_<run>")
    if args.check:
        for name in ("verify_launch.json", "verify_status.json", "promotion_status.json"):
            path = args.root / name
            print(json.dumps({"file": str(path), "value": json.loads(path.read_text()) if path.exists() else None}))
        return 0
    if not args.engine_revision or not args.experiment_revision:
        parser.error("exact engine and experiment revisions are required")
    resolve_subdirs(args)
    plan = {"command": command(args), "log": str(args.root / "verify.log"),
            "status": str(args.root / "verify_status.json"), "build": str(args.root / "build_debug"),
            "idle_gate": "all serverclient/userclient processes on compute node A; recheck every 60 seconds",
            "check": f"python3 {experiment_tree(args)}/run/launch_ownership_verify.py --root {args.root} --check"}
    if not args.execute:
        print(json.dumps(plan, indent=2))
        return 0
    site_config.require()
    if not site_config.is_this_node(site_config.CN_A):
        parser.error(f"--execute is allowed only on compute node A ({site_config.host(site_config.CN_A)})")
    if (args.root.is_symlink() or not (args.root / "engine/.git").exists() or
            not (args.root / "experiment/.git").exists() or
            not (experiment_tree(args) / "run/build_sst_latency_node.py").is_file()):
        parser.error("dedicated Git source checkouts must already exist")
    # The builder runs from the deployment clone, which holds no cluster.env.
    site_config.export_to_children()
    launch_path = args.root / "verify_launch.json"
    with (args.root / "verify_launch.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if launch_path.exists():
            previous = json.loads(launch_path.read_text())
            process = Path("/proc") / str(previous["pid"]) / "cmdline"
            if process.exists() and b"build_sst_latency_node.py" in process.read_bytes():
                raise RuntimeError("validation builder is already running")
            raise RuntimeError("validation artifacts already exist; choose a fresh isolated root")
        with (args.root / "verify.log").open("xb", buffering=0) as log:
            child = subprocess.Popen(command(args), cwd=args.root, stdin=subprocess.DEVNULL,
                                     stdout=log, stderr=subprocess.STDOUT, close_fds=True)
        plan["pid"] = child.pid
        launch_path.write_text(json.dumps(plan, indent=2) + "\n")
    print(json.dumps(plan, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
