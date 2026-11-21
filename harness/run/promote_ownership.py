#!/usr/bin/env python3
"""Promote two fully verified ownership commits to origin/main without force.

Default: validate and record a dry run. --apply pushes exact commits, preserving
all existing main history. The two repositories cannot be updated atomically;
promotion_status.json records any partial promotion. No checkout is rewritten.
"origin" is whatever each ROOT clone was cloned from (prepare_sst_latency.py
clones --engine-repo/--experiment-repo).
"""

import argparse
import datetime
import fcntl
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

from build_sst_latency_node import add_subdir_arguments, resolve_subdirs
import site_config


BUILD_TARGETS = (
    "rocksdb-shared", "procp_server", "csa_server", "storage_cp_recover",
    "db_flush_test", "external_sst_file_basic_test", "import_column_family_test",
    "storage_cp_recovery_plan_test", "storage_ownership_registry_test", "experiment_clients",
)
TEST_MINIMUMS = {
    "db_flush_test": 9, "external_sst_file_basic_test": 2,
    "import_column_family_test": 1,
    "storage_cp_recovery_plan_test": None, "storage_ownership_registry_test": None,
}
TOOL_TARGETS = frozenset(("storage_cp_recover", "storage_cp_recovery_plan_test",
                          "storage_ownership_registry_test"))


def now():
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


def revision(value):
    if len(value) != 40 or any(char not in "0123456789abcdef" for char in value):
        raise argparse.ArgumentTypeError("expected a full, lowercase Git SHA-1")
    return value


def checksum(path):
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def save(path, document):
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(document, indent=2) + "\n")
    temporary.replace(path)


def git(repo, *arguments):
    env = os.environ.copy()
    for key in ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR",
                "GIT_OBJECT_DIRECTORY", "GIT_ALTERNATE_OBJECT_DIRECTORIES", "GIT_NAMESPACE"):
        env.pop(key, None)
    env.update(GIT_TERMINAL_PROMPT="0", GIT_NO_REPLACE_OBJECTS="1")
    return subprocess.check_output(["git", "-C", str(repo), *arguments], text=True,
                                   stderr=subprocess.STDOUT, env=env, timeout=120).strip()


def attest_checkout(repo, expected):
    if repo.is_symlink() or not (repo / ".git").exists():
        raise RuntimeError(str(repo) + ": dedicated Git checkout required")
    if Path(git(repo, "rev-parse", "--show-toplevel")).resolve() != repo.resolve():
        raise RuntimeError(str(repo) + ": incorrect Git root")
    actual = git(repo, "rev-parse", "HEAD")
    if actual != expected:
        raise RuntimeError(str(repo) + ": exact verified revision mismatch")
    if git(repo, "status", "--porcelain", "--untracked-files=all", "--ignore-submodules=none"):
        raise RuntimeError(str(repo) + ": source checkout is dirty")
    fetch_url = git(repo, "remote", "get-url", "origin")
    push_urls = git(repo, "remote", "get-url", "--push", "--all", "origin").splitlines()
    if push_urls != [fetch_url]:
        raise RuntimeError(str(repo) + ": origin must have one identical fetch/push URL")


def remote_head(repo):
    rows = git(repo, "ls-remote", "--exit-code", "origin", "refs/heads/main").splitlines()
    if len(rows) != 1 or rows[0].split()[1:] != ["refs/heads/main"]:
        raise RuntimeError(str(repo) + ": origin/main is missing or ambiguous")
    return revision(rows[0].split()[0])


def attest_ancestor(repo, head, target):
    # Fetch only objects: neither a checkout nor a local/remote-tracking branch
    # is advanced. Concurrent remote changes are checked again before each push.
    git(repo, "fetch", "--no-tags", "--no-write-fetch-head", "origin", head)
    try:
        git(repo, "merge-base", "--is-ancestor", head, target)
    except subprocess.CalledProcessError as error:
        raise RuntimeError(str(repo) + ": origin/main is not an ancestor of verified commit") from error


def verify_receipt(root, engine_revision, experiment_revision, experiment_subdir=""):
    path = root / "verify_status.json"
    raw = path.read_bytes()
    status = json.loads(raw)
    if status.get("state") != "ready":
        raise RuntimeError("ownership validation is not ready")
    for name, expected in (("engine", engine_revision), ("experiment", experiment_revision)):
        if status.get(name + "_revision") != expected:
            raise RuntimeError(name + ": verification revision mismatch")
    if status.get("node") != site_config.CN_A:
        raise RuntimeError("ownership validation must be from compute node A")
    for name in BUILD_TARGETS:
        if status.get("build_targets", {}).get(name, {}).get("state") != "passed":
            raise RuntimeError("missing successful build: " + name)
    for name, minimum in TEST_MINIMUMS.items():
        row = status.get("tests", {}).get(name, {})
        if row.get("state") != "passed":
            raise RuntimeError("missing successful test: " + name)
        if minimum is not None and (type(row.get("test_count")) is not int or row["test_count"] < minimum):
            raise RuntimeError(name + ": insufficient Ownership tests")
    build = root / "build_debug"
    artifacts = [build / "librocksdb.so.7.9.0"]
    for name in BUILD_TARGETS:
        if name not in ("rocksdb-shared", "experiment_clients"):
            artifacts.append(build / "tools" / name if name in TOOL_TARGETS else build / name)
    clients = root / "experiment" / experiment_subdir / "build"
    artifacts += [clients / "serverclient", clients / "userclient"]
    for artifact in artifacts:
        row = status.get("artifacts", {}).get(str(artifact), {})
        if not artifact.is_file() or row.get("bytes") != artifact.stat().st_size or row.get("sha256") != checksum(artifact):
            raise RuntimeError("verified artifact missing or changed: " + str(artifact))
    return hashlib.sha256(raw).hexdigest()


def push_exact(repo, target, expected_remote, root):
    """Normal push with an advertised-old-head guard, including the final race.

    The pre-push hook rejects a remote change between our ls-remote and push's
    ref advertisement. Git's ordinary nonforce update then checks that advertised
    old head when the remote locks the ref. No force/lease flag is used.
    """
    original = Path(git(repo, "rev-parse", "--git-path", "hooks/pre-push"))
    if not original.is_absolute():
        original = (repo / original).resolve()
    hook_source = """#!/usr/bin/env python3
import os
import subprocess
import sys
data = sys.stdin.read()
rows = [line.split() for line in data.splitlines() if line.strip()]
if len(rows) != 1 or len(rows[0]) != 4 or rows[0][1] != TARGET or rows[0][2] != 'refs/heads/main' or rows[0][3] != EXPECTED:
    sys.stderr.write('promotion refused: origin/main changed or unexpected ref update\\n')
    sys.exit(1)
if os.path.isfile(ORIGINAL) and os.access(ORIGINAL, os.X_OK):
    sys.exit(subprocess.run([ORIGINAL, *sys.argv[1:]], input=data, text=True).returncode)
"""
    with tempfile.TemporaryDirectory(prefix="promotion_hooks_", dir=str(root)) as directory:
        hook = Path(directory) / "pre-push"
        constants = "TARGET = " + repr(target) + "\nEXPECTED = " + repr(expected_remote) + "\nORIGINAL = " + repr(str(original)) + "\n"
        hook.write_text(hook_source.replace("import os\n", "import os\n" + constants, 1))
        hook.chmod(0o700)
        return git(repo, "-c", "core.hooksPath=" + directory, "-c", "push.followTags=false",
                   "-c", "remote.origin.mirror=false", "push", "--porcelain", "origin", target + ":refs/heads/main")


def promote(root, engine_revision, experiment_revision, apply=False, experiment_subdir=""):
    root = Path(root).resolve()
    expected = {"engine": engine_revision, "experiment": experiment_revision}
    receipt = {"state": "validating", "started_at": now(), "apply": apply,
               "engine_revision": engine_revision, "experiment_revision": experiment_revision,
               "repositories": {}}
    status_path = root / "promotion_status.json"
    with (root / "promotion.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        save(status_path, receipt)
        try:
            digest = verify_receipt(root, engine_revision, experiment_revision, experiment_subdir)
            receipt["verification_sha256"] = digest
            heads = {}
            for name, target in expected.items():
                repo = root / name
                attest_checkout(repo, target)
                heads[name] = remote_head(repo)
                attest_ancestor(repo, heads[name], target)
                receipt["repositories"][name] = {"remote_before": heads[name], "target": target,
                                                   "state": "already_promoted" if heads[name] == target else "planned"}
            if not apply:
                receipt["state"] = "dry_run"
            else:
                for name, target in expected.items():
                    # Recheck both checkouts and both main heads immediately
                    # before each push; the hook guards advertisement-time races.
                    if verify_receipt(root, engine_revision, experiment_revision, experiment_subdir) != digest:
                        raise RuntimeError("verification receipt changed during promotion")
                    for check_name, check_target in expected.items():
                        check_repo = root / check_name
                        attest_checkout(check_repo, check_target)
                        current = remote_head(check_repo)
                        if current != heads[check_name]:
                            raise RuntimeError(check_name + ": origin/main advanced concurrently")
                        attest_ancestor(check_repo, current, check_target)
                    if heads[name] != target:
                        receipt["repositories"][name]["push_output"] = push_exact(root / name, target, heads[name], root)
                        if remote_head(root / name) != target:
                            raise RuntimeError(name + ": remote head does not equal pushed commit")
                        heads[name] = target
                        receipt["repositories"][name]["state"] = "promoted"
                        save(status_path, receipt)
                receipt["state"] = "complete"
        except Exception as error:
            receipt["state"] = "error"
            receipt["error"] = str(error)
            completed = 0
            for name, target in expected.items():
                row = receipt["repositories"].setdefault(name, {"target": target})
                try:
                    row["remote_after"] = remote_head(root / name)
                    completed += row["remote_after"] == target
                except Exception as inspect_error:
                    row["inspect_error"] = str(inspect_error)
            if apply and completed:
                receipt["state"] = "partial"
            receipt["finished_at"] = now()
            save(status_path, receipt)
            raise
        receipt["finished_at"] = now()
        save(status_path, receipt)
    return receipt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--engine-revision", type=revision, required=True)
    parser.add_argument("--experiment-revision", type=revision, required=True)
    parser.add_argument("--apply", action="store_true", help="push verified exact commits to both origin/main branches")
    add_subdir_arguments(parser, ("experiment",))
    args = parser.parse_args()
    site_config.require()
    resolve_subdirs(args)
    node_root = site_config.NODE_ROOT
    if args.root.is_symlink() or args.root.parent != node_root or not args.root.name.startswith("ownership_publish_"):
        parser.error(f"--root must be {node_root}/ownership_publish_<run>")
    try:
        receipt = promote(args.root, args.engine_revision, args.experiment_revision, args.apply,
                          args.experiment_subdir)
    except Exception as error:
        print("promotion failed: " + str(error), file=sys.stderr)
        return 1
    print(json.dumps(receipt, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
