#!/usr/bin/env python3
"""FillRandom setup and failure gates, without contacting the cluster."""
import argparse
import contextlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

import prepare_sst_latency as pipeline
import site_config
import sst_latency as runner

SCRATCH = Path(os.environ.get("SST_TEST_TMPDIR", str(
    Path(__file__).resolve().parents[1] / "exp_out/_scratch/fillrandom_tests"))).resolve()


class FillRandomTest(unittest.TestCase):
    def setUp(self):
        SCRATCH.mkdir(parents=True, exist_ok=True)
        self.temp = tempfile.TemporaryDirectory(dir=SCRATCH)
        self.root = Path(self.temp.name)

    def tearDown(self):
        self.temp.cleanup()

    def args(self, *flags):
        with mock.patch.object(sys, "argv", ["sst_latency.py", *flags]):
            return runner.parse_args()

    def test_defaults_still_select_only_historical_workloads(self):
        args = self.args()
        self.assertEqual(args.workloads, ["nutanix", "mixgraph"])
        profiles = runner.profiles_for(args)
        self.assertEqual(profiles["nutanix"], runner.PROFILES["nutanix"])
        self.assertEqual(profiles["mixgraph"], runner.PROFILES["mixgraph"])

    def test_stress_profile_and_explicit_concurrency_override(self):
        args = self.args("--workloads", "fillrandom", "--fillrandom-put-threads", "96",
                         "--fillrandom-put-pipeline", "64", "--fillrandom-seed", "43")
        profile = runner.profiles_for(args)["fillrandom"]
        self.assertEqual((profile["put_threads"], profile["put_pipeline"], profile["seed"]), (96, 64, 43))
        self.assertEqual((profile["key_space"], profile["value_size"]), (4000000, 16384))
        self.assertEqual((profile["get_threads"], profile["scan_threads"], profile["target_put_rate"]), (0, 0, 0))
        self.assertEqual((profile["ycsb_dist"], profile["initial_state"], profile["strict_put_errors"]),
                         ("uniform", "empty", 1))
        self.assertEqual(runner.PROFILES["fillrandom"]["put_threads"], 64)

    def test_invalid_stress_protocol_and_concurrency_rejected(self):
        for options in (("--ownership-protocol", "own_at_open"),
                        ("--fillrandom-put-pipeline", "0"),
                        ("--fillrandom-put-threads", "257"), ("--fillrandom-seed", "-1")):
            with self.subTest(options=options), contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit):
                    self.args("--workloads", "fillrandom", *options)

    def test_missing_empty_or_failed_put_integrity_is_rejected(self):
        profile = runner.PROFILES["fillrandom"]
        self.assertEqual(runner.put_integrity_issues("PUT integrity: success=1234 errors=0\n", profile), [])
        for text in ("", "PUT integrity: success=0 errors=0\n", "PUT integrity: success=123 errors=1\n",
                     "PUT integrity: success=123 errors=0\nPUT integrity: success=123 errors=0\n"):
            self.assertTrue(runner.put_integrity_issues(text, profile))
        self.assertEqual(runner.put_integrity_issues("", runner.PROFILES["nutanix"]), [])

    def test_empty_start_launches_no_preload_and_preserves_run_options(self):
        args = self.args("--workloads", "fillrandom", "--output", str(self.root),
                         "--control-dir", str(self.root / "control"))
        plan = {"workloads": runner.profiles_for(args), "ownership_protocol": runner.FINAL,
                "engine_builds": dict.fromkeys(runner.HOSTS, "/dedicated/build"),
                "fresh_namespace": {"created": args.namenode + args.hdfs_prefix}}
        instance = runner.Runner(args, plan)
        instance.call = mock.Mock(return_value={"text": "Register CSA\n" * len(runner.SNS)})
        instance.wait_ready = mock.Mock()
        instance.flush = mock.Mock()
        instance.drain = mock.Mock()
        instance.log = mock.Mock()
        instance.wait_process = mock.Mock(side_effect=RuntimeError("stop after RUN launch"))
        with self.assertRaisesRegex(RuntimeError, "stop after RUN launch"):
            instance.cell("fillrandom")
        launches = [call.args for call in instance.call.call_args_list if call.args[1] == "launch"]
        specs = [spec for _, _, spec in launches]
        # CP on the driver, one CSA per storage node, the two CNs, one measured client on the driver.
        self.assertEqual([host for host, _, _ in launches],
                         [runner.DRIVER, *runner.SNS, *runner.CNS, runner.DRIVER])
        servers = specs[1 + len(runner.SNS):1 + len(runner.SNS) + len(runner.CNS)]
        self.assertTrue(all(spec["resource_sample_seconds"] == 5 for spec in specs))
        user = specs[-1]["argv"]
        for option in ("--phase=run", "--migrate_enable=0", "--strict_put_errors=1",
                       "--ycsb_dist=uniform", "--put_threads=64", "--put_pipeline=32",
                       "--get_threads=0", "--scan_threads=0", "--target_put_rate=0", "--seed=42"):
            self.assertIn(option, user)
        self.assertFalse(any("--phase=load" in spec["argv"] for spec in specs))
        self.assertTrue(all("--strict_put_errors=1" in spec["argv"] for spec in servers))
        shards = ",".join(f"{site_config.host(host)}:{args.cn_port}" for host in runner.CNS)
        self.assertTrue(all("--shards=" + shards in spec["argv"] for spec in servers + specs[-1:]))
        for spec in servers:
            self.assertEqual({key: spec["env"][key] for key in (
                "MIG_WARMUP", "MIG_CACHE_POLICY", "MIG_CACHE_SELECT", "MIG_CACHE_PUSH_SRC",
                "MIG_CACHE_ARENA", "MIG_MEMTABLE_TRANSPORT", "MIG_CACHE_TRANSPORT", "MIG_COPY_TRANSPORT")},
                dict(MIG_WARMUP=0, MIG_CACHE_POLICY="meta", MIG_CACHE_SELECT="off",
                     MIG_CACHE_PUSH_SRC="arena", MIG_CACHE_ARENA=0,
                     MIG_MEMTABLE_TRANSPORT="tcp", MIG_CACHE_TRANSPORT="tcp", MIG_COPY_TRANSPORT="tcp"))
        instance.flush.assert_not_called()
        instance.drain.assert_not_called()
        initial = json.loads((self.root / "fillrandom/initial_state.json").read_text())
        self.assertTrue(initial["preload_skipped"])
        self.assertEqual(initial["load_trace_gate"], "not_applicable_no_preload")
        self.assertEqual(initial["fresh_namespace_receipt"]["created"], initial["fresh_namespace"])

    def test_resource_sampling_retains_process_status(self):
        proc = mock.Mock(pid=123)
        proc.wait.side_effect = [subprocess.TimeoutExpired("workload", 5), 9]
        path = self.root / "run.log"
        with mock.patch.object(runner, "process_resources", return_value={"pid": 123, "user_ticks": 17}):
            result = runner.wait_with_resources(proc, {"log": str(path), "resource_sample_seconds": 5})
        self.assertEqual(result, 9)
        rows = path.with_suffix(".resources.jsonl").read_text().splitlines()
        self.assertEqual(len(rows), 2)
        self.assertEqual(json.loads(rows[0])["user_ticks"], 17)

    def plan(self, *flags):
        argv = ["prepare_sst_latency.py", "--engine-revision", "a" * 40,
                "--experiment-revision", "b" * 40, *flags]
        buffer = io.StringIO()
        with mock.patch.object(sys, "argv", argv), contextlib.redirect_stdout(buffer):
            self.assertEqual(pipeline.main(), 0)
        return json.loads(buffer.getvalue())

    def test_pipeline_default_and_fillrandom_plan(self):
        default = self.plan()
        self.assertEqual(default["selected_workloads"], ["nutanix", "mixgraph"])
        plan = self.plan("--workloads", "fillrandom", "--source-branch", "fillrandom-1005",
                         "--engine-branch", "ownership-publish-1004", "--verify-ownership-before-run",
                         "--comparison-baseline", str(site_config.NODE_ROOT / "exp_out/sst_latency_1004_4"))
        self.assertEqual(plan["selected_workloads"], ["fillrandom"])
        self.assertEqual(plan["source_branches"], {"engine": "ownership-publish-1004", "experiment": "fillrandom-1005"})
        self.assertLess(plan["stages"].index("verify_ownership_debug_cn_a"), plan["stages"].index("launch_detached_node_builds"))
        command = plan["controller_command"]
        self.assertEqual(command[command.index("--workloads") + 1], "fillrandom")
        self.assertEqual(command[command.index("--fillrandom-put-pipeline") + 1], "32")

    def release_repository(self):
        """A repository laid out like the release (engine/ and harness/ in one work tree), two commits on main."""
        repo = self.root / "release"
        for directory in ("engine", "harness/run"):
            (repo / directory).mkdir(parents=True)

        def git(*arguments):
            return subprocess.check_output(["git", "-C", str(repo), *arguments], text=True).strip()

        git("init", "--quiet")
        git("symbolic-ref", "HEAD", "refs/heads/main")
        git("config", "user.name", "Release Test")
        git("config", "user.email", "release-test@example.invalid")
        revisions = []
        for content in ("first", "second"):
            (repo / "engine/CMakeLists.txt").write_text(content + "\n")
            (repo / "harness/run/sst_latency.py").write_text("# " + content + "\n")
            git("add", "-A")
            git("commit", "--quiet", "-m", content)
            revisions.append(git("rev-parse", "HEAD"))
        return repo.resolve(), revisions

    def test_source_subdirectory_clones_its_repository_and_runs_from_the_same_subdirectory(self):
        repo, _ = self.release_repository()
        plan = self.plan("--engine-repo", str(repo / "engine"), "--experiment-repo", str(repo / "harness"))
        self.assertEqual(plan["repositories"], {"engine": str(repo), "experiment": str(repo)})
        root = Path(plan["root"])
        self.assertEqual(plan["trees"], {"engine": str(root / "engine/engine"),
                                         "experiment": str(root / "experiment/harness")})
        command = plan["controller_command"]
        self.assertEqual(command[1], str(root / "experiment/harness/run/sst_latency.py"))
        self.assertEqual(command[command.index("--experiment") + 1], str(root / "experiment/harness"))
        self.assertEqual(plan["analysis_command"][1], str(root / "experiment/harness/run/analyze_sst_latency.py"))
        # A repository root (or a URL) is cloned as given and is the tree itself.
        plain = self.plan("--engine-repo", str(repo), "--experiment-repo", "ssh://node-a/srv/harness.git")
        self.assertEqual(plain["repositories"], {"engine": str(repo), "experiment": "ssh://node-a/srv/harness.git"})
        self.assertEqual(plain["trees"], {"engine": str(root / "engine"), "experiment": str(root / "experiment")})

    def test_sync_clones_exact_revisions_of_a_local_repository_and_never_resets(self):
        repo, (first, second) = self.release_repository()
        deployment = self.root / "deployment"
        payload = {"root": str(deployment), "node": site_config.CN_A,
                   "branches": {"engine": "main", "experiment": "main"},
                   "repositories": {"engine": str(repo), "experiment": str(repo)},
                   "subdirectories": {"engine": "engine", "experiment": "harness"},
                   "tmpdir": str(self.root / "tmp"), "revisions": {"engine": first, "experiment": second}}

        def sync(value):
            return subprocess.run([sys.executable, "-c", pipeline.SYNC_CODE, json.dumps(value)],
                                  text=True, capture_output=True, timeout=120)

        result = sync(payload)
        self.assertEqual(result.returncode, 0, result.stderr)
        receipt = json.loads(result.stdout.splitlines()[-1])
        for name, expected, tree in (("engine", first, "engine/engine"), ("experiment", second, "experiment/harness")):
            self.assertEqual(receipt[name]["revision"], expected)
            self.assertEqual(receipt[name]["tree"], str(deployment / tree))
            self.assertTrue(receipt[name]["new_clone"])
            self.assertEqual(subprocess.check_output(["git", "-C", str(deployment / name), "rev-parse", "HEAD"],
                                                     text=True).strip(), expected)
        again = sync(payload)
        self.assertEqual(again.returncode, 0, again.stderr)
        self.assertFalse(json.loads(again.stdout.splitlines()[-1])["engine"]["new_clone"])
        refused = sync(dict(payload, revisions={"engine": second, "experiment": second}))
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn("different HEAD", refused.stderr)
        self.assertEqual(subprocess.check_output(["git", "-C", str(deployment / "engine"), "rev-parse", "HEAD"],
                                                 text=True).strip(), first)

    def test_failed_debug_gate_prevents_release_build_launch(self):
        instance = pipeline.Pipeline.__new__(pipeline.Pipeline)
        instance.args = argparse.Namespace(output=self.root, verify_ownership_before_run=True)
        instance.update = mock.Mock()
        instance.wait_for_cluster_idle = mock.Mock()
        instance.parallel = mock.Mock(return_value={})
        instance.verify_ownership = mock.Mock(side_effect=RuntimeError("verification failed"))
        instance.launch = mock.Mock()
        with self.assertRaisesRegex(RuntimeError, "verification failed"):
            instance.execute()
        instance.parallel.assert_called_once_with(instance.sync)
        instance.launch.assert_not_called()

    def test_control_socket_bound_includes_openssh_temporary_suffix(self):
        first = site_config.NODE_ROOT / "sst_latency_fillrandom_1005"
        second = site_config.NODE_ROOT / ("sst_latency_" + "long_run_name_" * 40)
        for root in (first, second):
            directory = pipeline.ssh_control_dir(root)
            temporary = str(directory / ("a" * 40)) + "." + "b" * 16
            self.assertLess(len(temporary.encode()) + 1, 108)
            plan = self.plan("--root", str(root))
            command = plan["controller_command"]
            self.assertEqual(command[command.index("--control-dir") + 1], str(directory))
        self.assertNotEqual(pipeline.ssh_control_dir(first), pipeline.ssh_control_dir(second))

    def test_busy_cluster_waits_before_advancing(self):
        instance = pipeline.Pipeline.__new__(pipeline.Pipeline)
        instance.parallel = mock.Mock(side_effect=[{site_config.DRIVER: [{"pid": 123, "name": "db_bench"}]},
                                                   dict.fromkeys(pipeline.NODES, [])])
        instance.update = mock.Mock()
        with mock.patch.object(pipeline.time, "sleep") as sleep:
            instance.wait_for_cluster_idle()
        sleep.assert_called_once_with(60)
        self.assertEqual(instance.update.call_args_list[0].args, ("waiting_for_cluster_idle",))
        self.assertEqual(instance.update.call_args_list[-1].args, ("cluster_idle",))


if __name__ == "__main__":
    unittest.main()
