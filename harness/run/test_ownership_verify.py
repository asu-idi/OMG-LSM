#!/usr/bin/env python3
"""Check idle admission and isolation without launching any workload or build."""
import argparse
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest import mock

import build_sst_latency_node as builder
import launch_ownership_verify as launcher
import site_config
import sst_latency

SCRATCH = Path(__file__).resolve().parents[1] / "exp_out/_scratch/ownership_verify_tests"


class VerifyTest(unittest.TestCase):
    def setUp(self):
        Path(SCRATCH).mkdir(parents=True, exist_ok=True)
        self.temp = tempfile.TemporaryDirectory(dir=SCRATCH)
        self.root = Path(self.temp.name).resolve()

    def tearDown(self):
        self.temp.cleanup()

    def process(self, pid, name, state="S"):
        directory = self.root / str(pid)
        directory.mkdir()
        (directory / "comm").write_text(name + "\n")
        # stat fields after comm: state, then 18 fields, then starttime.
        (directory / "stat").write_text(f"{pid} ({name}) {state} " + "0 " * 18 + "12345 0\n")

    def test_idle_scan_finds_workloads_and_ignores_zombies(self):
        self.process(596093, "serverclient")
        self.process(12, "userclient")
        self.process(13, "userclient", "Z")
        self.process(14, "sshd")
        rows = builder.workload_processes(self.root)
        self.assertEqual([row["pid"] for row in rows], [12, 596093])
        self.assertTrue(all(row["start_ticks"] == "12345" for row in rows))

    def test_waiter_sleeps_until_workloads_exit(self):
        status = {}
        path = self.root / "status.json"
        with mock.patch.object(builder, "workload_processes", side_effect=[[{"pid": 53}], []]), \
                mock.patch.object(builder.time, "sleep") as sleep, mock.patch("builtins.print"):
            builder.wait_for_idle(status, path)
        sleep.assert_called_once_with(60)
        self.assertEqual(json.loads(path.read_text())["state"], "building")

    def test_detached_command_only_builds_isolated_compute_node_a(self):
        root = site_config.NODE_ROOT / "ownership_publish_test"
        args = argparse.Namespace(root=root, engine_revision="a" * 40, experiment_revision="b" * 40)
        command = launcher.command(args)
        self.assertEqual(command[:3], ["setsid", "nohup", "python3"])
        self.assertIn("--verify-ownership", command)
        self.assertIn("--wait-for-idle", command)
        self.assertEqual(command[command.index("--node") + 1], site_config.CN_A)
        self.assertNotIn("--promote-main", command)
        args.promote_main = True
        self.assertIn("--promote-main", launcher.command(args))
        # Trees inside clones of a single repository (engine/, harness/) reach the builder.
        args.engine_subdir, args.experiment_subdir = "engine", "harness"
        command = launcher.command(args)
        self.assertEqual(command[3], str(root / "experiment/harness/run/build_sst_latency_node.py"))
        self.assertEqual(command[command.index("--engine-subdir") + 1], "engine")
        self.assertEqual(command[command.index("--experiment-subdir") + 1], "harness")

    def test_promotion_failure_preserves_successful_build_receipt(self):
        args = argparse.Namespace(root=self.root, engine_revision="a" * 40,
                                  experiment_revision="b" * 40, promote_main=True)
        status = {"state": "testing", "tests": {"db_flush_test": {"state": "passed"}}}
        path = self.root / "verify_status.json"

        def reject_promotion(command, check):
            self.assertFalse(check)
            self.assertEqual(json.loads(path.read_text())["state"], "ready")
            self.assertEqual(command[2:], ["--root", str(self.root), "--engine-revision", "a" * 40,
                                         "--experiment-revision", "b" * 40, "--experiment-subdir", "", "--apply"])
            return subprocess.CompletedProcess(command, 7)

        with mock.patch.object(builder.subprocess, "run", side_effect=reject_promotion), \
                mock.patch("builtins.print"):
            result = builder.finish_verification(args, status, path, builder.time.monotonic())
        self.assertEqual(result, 7)
        self.assertEqual(json.loads(path.read_text())["state"], "ready")

    def test_verify_build_includes_clients_and_disables_dependency_tests(self):
        # Execute the orchestration against a small filesystem fixture. Only
        # compiler/test subprocesses are substituted; paths, receipts and final
        # artifact checks follow the same branches as the Linux verification.
        def local_path(value):
            return self.root / str(value).lstrip("/")

        root = local_path(site_config.NODE_ROOT / "ownership_publish_test")
        root.mkdir(parents=True)
        engine, experiment, build = root / "engine", root / "experiment", root / "build_debug"
        engine.mkdir()
        experiment.mkdir()
        # The established engine build's gRPC source (no CMakeCache: the FetchContent default).
        grpc = local_path(site_config.ENGINE_BUILD / "_deps/grpc-src")
        for relative in ("include/grpcpp", "third_party/protobuf/src/google/protobuf",
                         "third_party/abseil-cpp/absl", "third_party/boringssl-with-bazel",
                         "third_party/cares/cares", "third_party/re2"):
            (grpc / relative).mkdir(parents=True, exist_ok=True)
        hadoop, java = local_path(site_config.HADOOP_HOME), local_path(site_config.JAVA_HOME)
        for path in (hadoop / "include/hdfs.h", hadoop / "lib/native/libhdfs.so",
                     java / "include/jni.h", java / "lib/server/libjvm.so", local_path("/usr/bin/ld.gold")):
            path.parent.mkdir(parents=True, exist_ok=True)
            path.touch()
        temporary = local_path(site_config.LOCAL_TMP)
        temporary.mkdir(parents=True)
        args = argparse.Namespace(root=root, node=site_config.CN_A, engine_revision="a" * 40,
                                  experiment_revision="b" * 40, verify_ownership=True,
                                  status_path=root / "verify_status.json")
        commands = []

        def fake_run(command, env, log, timeout=None):
            command = [str(arg) for arg in command]
            commands.append(command)
            self.assertEqual(env["CLASSPATH"], "fixture-hadoop.jar")
            self.assertEqual((env["JAVA_HOME"], env["HADOOP_HOME"], env["HADOOP_USER_NAME"], env["TMPDIR"]),
                             (str(java), str(hadoop), site_config.HDFS_USER, str(temporary)))
            if command[0].endswith("_test"):
                self.assertEqual(env["TEST_FS_URI"], "posix://")
                self.assertNotIn("TEST_ENV_URI", env)
            log.write_text("fixture subprocess passed\n")
            if command[0] == "cmake" and "--target" in command:
                target = command[command.index("--target") + 1]
                path = build / "librocksdb.so.7.9.0" if target == "rocksdb-shared" else builder.binary_path(build, target)
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(b"fixture binary")
            elif command[0] == "bash":
                self.assertEqual(env["CAAS_SRC"], str(engine))
                self.assertEqual(env["CAAS_BUILD"], str(build))
                (experiment / "build").mkdir()
                for name in ("serverclient", "userclient"):
                    (experiment / "build" / name).write_bytes(b"fixture client")
            elif command[0].endswith("storage_ownership_registry_test"):
                self.assertTrue(Path(command[1]).is_dir())
            for value in command:
                if value.startswith("--gtest_output=xml:"):
                    expected_counts = {"db_flush_test": 9, "external_sst_file_basic_test": 2,
                                       "import_column_family_test": 1, "lru_cache_test": 4}
                    count = expected_counts[Path(command[0]).name]
                    Path(value.split(":", 1)[1]).write_text(f'<testsuites tests="{count}"/>')

        def fake_output(command, env=None):
            if str(command[0]).endswith("/bin/hadoop"):
                return "fixture-hadoop.jar"
            return "g++ fixture" if command[0] == "g++" else str(build / "librocksdb.so")

        status = {}
        with mock.patch.object(builder, "Path", side_effect=local_path), \
                mock.patch.object(builder, "attest_checkout", side_effect=lambda path, expected: expected), \
                mock.patch.object(builder, "run_logged", side_effect=fake_run), \
                mock.patch.object(builder, "output", side_effect=fake_output), \
                mock.patch.object(builder.shutil, "which", return_value=None):
            builder.build(args, status)
        self.assertIn("-DRE2_BUILD_TESTING=OFF", commands[0])
        self.assertIn("-DgRPC_BUILD_TESTS=OFF", commands[0])
        self.assertIn("-DWITH_ALL_TESTS=ON", commands[0])
        self.assertIn(f"-DFETCHCONTENT_SOURCE_DIR_GRPC={grpc}", commands[0])
        self.assertEqual(status["grpc_source"], str(grpc))
        self.assertEqual(status["build_targets"]["experiment_clients"]["state"], "passed")
        self.assertEqual(status["build_targets"]["lru_cache_test"]["state"], "passed")
        for target, count in (("db_flush_test", 9), ("external_sst_file_basic_test", 2),
                              ("import_column_family_test", 1), ("lru_cache_test", 4)):
            self.assertEqual(status["tests"][target]["test_count"], count)
            self.assertEqual(status["tests"][target]["minimum_test_count"], count)
        cache_command = next(c for c in commands if c[0] == str(build / "lru_cache_test"))
        cache_filter = next(v.removeprefix("--gtest_filter=") for v in cache_command
                            if v.startswith("--gtest_filter="))
        self.assertEqual(set(cache_filter.split(":")), {
            "LRUCacheTest.BlockHitCountingCountsLookupHitsOnly",
            "LRUCacheTest.CacheWarmupInsertByRecency",
            "LRUCacheTest.CacheWarmupInsertByRecencyMoreCases",
            "CacheWarmupPullTest.CatalogCarriesBlockHitCounts"})
        for name in ("serverclient", "userclient"):
            self.assertIn(str(experiment / "build" / name), status["artifacts"])
        self.assertIn(str(build / "lru_cache_test"), status["artifacts"])

    def test_focused_gtest_requires_complete_success_receipt(self):
        xml = self.root / "lru_cache_test.xml"
        with self.assertRaisesRegex(RuntimeError, "missing gtest XML"):
            builder.verified_gtest_count(xml, "lru_cache_test", 4)
        for count in (0, 1, 3):
            with self.subTest(count=count):
                xml.write_text(f'<testsuites tests="{count}"/>')
                with self.assertRaisesRegex(RuntimeError, "expected at least 4"):
                    builder.verified_gtest_count(xml, "lru_cache_test", 4)
        for field in ("failures", "errors", "disabled", "skipped"):
            with self.subTest(field=field):
                xml.write_text(f'<testsuites tests="4" {field}="1"/>')
                with self.assertRaisesRegex(RuntimeError, "contains failures"):
                    builder.verified_gtest_count(xml, "lru_cache_test", 4)
        xml.write_text('<testsuites tests="4"><testsuite><testcase result="skipped"/></testsuite></testsuites>')
        with self.assertRaisesRegex(RuntimeError, "cases were skipped"):
            builder.verified_gtest_count(xml, "lru_cache_test", 4)
        xml.write_text('<testsuites tests="4" failures="0" disabled="0"/>')
        self.assertEqual(builder.verified_gtest_count(xml, "lru_cache_test", 4), 4)

    def test_resolve_cmake_tools_binaries_separately_from_db_tests(self):
        build = self.root / "build_debug"
        for target in ("storage_cp_recover", "storage_cp_recovery_plan_test", "storage_ownership_registry_test"):
            expected = build / "tools" / target
            expected.parent.mkdir(parents=True, exist_ok=True)
            expected.write_text("test executable placeholder")
            self.assertEqual(builder.binary_path(build, target), expected)
            self.assertTrue(builder.binary_path(build, target).is_file())
        self.assertEqual(builder.binary_path(build, "db_flush_test"), build / "db_flush_test")

    def test_child_rejects_reused_cp_state_before_launch(self):
        state_dir = self.root / "persistent_cp"
        state_dir.mkdir()
        spec = {"log": str(self.root / "procp.log"), "state": str(self.root / "procp.state.json"),
                "done": str(self.root / "procp.done.json"), "engine_build": "/unused",
                "env": {"STORAGE_CP_STATE_DIR": str(state_dir)}, "argv": ["/unused/procp_server"],
                "cwd": str(self.root)}
        with mock.patch.object(sst_latency, "runtime_env", return_value={}), \
                mock.patch.object(sst_latency.resource, "setrlimit"), \
                mock.patch.object(sst_latency.subprocess, "Popen") as launch:
            with self.assertRaises(FileExistsError):
                sst_latency.child(spec)
        launch.assert_not_called()
        self.assertEqual(json.loads(Path(spec["done"]).read_text())["exit_code"], 125)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--work-dir", type=Path, default=SCRATCH)
    args = parser.parse_args()
    args.work_dir.mkdir(parents=True, exist_ok=True)
    SCRATCH = str(args.work_dir.resolve())
    unittest.main(argv=[__file__])
