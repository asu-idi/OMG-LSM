#!/usr/bin/env python3
"""Exercise promotion gates and real nonforce pushes against local Git remotes."""

import argparse
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest import mock

import promote_ownership as promoter
import site_config


SCRATCH = Path(__file__).resolve().parents[1] / "exp_out/_scratch/promotion_tests"


def command(*arguments):
    return subprocess.check_output([str(arg) for arg in arguments], text=True,
                                   stderr=subprocess.STDOUT).strip()


class PromotionTest(unittest.TestCase):
    def setUp(self):
        Path(SCRATCH).mkdir(parents=True, exist_ok=True)
        self.temp = tempfile.TemporaryDirectory(prefix="promotion_test_", dir=SCRATCH)
        self.root = Path(self.temp.name).resolve()
        self.targets = {}
        self.cache_heads = {}
        self.intermediate_heads = {}
        self.origins = {}
        for name in ("engine", "experiment"):
            repo = self.root / name
            origin = self.root / (name + ".git")
            command("git", "init", "--bare", "--quiet", origin)
            command("git", "init", "--quiet", repo)
            command("git", "-C", repo, "symbolic-ref", "HEAD", "refs/heads/main")
            command("git", "-C", repo, "config", "user.name", "Promotion Test")
            command("git", "-C", repo, "config", "user.email", "promotion-test@example.invalid")
            command("git", "-C", repo, "remote", "add", "origin", origin)
            (repo / ".gitignore").write_text("build/\n")
            (repo / "source.txt").write_text("base\n")
            self.commit(repo, "base")
            (repo / "cache.txt").write_text("completed block cache change\n")
            cache = self.commit(repo, "completed cache")
            command("git", "-C", repo, "push", "--quiet", "origin", cache + ":refs/heads/main")
            (repo / "source.txt").write_text("ownership core\n")
            intermediate = self.commit(repo, "ownership core")
            command("git", "-C", repo, "push", "--quiet", "origin", intermediate + ":refs/heads/seed-race")
            (repo / "source.txt").write_text("ownership verified\n")
            self.targets[name] = self.commit(repo, "ownership verified")
            self.cache_heads[name] = cache
            self.intermediate_heads[name] = intermediate
            self.origins[name] = origin
        self.status_path = self.root / "verify_status.json"
        self.status = {
            "state": "ready", "node": site_config.CN_A,
            "engine_revision": self.targets["engine"], "experiment_revision": self.targets["experiment"],
            "build_targets": {name: {"state": "passed"} for name in promoter.BUILD_TARGETS},
            "tests": {name: {"state": "passed", "test_count": minimum}
                      for name, minimum in promoter.TEST_MINIMUMS.items()},
            "artifacts": {},
        }
        build = self.root / "build_debug"
        paths = [build / "librocksdb.so.7.9.0"]
        for name in promoter.BUILD_TARGETS:
            if name not in ("rocksdb-shared", "experiment_clients"):
                paths.append(build / "tools" / name if name in promoter.TOOL_TARGETS else build / name)
        paths += [self.root / "experiment/build/serverclient", self.root / "experiment/build/userclient"]
        for path in paths:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(b"verified test fixture artifact\n")
            self.status["artifacts"][str(path)] = {"bytes": path.stat().st_size, "sha256": promoter.checksum(path)}
        self.save_status()

    def tearDown(self):
        self.temp.cleanup()

    @staticmethod
    def commit(repo, message):
        command("git", "-C", repo, "add", ".")
        command("git", "-C", repo, "commit", "--quiet", "-m", message)
        return command("git", "-C", repo, "rev-parse", "HEAD")

    def save_status(self):
        self.status_path.write_text(json.dumps(self.status) + "\n")

    def promote(self, apply=False):
        return promoter.promote(self.root, self.targets["engine"], self.targets["experiment"], apply)

    def main_head(self, name):
        return command("git", "--git-dir=" + str(self.origins[name]), "rev-parse", "refs/heads/main")

    def receipt(self):
        return json.loads((self.root / "promotion_status.json").read_text())

    def assert_unchanged(self):
        for name in self.targets:
            self.assertEqual(self.main_head(name), self.cache_heads[name])
            self.assertEqual(command("git", "-C", self.root / name, "rev-parse", "HEAD"), self.targets[name])

    def test_default_dry_run_pushes_nothing(self):
        receipt = self.promote()
        self.assertEqual(receipt["state"], "dry_run")
        self.assert_unchanged()

    def test_apply_preserves_cache_history_and_is_idempotent_without_force(self):
        real_git = promoter.git
        commands = []

        def record(repo, *arguments):
            commands.append(arguments)
            return real_git(repo, *arguments)

        with mock.patch.object(promoter, "git", side_effect=record):
            self.assertEqual(self.promote(True)["state"], "complete")
        for name, target in self.targets.items():
            self.assertEqual(self.main_head(name), target)
            command("git", "-C", self.root / name, "merge-base", "--is-ancestor", self.cache_heads[name], target)
            self.assertEqual(command("git", "-C", self.root / name, "rev-parse", "HEAD"), target)
        pushes = [args for args in commands if "push" in args]
        self.assertEqual(len(pushes), 2)
        self.assertTrue(all("--force" not in arg and "--force-with-lease" not in arg and not arg.startswith("+")
                            for args in pushes for arg in args))
        with mock.patch.object(promoter, "push_exact") as push:
            repeated = self.promote(True)
        push.assert_not_called()
        self.assertEqual(repeated["state"], "complete")
        self.assertTrue(all(row["state"] == "already_promoted" for row in repeated["repositories"].values()))

    def test_failed_pending_missing_and_insufficient_validation_refused(self):
        original = json.loads(json.dumps(self.status))
        variations = []
        for state in ("building", "testing", "waiting_for_idle", "failed"):
            variations.append(("state " + state, lambda state=state: self.status.update(state=state)))
        variations += [
            ("wrong engine", lambda: self.status.update(engine_revision="a" * 40)),
            ("wrong experiment", lambda: self.status.update(experiment_revision="b" * 40)),
            ("missing service build", lambda: self.status["build_targets"].pop("procp_server")),
            ("missing experiment clients", lambda: self.status["build_targets"].pop("experiment_clients")),
            ("missing registry test", lambda: self.status["tests"].pop("storage_ownership_registry_test")),
            ("failed planner test", lambda: self.status["tests"]["storage_cp_recovery_plan_test"].update(state="failed")),
        ]
        for name, minimum in promoter.TEST_MINIMUMS.items():
            if minimum is not None:
                variations.append((name + " undercount", lambda name=name, minimum=minimum:
                                   self.status["tests"][name].update(test_count=minimum - 1)))
        for label, mutate in variations:
            with self.subTest(label=label):
                self.status = json.loads(json.dumps(original))
                mutate()
                self.save_status()
                with self.assertRaises(RuntimeError):
                    self.promote(True)
                self.assertEqual(self.receipt()["state"], "error")
                self.assert_unchanged()

    def test_changed_artifact_and_dirty_or_wrong_checkout_refused(self):
        path = self.root / "experiment/build/serverclient"
        previous = path.read_bytes()
        path.write_bytes(b"changed binary")
        with self.assertRaisesRegex(RuntimeError, "artifact"):
            self.promote(True)
        path.write_bytes(previous)
        (self.root / "engine/untracked-source.cc").write_text("unverified\n")
        with self.assertRaisesRegex(RuntimeError, "dirty"):
            self.promote(True)
        (self.root / "engine/untracked-source.cc").unlink()
        with self.assertRaisesRegex(RuntimeError, "revision mismatch"):
            promoter.promote(self.root, self.cache_heads["engine"], self.targets["experiment"], True)
        self.assert_unchanged()

    def test_divergent_main_is_never_rewritten(self):
        producer = self.root / "other-writer"
        command("git", "clone", "--quiet", "--branch", "main", self.origins["engine"], producer)
        command("git", "-C", producer, "config", "user.name", "Other Writer")
        command("git", "-C", producer, "config", "user.email", "other@example.invalid")
        (producer / "other.txt").write_text("independent main advance\n")
        advanced = self.commit(producer, "other writer")
        command("git", "-C", producer, "push", "--quiet", "origin", "HEAD:refs/heads/main")
        with self.assertRaisesRegex(RuntimeError, "not an ancestor"):
            self.promote(True)
        self.assertEqual(self.main_head("engine"), advanced)
        self.assertEqual(self.main_head("experiment"), self.cache_heads["experiment"])

    def test_checkout_advanced_after_validation_refused(self):
        repo = self.root / "engine"
        (repo / "source.txt").write_text("unverified change after validation\n")
        with self.assertRaisesRegex(RuntimeError, "dirty"):
            self.promote(True)
        advanced = self.commit(repo, "unverified clean checkout")
        with self.assertRaisesRegex(RuntimeError, "exact verified revision mismatch"):
            self.promote(True)
        self.assertEqual(command("git", "-C", repo, "rev-parse", "HEAD"), advanced)
        for name in self.targets:
            self.assertEqual(self.main_head(name), self.cache_heads[name])

    def test_remote_advance_before_push_advertisement_refused(self):
        name = "engine"
        repo = self.root / name
        previous = self.cache_heads[name]
        advanced = self.intermediate_heads[name]
        command("git", "-C", repo, "push", "--quiet", "origin", advanced + ":refs/heads/main")
        with self.assertRaises(subprocess.CalledProcessError):
            promoter.push_exact(repo, self.targets[name], previous, self.root)
        self.assertEqual(self.main_head(name), advanced)

    def test_remote_advance_after_advertisement_refused_by_normal_push(self):
        # The existing pre-push hook simulates another writer after advertisement
        # and after our guard. A normal Git update must reject the stale old SHA.
        name = "engine"
        repo = self.root / name
        hook = repo / ".git/hooks/pre-push"
        hook.write_text("#!/usr/bin/env python3\nimport subprocess\nsubprocess.run(" + repr([
            "git", "--git-dir=" + str(self.origins[name]), "update-ref", "refs/heads/main",
            self.intermediate_heads[name], self.cache_heads[name],
        ]) + ", check=True)\n")
        hook.chmod(0o700)
        with self.assertRaises(subprocess.CalledProcessError):
            promoter.push_exact(repo, self.targets[name], self.cache_heads[name], self.root)
        self.assertEqual(self.main_head(name), self.intermediate_heads[name])

    def test_partial_promotion_can_be_retried(self):
        real_push = promoter.push_exact

        def fail_second(repo, *arguments):
            if repo.name == "experiment":
                raise RuntimeError("simulated second repository push failure")
            return real_push(repo, *arguments)

        with mock.patch.object(promoter, "push_exact", side_effect=fail_second):
            with self.assertRaisesRegex(RuntimeError, "second repository"):
                self.promote(True)
        self.assertEqual(self.receipt()["state"], "partial")
        self.assertEqual(self.main_head("engine"), self.targets["engine"])
        self.assertEqual(self.main_head("experiment"), self.cache_heads["experiment"])
        self.assertEqual(self.promote(True)["state"], "complete")

    def test_revalidate_receipt_before_second_push(self):
        real_push = promoter.push_exact

        def change_receipt_after_first(repo, *arguments):
            output = real_push(repo, *arguments)
            self.status["state"] = "failed"
            self.save_status()
            return output

        with mock.patch.object(promoter, "push_exact", side_effect=change_receipt_after_first):
            with self.assertRaisesRegex(RuntimeError, "not ready"):
                self.promote(True)
        self.assertEqual(self.receipt()["state"], "partial")
        self.assertEqual(self.main_head("engine"), self.targets["engine"])
        self.assertEqual(self.main_head("experiment"), self.cache_heads["experiment"])

    def test_main_advance_between_repository_pushes_is_refused(self):
        real_push = promoter.push_exact

        def advance_other_main(repo, *arguments):
            output = real_push(repo, *arguments)
            command("git", "-C", self.root / "experiment", "push", "--quiet", "origin",
                    self.intermediate_heads["experiment"] + ":refs/heads/main")
            return output

        with mock.patch.object(promoter, "push_exact", side_effect=advance_other_main):
            with self.assertRaisesRegex(RuntimeError, "advanced concurrently"):
                self.promote(True)
        self.assertEqual(self.receipt()["state"], "partial")
        self.assertEqual(self.main_head("experiment"), self.intermediate_heads["experiment"])

    def test_existing_pre_push_hook_is_preserved(self):
        hook = self.root / "engine/.git/hooks/pre-push"
        hook.write_text("#!/bin/sh\nexit 1\n")
        hook.chmod(0o700)
        with self.assertRaises(subprocess.CalledProcessError):
            self.promote(True)
        self.assert_unchanged()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work-dir", type=Path, required=True)
    args = parser.parse_args()
    args.work_dir.mkdir(parents=True, exist_ok=True)
    SCRATCH = str(args.work_dir.resolve())
    unittest.main(argv=[__file__], verbosity=2)
