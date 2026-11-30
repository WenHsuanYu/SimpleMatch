"""Source-range tests for CI whitespace verification."""

import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from check_diff import choose_base, main, verify_diff


HEAD = "a" * 40
BEFORE = "b" * 40
BASE = "c" * 40


class CheckDiffTest(unittest.TestCase):
    def git(self, root: Path, *arguments: str) -> str:
        completed = subprocess.run(
            ["git", "-C", str(root), *arguments],
            check=True,
            capture_output=True,
            text=True,
            timeout=30,
        )
        return completed.stdout.strip()

    def repository(self, root: Path) -> str:
        self.git(root, "init", "-q", "-b", "master")
        self.git(root, "config", "user.name", "CI Contract")
        self.git(root, "config", "user.email", "ci-contract@example.invalid")
        self.commit(root, "base.txt", "baseline\n")
        return self.git(root, "rev-parse", "HEAD")

    def commit(self, root: Path, filename: str, content: str) -> str:
        (root / filename).write_text(content, encoding="utf-8")
        self.git(root, "add", filename)
        self.git(root, "commit", "-q", "-m", filename)
        return self.git(root, "rev-parse", "HEAD")

    def run_event(self, root: Path, name: str, payload: dict, sha: str) -> int:
        event = root / "github-event.json"
        event.write_text(json.dumps(payload), encoding="utf-8")
        previous = Path.cwd()
        try:
            os.chdir(root)
            with patch.dict(
                os.environ,
                {
                    "GITHUB_EVENT_NAME": name,
                    "GITHUB_EVENT_PATH": str(event),
                    "GITHUB_SHA": sha,
                },
            ):
                return main()
        finally:
            os.chdir(previous)

    def test_push_uses_before_commit_instead_of_first_parent(self):
        self.assertEqual(choose_base("push", {"before": BEFORE}, HEAD), BEFORE)

    def test_pull_request_compares_base_with_checked_out_merge_commit(self):
        payload = {"pull_request": {"base": {"sha": BASE}}}
        self.assertEqual(choose_base("pull_request", payload, HEAD), BASE)

    def test_manual_rerun_is_explicit_last_commit_scope(self):
        self.assertEqual(choose_base("workflow_dispatch", {}, HEAD), "HEAD^")

    def test_missing_or_all_zero_push_base_fails_closed(self):
        for payload in ({}, {"before": "0" * 40}, {"before": "HEAD^"}):
            with self.subTest(payload=payload):
                with self.assertRaises(ValueError):
                    choose_base("push", payload, HEAD)

    def test_git_check_is_bounded_to_exact_base_and_head(self):
        with patch("check_diff.subprocess.run") as called:
            called.return_value.returncode = 0
            self.assertEqual(verify_diff(BEFORE, HEAD), 0)
            called.assert_called_once()
            self.assertEqual(
                called.call_args.args[0],
                ["git", "diff", "--check", BEFORE, HEAD],
            )
            self.assertEqual(called.call_args.kwargs["timeout"], 30)

    def test_push_range_detects_whitespace_added_before_final_commit(self):
        with tempfile.TemporaryDirectory() as location:
            root = Path(location)
            before = self.repository(root)
            self.commit(root, "earlier.txt", "bad trailing whitespace  \n")
            head = self.commit(root, "latest.txt", "valid\n")
            self.assertNotEqual(
                self.run_event(root, "push", {"before": before}, head),
                0,
            )

    def test_pull_request_uses_real_synthetic_merge_checkout(self):
        with tempfile.TemporaryDirectory() as location:
            root = Path(location)
            self.repository(root)
            self.git(root, "checkout", "-q", "-b", "feature")
            self.commit(root, "feature.txt", "feature\n")
            self.git(root, "checkout", "-q", "master")
            base = self.commit(root, "master.txt", "base branch change\n")
            self.git(root, "merge", "-q", "--no-ff", "--no-edit", "feature")
            merge = self.git(root, "rev-parse", "HEAD")
            self.assertEqual(
                self.run_event(
                    root, "pull_request", {"pull_request": {"base": {"sha": base}}}, merge
                ),
                0,
            )

    def test_unrelated_or_missing_event_base_fails_closed(self):
        with tempfile.TemporaryDirectory() as location:
            root = Path(location)
            self.repository(root)
            self.git(root, "checkout", "-q", "-b", "feature")
            unrelated = self.commit(root, "feature.txt", "feature\n")
            self.git(root, "checkout", "-q", "master")
            head = self.commit(root, "master.txt", "master\n")
            self.assertEqual(
                self.run_event(
                    root,
                    "pull_request",
                    {"pull_request": {"base": {"sha": unrelated}}},
                    head,
                ),
                2,
            )
            self.assertEqual(
                self.run_event(root, "push", {"before": "f" * 40}, head),
                2,
            )


if __name__ == "__main__":
    unittest.main()
