"""Verify whitespace for the whole GitHub push or pull-request source range."""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from pathlib import Path


def _sha(value: object) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[0-9a-fA-F]{40}", value):
        raise ValueError("GitHub source-range endpoint is not a commit SHA")
    if value == "0" * 40:
        raise ValueError("An all-zero GitHub source-range endpoint is unsupported")
    return value.lower()


def choose_base(event: str, payload: dict[str, object], head: str) -> str:
    _sha(head)
    if event == "push":
        return _sha(payload.get("before"))
    if event == "pull_request":
        pr = payload.get("pull_request")
        if not isinstance(pr, dict):
            raise ValueError("Pull-request base is missing")
        base = pr.get("base")
        if not isinstance(base, dict):
            raise ValueError("Pull-request base revision is missing")
        return _sha(base.get("sha"))
    if event == "workflow_dispatch":
        # Manual runs have no GitHub before-commit; explicitly check the last commit.
        return "HEAD^"
    raise ValueError("Unsupported GitHub event for source-range verification")


def verify_diff(base: str, head: str) -> int:
    return subprocess.run(
        ["git", "diff", "--check", base, head], check=False, timeout=30
    ).returncode


def _git(*args: str) -> str:
    result = subprocess.run(
        ["git", *args], check=False, capture_output=True, text=True, timeout=30
    )
    if result.returncode:
        raise ValueError("Required Git commit is unavailable in the checkout")
    return result.stdout.strip()


def main() -> int:
    try:
        event = os.environ["GITHUB_EVENT_NAME"]
        head = _sha(os.environ["GITHUB_SHA"])
        payload_path = Path(os.environ["GITHUB_EVENT_PATH"])
        payload = json.loads(payload_path.read_text(encoding="utf-8"))
        if not isinstance(payload, dict):
            raise ValueError("GitHub event payload is not an object")
        if _git("rev-parse", "HEAD").lower() != head:
            raise ValueError("Checkout HEAD differs from GitHub event source SHA")
        base = choose_base(event, payload, head)
        if base == "HEAD^":
            base = _sha(_git("rev-parse", "HEAD^"))
        else:
            _git("cat-file", "-e", f"{base}^{{commit}}")
        ancestor = subprocess.run(
            ["git", "merge-base", "--is-ancestor", base, head], check=False, timeout=30
        )
        if ancestor.returncode:
            raise ValueError("GitHub event base is not an ancestor of checkout HEAD")
        print(f"Checking Git whitespace: event={event} base={base[:12]} head={head[:12]}")
        return verify_diff(base, head)
    except (OSError, KeyError, ValueError, json.JSONDecodeError, subprocess.TimeoutExpired) as error:
        print(f"::error::Unable to establish complete CI source diff: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
