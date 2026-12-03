#!/usr/bin/env python3
"""Assert exact ast-grep rule IDs, diagnostic counts, and byte spans for Java FQNs."""

import json
from pathlib import Path
import subprocess
import sys


ROOT = Path(__file__).resolve().parent.parent
RULE = ROOT / "config/ast-grep/rules/java-fully-qualified-types.yml"
CASES = ROOT / "config/ast-grep/tests/java-fqn-precise-matches.json"


def expected_diagnostics(source, expected):
    source_bytes = source.encode("utf-8")
    matches = []
    for item in expected:
        snippet = item["text"].encode("utf-8")
        if source_bytes.count(snippet) != 1:
            raise ValueError(f"Expected exactly one occurrence of {item['text']!r}")
        start = source_bytes.index(snippet)
        matches.append((item["ruleId"], item["text"], start, start + len(snippet)))
    return sorted(matches)


def actual_diagnostics(source):
    result = subprocess.run(
        ["ast-grep", "scan", "--rule", str(RULE), "--stdin", "--json=compact"],
        input=source,
        text=True,
        capture_output=True,
        cwd=ROOT,
        check=False,
    )
    if result.returncode not in (0, 1):
        raise RuntimeError(f"ast-grep scan failed: {result.stderr.strip()}")
    matches = json.loads(result.stdout)
    if result.returncode != (1 if matches else 0):
        raise RuntimeError(f"ast-grep exit {result.returncode} disagrees with JSON diagnostics")
    return sorted(
        (
            match["ruleId"],
            match["text"],
            match["range"]["byteOffset"]["start"],
            match["range"]["byteOffset"]["end"],
        )
        for match in matches
    )


def main():
    version = subprocess.run(
        ["ast-grep", "--version"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    if version != "ast-grep 0.45.0":
        raise RuntimeError(f"Requires ast-grep 0.45.0; found {version}")

    cases = json.loads(CASES.read_text(encoding="utf-8"))
    if not cases:
        raise ValueError("Java FQN precision fixture inventory must not be empty")
    failures = 0
    for case in cases:
        expected = expected_diagnostics(case["source"], case["expected"])
        actual = actual_diagnostics(case["source"])
        if actual != expected:
            failures += 1
            print(f"FAIL {case['name']}: expected {expected!r}, got {actual!r}", file=sys.stderr)
        else:
            print(f"PASS {case['name']} ({len(actual)} matches)")
    print(f"Java FQN precise matches: {len(cases) - failures}/{len(cases)} passed")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
