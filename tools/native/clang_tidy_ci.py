#!/usr/bin/env python3
"""Summarize the Native clang-tidy advisory run.

GitHub Actions reports execution failures. The analyzer log contains every
diagnostic. This file validates coverage and writes one bounded report.
"""

from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from tempfile import TemporaryDirectory

import yaml


FAMILIES = (
    "clang-analyzer-", "modernize-", "performance-", "readability-",
    "cppcoreguidelines-", "misc-", "google-",
)


def tracked_files() -> list[str]:
    output = subprocess.check_output([
        "git", "ls-files", "-z", "--", "matching-engine/src",
        "matching-engine/include", "matching-engine/tests",
    ])
    return sorted(path for path in output.decode().split("\0")
                  if path.endswith((".cpp", ".hpp")))


def relative_source(path: Path, repo: Path) -> str:
    try:
        return path.resolve().relative_to(repo.resolve()).as_posix()
    except ValueError as exc:
        raise RuntimeError("Diagnostic path is outside this checkout") from exc


def compilation_sources(database: Path, repo: Path, expected: set[str],
                        source_filter: str) -> None:
    entries = json.loads(database.read_text())
    # Match the pinned runner's normalization and the actual CMake source filter.
    sources = [os.path.abspath(os.path.join(entry["directory"], entry["file"]))
               for entry in entries]
    owned = [relative_source(Path(path), repo) for path in sources
             if re.match(source_filter, path)]
    generated = [path for path in sources if path.endswith(".pb.cc")]
    if len(owned) != len(set(owned)) or set(owned) != expected:
        raise RuntimeError("Compilation database does not match tracked Native sources")
    if len(generated) != 3 or len(set(generated)) != 3:
        raise RuntimeError("Full Native preset must contain three protobuf units")


def diagnostics(export: Path, repo: Path, sources: set[str]
                ) -> Counter[tuple[str, int, int, str]]:
    sites: Counter[tuple[str, int, int, str]] = Counter()
    # LLVM 21.1.6 writes the merged file only after awaiting every selected TU.
    # A successful diagnostic-free run writes an empty file; absence is failure.
    content = export.read_bytes()
    if not content:
        return sites
    document = yaml.safe_load(content)
    records = document["Diagnostics"]
    if document["MainSourceFile"] != "" or not isinstance(records, list) or not records:
        raise RuntimeError("Invalid merged clang-tidy diagnostics")
    for record in records:
        level = record.get("Level", "Warning")
        if level not in ("Warning", "Remark"):
            raise RuntimeError("Unexpected non-advisory clang-tidy diagnostic")
        message = record["DiagnosticMessage"]
        path = Path(record.get("BuildDirectory") or repo) / message["FilePath"]
        source = relative_source(path, repo)
        if source not in sources:
            raise RuntimeError("Warning refers to a source not tracked by Git")
        data = (repo / source).read_bytes()
        offset = message["FileOffset"]
        if type(offset) is not int or not 0 <= offset <= len(data):
            raise RuntimeError("Invalid clang-tidy diagnostic byte offset")
        check = record["DiagnosticName"]
        if not isinstance(check, str) or not check:
            raise RuntimeError("Invalid clang-tidy diagnostic check")
        if level == "Remark":
            continue
        line = data.count(b"\n", 0, offset) + 1
        column = offset - data.rfind(b"\n", 0, offset)
        sites[(source, line, column, check)] += 1
    return sites


def main() -> None:
    database_path, source_filter, *runner = sys.argv[1:]
    database = Path(database_path)
    repo = Path.cwd()
    expected_sha = os.environ["GITHUB_SHA"]

    sources = tracked_files()
    expected = {path for path in sources if path.endswith(".cpp")}
    if not expected:
        raise RuntimeError("No tracked Native translation units")
    database_sha256 = hashlib.sha256(database.read_bytes()).hexdigest()
    compilation_sources(database, repo, expected, source_filter)

    output = subprocess.check_output([
        str(Path(os.environ["LLVM_VENV"]) / "bin/clang-tidy"),
        "--list-checks", "-p", str(database.parent),
        sorted(expected)[0],
    ], text=True)
    checks = [line.strip() for line in output.splitlines()
              if line.startswith("    ")]
    if (len(checks) < 300 or len(checks) != len(set(checks))
            or "modernize-use-trailing-return-type" in checks
            or any(not any(check.startswith(family) for check in checks)
                   for family in FAMILIES)):
        raise RuntimeError("Enabled checks do not match the approved analyzer policy")

    # The merged file must be new and must survive normal runner completion.
    # Per-TU temporary files are created before analysis and cannot prove coverage.
    with TemporaryDirectory(prefix="native-tidy-", dir=os.environ["RUNNER_TEMP"]) as directory:
        export = Path(directory) / "diagnostics.yaml"
        subprocess.run([sys.executable, *runner, "-export-fixes", str(export)], check=True)
        sites = diagnostics(export, repo, set(sources))
    counts: Counter[str] = Counter()
    examples: dict[str, tuple[str, int, int, str]] = {}
    for site, occurrences in sorted(sites.items()):
        counts[site[3]] += occurrences
        examples.setdefault(site[3], site)
    unexpected = sorted(set(counts) - set(checks))
    if unexpected:
        raise RuntimeError(f"Analyzer export contains disabled checks: {unexpected[:3]}")
    sample = [
        {"path": examples[check][0], "line": examples[check][1],
         "column": examples[check][2], "check": check}
        for check, _ in counts.most_common(10)
    ]
    report = {
        "commit_sha": expected_sha,
        "tool": {"clang_tidy": os.environ["LLVM_VERSION"],
                 "checks": sorted(checks)},
        "source": {
            "analyzed_tus": sorted(expected),
            "compile_db_sha256": database_sha256,
        },
        "warnings": {
            "emissions": sum(counts.values()),
            "unique_sites": len(sites),
            "by_tag": dict(sorted(counts.items())),
            "examples": sample,
        },
    }
    artifact = Path(os.environ["RUNNER_TEMP"]) / "native-tidy-report.json"
    temporary = artifact.with_suffix(".tmp")
    temporary.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    temporary.replace(artifact)
    print(f"Native clang-tidy: {report['warnings']['emissions']} advisory warnings "
          f"at {len(sites)} sites in {len(expected)} sources")
    for check, count in counts.most_common(10):
        print(f"  {count}  {check}")
    print("See the analyzer step log for all diagnostic locations")


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError, TypeError, RuntimeError,
            subprocess.CalledProcessError, yaml.YAMLError) as error:
        print(f"Native clang-tidy report failed: {error}", file=sys.stderr)
        sys.exit(1)
