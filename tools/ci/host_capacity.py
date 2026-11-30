"""Bounded, advisory host-capacity evidence for focused Kubernetes CI.

This tool measures the ephemeral runner only. Kubernetes tests own the
business verdict, workload memory evidence, run identities and cleanup.
"""

from __future__ import annotations

import argparse
import json
import re
import shutil
import signal
import subprocess
import threading
import time
from pathlib import Path


HEADER = (
    "epoch_s,cpu_busy_jiffies,cpu_idle_jiffies,mem_available_bytes,"
    "docker_avail_bytes,workspace_avail_bytes,host_rx_bytes,host_tx_bytes"
)
MAX_SAMPLE_GAP_SECONDS = 60
SAMPLE_INTERVAL_SECONDS = 15


def parse_cpu(contents: str) -> tuple[int, int]:
    first = next((line for line in contents.splitlines() if line.startswith("cpu ")), None)
    if first is None:
        raise ValueError("Linux /proc/stat has no aggregate CPU counter")
    counters = [int(value) for value in first.split()[1:]]
    if len(counters) < 8:
        raise ValueError("Linux CPU counter inventory is incomplete")
    busy = sum(counters[index] for index in (0, 1, 2, 5, 6, 7))
    idle = counters[3] + counters[4]
    return busy, idle


def parse_mem_available(contents: str) -> int:
    for line in contents.splitlines():
        if line.startswith("MemAvailable:"):
            fields = line.split()
            if len(fields) != 3 or fields[2] != "kB":
                break
            return int(fields[1]) * 1024
    raise ValueError("Linux MemAvailable is missing or malformed")


def parse_network_bytes(contents: str) -> tuple[int, int]:
    rx_total = 0
    tx_total = 0
    lines = contents.splitlines()
    if len(lines) < 3:
        raise ValueError("Linux network counter inventory is incomplete")
    for line in lines[2:]:
        if ":" not in line:
            raise ValueError("Malformed Linux network interface counter")
        interface, counters = line.split(":", maxsplit=1)
        fields = [int(value) for value in counters.split()]
        if len(fields) < 16:
            raise ValueError("Linux network counters have fewer than 16 fields")
        if interface.strip() == "lo":
            continue
        rx_total += fields[0]
        tx_total += fields[8]
    return rx_total, tx_total


def take_sample(workspace: Path, docker_root: Path, epoch: int) -> str:
    busy, idle = parse_cpu(Path("/proc/stat").read_text(encoding="ascii"))
    available = parse_mem_available(Path("/proc/meminfo").read_text(encoding="ascii"))
    rx, tx = parse_network_bytes(Path("/proc/net/dev").read_text(encoding="ascii"))
    docker_available = shutil.disk_usage(docker_root).free
    workspace_available = shutil.disk_usage(workspace).free
    return ",".join(
        str(number)
        for number in (epoch, busy, idle, available, docker_available, workspace_available, rx, tx)
    )


def sample(directory: Path, workspace: Path, docker_root: Path, interval: int) -> None:
    if interval < 1 or interval > MAX_SAMPLE_GAP_SECONDS:
        raise ValueError("Host sampling interval is outside the supported range")
    directory.mkdir(parents=True, exist_ok=True)
    started = int(time.time())
    (directory / "host-samples-start.txt").write_text(f"{started}\n", encoding="ascii")
    stopped = threading.Event()
    signal.signal(signal.SIGTERM, lambda _signal, _frame: stopped.set())
    signal.signal(signal.SIGINT, lambda _signal, _frame: stopped.set())
    with (directory / "host-samples.csv").open("w", encoding="ascii", buffering=1) as output:
        output.write(HEADER + "\n")
        while not stopped.is_set():
            output.write(take_sample(workspace, docker_root, int(time.time())) + "\n")
            stopped.wait(interval)


def classify_samples(directory: Path, now: int) -> tuple[str, int]:
    csv_file = directory / "host-samples.csv"
    if not csv_file.is_file():
        return "MISSING", 0
    try:
        raw = csv_file.read_text(encoding="ascii").splitlines()
    except (OSError, UnicodeError):
        return "INVALID", 0
    count = max(0, len(raw) - 1)
    if not raw or raw[0] != HEADER or count < 2:
        return "INVALID", count
    try:
        start = int((directory / "host-samples-start.txt").read_text(encoding="ascii").strip())
        if start < 0 or start > now:
            return "INVALID", count
        previous = None
        for row in raw[1:]:
            fields = row.split(",")
            if len(fields) != 8 or any(not re.fullmatch(r"[0-9]+", field) for field in fields):
                return "INVALID", count
            epoch = int(fields[0])
            if previous is None:
                if epoch < start or epoch - start > MAX_SAMPLE_GAP_SECONDS:
                    return "INVALID", count
            elif epoch <= previous or epoch - previous > MAX_SAMPLE_GAP_SECONDS:
                return "INVALID", count
            previous = epoch
        if previous is None or previous > now or now - previous > MAX_SAMPLE_GAP_SECONDS:
            return "INVALID", count
    except (OSError, ValueError):
        return "INVALID", count
    return "VALID", count


def receipt_stage(path: Path) -> str:
    try:
        if not path.is_file():
            return "NO_BUILD_RECEIPT"
        if path.stat().st_size == 0:
            return "NO_BUILD_RECEIPT"
        parsed = json.loads(path.read_text(encoding="utf-8"))
    except (ValueError, OSError):
        return "INVALID_RECEIPT"
    if not isinstance(parsed, dict):
        return "INVALID_RECEIPT"
    stage = parsed.get("stage")
    if stage is None:
        return "UNKNOWN"
    return stage if isinstance(stage, str) and stage.strip() else "INVALID_RECEIPT"


def _bounded_command(*command: str, timeout: int) -> str:
    try:
        result = subprocess.run(
            command,
            capture_output=True,
            text=True,
            check=False,
            timeout=timeout,
        )
    except (OSError, subprocess.TimeoutExpired):
        return "UNVERIFIED\n"
    return result.stdout if result.returncode == 0 else "UNVERIFIED\n"


def collect_final_host(workspace: Path) -> str:
    parts = ["Host memory:\n", _bounded_command("free", "-b", timeout=10)]
    parts.extend(
        [
            "Workspace and Docker filesystems:\n",
            _bounded_command("df", "-B1", str(workspace), timeout=10),
        ]
    )
    docker_root = _bounded_command(
        "docker", "info", "--format", "{{.DockerRootDir}}", timeout=10
    ).strip()
    if docker_root and docker_root != "UNVERIFIED":
        parts.append(_bounded_command("df", "-B1", docker_root, timeout=10))
    parts.extend(
        [
            "Docker image/storage totals (not archive transfer bytes):\n",
            _bounded_command("docker", "system", "df", timeout=15),
        ]
    )
    return "".join(parts)


def finalise(
    directory: Path,
    receipt: Path,
    evidence: Path,
    source_sha: str,
    attempt: int,
    workspace: Path,
    now: int | None = None,
) -> dict[str, object]:
    if not re.fullmatch(r"[0-9a-fA-F]{40}", source_sha) or attempt < 1:
        raise ValueError("Invalid CI source identity")
    directory.mkdir(parents=True, exist_ok=True)
    status, count = classify_samples(directory, int(time.time()) if now is None else now)
    result: dict[str, object] = {
        "source_sha": source_sha,
        "run_attempt": attempt,
        "build_stage": receipt_stage(receipt),
        "summary_present": (evidence / "summary.json").is_file(),
        "scope": "risk-command-hosted",
        "host_samples_status": status,
        "host_sample_count": count,
    }
    (directory / "stage.json").write_text(
        json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    (directory / "final-host.txt").write_text(
        collect_final_host(workspace), encoding="utf-8"
    )
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    subcommands = parser.add_subparsers(dest="operation", required=True)
    sampler = subcommands.add_parser("sample")
    sampler.add_argument("--directory", type=Path, required=True)
    sampler.add_argument("--workspace", type=Path, required=True)
    sampler.add_argument("--docker-root", type=Path, required=True)
    sampler.add_argument("--interval", type=int, default=SAMPLE_INTERVAL_SECONDS)
    collector = subcommands.add_parser("finalise")
    collector.add_argument("--directory", type=Path, required=True)
    collector.add_argument("--receipt", type=Path, required=True)
    collector.add_argument("--evidence", type=Path, required=True)
    collector.add_argument("--source-sha", required=True)
    collector.add_argument("--attempt", type=int, required=True)
    collector.add_argument("--workspace", type=Path, required=True)
    arguments = parser.parse_args()
    if arguments.operation == "sample":
        sample(arguments.directory, arguments.workspace, arguments.docker_root, arguments.interval)
        return
    report = finalise(
        directory=arguments.directory,
        receipt=arguments.receipt,
        evidence=arguments.evidence,
        source_sha=arguments.source_sha,
        attempt=arguments.attempt,
        workspace=arguments.workspace,
    )
    if report["host_samples_status"] != "VALID":
        print(
            f"::warning::Host sampling evidence is {report['host_samples_status']}; "
            "CI capacity data is incomplete."
        )
    print(json.dumps(report, sort_keys=True))


if __name__ == "__main__":
    main()
