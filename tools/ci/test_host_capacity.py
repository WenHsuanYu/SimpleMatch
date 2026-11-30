"""Focused contract tests for hosted risk-command capacity evidence."""

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from host_capacity import (
    HEADER,
    classify_samples,
    finalise,
    parse_cpu,
    parse_mem_available,
    parse_network_bytes,
    receipt_stage,
)


class HostCapacityTest(unittest.TestCase):
    def test_linux_counter_parsers_are_explicit_and_cumulative(self):
        self.assertEqual(parse_cpu("cpu 10 20 30 40 50 60 70 80 90 100\n"), (270, 90))
        self.assertEqual(parse_mem_available("MemTotal: 100 kB\nMemAvailable: 55 kB\n"), 56320)
        network = (
            "Inter-| Receive | Transmit\n"
            " face |bytes packets |bytes packets\n"
            "    lo: 100 0 0 0 0 0 0 0 200 0 0 0 0 0 0 0\n"
            "  eth0: 111 0 0 0 0 0 0 0 222 0 0 0 0 0 0 0\n"
            "  eth1: 333 0 0 0 0 0 0 0 444 0 0 0 0 0 0 0\n"
        )
        self.assertEqual(parse_network_bytes(network), (444, 666))

    def test_success_requires_contiguous_numeric_window(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "host-samples-start.txt").write_text("100\n")
            (root / "host-samples.csv").write_text(
                HEADER + "\n"
                + "100,1,2,3,4,5,6,7\n"
                + "115,2,3,4,5,6,7,8\n"
            )
            self.assertEqual(classify_samples(root, now=120), ("VALID", 2))
            (root / "host-samples.csv").write_text(
                HEADER + "\n"
                + "100,1,2,3,4,5,6,7\n"
                + "161,2,3,4,5,6,7,8\n"
            )
            self.assertEqual(classify_samples(root, now=170), ("INVALID", 2))

    def test_missing_malformed_and_stale_samples_are_not_certified(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.assertEqual(classify_samples(root, now=200), ("MISSING", 0))
            (root / "host-samples-start.txt").write_text("100\n")
            (root / "host-samples.csv").write_text(HEADER + "\n100,1,2,3,4,5,6,7\n")
            self.assertEqual(classify_samples(root, now=110), ("INVALID", 1))
            (root / "host-samples.csv").write_text(
                HEADER + "\n100,1,2,3,4,5,6,7\n115,2,3,4,5,6,seven,8\n"
            )
            self.assertEqual(classify_samples(root, now=120), ("INVALID", 2))
            (root / "host-samples.csv").write_text(
                HEADER + "\n100,1,2,3,4,5,6,7\n115,2,3,4,5,6,7,8\n"
            )
            self.assertEqual(classify_samples(root, now=200), ("INVALID", 2))

    def test_unreadable_or_non_ascii_samples_are_invalid_not_exceptions(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "host-samples.csv").write_bytes(b"\xff")
            self.assertEqual(classify_samples(root, now=200), ("INVALID", 0))
            with patch("host_capacity.Path.read_text", side_effect=OSError("unreadable")):
                self.assertEqual(classify_samples(root, now=200), ("INVALID", 0))

    def test_build_receipt_missing_invalid_and_valid_distinct(self):
        with tempfile.TemporaryDirectory() as directory:
            receipt = Path(directory) / "inputs.json"
            self.assertEqual(receipt_stage(receipt), "NO_BUILD_RECEIPT")
            receipt.write_text("{")
            self.assertEqual(receipt_stage(receipt), "INVALID_RECEIPT")
            receipt.write_text("{}")
            self.assertEqual(receipt_stage(receipt), "UNKNOWN")
            receipt.write_text('{"stage": null}')
            self.assertEqual(receipt_stage(receipt), "UNKNOWN")
            receipt.write_text('{"stage": ""}')
            self.assertEqual(receipt_stage(receipt), "INVALID_RECEIPT")
            receipt.write_text('{"stage": "BUILD_COMPLETE"}')
            self.assertEqual(receipt_stage(receipt), "BUILD_COMPLETE")

    def test_finaliser_preserves_advisory_status_and_provenance(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            evidence = root / "evidence"
            evidence.mkdir()
            (evidence / "summary.json").write_text('{"status":"PASS"}')
            with patch("host_capacity.collect_final_host", return_value="host sample\n"):
                result = finalise(
                    directory=root,
                    receipt=root / "missing-inputs.json",
                    evidence=evidence,
                    source_sha="a" * 40,
                    attempt=3,
                    workspace=root,
                    now=150,
                )
            self.assertEqual(result["host_samples_status"], "MISSING")
            self.assertEqual(result["host_sample_count"], 0)
            self.assertEqual(result["build_stage"], "NO_BUILD_RECEIPT")
            self.assertTrue(result["summary_present"])
            self.assertEqual(result["source_sha"], "a" * 40)
            self.assertEqual(json.loads((root / "stage.json").read_text()), result)
            self.assertEqual((root / "final-host.txt").read_text(), "host sample\n")


if __name__ == "__main__":
    unittest.main()
