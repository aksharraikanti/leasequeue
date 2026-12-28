import json
import subprocess
import sys
import unittest
from pathlib import Path

from examples.replay_benchmark import measure


ROOT = Path(__file__).resolve().parents[1]


class MeasurementTests(unittest.TestCase):
    def test_bounded_real_measurements_preserve_state_and_emit_raw_samples(self):
        result = subprocess.run(
            [sys.executable, "-B", "-m", "examples.replay_benchmark",
             "--jobs", "32", "--history", "320", "--samples", "3"],
            cwd=ROOT, capture_output=True, text=True, timeout=90)
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["format"], 1)
        self.assertEqual(report["parameters"], {"jobs": 32, "history": 320, "samples": 3})
        self.assertEqual(len(report["samples"]), 3)
        sizes = []
        for index, sample in enumerate(report["samples"]):
            self.assertEqual(sample["sample"], index)
            self.assertEqual(sample["sequence"], 416)
            self.assertEqual(sample["clock"], 64)
            sizes.append((sample["journal_before_bytes"], sample["journal_after_bytes"]))
            self.assertGreater(sizes[-1][0], sizes[-1][1])
            for field in ("replay_before_ns", "compact_ns", "replay_after_ns"):
                self.assertIs(type(sample[field]), int)
                self.assertGreaterEqual(sample[field], 0)
        self.assertEqual(sizes, [sizes[0]] * 3)
        self.assertEqual(set(report["source_sha256"]),
                         {"leasequeue/storage.py", "leasequeue/delivery.py",
                          "examples/replay_benchmark.py"})
        for digest in report["source_sha256"].values():
            self.assertEqual(len(digest), 64)
            int(digest, 16)
        self.assertGreater(report["environment"]["timer_resolution_seconds"], 0)
        # Retain the complete actual report in CI logs for subsequent evidence review.
        # No wall-time ratio is a test assertion.
        print("LEASEQUEUE_MEASUREMENT " + json.dumps(report, sort_keys=True), flush=True)

    def test_no_history_and_one_job_are_supported(self):
        report = measure(jobs=1, history=0, samples=1)
        self.assertEqual(report["samples"][0]["sequence"], 3)
        self.assertEqual(report["samples"][0]["clock"], 1)

    def test_input_bounds_reject_before_creating_a_queue(self):
        from unittest.mock import patch
        with patch("examples.replay_benchmark.tempfile.TemporaryDirectory") as temporary:
            for arguments in ({"jobs": 0}, {"jobs": True}, {"jobs": 1001},
                              {"history": -1}, {"history": 5001},
                              {"samples": 0}, {"samples": 8},
                              {"jobs": 1000, "history": 5000, "samples": 7}):
                with self.assertRaises(ValueError):
                    measure(**arguments)
            temporary.assert_not_called()

    def test_cli_reports_invalid_profile_without_a_traceback(self):
        result = subprocess.run([sys.executable, "-B", "-m", "examples.replay_benchmark",
                                 "--jobs", "0"], cwd=ROOT,
                                capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 2)
        self.assertEqual(result.stdout, "")
        self.assertNotIn("Traceback", result.stderr)
