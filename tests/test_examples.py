import json
import subprocess
import sys
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


class RestartDemoTests(unittest.TestCase):
    def test_fresh_process_demo_matches_retained_transcript(self):
        # Invoke by absolute path from elsewhere: no installed package or cwd assumption.
        result = subprocess.run([sys.executable, "-B", str(ROOT / "examples/restart_demo.py")],
                                cwd=ROOT.parent, capture_output=True, text=True, timeout=90)
        self.assertEqual(result.returncode, 0, result.stderr)
        expected = json.loads((ROOT / "examples/restart-expected.json").read_text())
        actual = json.loads(result.stdout)
        self.assertEqual(actual, expected)
        steps = actual["steps"]
        self.assertEqual(len(steps), 15)
        self.assertEqual(steps[1]["result"]["job"]["token"], "lease:2")
        self.assertEqual(steps[4]["result"]["job"]["token"], "lease:3")
        self.assertEqual(steps[5]["exit"], 2)
        self.assertEqual(steps[11]["result"]["jobs"][0]["state"], "dead")
        self.assertFalse(steps[12]["result"]["created"])
        self.assertIsNone(steps[13]["result"]["job"])
        self.assertEqual([job["state"] for job in steps[14]["result"]["jobs"]],
                         ["done", "dead"])
