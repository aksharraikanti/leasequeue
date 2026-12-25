import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from leasequeue.storage import Queue


class CommandLineTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "queue"

    def run_cli(self, *args, input=None):
        return subprocess.run([sys.executable, "-B", "-m", "leasequeue", *map(str, args)],
                              input=input, capture_output=True, text=True, timeout=10)

    def test_version(self):
        result = self.run_cli("--version")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertRegex(result.stdout, r"^\d+\.\d+\.\d+\n$")

    def test_restart_round_trip_and_idempotent_cli(self):
        result = self.run_cli("init", self.path)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout), {"sequence": 0})
        result = self.run_cli("enqueue", self.path, "one", '{"task":"☃"}')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout), {"id": "one", "created": True})
        result = self.run_cli("enqueue", self.path, "one", "-", input='{"task":"☃"}')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout), {"id": "one", "created": False})
        result = self.run_cli("list", self.path)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout), {"sequence": 1, "jobs": [
            {"id": "one", "payload": {"task": "☃"}, "state": "ready"}]})

    def test_conflicting_cli_has_no_output_or_mutation(self):
        with Queue(self.path) as queue:
            queue.enqueue("one", {"n": 1})
        journal = self.path / "journal.jsonl"
        before = journal.read_bytes()
        result = self.run_cli("enqueue", self.path, "one", '{"n":2}')
        self.assertEqual(result.returncode, 2)
        self.assertEqual(result.stdout, "")
        self.assertIn("different payload", result.stderr)
        self.assertNotIn("Traceback", result.stderr)
        self.assertEqual(journal.read_bytes(), before)

    def test_invalid_json_and_bounded_stdin(self):
        for payload in ('{', '{"x":1,"x":2}', '{"x":NaN}', 'x' * 131073):
            result = self.run_cli("enqueue", self.path, "one", "-", input=payload)
            self.assertEqual(result.returncode, 2)
            self.assertEqual(result.stdout, "")
            self.assertNotIn("Traceback", result.stderr)
        self.assertFalse(self.path.exists())

    def test_lock_is_exclusive_across_processes(self):
        with Queue(self.path):
            result = self.run_cli("list", self.path)
            self.assertEqual(result.returncode, 2)
            self.assertIn("locked", result.stderr)
            self.assertEqual(result.stdout, "")
        self.assertEqual(self.run_cli("list", self.path).returncode, 0)

    def test_corruption_stops_cli_without_repair(self):
        with Queue(self.path):
            pass
        journal = self.path / "journal.jsonl"
        journal.write_bytes(b"bad\n")
        result = self.run_cli("list", self.path)
        self.assertEqual(result.returncode, 2)
        self.assertEqual(result.stdout, "")
        self.assertEqual(journal.read_bytes(), b"bad\n")

    def test_missing_command_returns_usage_error(self):
        result = self.run_cli()
        self.assertEqual(result.returncode, 2)
        self.assertIn("usage:", result.stderr)
