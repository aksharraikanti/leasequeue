import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


class LeaseCommandTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "queue"

    def run_cli(self, command, *args, expected=0):
        result = subprocess.run([sys.executable, "-B", "-m", "leasequeue", command,
                                 str(self.path), *map(str, args)],
                                capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, expected, result.stderr)
        if expected:
            self.assertEqual(result.stdout, "")
            self.assertNotIn("Traceback", result.stderr)
            return result
        return json.loads(result.stdout)

    def test_expiry_restart_stale_token_ack_and_dead_letter_round_trip(self):
        self.run_cli("enqueue", "a", '{"n":1}', "--max-attempts", 2)
        first = self.run_cli("claim", "--now", 10, "--lease-seconds", 5)["job"]
        self.assertEqual(first["id"], "a")
        self.assertIsNone(self.run_cli("claim", "--now", 14, "--lease-seconds", 1)["job"])
        second = self.run_cli("claim", "--now", 15, "--lease-seconds", 5)["job"]
        self.assertEqual(second["attempts"], 2)
        self.assertNotEqual(first["token"], second["token"])
        journal = self.path / "journal.jsonl"
        before = journal.read_bytes()
        self.run_cli("ack", "a", first["token"], "--now", 15, expected=2)
        self.assertEqual(journal.read_bytes(), before)
        self.run_cli("ack", "a", second["token"], "--now", 16)
        self.run_cli("enqueue", "b", '{}', "--max-attempts", 1)
        b = self.run_cli("claim", "--now", 16, "--lease-seconds", 1)["job"]
        self.run_cli("retry", "b", b["token"], "--now", 16)
        dead = self.run_cli("dead")
        self.assertEqual([j["id"] for j in dead["jobs"]], ["b"])
        self.assertEqual(dead["clock"], 16)
        self.assertEqual([j["state"] for j in self.run_cli("list", "--details")["jobs"]],
                         ["done", "dead"])
        self.assertIsNone(self.run_cli("claim", "--now", 100, "--lease-seconds", 1)["job"])
        self.assertFalse(self.run_cli("enqueue", "a", '{"n":1}', "--max-attempts", 2)["created"])

    def test_compaction_cli_preserves_restart_and_fences_old_token(self):
        self.run_cli("enqueue", "x", '{}', "--max-attempts", 2)
        first = self.run_cli("claim", "--now", 0, "--lease-seconds", 2)["job"]
        before = self.run_cli("list", "--details")
        self.assertEqual(self.run_cli("compact"), {"sequence": before["sequence"]})
        self.assertEqual(self.run_cli("list", "--details"), before)
        second = self.run_cli("claim", "--now", 2, "--lease-seconds", 2)["job"]
        self.assertNotEqual(first["token"], second["token"])
        self.run_cli("ack", "x", first["token"], "--now", 2, expected=2)
        self.run_cli("ack", "x", second["token"], "--now", 3)
        self.run_cli("compact")
        self.assertFalse(self.run_cli("enqueue", "x", '{}', "--max-attempts", 2)["created"])
        self.assertIsNone(self.run_cli("claim", "--now", 4, "--lease-seconds", 1)["job"])

    def test_missing_time_invalid_values_and_cap_conflict(self):
        self.run_cli("enqueue", "x", '{}')
        before = (self.path / "journal.jsonl").read_bytes()
        for args in [("claim",), ("claim", "--now", -1, "--lease-seconds", 1),
                     ("claim", "--now", 0, "--lease-seconds", 0),
                     ("enqueue", "x", '{}', "--max-attempts", 1),
                     ("enqueue", "other", '{}', "--max-attempts", 0),
                     ("ack", "missing", "token", "--now", 0)]:
            self.run_cli(*args, expected=2)
        self.assertEqual((self.path / "journal.jsonl").read_bytes(), before)
