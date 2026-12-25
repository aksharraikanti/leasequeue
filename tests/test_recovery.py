import hashlib
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from leasequeue.storage import DurabilityError, MAX_RECORD_BYTES, Queue, QueueError


def encoded(body):
    # Independent format fixture, not the implementation's encoder.
    raw = json.dumps(body, sort_keys=True, ensure_ascii=False,
                     separators=(",", ":"), allow_nan=False).encode("utf-8")
    envelope = dict(body, checksum=hashlib.sha256(raw).hexdigest())
    return json.dumps(envelope, ensure_ascii=False).encode("utf-8") + b"\n"


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "queue"
        with Queue(self.path):
            pass
        self.journal = self.path / "journal.jsonl"

    def test_known_journal_format_and_checksum(self):
        event = {"type": "enqueue", "id": "fixture", "payload": {"x": [1, None]}}
        self.journal.write_bytes(encoded({"v": 1, "seq": 1, "event": event}))
        with Queue(self.path) as queue:
            self.assertEqual(queue.jobs(), [{"id": "fixture", "payload": {"x": [1, None]},
                                             "state": "ready"}])
            queue.enqueue("two", {})
        lines = self.journal.read_bytes().splitlines()
        second = json.loads(lines[1])
        self.assertEqual(second["seq"], 2)
        self.assertEqual(second["v"], 1)
        checksum = second.pop("checksum")
        expected = hashlib.sha256(json.dumps(second, sort_keys=True,
                    separators=(",", ":")).encode("utf-8")).hexdigest()
        self.assertEqual(checksum, expected)

    def test_version_sequence_event_and_payload_corruption(self):
        body = {"v": 1, "seq": 1,
                "event": {"type": "enqueue", "id": "x", "payload": {}}}
        fixtures = [dict(body, v=2), dict(body, v=True), dict(body, seq=2),
                    dict(body, seq=True), dict(body, unexpected=1),
                    dict(body, event={"type": "unknown", "id": "x", "payload": {}}),
                    dict(body, event={"type": "enqueue", "id": "", "payload": {}}),
                    dict(body, event={"type": "enqueue", "id": "x", "payload": []})]
        for fixture in fixtures:
            with self.subTest(fixture=fixture):
                original = encoded(fixture)
                self.journal.write_bytes(original)
                with self.assertRaises(QueueError):
                    Queue(self.path)
                self.assertEqual(self.journal.read_bytes(), original)

    def test_mutated_checksums_and_duplicate_json_keys(self):
        with Queue(self.path) as queue:
            queue.enqueue("one", {"value": "original"})
            queue.enqueue("two", {})
        valid = self.journal.read_bytes()
        fixtures = [valid.replace(b'original', b'modified'), b'{"v":1,"v":1}\n',
                    b'[]\n', b'\xff\n', b'\n']
        for data in fixtures:
            with self.subTest(data=data[:30]):
                self.journal.write_bytes(data)
                with self.assertRaises(QueueError):
                    Queue(self.path)
                self.assertEqual(self.journal.read_bytes(), data)

    def test_duplicate_enqueue_with_valid_sequence_rejected(self):
        event = {"type": "enqueue", "id": "same", "payload": {}}
        data = encoded({"v": 1, "seq": 1, "event": event})
        data += encoded({"v": 1, "seq": 2, "event": event})
        self.journal.write_bytes(data)
        with self.assertRaisesRegex(QueueError, "duplicate"):
            Queue(self.path)
        self.assertEqual(self.journal.read_bytes(), data)

    def test_oversize_complete_and_incomplete_records_rejected(self):
        for suffix in (b"", b"\n"):
            data = b"x" * (MAX_RECORD_BYTES + 1) + suffix
            self.journal.write_bytes(data)
            with self.assertRaisesRegex(QueueError, "maximum size"):
                Queue(self.path)
            self.assertEqual(self.journal.read_bytes(), data)

    def test_short_writes_are_completed(self):
        real_write = os.write
        def short_write(fd, data):
            return real_write(fd, data[:7])
        with Queue(self.path) as queue:
            with mock.patch("leasequeue.storage.os.write", side_effect=short_write) as writer:
                self.assertTrue(queue.enqueue("short", {}))
                self.assertGreater(writer.call_count, 1)
        with Queue(self.path) as queue:
            self.assertEqual(queue.jobs()[0]["id"], "short")

    def test_partial_write_failure_poisons_handle_and_recovers(self):
        real_write = os.write
        calls = []
        def partial_then_fail(fd, data):
            calls.append(1)
            if len(calls) == 1:
                return real_write(fd, data[:11])
            raise OSError("injected disk failure")
        with Queue(self.path) as queue:
            queue.enqueue("saved", {})
            complete = self.journal.read_bytes()
            with mock.patch("leasequeue.storage.os.write", side_effect=partial_then_fail):
                with self.assertRaises(DurabilityError):
                    queue.enqueue("uncertain", {})
            with self.assertRaises(DurabilityError):
                queue.enqueue("later", {})
            with self.assertRaises(DurabilityError):
                queue.jobs()
        with Queue(self.path) as queue:
            self.assertEqual(self.journal.read_bytes(), complete)
            self.assertEqual([j["id"] for j in queue.jobs()], ["saved"])
            self.assertTrue(queue.enqueue("uncertain", {}))

    def test_zero_write_never_reports_success(self):
        with Queue(self.path) as queue:
            with mock.patch("leasequeue.storage.os.write", return_value=0):
                with self.assertRaises(DurabilityError):
                    queue.enqueue("zero", {})
        with Queue(self.path) as queue:
            self.assertEqual(queue.jobs(), [])

    def test_fsync_failure_requires_reopen_and_idempotent_reconciliation(self):
        with Queue(self.path) as queue:
            with mock.patch("leasequeue.storage.os.fsync", side_effect=OSError("fsync")):
                with self.assertRaises(DurabilityError):
                    queue.enqueue("uncertain", {"n": 1})
            self.assertEqual(queue.sequence, 0)
            with self.assertRaises(DurabilityError):
                queue.enqueue("another", {})
        # Full written bytes can survive an unsuccessful fsync. A caller must
        # reconcile by the original job ID, not assume the enqueue was absent.
        with Queue(self.path) as queue:
            self.assertFalse(queue.enqueue("uncertain", {"n": 1}))
            self.assertEqual(queue.sequence, 1)

    def test_open_and_tail_repair_failures_release_lock(self):
        with mock.patch("leasequeue.storage.os.fsync", side_effect=OSError("directory")):
            with self.assertRaises(QueueError):
                Queue(self.path)
        self.journal.write_bytes(b"partial")
        real_fsync = os.fsync
        count = []
        def fail_repair(fd):
            count.append(1)
            if len(count) == 3:
                raise OSError("repair fsync")
            return real_fsync(fd)
        with mock.patch("leasequeue.storage.os.fsync", side_effect=fail_repair):
            with self.assertRaises(QueueError):
                Queue(self.path)
        with Queue(self.path) as queue:
            queue.enqueue("after", {})

    def test_abrupt_exit_after_success_and_torn_tail(self):
        program = '''
import os, sys
from leasequeue.storage import Queue
q = Queue(sys.argv[1])
q.enqueue("durable", {"n": 7})
with open(q.directory / "journal.jsonl", "ab", buffering=0) as f:
    f.write(b'{"v":1,"seq":2')
    os.fsync(f.fileno())
os._exit(17)
'''
        result = subprocess.run([sys.executable, "-B", "-c", program, str(self.path)],
                                capture_output=True, timeout=10)
        self.assertEqual(result.returncode, 17, result.stderr)
        with Queue(self.path) as queue:
            self.assertEqual(queue.jobs()[0]["payload"], {"n": 7})
            self.assertTrue(queue.enqueue("next", {}))
        with Queue(self.path) as queue:
            self.assertEqual(queue.sequence, 2)

    def test_symlink_journal_rejected_without_modifying_target(self):
        self.journal.unlink()
        target = Path(self.temp.name) / "target"
        target.write_bytes(b"unchanged")
        self.journal.symlink_to(target)
        with self.assertRaises(QueueError):
            Queue(self.path)
        self.assertEqual(target.read_bytes(), b"unchanged")
