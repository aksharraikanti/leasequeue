import json
import math
import tempfile
import unittest
from pathlib import Path

from leasequeue.storage import MAX_PAYLOAD_BYTES, Queue, QueueError, parse_json


class StorageTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "queue"

    def test_restart_and_idempotency(self):
        payload = {"message": "snowman ☃", "nested": [1, True, None]}
        with Queue(self.path) as queue:
            self.assertTrue(queue.enqueue("first", payload))
            before = (self.path / "journal.jsonl").read_bytes()
            self.assertFalse(queue.enqueue("first", dict(reversed(list(payload.items())))))
            self.assertEqual((self.path / "journal.jsonl").read_bytes(), before)
            with self.assertRaises(QueueError):
                queue.enqueue("first", {"different": True})
            queue.enqueue("second", {})
            self.assertEqual(queue.sequence, 2)
        with Queue(self.path) as queue:
            self.assertEqual(queue.jobs(), [
                {"id": "first", "payload": payload, "state": "ready"},
                {"id": "second", "payload": {}, "state": "ready"}])
            self.assertFalse(queue.enqueue("first", payload))
            self.assertEqual(queue.sequence, 2)

    def test_mutations_do_not_change_durable_state(self):
        value = {"items": [1]}
        with Queue(self.path) as queue:
            queue.enqueue("x", value)
            value["items"].append(2)
            queue.jobs()[0]["payload"]["items"].append(3)
            self.assertEqual(queue.jobs()[0]["payload"], {"items": [1]})
        with Queue(self.path) as queue:
            self.assertEqual(queue.jobs()[0]["payload"], {"items": [1]})

    def test_exclusive_lock_and_reopen_after_close(self):
        with Queue(self.path) as first:
            with self.assertRaisesRegex(QueueError, "locked"):
                Queue(self.path)
            first.enqueue("still-owned", {})
        with Queue(self.path) as queue:
            self.assertEqual(len(queue.jobs()), 1)
        queue.close()
        with self.assertRaisesRegex(QueueError, "closed"):
            queue.enqueue("closed", {})

    def test_input_rejection_leaves_journal_unchanged(self):
        deep = {}
        for _ in range(34):
            deep = {"next": deep}
        cycle = {}
        cycle["self"] = cycle
        invalid = [("", {}), ("x\n", {}), ("x" * 129, {}), (True, {}),
                   ("x", []), ("x", {1: "key"}), ("x", {"a": (1, 2)}),
                   ("x", {"a": math.nan}), ("x", {"a": math.inf}),
                   ("x", deep), ("x", cycle), ("\ud800", {}),
                   ("x", {"a": "\ud800"})]
        with Queue(self.path) as queue:
            for job_id, payload in invalid:
                with self.subTest(job_id=repr(job_id), payload_type=type(payload).__name__):
                    with self.assertRaises(QueueError):
                        queue.enqueue(job_id, payload)
            self.assertEqual((self.path / "journal.jsonl").read_bytes(), b"")
            self.assertEqual(queue.jobs(), [])

    def test_exact_payload_byte_limit(self):
        # Canonical JSON for {"x":"..."} adds eight bytes.
        with Queue(self.path) as queue:
            queue.enqueue("max", {"x": "a" * (MAX_PAYLOAD_BYTES - 8)})
            with self.assertRaisesRegex(QueueError, "65536"):
                queue.enqueue("over", {"x": "a" * (MAX_PAYLOAD_BYTES - 7)})
            with self.assertRaises(QueueError):
                queue.enqueue("unicode-over", {"x": "☃" * MAX_PAYLOAD_BYTES})
        with Queue(self.path) as queue:
            self.assertEqual(len(queue.jobs()), 1)

    def test_strict_json_input(self):
        for text in ['{"x":1,"x":2}', '{"x":NaN}', '{"x":Infinity}', '{']:
            with self.subTest(text=text), self.assertRaises(QueueError):
                parse_json(text)
        self.assertEqual(parse_json('{"x":1}'), {"x": 1})

    def test_torn_tail_is_removed_before_append(self):
        with Queue(self.path) as queue:
            queue.enqueue("one", {})
        journal = self.path / "journal.jsonl"
        complete = journal.read_bytes()
        journal.write_bytes(complete + b'{"v":1,"seq":2')
        with Queue(self.path) as queue:
            self.assertEqual(journal.read_bytes(), complete)
            self.assertEqual(queue.sequence, 1)
            queue.enqueue("two", {"n": 2})
        with Queue(self.path) as queue:
            self.assertEqual([job["id"] for job in queue.jobs()], ["one", "two"])

    def test_empty_torn_journal(self):
        with Queue(self.path):
            pass
        journal = self.path / "journal.jsonl"
        journal.write_bytes(b'{')
        with Queue(self.path) as queue:
            self.assertEqual(queue.jobs(), [])
            self.assertEqual(journal.read_bytes(), b"")

    def test_complete_malformed_record_is_never_discarded(self):
        with Queue(self.path) as queue:
            queue.enqueue("one", {})
        journal = self.path / "journal.jsonl"
        original = journal.read_bytes() + b'not-json\n' + b'partial'
        journal.write_bytes(original)
        with self.assertRaises(QueueError):
            Queue(self.path)
        self.assertEqual(journal.read_bytes(), original)
