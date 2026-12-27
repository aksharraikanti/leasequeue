import copy
import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from leasequeue.storage import MAX_PAYLOAD_BYTES, Queue, QueueError, SNAPSHOT_MAGIC


def record(seq, event):
    body = dict(v=1, seq=seq, event=event)
    raw = json.dumps(body, sort_keys=True, ensure_ascii=False,
                     separators=(",", ":"), allow_nan=False).encode()
    return json.dumps(dict(body, checksum=hashlib.sha256(raw).hexdigest())).encode() + b"\n"


class CompactionTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "queue"
        self.journal = self.path / "journal.jsonl"

    def test_all_states_clock_tokens_order_idempotency_and_later_appends(self):
        with Queue(self.path) as q:
            for name, cap in [("done", 3), ("dead", 1), ("leased", 2), ("ready", 3)]:
                q.enqueue(name, {"name": name}, cap)
            done = q.claim(10, 5)
            q.ack("done", done["token"], 11)
            dead = q.claim(11, 5)
            q.retry("dead", dead["token"], 12)
            leased = q.claim(12, 5)
            expected, sequence, clock = q.jobs(details=True), q.sequence, q.clock
            q.compact()
            self.assertEqual(q.jobs(details=True), expected)
            self.assertEqual((q.sequence, q.clock), (sequence, clock))
            self.assertEqual(self.journal.stat().st_mode & 0o777, 0o600)
            with self.assertRaisesRegex(QueueError, "locked"):
                Queue(self.path)
            q.enqueue("later", {})  # Must append to the replacement inode.
        with Queue(self.path) as q:
            self.assertEqual(q.jobs(details=True)[:4], expected)
            self.assertEqual(q.sequence, sequence + 1)
            self.assertEqual(q.clock, clock)
            self.assertFalse(q.enqueue("done", {"name": "done"}))
            self.assertFalse(q.enqueue("dead", {"name": "dead"}, 1))
            q.ack("leased", leased["token"], 13)
            self.assertEqual(q.claim(13, 5)["id"], "ready")
            q.compact()
        with Queue(self.path) as q:
            self.assertEqual([j["state"] for j in q.jobs()],
                             ["done", "dead", "done", "leased", "ready"])
            self.assertEqual(q.claim(14, 5)["id"], "later")

    def test_empty_checkpoint_and_repeated_compaction_preserve_sequence(self):
        with Queue(self.path) as q:
            q.compact()
            self.assertEqual(q.sequence, 0)
        with Queue(self.path) as q:
            q.enqueue("x", {})
            q.compact()
            first = self.journal.read_bytes()
            q.compact()
            self.assertEqual(self.journal.read_bytes(), first)
            self.assertEqual(q.claim(0, 1)["token"], "lease:2")
        with Queue(self.path) as q:
            self.assertEqual(q.sequence, 2)

    def test_bounded_per_job_records_and_torn_post_snapshot_tail(self):
        with Queue(self.path) as q:
            q.enqueue("max", {"x": "a" * (MAX_PAYLOAD_BYTES - 8)})
            for now in range(30):
                q.claim(now, 1)
            before = self.journal.stat().st_size
            q.compact()
            self.assertLess(self.journal.stat().st_size, before)
            expected, sequence = q.jobs(details=True), q.sequence
        complete = self.journal.read_bytes()
        self.journal.write_bytes(complete + b'{"v":1')
        with Queue(self.path) as q:
            self.assertEqual(q.jobs(details=True), expected)
            self.assertEqual(q.sequence, sequence)
            self.assertEqual(self.journal.read_bytes(), complete)
            q.enqueue("after", {})
        with Queue(self.path) as q:
            self.assertEqual(q.sequence, sequence + 1)

    def test_independent_checkpoint_fixture_and_strict_rejection(self):
        self.path.mkdir()
        header = dict(type="snapshot", clock=10, count=1)
        item = dict(type="snapshot_job", id="x", payload={"v": 1},
                    delivery=dict(state="leased", attempts=1, max_attempts=2,
                                  token="lease:2", expires_at=15))
        valid = SNAPSHOT_MAGIC + record(3, header) + record(3, item)
        self.journal.write_bytes(valid)
        with Queue(self.path) as q:
            self.assertEqual((q.sequence, q.clock), (3, 10))
            self.assertEqual(q.claim(15, 2)["token"], "lease:4")
        bad = []
        for changes in [dict(state=[]), dict(attempts=True), dict(attempts=0),
                        dict(max_attempts=0), dict(token="lease:4"), dict(token="lease:02"),
                        dict(token="lease:0"), dict(token="lease:²"), dict(expires_at=True),
                        dict(state="done"), dict(state="dead", token=None, expires_at=None)]:
            changed = copy.deepcopy(item)
            changed["delivery"].update(changes)
            bad.append(SNAPSHOT_MAGIC + record(3, header) + record(3, changed))
        bad += [SNAPSHOT_MAGIC + record(3, dict(header, count=True)),
                SNAPSHOT_MAGIC + record(3, dict(header, count=4)),
                SNAPSHOT_MAGIC + record(3, dict(header, clock=-1)),
                SNAPSHOT_MAGIC + record(True, header) + record(3, item),
                SNAPSHOT_MAGIC + record(3, header) + record(2, item),
                SNAPSHOT_MAGIC + record(3, dict(header, count=2)) + record(3, item) * 2,
                valid + record(3, dict(type="enqueue", id="y", payload={})),
                valid.replace(b'"v": 1}', b'"v": 2}'),
                valid + b'bad\npartial']
        # A checkpoint is indivisible: unlike a later journal tail, no prefix
        # of its marker/header/job records may be repaired by truncation.
        bad += [valid[:cut] for cut in [1, len(SNAPSHOT_MAGIC)-1, len(SNAPSHOT_MAGIC),
                                      len(SNAPSHOT_MAGIC)+10, len(valid)-1]]
        for data in bad:
            self.journal.write_bytes(data)
            with self.subTest(data=data[-100:]):
                with self.assertRaises(QueueError):
                    Queue(self.path)
                self.assertEqual(self.journal.read_bytes(), data)

    def test_orphan_temporary_files_are_ignored(self):
        with Queue(self.path) as q:
            q.enqueue("saved", {})
        (self.path / ".compact-orphan").write_bytes(b"incomplete")
        with Queue(self.path) as q:
            self.assertEqual(q.jobs()[0]["id"], "saved")
            q.compact()
        with Queue(self.path) as q:
            self.assertEqual(q.jobs()[0]["id"], "saved")
