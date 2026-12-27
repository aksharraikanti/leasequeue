import hashlib
import json
import os
import random
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from leasequeue.storage import DurabilityError, Queue, QueueError


def record(seq, event):
    body = {"v": 1, "seq": seq, "event": event}
    raw = json.dumps(body, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()
    return json.dumps(dict(body, checksum=hashlib.sha256(raw).hexdigest())).encode() + b"\n"


class LeaseTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "queue"

    def test_durable_expiry_stale_ack_retry_cap_and_idempotent_done(self):
        with Queue(self.path) as q:
            q.enqueue("a", {"n": 1}, max_attempts=2)
            q.enqueue("b", {}, max_attempts=1)
            a = q.claim(10, 5)
            b = q.claim(10, 5)
            a["payload"]["n"] = 99
            self.assertEqual(q.jobs()[0]["payload"], {"n": 1})
        with Queue(self.path) as q:
            self.assertEqual(q.clock, 10)
            q.ack("b", b["token"], 14)
            again = q.claim(15, 5)
            self.assertEqual(again["id"], "a")
            self.assertEqual(again["attempts"], 2)
            self.assertNotEqual(a["token"], again["token"])
            before = (self.path / "journal.jsonl").read_bytes()
            for token in (a["token"], b["token"], "wrong"):
                with self.assertRaises(QueueError):
                    q.ack("a", token, 15)
            with self.assertRaises(QueueError):
                q.retry("a", again["token"], 20)
            self.assertEqual((self.path / "journal.jsonl").read_bytes(), before)
            q.retry("a", again["token"], 16)
            self.assertIsNone(q.claim(16, 2))
            self.assertEqual([j["id"] for j in q.dead_letters()], ["a"])
            self.assertFalse(q.enqueue("b", {}, max_attempts=1))
            with self.assertRaises(QueueError):
                q.enqueue("b", {}, max_attempts=2)
        with Queue(self.path) as q:
            self.assertEqual([j["state"] for j in q.jobs()], ["dead", "done"])
            self.assertIsNone(q.claim(100, 1))
            with self.assertRaises(QueueError):
                q.claim(99, 1)
            self.assertEqual(q.clock, 100)

    def test_expired_final_attempt_becomes_dead_even_when_no_job_claimed(self):
        with Queue(self.path) as q:
            q.enqueue("x", {}, 1)
            q.claim(0, 1)
            self.assertIsNone(q.claim(1, 1))
            self.assertEqual(q.dead_letters()[0]["attempts"], 1)
        with Queue(self.path) as q:
            self.assertEqual(q.jobs()[0]["state"], "dead")

    def test_legacy_enqueue_replays_with_default_cap(self):
        self.path.mkdir()
        journal = self.path / "journal.jsonl"
        journal.write_bytes(record(1, {"type": "enqueue", "id": "old", "payload": {}}))
        with Queue(self.path) as q:
            self.assertFalse(q.enqueue("old", {}))
            self.assertEqual(q.jobs(details=True)[0]["max_attempts"], 3)
            self.assertEqual(q.claim(0, 1)["token"], "lease:2")

    def test_invalid_api_parameters_never_append(self):
        with Queue(self.path) as q:
            q.enqueue("x", {})
            q.claim(5, 3)
            before = (self.path / "journal.jsonl").read_bytes()
            for now, seconds in [(True, 1), (-1, 1), (4, 1), (5, 0), (5, True),
                                 (5, 1.0), (5, 1 << 63), (1 << 63, 1)]:
                with self.subTest(now=now, seconds=seconds), self.assertRaises(QueueError):
                    q.claim(now, seconds)
            for cap in (True, 0, 1001, 1.1):
                with self.assertRaises(QueueError):
                    q.enqueue("bad", {}, cap)
            self.assertEqual((self.path / "journal.jsonl").read_bytes(), before)

    def test_semantically_invalid_checksummed_transitions_are_not_repaired(self):
        self.path.mkdir()
        journal = self.path / "journal.jsonl"
        enqueue = {"type": "enqueue", "id": "a", "payload": {}, "max_attempts": 1}
        claim = {"type": "claim", "id": "a", "now": 2, "lease_seconds": 3, "token": "lease:2"}
        prefix = record(1, enqueue)
        failures = [(prefix, 2, dict(claim, token="lease:1")),
                    (prefix, 2, dict(claim, id=None, token=None)),
                    (prefix, 2, dict(claim, id="unknown")),
                    (prefix, 2, {"type": "ack", "id": "a", "token": "lease:2", "now": 2}),
                    (prefix + record(2, claim), 3,
                     {"type": "ack", "id": "a", "token": "lease:2", "now": 5}),
                    (prefix + record(2, claim), 3, dict(claim, now=1, token="lease:3")),
                    (b"", 1, dict(enqueue, max_attempts=True))]
        for initial, seq, event in failures:
            data = initial + record(seq, event)
            journal.write_bytes(data)
            with self.subTest(event=event), self.assertRaises(QueueError):
                Queue(self.path)
            self.assertEqual(journal.read_bytes(), data)

    def test_uncertain_fsync_for_each_transition_reconciles_on_reopen(self):
        for operation in ("claim", "ack", "retry"):
            path = self.path.parent / operation
            with Queue(path) as q:
                q.enqueue("x", {}, 1)
                lease = q.claim(0, 5) if operation != "claim" else None
                sequence = q.sequence
                prior = q.jobs(details=True)
                with mock.patch("leasequeue.storage.os.fsync", side_effect=OSError("injected")):
                    with self.assertRaises(DurabilityError):
                        if operation == "claim":
                            q.claim(0, 5)
                        else:
                            getattr(q, operation)("x", lease["token"], 1)
                self.assertEqual(q.sequence, sequence)
                self.assertEqual(q._delivery.jobs["x"]["state"], prior[0]["state"])
                for call in (q.jobs, q.dead_letters, lambda: q.claim(1, 1),
                             lambda: q.ack("x", "token", 1), lambda: q.retry("x", "token", 1)):
                    with self.assertRaises(DurabilityError):
                        call()
            with Queue(path) as q:
                self.assertEqual(q.sequence, sequence + 1)
                expected = {"claim": "leased", "ack": "done", "retry": "dead"}[operation]
                self.assertEqual(q.jobs()[0]["state"], expected)
                self.assertEqual(q.clock, 0 if operation == "claim" else 1)

    def test_partial_claim_tail_does_not_consume_attempt_or_clock(self):
        real_write = os.write
        calls = []
        def fail(fd, data):
            calls.append(1)
            if len(calls) == 1:
                return real_write(fd, data[:17])
            raise OSError("disk")
        with Queue(self.path) as q:
            q.enqueue("x", {})
            with mock.patch("leasequeue.storage.os.write", side_effect=fail):
                with self.assertRaises(DurabilityError):
                    q.claim(10, 5)
        with Queue(self.path) as q:
            self.assertEqual(q.sequence, 1)
            self.assertEqual(q.clock, 0)
            self.assertEqual(q.claim(0, 1)["attempts"], 1)

    def test_abrupt_exit_after_durable_ack_prevents_redelivery(self):
        code = '''
import os, sys
from leasequeue.storage import Queue
q = Queue(sys.argv[1])
q.enqueue("x", {})
lease = q.claim(0, 5)
q.ack("x", lease["token"], 1)
os._exit(23)
'''
        result = subprocess.run([sys.executable, "-B", "-c", code, str(self.path)],
                                capture_output=True, timeout=10)
        self.assertEqual(result.returncode, 23, result.stderr)
        with Queue(self.path) as q:
            self.assertEqual(q.jobs()[0]["state"], "done")
            self.assertIsNone(q.claim(100, 1))

    def test_seeded_independent_state_model_with_restarts(self):
        # The oracle materializes expired states first, then chooses ready FIFO;
        # it does not call the implementation's transition planner or encoder.
        for seed in range(24):
            rng = random.Random(seed)
            path = self.path.parent / ("model-" + str(seed))
            model = []
            seen_tokens = set()
            history = []
            now = 0
            q = Queue(path)
            try:
                for step in range(100):
                    now += rng.randrange(3)
                    action = rng.choice(("enqueue", "claim", "claim", "ack", "retry"))
                    if action == "enqueue":
                        job_id = "job-" + str(step)
                        cap = rng.randint(1, 3)
                        q.enqueue(job_id, {"n": step}, cap)
                        model.append(dict(id=job_id, payload={"n": step}, state="ready",
                                          attempts=0, max_attempts=cap, token=None, expires_at=None))
                    elif action == "claim":
                        seconds = rng.randint(1, 6)
                        for job in model:
                            if job["state"] == "leased" and job["expires_at"] <= now:
                                job.update(state="dead" if job["attempts"] == job["max_attempts"]
                                           else "ready", token=None, expires_at=None)
                        expected = next((j for j in model if j["state"] == "ready"), None)
                        actual = q.claim(now, seconds)
                        if expected is None:
                            self.assertIsNone(actual)
                        else:
                            self.assertEqual(actual["id"], expected["id"])
                            self.assertNotIn(actual["token"], seen_tokens)
                            seen_tokens.add(actual["token"])
                            expected.update(state="leased", attempts=expected["attempts"] + 1,
                                            expires_at=now + seconds, token=actual["token"])
                            history.append((expected["id"], actual["token"]))
                            self.assertEqual(actual, expected)
                    elif history:
                        job_id, token = rng.choice(history)
                        expected = next(j for j in model if j["id"] == job_id)
                        valid = (expected["state"] == "leased" and expected["token"] == token
                                 and now < expected["expires_at"])
                        if valid:
                            getattr(q, action)(job_id, token, now)
                            state = "done" if action == "ack" else (
                                "dead" if expected["attempts"] == expected["max_attempts"] else "ready")
                            expected.update(state=state, token=None, expires_at=None)
                        else:
                            sequence = q.sequence
                            with self.assertRaises(QueueError):
                                getattr(q, action)(job_id, token, now)
                            self.assertEqual(q.sequence, sequence)
                    self.assertEqual(q.jobs(details=True), model, (seed, step, action))
                    self.assertEqual(q.dead_letters(), [j for j in model if j["state"] == "dead"])
                    if step % 7 == 0:
                        sequence, clock = q.sequence, q.clock
                        q.compact()
                        self.assertEqual((q.sequence, q.clock), (sequence, clock))
                        self.assertEqual(q.jobs(details=True), model)
                    if step % 11 == 0:
                        q.close()
                        q = Queue(path)
                        self.assertEqual(q.jobs(details=True), model, (seed, step, "restart"))
            finally:
                q.close()
