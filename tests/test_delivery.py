import copy
import unittest

from leasequeue.delivery import DeliveryState, MAX_TIME, QueueError


class DeliveryTests(unittest.TestCase):
    def setUp(self):
        self.state = DeliveryState()
        self.sequence = 0

    def commit(self, event):
        self.sequence += 1
        self.state.commit(self.state.prepare(event, self.sequence))

    def claim(self, now, seconds=5):
        event = self.state.claim_event(now, seconds, self.sequence + 1)
        self.commit(event)
        return event

    def test_expiry_boundary_fifo_caps_and_acknowledgment(self):
        self.state.add("first", 2)
        self.state.add("second", 1)
        first = self.claim(10)
        second = self.claim(11)
        self.assertEqual((first["id"], second["id"]), ("first", "second"))
        self.assertIsNone(self.claim(14)["id"])
        retry = self.claim(15)
        self.assertEqual(retry["id"], "first")
        self.assertNotEqual(retry["token"], first["token"])
        before = copy.deepcopy(self.state.jobs)
        with self.assertRaises(QueueError):
            self.state.prepare({"type": "ack", "id": "first", "token": first["token"],
                                "now": 15}, self.sequence + 1)
        self.assertEqual(self.state.jobs, before)
        self.commit({"type": "ack", "id": "first", "token": retry["token"], "now": 16})
        self.assertIsNone(self.claim(16)["id"])
        self.assertEqual(self.state.jobs["first"]["state"], "done")
        self.assertEqual(self.state.jobs["second"]["state"], "dead")

    def test_prepare_is_pure_and_retry_consumes_attempts_only_on_claim(self):
        self.state.add("x", 2)
        event = self.state.claim_event(0, 10, 1)
        prepared = self.state.prepare(event, 1)
        self.assertEqual(self.state.jobs["x"]["attempts"], 0)
        self.state.commit(prepared)
        self.sequence = 1
        self.commit({"type": "retry", "id": "x", "token": event["token"], "now": 1})
        self.assertEqual(self.state.jobs["x"]["attempts"], 1)
        final = self.claim(1)
        self.commit({"type": "retry", "id": "x", "token": final["token"], "now": 2})
        self.assertEqual(self.state.jobs["x"]["state"], "dead")
        self.assertIsNone(self.claim(2)["id"])

    def test_invalid_clock_duration_tokens_schema_and_selection(self):
        self.state.add("x")
        claim = self.claim(5)
        fixtures = [dict(type="ack", id="x", token="wrong", now=6),
                    dict(type="ack", id="x", token=claim["token"], now=10),
                    dict(type="retry", id="missing", token="wrong", now=6),
                    dict(type="ack", id=[], token="wrong", now=6),
                    dict(type="ack", id="x", token=claim["token"], now=True),
                    dict(type="ack", id="x", token=claim["token"], now=4),
                    dict(type="claim", id="x", token="lease:2", now=6, lease_seconds=5),
                    dict(type="claim", id=None, token=None, now=6, lease_seconds=0),
                    dict(type="claim", id=None, token=None, now=MAX_TIME, lease_seconds=1),
                    dict(type="unknown"), dict(type="ack")]
        for event in fixtures:
            before = copy.deepcopy(self.state.jobs)
            with self.subTest(event=event), self.assertRaises(QueueError):
                self.state.prepare(event, 2)
            self.assertEqual(self.state.jobs, before)
            self.assertEqual(self.state.now, 5)
        for cap in (True, 0, 1001, 1.0):
            with self.assertRaises(QueueError):
                self.state.add("invalid", cap)
