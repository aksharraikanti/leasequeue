"""Deterministic delivery transitions; no filesystem or wall-clock access."""

MAX_TIME = (1 << 63) - 1
MAX_ATTEMPTS = 1000
DEFAULT_ATTEMPTS = 3


class QueueError(Exception):
    """Invalid input, conflicting ID, corrupt journal or unavailable queue."""


def integer(value, name, lower, upper):
    if type(value) is not int or not lower <= value <= upper:
        raise QueueError(name + " must be an integer in [" + str(lower) + ", " + str(upper) + "]")
    return value


class DeliveryState:
    def __init__(self):
        self.jobs = {}
        self.now = 0

    def add(self, job_id, max_attempts=DEFAULT_ATTEMPTS):
        integer(max_attempts, "max_attempts", 1, MAX_ATTEMPTS)
        if job_id in self.jobs:
            raise QueueError("duplicate enqueue in journal")
        self.jobs[job_id] = {"state": "ready", "attempts": 0,
                             "max_attempts": max_attempts, "token": None, "expires_at": None}

    def _clock(self, now):
        integer(now, "now", 0, MAX_TIME)
        if now < self.now:
            raise QueueError("now cannot move backward")

    def _eligible(self, now):
        for job_id, job in self.jobs.items():
            if job["state"] == "ready":
                return job_id
            if (job["state"] == "leased" and job["expires_at"] <= now
                    and job["attempts"] < job["max_attempts"]):
                return job_id
        return None

    def claim_event(self, now, lease_seconds, sequence):
        self._clock(now)
        integer(lease_seconds, "lease_seconds", 1, MAX_TIME - now)
        job_id = self._eligible(now)
        return {"type": "claim", "id": job_id, "now": now,
                "lease_seconds": lease_seconds,
                "token": None if job_id is None else "lease:" + str(sequence)}

    def prepare(self, event, sequence):
        """Validate a durable event and return changes without mutating state."""
        if type(event) is not dict or type(event.get("type")) is not str:
            raise QueueError("invalid delivery event")
        kind = event["type"]
        keys = {"type", "id", "now", "token"}
        if kind == "claim":
            keys.add("lease_seconds")
        elif kind not in ("ack", "retry"):
            raise QueueError("unsupported journal event")
        if set(event) != keys:
            raise QueueError("invalid delivery event fields")
        now = event["now"]
        self._clock(now)
        if kind == "claim":
            expected = self.claim_event(now, event["lease_seconds"], sequence)
            if event != expected:
                raise QueueError("claim does not match FIFO selection or sequence token")
            changes = {}
            for job_id, job in self.jobs.items():
                if job["state"] == "leased" and job["expires_at"] <= now:
                    state = "dead" if job["attempts"] >= job["max_attempts"] else "ready"
                    changes[job_id] = dict(job, state=state, token=None, expires_at=None)
            job_id = event["id"]
            if job_id is not None:
                job = changes.get(job_id, self.jobs[job_id])
                changes[job_id] = dict(job, state="leased", attempts=job["attempts"] + 1,
                                      token=event["token"], expires_at=now + event["lease_seconds"])
            return changes, now
        job_id = event["id"]
        if type(job_id) is not str or job_id not in self.jobs:
            raise QueueError("unknown job ID")
        job = self.jobs[job_id]
        if (job["state"] != "leased" or type(event["token"]) is not str
                or event["token"] != job["token"] or now >= job["expires_at"]):
            raise QueueError("lease token is stale or lease has expired")
        state = "done" if kind == "ack" else (
            "dead" if job["attempts"] >= job["max_attempts"] else "ready")
        return {job_id: dict(job, state=state, token=None, expires_at=None)}, now

    def commit(self, prepared):
        changes, now = prepared
        self.jobs.update(changes)
        self.now = now
