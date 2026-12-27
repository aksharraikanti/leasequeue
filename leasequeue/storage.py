"""Versioned durable queue journal. Local filesystems on macOS/Linux only."""

import copy
import fcntl
import hashlib
import json
import math
import os
import tempfile
from pathlib import Path

from leasequeue.delivery import DEFAULT_ATTEMPTS, MAX_ATTEMPTS, MAX_TIME, DeliveryState, QueueError, integer


MAX_PAYLOAD_BYTES = 65536
MAX_RECORD_BYTES = 131072
MAX_DEPTH = 32
SNAPSHOT_MAGIC = b"LEASEQUEUE SNAPSHOT 1\n"


class DurabilityError(QueueError):
    """An I/O failure made the outcome uncertain; close and reopen."""


def _canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True,
                      separators=(",", ":"), allow_nan=False).encode("utf-8")


def _pairs(items):
    result = {}
    for key, value in items:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def _constant(value):
    raise ValueError("nonfinite JSON number")


def parse_json(text):
    """Strict JSON used by both the journal and CLI input."""
    try:
        return json.loads(text, object_pairs_hook=_pairs, parse_constant=_constant)
    except (ValueError, RecursionError, UnicodeError) as exc:
        raise QueueError("invalid JSON") from exc


def _validate_value(value, depth=0):
    if depth > MAX_DEPTH:
        raise QueueError("payload exceeds maximum nesting depth")
    if type(value) is dict:
        for key, child in value.items():
            if type(key) is not str:
                raise QueueError("payload keys must be strings")
            _validate_value(child, depth + 1)
    elif type(value) is list:
        for child in value:
            _validate_value(child, depth + 1)
    elif type(value) not in (str, int, float, bool, type(None)):
        raise QueueError("payload must contain only JSON values")
    elif type(value) is float and not math.isfinite(value):
        raise QueueError("payload numbers must be finite")


def _validated(job_id, payload):
    if (type(job_id) is not str or not 1 <= len(job_id) <= 128
            or any(ord(c) < 32 for c in job_id)):
        raise QueueError("job ID must contain 1-128 characters without controls")
    if type(payload) is not dict:
        raise QueueError("payload must be a JSON object")
    _validate_value(payload)
    try:
        encoded = _canonical(payload)
        job_id.encode("utf-8")
    except (ValueError, UnicodeError, RecursionError) as exc:
        raise QueueError("payload and ID must be valid bounded UTF-8 JSON") from exc
    if len(encoded) > MAX_PAYLOAD_BYTES:
        raise QueueError("payload exceeds 65536 UTF-8 bytes")
    return encoded


def _record(sequence, event):
    body = {"v": 1, "seq": sequence, "event": event}
    envelope = dict(body, checksum=hashlib.sha256(_canonical(body)).hexdigest())
    return _canonical(envelope) + b"\n"


def _entry(line):
    entry = parse_json(line.decode("utf-8"))
    if type(entry) is not dict or set(entry) != {"v", "seq", "event", "checksum"}:
        raise QueueError("invalid journal envelope")
    if type(entry["v"]) is not int or entry["v"] != 1:
        raise QueueError("unsupported journal version")
    if type(entry["event"]) is not dict:
        raise QueueError("invalid journal event")
    body = {key: entry[key] for key in ("v", "seq", "event")}
    if entry["checksum"] != hashlib.sha256(_canonical(body)).hexdigest():
        raise QueueError("journal checksum mismatch")
    return entry


def _write_all(fd, data):
    remaining = memoryview(data)
    while remaining:
        written = os.write(fd, remaining)
        if written <= 0:
            raise OSError("journal write made no progress")
        remaining = remaining[written:]


def _sync_directory(path):
    fd = os.open(str(path), os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class Queue:
    """Own a directory until close; successful mutations follow journal fsync."""

    def __init__(self, directory):
        self.directory = Path(directory)
        self._lock = None
        self._file = None
        self._poisoned = False
        self._jobs = {}
        self._delivery = DeliveryState()
        self.sequence = 0
        try:
            try:
                self.directory.mkdir(mode=0o700)
            except FileExistsError:
                if not self.directory.is_dir():
                    raise QueueError("queue path is not a directory")
            _sync_directory(self.directory.parent)
            flags = os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW
            self._lock = os.open(str(self.directory / "lock"), flags, 0o600)
            try:
                fcntl.flock(self._lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise QueueError("queue is locked by another owner") from exc
            fd = os.open(str(self.directory / "journal.jsonl"), flags, 0o600)
            self._file = os.fdopen(fd, "r+b", buffering=0)
            _sync_directory(self.directory)
            self._replay()
        except (OSError, QueueError) as exc:
            self.close()
            if isinstance(exc, QueueError):
                raise
            raise QueueError("cannot open queue: " + str(exc)) from exc

    def _replay(self):
        while True:
            offset = self._file.tell()
            line = self._file.readline(MAX_RECORD_BYTES + 1)
            if not line:
                break
            if len(line) > MAX_RECORD_BYTES:
                raise QueueError("journal record exceeds maximum size")
            if offset == 0 and (line.startswith(b"LEASEQUEUE") or SNAPSHOT_MAGIC.startswith(line)):
                if line != SNAPSHOT_MAGIC:
                    raise QueueError("invalid snapshot marker")
                line = self._file.readline(MAX_RECORD_BYTES + 1)
                if len(line) > MAX_RECORD_BYTES or not line.endswith(b"\n"):
                    raise QueueError("incomplete or oversized snapshot header")
                try:
                    header = _entry(line)
                    if header["event"].get("type") != "snapshot":
                        raise QueueError("invalid snapshot header")
                    self._restore(header)
                except (ValueError, UnicodeError, RecursionError) as exc:
                    raise QueueError("invalid snapshot") from exc
                continue
            if not line.endswith(b"\n"):
                # Only an unterminated final record can be discarded. Validate
                # every preceding record before touching the file.
                self._file.truncate(offset)
                self._file.seek(offset)
                os.fsync(self._file.fileno())
                break
            try:
                entry = _entry(line)
                if type(entry["seq"]) is not int or entry["seq"] != self.sequence + 1:
                    raise QueueError("journal sequence is not contiguous")
                event = entry["event"]
                prepared = self._prepare(event, entry["seq"])
                self._apply(event, prepared)
                self.sequence = entry["seq"]
            except (ValueError, UnicodeError, RecursionError) as exc:
                raise QueueError("invalid journal record") from exc
        # Reconcile complete records left by an uncertain previous fsync before
        # allowing an idempotent retry to report a durable existing job.
        os.fsync(self._file.fileno())

    def _restore(self, header):
        """Load a complete checkpoint before replaying subsequent transitions."""
        event = header["event"]
        sequence = header["seq"]
        if (set(event) != {"type", "clock", "count"}
                or type(sequence) is not int or sequence < 0):
            raise QueueError("invalid snapshot header")
        integer(event["clock"], "snapshot clock", 0, MAX_TIME)
        integer(event["count"], "snapshot count", 0, sequence)
        jobs = {}
        delivery = DeliveryState()
        tokens = set()
        for _ in range(event["count"]):
            line = self._file.readline(MAX_RECORD_BYTES + 1)
            if len(line) > MAX_RECORD_BYTES or not line.endswith(b"\n"):
                raise QueueError("incomplete or oversized snapshot")
            entry = _entry(line)
            item = entry["event"]
            if (type(entry["seq"]) is not int or entry["seq"] != sequence
                    or set(item) != {"type", "id", "payload", "delivery"}
                    or item["type"] != "snapshot_job"):
                raise QueueError("invalid snapshot job")
            _validated(item["id"], item["payload"])
            if item["id"] in jobs:
                raise QueueError("duplicate snapshot ID")
            state = item["delivery"]
            if (type(state) is not dict or set(state) != {
                    "state", "attempts", "max_attempts", "token", "expires_at"}):
                raise QueueError("invalid snapshot delivery")
            cap = integer(state["max_attempts"], "max_attempts", 1, MAX_ATTEMPTS)
            attempts = integer(state["attempts"], "attempts", 0, cap)
            kind = state["state"]
            if type(kind) is not str or kind not in ("ready", "leased", "done", "dead"):
                raise QueueError("invalid snapshot state")
            if ((kind == "ready" and attempts >= cap)
                    or (kind in ("leased", "done") and attempts == 0)
                    or (kind == "dead" and attempts != cap)):
                raise QueueError("invalid snapshot attempts")
            if kind == "leased":
                token = state["token"]
                if type(token) is not str or not token.startswith("lease:"):
                    raise QueueError("invalid snapshot token")
                number = token[6:]
                if (not number.isascii() or not number.isdecimal()
                        or len(number) > len(str(sequence))):
                    raise QueueError("invalid snapshot token")
                value = int(number)
                if value < 1 or value > sequence or number != str(value) or token in tokens:
                    raise QueueError("invalid snapshot token")
                tokens.add(token)
                integer(state["expires_at"], "expires_at", 1, MAX_TIME)
            elif state["token"] is not None or state["expires_at"] is not None:
                raise QueueError("inactive snapshot lease metadata")
            jobs[item["id"]] = item["payload"]
            delivery.jobs[item["id"]] = state
        delivery.now = event["clock"]
        self._jobs, self._delivery, self.sequence = jobs, delivery, sequence

    def compact(self):
        """Atomically replace the journal with a checkpoint; preserve all IDs."""
        self._check_open()
        temporary = None
        replacement = None
        try:
            fd, temporary = tempfile.mkstemp(prefix=".compact-", dir=self.directory)
            replacement = os.fdopen(fd, "r+b", buffering=0)
            header = {"type": "snapshot", "clock": self._delivery.now,
                      "count": len(self._jobs)}
            _write_all(fd, SNAPSHOT_MAGIC)
            _write_all(fd, _record(self.sequence, header))
            for job_id, payload in self._jobs.items():
                event = {"type": "snapshot_job", "id": job_id, "payload": payload,
                         "delivery": self._delivery.jobs[job_id]}
                record = _record(self.sequence, event)
                if len(record) > MAX_RECORD_BYTES:
                    raise OSError("snapshot record exceeds maximum size")
                _write_all(fd, record)
            os.fsync(fd)
            os.replace(temporary, self.directory / "journal.jsonl")
            temporary = None
            _sync_directory(self.directory)
            previous = self._file
            self._file = replacement
            replacement = None
            previous.close()
        except OSError as exc:
            self._poisoned = True
            raise DurabilityError("compaction outcome uncertain; close and reopen") from exc
        finally:
            if replacement is not None:
                replacement.close()
            if temporary is not None:
                try:
                    os.unlink(temporary)
                except OSError:
                    pass  # An orphan is never selected during recovery.

    def _check_open(self):
        if self._file is None:
            raise QueueError("queue is closed")
        if self._poisoned:
            raise DurabilityError("queue outcome uncertain; close and reopen")

    def _prepare(self, event, sequence):
        if type(event) is not dict:
            raise QueueError("invalid journal event")
        if event.get("type") == "enqueue":
            if set(event) not in ({"type", "id", "payload"},
                                  {"type", "id", "payload", "max_attempts"}):
                raise QueueError("invalid enqueue event fields")
            _validated(event["id"], event["payload"])
            cap = event.get("max_attempts", DEFAULT_ATTEMPTS)
            integer(cap, "max_attempts", 1, MAX_ATTEMPTS)
            if event["id"] in self._jobs:
                raise QueueError("duplicate enqueue in journal")
            return cap
        return self._delivery.prepare(event, sequence)

    def _apply(self, event, prepared):
        if event["type"] == "enqueue":
            self._jobs[event["id"]] = event["payload"]
            self._delivery.add(event["id"], prepared)
        else:
            self._delivery.commit(prepared)

    def _append(self, event):
        prepared = self._prepare(event, self.sequence + 1)
        record = _record(self.sequence + 1, event)
        if len(record) > MAX_RECORD_BYTES:
            raise QueueError("journal record exceeds maximum size")
        try:
            _write_all(self._file.fileno(), record)
            os.fsync(self._file.fileno())
        except OSError as exc:
            self._poisoned = True
            raise DurabilityError(event["type"] + " outcome uncertain; close and reopen") from exc
        self._apply(event, prepared)
        self.sequence += 1

    def enqueue(self, job_id, payload, max_attempts=DEFAULT_ATTEMPTS):
        """Return False for identical ID/payload/cap, regardless of delivery state."""
        self._check_open()
        encoded = _validated(job_id, payload)
        integer(max_attempts, "max_attempts", 1, MAX_ATTEMPTS)
        if job_id in self._jobs:
            if (_canonical(self._jobs[job_id]) == encoded
                    and self._delivery.jobs[job_id]["max_attempts"] == max_attempts):
                return False
            raise QueueError("job ID already has a different payload or attempt cap")
        owned = parse_json(encoded)
        self._append({"type": "enqueue", "id": job_id, "payload": owned,
                      "max_attempts": max_attempts})
        return True

    def claim(self, now, lease_seconds):
        """Expire leases and durably claim the oldest eligible job, or return None."""
        self._check_open()
        event = self._delivery.claim_event(now, lease_seconds, self.sequence + 1)
        self._append(event)
        if event["id"] is None:
            return None
        job_id = event["id"]
        return dict(id=job_id, payload=copy.deepcopy(self._jobs[job_id]),
                    **self._delivery.jobs[job_id])

    def ack(self, job_id, token, now):
        """Durably finish an unexpired current delivery; repeated ack is stale."""
        self._check_open()
        self._append({"type": "ack", "id": job_id, "token": token, "now": now})

    def retry(self, job_id, token, now):
        """Release a current delivery to ready, or dead if its cap was reached."""
        self._check_open()
        self._append({"type": "retry", "id": job_id, "token": token, "now": now})

    @property
    def clock(self):
        self._check_open()
        return self._delivery.now

    def jobs(self, details=False):
        """Return insertion-ordered snapshots; listing never advances time."""
        self._check_open()
        result = []
        for job_id, payload in self._jobs.items():
            delivery = self._delivery.jobs[job_id]
            job = {"id": job_id, "payload": copy.deepcopy(payload), "state": delivery["state"]}
            if details:
                job.update(delivery)
            result.append(job)
        return result

    def dead_letters(self):
        return [job for job in self.jobs(details=True) if job["state"] == "dead"]

    def close(self):
        try:
            if self._file is not None:
                self._file.close()
        finally:
            self._file = None
            if self._lock is not None:
                os.close(self._lock)
                self._lock = None

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()
