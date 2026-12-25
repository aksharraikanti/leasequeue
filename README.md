# LeaseQueue

A Python 3.9+ standard-library local durable job queue for macOS and Linux.
Milestone 1 provides durable enqueue, idempotent caller IDs, strict journal
replay and exclusive directory ownership. Leases, acknowledgment, retries,
dead letters and compaction are planned; this is not a released worker queue.

From a fresh checkout, with Python available and no dependency installation:

```sh
python3 -m leasequeue --version
python3 -m leasequeue init ./queue
python3 -m leasequeue enqueue ./queue job-1 '{"task":"send-report","period":7}'
python3 -m leasequeue enqueue ./queue job-1 '{"period":7,"task":"send-report"}'
python3 -m leasequeue list ./queue
python3 -B -m unittest discover -s tests -v
```

The first enqueue prints `{"created": true, "id": "job-1"}`. The second
prints `{"created": false, "id": "job-1"}` and appends nothing. `list` prints
sequence 1 and one ready job with the original payload. Each invocation opens
and replays the queue, so this example includes process restarts. Existing IDs
with different canonical JSON payloads fail. IDs preserve insertion order.

Use `-` as the payload argument to read at most 131,072 bytes from stdin.
Payloads must be JSON objects, at most 65,536 bytes in canonical UTF-8 form,
with finite numbers, string keys and nesting depth at most 32. Duplicate JSON
keys are rejected. IDs have 1-128 characters and no control characters below
U+0020. The queue directory is created if needed; its parent must already exist.

All commands print one JSON object on success. Exit 0 means success; exit 2
means invalid input, a lock conflict, corrupt data or an open/recovery error;
exit 3 means an enqueue write/fsync failed and its durable outcome is uncertain.
Errors go to stderr without a success object. After an I/O failure, reopen and
retry the original ID and identical payload. A complete prior record may exist.
The library is available as `from leasequeue.storage import Queue, QueueError`.
Use `with Queue(path) as queue`, `queue.enqueue(id, payload)` and `queue.jobs()`.

Only one process may own a queue directory at a time, enforced by advisory
`flock`. Use trusted private local directories; never delete the lock file.
An instance is not thread safe. Enqueue returns after journal `fsync`; opening
also fsyncs recovered complete records before allowing an idempotent retry.
An unterminated final journal record is truncated and fsynced before appending.
Complete corruption and unsupported formats fail without discarding records.

Read [ARCHITECTURE.md](ARCHITECTURE.md) for the exact journal/state format,
failure contract and platform limitations, and [ROADMAP.md](ROADMAP.md) for
remaining acceptance criteria. Tests cover deterministic input boundaries,
short/partial writes, fsync uncertainty, strict replay, process exit/restart,
lock exclusion and CLI errors. They do not simulate hardware power loss.
Journal growth and in-memory job count remain unbounded in this milestone.
No network service, concurrent workers, replication, encryption or external
dependencies are in scope. Future delivery is at least once; no exactly-once
side-effect guarantee is claimed.
