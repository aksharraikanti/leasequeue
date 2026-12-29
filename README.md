# LeaseQueue

A Python 3.9+ standard-library local durable job queue for macOS and Linux.
The queue provides durable idempotent enqueue, strict journal replay,
exclusive directory ownership, deterministic leases, acknowledgment, bounded
retries, dead letters and atomic snapshot compaction. A reproducible CLI demo, exact retained transcript, bounded measurement tool
and reviewed raw CI samples are included. See [RELEASE.md](RELEASE.md) for the
v1.0.0 scope, evidence and publication gates.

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
with different canonical JSON payloads or attempt caps fail. IDs preserve insertion order.

Use `-` as the payload argument to read at most 131,072 bytes from stdin.
Payloads must be JSON objects, at most 65,536 bytes in canonical UTF-8 form,
with finite numbers, string keys and nesting depth at most 32. Duplicate JSON
keys are rejected. IDs have 1-128 characters and no control characters below
U+0020. The queue directory is created if needed; its parent must already exist.

All commands print one JSON object on success. Exit 0 means success; exit 2
means invalid input, a lock conflict, corrupt data or an open/recovery error;
exit 3 means a mutation write/fsync failed and its durable outcome is uncertain.
Errors go to stderr without a success object. After an I/O failure, reopen and
reconcile the durable state with `list --details`. A complete prior record may
exist. Enqueue can be retried with the original ID, identical payload and cap;
claim/ack/retry require inspecting the recovered state before deciding what to do.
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
milestone acceptance evidence. Tests cover deterministic input boundaries,
short/partial writes, fsync uncertainty, strict replay, process exit/restart,
lock exclusion and CLI errors. They do not simulate hardware power loss.
Total job count and memory remain unbounded; compact explicitly to discard
transition history while retaining every job ID.
No network service, concurrent workers, replication, encryption or external
dependencies are in scope. Delivery is at least once; no exactly-once
side-effect guarantee is claimed.

## Leases and worker operations

On a fresh queue the following deterministic example delivers a job twice,
rejects its old token and durably acknowledges the second delivery:

```sh
python3 -m leasequeue enqueue ./workers task '{"work":1}' --max-attempts 2
python3 -m leasequeue claim ./workers --now 10 --lease-seconds 5
# job.token is lease:2; attempt 1 expires at 15
python3 -m leasequeue claim ./workers --now 15 --lease-seconds 5
# job.token is lease:3; attempt 2 expires at 20
python3 -m leasequeue ack ./workers task lease:2 --now 15
# expected exit 2: stale token, no journal change
python3 -m leasequeue ack ./workers task lease:3 --now 16
python3 -m leasequeue list ./workers --details
python3 -m leasequeue claim ./workers --now 20 --lease-seconds 5
# job is null; the acknowledged task is never delivered again
```

Use the token returned by your actual claim; the numbers above assume a fresh
queue. `claim` returns `{"sequence": N, "job": null}` when nothing is eligible;
otherwise `job` contains id, payload, state, attempts, max_attempts, token and
expires_at. Every successful claim appends a record, including an empty claim.
`ack DIRECTORY ID TOKEN --now N` marks a current unexpired delivery done.
`retry DIRECTORY ID TOKEN --now N` releases it to ready, or dead on its final
attempt. Both return id and sequence; repeated calls with a consumed token fail.

Each enqueue fixes an attempt cap (default 3, range 1-1000). Attempts count
claims, including deliveries lost to a crash. At exact expiry (`now >= expires_at`)
ack/retry fail. The next claim sweeps all expired leases to ready/dead before
selecting the oldest eligible enqueue. It counts a new attempt and replaces the
token. A final expired or explicitly retried delivery becomes a dead letter.
`dead DIRECTORY` returns detailed dead jobs, sequence and the durable clock.
`list --details` includes delivery metadata for all states; plain list keeps the
original id/payload/state shape. Returned values are copies. Listing is read-only
and does not advance time or expire leases.

Library calls are `queue.enqueue(id, payload, max_attempts=3)`,
`queue.claim(now, lease_seconds)`, `queue.ack(id, token, now)`,
`queue.retry(id, token, now)`, `queue.jobs(details=True)` and
`queue.dead_letters()`. A claim returns the same job shape as the CLI; ack/retry
return None. `queue.clock` is the greatest successfully recorded operation time.
Time must be a nonnegative integer at least that clock, bounded by 2**63-1;
lease duration is a positive integer whose sum with now fits that bound.
No wall clock is read. All callers must coordinate one monotonic time domain;
clock rollback and real distributed clocks are outside this contract.

Enqueue remains idempotent even after done/dead and cannot reset attempts.
Tokens are queue-local journal sequence identifiers, not authentication secrets.
A lease serializes queue state, not external side effects: an expired worker can
still act outside the queue. A crash between a side effect and acknowledgment
can cause the effect again. Consumers must handle duplicate effects themselves.

## Compacting a queue

```sh
python3 -m leasequeue compact ./workers
python3 -m leasequeue list ./workers --details
```

`compact DIRECTORY` (or `queue.compact()`) returns after the replacement file
and directory are fsynced; the CLI prints the unchanged sequence. It retains
insertion order, payloads, attempt caps/counts, states, current tokens, expiry,
clock and global sequence. It never expires leases or deletes terminal IDs:
done/dead jobs still enforce enqueue idempotency. New claims keep increasing
tokens, and a current lease can still be acknowledged after compaction.

Compaction writes bounded per-job snapshot records into a private temporary
file in the queue directory, fsyncs it, atomically replaces `journal.jsonl`,
then fsyncs the directory. Subsequent events append to the replacement file.
It needs space for both files until replacement; it may make a small journal
larger. Schedule it explicitly while holding the queue lock. It does not bound
total jobs, memory, or the cost of scanning all jobs for leases.

Exit 3 also covers compaction write/fsync/replace errors: close/reopen and
reconcile. Recovery reads either the prior journal or the complete replacement;
it never selects `.compact-*` leftovers from an interrupted process. After
confirming no owner is active, those temporary files may be removed manually.
Do not remove `lock` or `journal.jsonl`. A truncated snapshot is corruption and
fails open; only an incomplete later event tail is discarded. Older releases
without snapshot support reject compacted journals, so do not downgrade a
compacted queue. See the architecture for exact format and platform limits.

## Automated restart demo

From the checkout, no dependency installation or existing queue required:

```sh
python3 -B examples/restart_demo.py > demo.json
python3 -B -m unittest discover -s tests -v
```

Every demo operation invokes the public CLI in a new process against a private
temporary queue that is cleaned up afterward. The transcript uses `QUEUE` in
place of its random path and matches
[examples/restart-expected.json](examples/restart-expected.json) exactly. It
shows lease expiry and redelivery, compaction of a live lease, stale-token
rejection with unchanged journal bytes, durable acknowledgment, final-attempt
retry to a dead letter, terminal enqueue idempotency and no later delivery.
Tokens shown in the transcript apply to this fresh demo only. This demonstrates
process restarts; injected abrupt crashes remain covered by the failure suite.

[MEASUREMENTS.md](MEASUREMENTS.md) gives the bounded replay/compaction command,
raw report schema, workload, environment fields, timing boundaries and limits.
The complete [retained report](measurements/2026-12-28-ci.json) includes all
three actual CI samples and provenance. Shared-CI timing describes this small
workload only; no portable speed or worker-throughput guarantee is implied.
