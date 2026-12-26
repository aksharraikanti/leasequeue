# Journal and durability contract

Milestones 1-2 implement `absent -> ready -> leased -> done`, with expired
or explicitly retried deliveries returning to ready or becoming dead at their
attempt cap. Enqueue IDs retain immutable canonical JSON payloads and fixed
attempt caps. Object key order is insignificant, array order and JSON number
representations matter. Repeating the original enqueue is idempotent in every
state; conflicting reuse errors. Lists are insertion ordered and return copies.
Compaction remains unimplemented.

## Ownership and files

`Queue(path)` creates one directory (its parent must exist), opens `lock` and
holds nonblocking exclusive `flock` until close. It opens `journal.jsonl` only
after acquiring the lock. Files are created with mode 0600 and the directory
with 0700; existing permissions are not changed. Parent and queue directories
are fsynced when opening, including after initial creation. Never delete or
replace `lock` while an owner might exist. The lock is advisory: all users must
cooperate. The queue directory and its ancestors must be trusted, private,
local filesystem paths; journal and lock symlinks are rejected. A Queue object
is not thread safe. Use its context manager, and never share an open handle
across fork. Each CLI invocation owns the directory for its whole operation.

## Format version 1

Each UTF-8 JSON record ends in a newline and has exactly `v`, `seq`, `event`,
and `checksum`. `v` is integer 1; sequence numbers start at 1 and are contiguous.
The checksum is the lowercase SHA-256 hex digest of the other three fields
serialized by Python `json.dumps(ensure_ascii=False, sort_keys=True,
separators=(",", ":"), allow_nan=False)` and UTF-8 encoded. This detects
accidental corruption; it provides no authentication against deliberate edits.
New enqueue events have exactly `type: "enqueue"`, `id`, object `payload` and
integer `max_attempts` (1-1000). Legacy version-1 enqueue events without
max_attempts replay with default 3. Delivery events use the same envelope:

- Claim: exactly type="claim", id (selected ID or null), now, lease_seconds,
  token ("lease:" plus this record's sequence, or null for an empty claim).
- Ack/retry: exactly type="ack" or "retry", id, token and now.

Replay validates the semantic transition as well as the checksum. A claim must
match deterministic FIFO selection at its recorded time and sequence token;
ack/retry must target a currently leased job with the exact unexpired token.
Duplicate keys, unknown fields/events/versions, sequence gaps, duplicate durable
IDs, invalid attempt/time values and invalid checksums/transitions are errors. This is a Python JSON format, not a
cross-language canonical-number standard.

IDs have 1-128 Unicode characters, no characters below U+0020, and must encode
as UTF-8. Payloads contain only JSON values, with string keys, finite numbers,
maximum depth 32 (root depth zero) and at most 65,536 canonical UTF-8 bytes.
Records including newline are bounded at 131,072 bytes. Replay reads at most
one bounded record at a time, but retains every job in memory. Journal size,
total job count, replay time and resident memory are not bounded in this
milestone; compaction is planned. Do not use it as an unbounded service.

## Success, uncertainty and recovery

Every mutation validates its transition, completes short writes and calls
journal `fsync` before changing in-memory jobs, clock, sequence or returning success. A write or fsync error poisons the instance: all further
mutations and inspection operations fail until it is closed and reopened. The operation's
outcome is uncertain: a full record may survive even if success was not returned.
Reopen and inspect detailed jobs/clock to reconcile it. An enqueue can be retried
with the original ID, identical payload and cap. A full uncertain claim may
already have consumed an attempt and installed its token; an uncertain ack may
already be done. Never assume an unsuccessful call left the journal unchanged,
and never enqueue a new ID merely because an I/O error occurred.

Replay validates all complete records. An unterminated final record within
the size bound is discarded by truncate, seek and fsync before any append.
Even syntactically complete JSON without its newline is an incomplete record.
Malformed complete records, including the final one, are rejected. Oversized
tails are also rejected. Complete corruption is never silently skipped or
truncated. A failure during tail repair prevents the queue from opening.

Guarantees assume macOS/Linux local filesystems honoring advisory locks,
atomic file writes as observed after recovery, and the documented fsync calls.
`os.fsync` is used; macOS `F_FULLFSYNC`, network filesystems, faulty hardware,
external file mutation and power-loss simulation are outside current evidence.
Tests exercise abrupt process exit, short/partial writes, uncertain fsync,
torn tails, strict replay and lock release. They do not prove power-loss safety.
Delivery is at least once: durable acknowledgment cannot make external
side effects exactly once. Compaction and hardware power-loss evidence remain open.

## Deterministic time, delivery and fencing

`DeliveryState` has no I/O or clock access. It prepares validated changes without
mutation; `Queue` appends/fsyncs their event before committing them. Replay uses
the same schema/transition validator. Payloads are held separately from delivery
metadata. A legacy enqueue starts ready with attempts zero and cap three.

All successful claim/ack/retry events advance one durable logical clock; now must
be an integer in [0, 2**63-1] and cannot go backward. Enqueue does not advance it.
Durations are positive integers with now+duration <= 2**63-1. No sleeps or real
time are used. The caller supplies seconds consistently in one monotonic domain.

Claim first treats each expired lease as ready if attempts remain, otherwise
dead, then selects the earliest enqueued ready job. Selection does not reorder
jobs on retry. A claim increments attempts, stores its expiry and uses a distinct
queue-local sequence token. Empty claims also persist expiry transitions and
clock advancement. Ack/retry require now < expiry and the current token; ack
marks done, retry marks ready/dead without consuming an additional attempt.
Done/dead are terminal and cannot be reset by another enqueue. Expiry is durable
only when a claim sweeps it; listing never mutates, and a stale ack/retry errors
without recording time or transitions. A due lease may still list as leased
until a claim, but cannot be acknowledged at or after its expiry.

Tokens fence stale queue acknowledgments, not external work or malicious
writers. No secret/randomness or authentication claim is involved. An expired
worker can still perform outside effects; crash/restart can redeliver before a
successful acknowledgment. A successfully fsynced acknowledgment is terminal
and survives the documented replay contract. Tests compare seeded operations
with an independent materialized-expiry model through repeated reopenings and
exercise fsync uncertainty for each event, torn claims and abrupt exit after ack.
