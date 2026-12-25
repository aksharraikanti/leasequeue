# Journal and durability contract

Milestone 1 implements `absent -> ready` through enqueue. Ready jobs are
immutable JSON objects keyed by caller IDs. Enqueue with the same ID and
canonical JSON payload is idempotent; different payloads conflict. Object key
order is insignificant, array order and JSON number representations matter.
The public list is insertion ordered and returns copies. Claim, lease, expiry,
acknowledgment, retries, dead letters and compaction remain unimplemented.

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
The enqueue event has exactly `type: "enqueue"`, `id`, and object `payload`.
Duplicate keys, unknown fields/events/versions, sequence gaps, duplicate durable
IDs and invalid checksums are errors. This is a Python JSON format, not a
cross-language canonical-number standard.

IDs have 1-128 Unicode characters, no characters below U+0020, and must encode
as UTF-8. Payloads contain only JSON values, with string keys, finite numbers,
maximum depth 32 (root depth zero) and at most 65,536 canonical UTF-8 bytes.
Records including newline are bounded at 131,072 bytes. Replay reads at most
one bounded record at a time, but retains every job in memory. Journal size,
total job count, replay time and resident memory are not bounded in this
milestone; compaction is planned. Do not use it as an unbounded service.

## Success, uncertainty and recovery

Append completes short writes and calls journal `fsync` before changing memory
or returning success. A write or fsync error poisons the instance: all further
enqueue/list operations fail until it is closed and reopened. The operation's
outcome is uncertain: a full record may survive even if success was not returned.
Reopen and retry the original ID with the identical payload to reconcile it.
Never retry with a new ID merely because an I/O error occurred.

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
Future delivery is at least once: durable acknowledgment cannot make external
side effects exactly once. There is no acknowledgment implementation yet.
