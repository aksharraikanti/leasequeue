# LeaseQueue roadmap

## Milestones

- [x] Specify journal format and state machine; implement validated enqueue/idempotency, exclusive directory lock, append/fsync and replay with torn-tail/corruption tests and CLI round trips.
- [x] Implement deterministic claim leases, expiry, acknowledgment tokens, retry/attempt caps and dead-letter inspection; independent state-model tests and stale-token/failure boundaries.
- [x] Implement atomic snapshot compaction and recovery across replacement boundaries; subprocess crash/restart and injected write/fsync/replace failure tests; document durability and platform limits.
- [x] Publish dependency-free restart/lease demo, retained exact outputs, architecture and reproducible bounded journal replay/compaction measurements; complete evidence-backed v1.0.0 review.

## Release criteria

- All milestones complete with meaningful offline unittest failures/recovery tests and controller-defined required Portfolio offline suite CI green.
- Independent state-model tests show no acknowledged job redelivery after successful durable acknowledgment, no stale lease token acceptance, bounded retries and idempotent enqueue; document side-effect duplication risk.
- Crash/restart tests verify successful durable operations survive restart and compaction; incomplete final records handled safely while interior corruption is rejected without silently losing records.
- Fresh-checkout dependency-free CLI demo reproduces retained outputs for lease expiry, restart, stale acknowledgment rejection and dead letters; architecture/setup reviewed and zero release blockers.
- Retain reproducible journal replay/compaction measurements and environment details with explicit limits, no unmeasured performance claims; controller validates merged release tree and unused v1.0.0 tag.

## Milestone 1 acceptance evidence

- `leasequeue/storage.py` defines version-1 checksummed enqueue records, strict
  contiguous replay, bounded payload/record input, exclusive `flock`, complete
  append writes and fsync-before-success; idempotent retries append nothing.
- `tests/test_storage.py` checks restart, ID conflicts, aliases, input boundaries,
  locking, torn-tail truncation before append and complete-record rejection.
- `tests/test_recovery.py` independently constructs record fixtures and checks
  version/sequence/checksum/schema failures, bounded reads, short/partial writes,
  uncertain fsync reconciliation, poisoned handles, lock cleanup and abrupt exit.
- `tests/test_cli.py` covers subprocess round trips, stdin, duplicate/conflicting
  IDs, corruption, invalid input and interprocess lock exclusion.
- README quickstart and ARCHITECTURE.md specify state, format, durability, error
  exits, memory/journal growth and platform limits. Controller offline tests and
  required CI gate publication; no measured performance or power-loss claim.

## Milestone 2 acceptance evidence

- `leasequeue/delivery.py` separates pure transition validation from durable
  application: FIFO claims, exact-expiry fencing, monotonically recorded caller
  time, queue-local sequence tokens, current-token ack/retry and caps/dead state.
- `leasequeue/storage.py` journals/fsyncs all transitions before memory changes,
  validates semantic replay and legacy enqueue compatibility, preserves enqueue
  idempotency in terminal states, and exposes detailed jobs/dead-letter snapshots.
- `tests/test_delivery.py` checks pure preparation, exact boundaries, invalid
  transitions, selection and caps. `tests/test_leases.py` compares 24 seeded
  100-operation traces with an independent state model and repeated reopenings;
  checks stale/wrong tokens, fsync uncertainty on claim/ack/retry, partial claim
  recovery, strict forged-event rejection and abrupt exit after durable ack.
- `tests/test_lease_cli.py` exercises expiry/reclaim, stale ack rejection, durable
  ack, explicit final retry/dead-letter inspection and invalid CLI inputs across
  subprocesses. README and architecture document time, token, retry and failure
  semantics. Controller offline tests and required CI gate publication.

## Milestone 3 acceptance evidence

- `Queue.compact()` streams bounded checksummed checkpoint records to a private
  same-directory file, fsyncs, replaces the one recovery source atomically,
  fsyncs the directory and switches the append handle. Sequence, clock, FIFO
  order, terminal IDs, payloads and lease tokens survive repeated compaction.
- `tests/test_compaction.py` checks all states, exact payload bounds, append
  after replacement, empty/repeated checkpoints, independent format fixtures,
  strict malformed/truncated snapshot rejection and later torn-tail repair.
- `tests/test_compaction_faults.py` injects creation/write/fsync/replace failures
  and abrupt subprocess exits across replacement boundaries; recovery checks
  durable acknowledgments, clock, token continuity and lock release.
- The independent 24x100 state-model traces now compact every seven operations
  and restart every eleven. CLI tests compact between claim, expiry and ack,
  retain terminal idempotency and reject stale tokens after restart.
- README and architecture explain format compatibility, temporary space,
  uncertain outcomes, orphan handling and macOS/Linux fsync limits. Controller
  offline tests and required CI gate this increment; no power-loss claim.

## Milestone 4 acceptance evidence

- `examples/restart_demo.py` drives fresh CLI processes through compaction,
  restart, expiry/redelivery, stale acknowledgment rejection, durable ack,
  dead letters and terminal idempotency; it cleans up its private queue.
- `examples/restart-expected.json` retains the exact deterministic transcript.
  `tests/test_examples.py` invokes the demo from outside the checkout and
  compares every command, exit, result and expected error to that fixture.
- `examples/replay_benchmark.py` measures real bounded replay/compaction with
  per-sample state checks, raw nanoseconds/byte counts, environment and source
  hashes. Tests run a fixed small profile, emit complete raw reports to the
  controller/CI test log, cover tiny journals and reject out-of-bound work.
- README documents fresh-checkout commands. MEASUREMENTS.md specifies event
  counts, timer boundaries, cache/fsync limits, raw retention and interpretation.
  Controller sandbox tests and required CI gate this increment.

- `measurements/2026-12-28-ci.json` retains all three actual CI samples with
  environment, implementation digests, source head and workflow provenance.
  MEASUREMENTS.md publishes every interval and byte count with qualified
  interpretation; no portable speed, throughput or power-loss claim follows.
- RELEASE.md records the architecture, failure/model/CLI/demo coverage,
  reproducible setup and scope review. Version metadata is 1.0.0. The release
  controller must rerun offline tests, require exact-head green CI, validate
  the merged tree and publish an unused tag before recording completion.

## Release assessment and limits

No release-blocking defect identified in the frozen local single-owner scope.
The prior implementation CI passed all 56 tests; the release change remains
subject to the controller's full tests and publication gates. Release existence
must be verified from its published tag, not inferred from this roadmap.
Total retained jobs and in-memory state remain unbounded; lease selection scans
state. Compaction retains terminal IDs, needs temporary space and may enlarge
small journals. No hardware power-loss simulation, concurrent worker protocol,
network service or external exactly-once effects. See RELEASE.md and the
architecture for the full uncertainty, filesystem, timing and ownership limits.
