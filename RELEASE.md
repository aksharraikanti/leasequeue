# v1.0.0 release review

This review covers the frozen local, single-owner queue scope. The release
controller must still pass the offline suite, required exact-head CI, merged
tree validation and unused-tag checks before publishing v1.0.0. The document
does not substitute for those gates or claim that publication has occurred.

## Functionality and architecture

`leasequeue/storage.py` owns the advisory directory lock, strict bounded-record
recovery and fsync-before-success journal. `leasequeue/delivery.py` prepares
deterministic transitions without I/O, then storage durably records them before
applying state. The CLI uses the same library. Enqueue is idempotent by ID,
canonical payload and attempt cap; terminal IDs remain reserved. Claims use
FIFO enqueue order, caller time, exact-expiry fencing and sequence tokens;
ack/retry validate the current unexpired token. Attempts are capped, with a
dead-letter inspection path.

Compaction replaces the single recovery source with one complete checkpoint:
private same-directory file, complete writes, file fsync, atomic replacement,
directory fsync, then append-handle switch. It preserves order, payloads,
sequence, clock, attempts and current tokens. Checkpoint recovery is strict;
only a subsequent incomplete final event may be discarded. I/O uncertainty
poisons the handle and requires reopen/reconciliation. This avoids a two-file
generation race and never replaces the ownership lock.

## Coverage and verification evidence

The complete 56-test suite passed on the implementation published in PR4:
[Portfolio offline suite, run 52343518137](https://github.com/aksharraikanti/leasequeue/actions/runs/52343518137).
Its head was `6dfc1f047c535c458afaa4c13567655743063c80`, tested synthetic merge
`f3a4a9f456cbb1803fa48b3b61305c2e1449a515`, and merged source
`6c7aa6881c4a7f80df3f5d928c128dda4d17e198`. This is prior implementation
evidence; the release change must pass the complete suite again.

| Contract | Specific evidence |
| --- | --- |
| Input and identity | `tests/test_storage.py`: UTF-8, exact payload bounds, depth/cycles/nonfinite values, copied payloads, conflicting IDs, restart and terminal idempotency in the lease tests. |
| Durable replay | `tests/test_recovery.py`: independently encoded format fixtures, version/sequence/checksum/schema rejection, duplicate keys/IDs, malformed complete records, oversized/torn tails, short/partial/zero writes, uncertain fsync, lock cleanup and abrupt exit. |
| Delivery and fencing | `tests/test_delivery.py` and `tests/test_leases.py`: exact expiry, FIFO, caps, backward time, invalid tokens/transitions, fsync uncertainty for every delivery mutation, partial claims and abrupt exit after durable ack. |
| Independent state model | `test_seeded_independent_state_model_with_restarts`: 24 seeded traces of 100 operations, materialized-expiry oracle, full detailed-state/dead-letter comparisons, compaction every seven steps and restart every eleven. Stale historical tokens must fail without a sequence change. |
| Checkpoints | `tests/test_compaction.py`: all job states, current-token continuity, terminal idempotency, empty/repeated snapshots, append to replacement, maximum payload, independent fixture, incomplete checkpoint/corruption rejection and ignored orphans. |
| Replacement failures | `tests/test_compaction_faults.py`: eight injected creation/write/fsync/replace stages and abrupt subprocess exits at six boundaries; durable ack, ready jobs, clock, token continuity and lock release survive reopen. |
| CLI and setup | `tests/test_cli.py` and `tests/test_lease_cli.py`: fresh processes, bounded stdin, lock conflict, corruption, invalid input, exact expiry, compaction and stale rejection. No installation or third-party dependencies. |
| Usable demo | `tests/test_examples.py` invokes `examples/restart_demo.py` by absolute path from outside the checkout and compares all 15 steps with `examples/restart-expected.json`. Stale ack leaves journal bytes unchanged. |
| Measurements | `tests/test_measurements.py` runs bounded real-fsync samples, checks state/count/size/input limits and emits all samples. [MEASUREMENTS.md](MEASUREMENTS.md) interprets the retained raw report without a speed threshold. |

## Reproducibility, documentation and performance

The README contains fresh-checkout Python commands, CLI/library usage, bounded
JSON inputs, ownership requirements, exit codes and reconciliation. The
architecture specifies the journal/checkpoint formats, state machine, timing,
uncertain outcomes, atomic replacement and platform limits. The roadmap maps
each milestone to implementation and failure tests. Python 3.9 syntax was
checked as data; the retained CI run used CPython 3.12.3 on Linux. The trusted
controller provides separate offline macOS execution. Syntax compatibility
does not claim a runtime matrix across all Python versions or filesystems.

The exact demo fixture and complete three-sample measurement report are
retained in the repository. Measurement source hashes match the reviewed
storage, delivery and benchmark files. All samples, environment metadata,
source/workflow provenance, timer boundaries and limitations are published.
The workload is 32 completed jobs plus 320 empty-claim events in shared CI;
it measures replay/compaction intervals, not worker throughput or hardware
power-loss safety. Reproduction timings will vary.

## Defect and scope assessment

No release-blocking defect was identified in the reviewed frozen scope.
Durable acknowledgment prevents redelivery under the documented recovery
contract; it cannot make external effects exactly once. Tokens fence queue
acknowledgments and provide no authentication. All callers must cooperate
with advisory locking, use trusted private local paths and supply one
monotonic time domain. Objects are not thread safe or shareable across fork.

Retained job count, memory, journal size and lease scans remain unbounded.
Compaction retains terminal IDs, may enlarge tiny journals, requires temporary
space and can leave ignored orphan files after a process crash. Complete
corruption fails closed; a failed mutation can have an uncertain durable
outcome. macOS full-device flushes, network filesystems, hardware failures,
malicious journal edits, multiple concurrent workers, networking, scheduling
priorities and replication remain outside v1.0.0. Process-crash/syscall tests
and warm-cache measurements do not extend those guarantees.
