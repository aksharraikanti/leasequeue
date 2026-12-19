# LeaseQueue

Durable single-process job queue with leases, crash recovery and reproducible delivery-semantics tests.

Python 3.9+ standard-library local durable job queue library and CLI. One process at a time owns a queue directory using an exclusive advisory lock. Append-only versioned checksummed journal records enqueue, lease, acknowledge and retry transitions; fsync precedes success. Recover completed records, tolerate only an incomplete final record, reject midstream corruption and incompatible formats. Persist bounded JSON payloads and unique user job IDs; replayed enqueue with identical payload is idempotent, conflicting reuse errors. Caller-provided integer time makes lease expiry deterministic; acknowledgments require current lease tokens, preventing stale workers. At-least-once delivery, bounded attempts and dead-letter state; no exactly-once claims. Atomic snapshot compaction preserves sequence and replay semantics. Bound record sizes and document journal growth. Demo restart, expiry and stale-token rejection. Non-goals: network service, multiple processes concurrently operating, async workers, scheduling priorities, replication, encryption, real distributed clocks, external dependencies. Adds real durability/failure semantics beyond completed SpillJoin and synthetic BatchScope. Target 8-10 development runs over 2-3 weeks.

Run `python3 -m leasequeue --version` from a checkout. See [ROADMAP.md](ROADMAP.md) for implementation milestones.

Run the suite with `python3 -B -m unittest discover -s tests -v`.
