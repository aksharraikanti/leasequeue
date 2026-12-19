# LeaseQueue roadmap

## Milestones

- [ ] Specify journal format and state machine; implement validated enqueue/idempotency, exclusive directory lock, append/fsync and replay with torn-tail/corruption tests and CLI round trips.
- [ ] Implement deterministic claim leases, expiry, acknowledgment tokens, retry/attempt caps and dead-letter inspection; independent state-model tests and stale-token/failure boundaries.
- [ ] Implement atomic snapshot compaction and recovery across replacement boundaries; subprocess crash/restart and injected write/fsync/replace failure tests; document durability and platform limits.
- [ ] Publish dependency-free restart/lease demo, retained exact outputs, architecture and reproducible bounded journal replay/compaction measurements; complete evidence-backed v1.0.0 review.

## Release criteria

- All milestones complete with meaningful offline unittest failures/recovery tests and controller-defined required Portfolio offline suite CI green.
- Independent state-model tests show no acknowledged job redelivery after successful durable acknowledgment, no stale lease token acceptance, bounded retries and idempotent enqueue; document side-effect duplication risk.
- Crash/restart tests verify successful durable operations survive restart and compaction; incomplete final records handled safely while interior corruption is rejected without silently losing records.
- Fresh-checkout dependency-free CLI demo reproduces retained outputs for lease expiry, restart, stale acknowledgment rejection and dead letters; architecture/setup reviewed and zero release blockers.
- Retain reproducible journal replay/compaction measurements and environment details with explicit limits, no unmeasured performance claims; controller validates merged release tree and unused v1.0.0 tag.
