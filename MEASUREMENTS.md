# Replay and compaction protocol

From a fresh checkout with Python 3.9+ on macOS or Linux, no installation:

```sh
python3 -B -m examples.replay_benchmark --jobs 128 --history 1024 --samples 3 > measurement.json
python3 -B -m unittest discover -s tests -v
```

Use a private local filesystem for the temporary directory (the normal Python
temporary-directory setting). Every sample creates and removes its own queue.
Do not run against a production queue. The script accepts 1-1000 jobs, 0-5000
history events and 1-7 samples, with at most 20,000 total durable events.
It performs real fsync calls; larger profiles can take appreciably longer.

## Workload and measured intervals

Each sample enqueues integer-index payloads in FIFO order, claims each job once,
and durably acknowledges it. It then appends the requested number of empty
claims, representing historical polling after the queue has drained. Thus the
pre-compaction journal has `3 * jobs + history` records, and every retained job
is done. No deliveries are lost or retried in this measurement. The restart
demo and failure tests cover those behaviors separately.

After closing the populated queue, the tool measures one Queue constructor with
`perf_counter_ns`, including lock acquisition, replay and opening fsync calls.
It closes, opens again outside the compaction timer, times `compact()` including
file/directory fsync and replacement, then closes and measures another Queue
constructor on the compacted journal. State comparison and close are outside
the reported replay intervals. The tool compares all detailed jobs, sequence
and logical clock before and after each replay/compaction; mismatches fail.

Each raw sample contains journal byte counts before and after, sequence, clock,
and nanoseconds for replay before, compaction, and replay after. Environment
fields contain Python version/implementation, OS release, architecture and timer
implementation/resolution; source SHA-256 digests identify the storage,
delivery and measurement implementation. Match the report with the tested
commit and workflow run when publishing it. No hostname, credentials, absolute
temporary paths or inherited environment dump is included.

## Interpretation and limitations

This is a bounded, warm-cache, single-process local-filesystem workload. It
does not drop filesystem caches or isolate competing I/O, CPU frequency,
virtualization, disk hardware, mount options or fsync implementation. Nanosecond
units do not imply nanosecond precision. Keep every raw sample; do not select
only a favorable run or treat shared CI timing as a hardware benchmark.

The retained job count is identical before and after compaction: history is
removed, terminal IDs remain for idempotency, and recovery memory still scales
with all jobs. Compaction can enlarge tiny journals. No universal replay
speedup, bounded-memory guarantee, worker-throughput or power-loss claim follows
from this workload. Repeated claims scan retained jobs, so setup cost also grows
with job count; setup time is deliberately outside these intervals.

The offline suite uses a smaller fixed profile (32 jobs, 320 history events,
three samples) and emits its full actual report as one
`LEASEQUEUE_MEASUREMENT ` JSON line in the test log. Tests check recovered state,
event counts, deterministic byte sizes and bounded inputs; they impose no
timing ratio or latency threshold. Run larger profiles separately when useful.

## Evidence status

The measurement tool and protocol are implemented. Actual controller/CI reports
must be retrieved, reviewed and published with their commit, workflow URL and
interpretation in a subsequent reviewed increment. No raw timing samples are
invented or retained in this source tree yet. This remaining publication and
the final lifecycle review block v1.0.0 release readiness.
