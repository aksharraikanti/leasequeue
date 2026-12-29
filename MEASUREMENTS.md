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

## Retained CI measurements

[Complete raw report](measurements/2026-12-28-ci.json), including every sample,
environment, source hashes and provenance, comes from the required
[Portfolio offline suite](https://github.com/aksharraikanti/leasequeue/actions/runs/52343518137),
job 161892658389. The tested head was
`6dfc1f047c535c458afaa4c13567655743063c80`, synthetic merge
`f3a4a9f456cbb1803fa48b3b61305c2e1449a515`, subsequently merged as
`6c7aa6881c4a7f80df3f5d928c128dda4d17e198`. All three implementation hashes
match the reviewed source. The structured project output was reviewed as data;
the workflow association and successful state checks support this evidence.
No sample was discarded.

The small profile retains 32 done jobs after 320 empty-claim history events:
416 pre-compaction records, sequence 416, logical clock 64. Environment:
CPython 3.12.3, Linux x86_64, kernel 7.0.0-1020-azure, monotonic perf_counter.
The timer reports 1 ns resolution; that does not establish timing precision.

| Sample | Replay before ms | Compact ms | Replay after ms | Bytes before | Bytes after |
| --- | --- | --- | --- | --- | --- |
| 0 | 70.573417 | 1.900511 | 8.602941 | 71170 | 8276 |
| 1 | 70.224701 | 1.611197 | 8.737965 | 71170 | 8276 |
| 2 | 71.401804 | 5.095946 | 8.621697 | 71170 | 8276 |

For this small history-heavy, warm-cache workload, removing empty-claim history
reduced bytes from 71,170 to 8,276 and observed replay intervals from
70.225-71.402 ms to 8.603-8.738 ms. Compaction took 1.611-5.096 ms. Every sample
retained the complete detailed state, clock and sequence. These are observed
shared-CI intervals, not portable latency or throughput promises. Opening
fsync calls are included in replay; state comparison and close are excluded.
Compaction includes replacement plus file/directory fsync.

No cache flushing, competing-I/O isolation, storage/mount characterization or
hardware power-loss simulation occurred. The report identifies OS/runtime and
source, not disk hardware. All terminal IDs remain, memory and job scans still
scale with retained jobs, and tiny journals may grow. Reproduce the small
profile with `--jobs 32 --history 320 --samples 3`; fresh timing samples will
vary. Larger profiles remain available under the documented event cap.

See [RELEASE.md](RELEASE.md) for lifecycle evidence and remaining mechanical
publication gates. The release controller reruns tests and validates the merged
tree before publishing; these retained measurements alone grant no release.
