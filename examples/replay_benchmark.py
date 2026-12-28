"""Bounded, warm-cache journal replay and compaction samples; no speed promises."""

import argparse
import hashlib
import json
import platform
import sys
import tempfile
import time
from pathlib import Path

from leasequeue.storage import Queue


ROOT = Path(__file__).resolve().parents[1]


def measure(jobs=128, history=1024, samples=3):
    for name, value, low, high in (("jobs", jobs, 1, 1000),
                                   ("history", history, 0, 5000),
                                   ("samples", samples, 1, 7)):
        if type(value) is not int or not low <= value <= high:
            raise ValueError(name + " outside bounded integer range")
    if (3 * jobs + history) * samples > 20000:
        raise ValueError("measurement exceeds 20000 durable events")
    results = []
    with tempfile.TemporaryDirectory(prefix="leasequeue-measure-") as directory:
        for sample in range(samples):
            path = Path(directory) / str(sample)
            with Queue(path) as queue:
                for index in range(jobs):
                    queue.enqueue("job-" + str(index), {"index": index}, max_attempts=1)
                for index in range(jobs):
                    job = queue.claim(index * 2, 2)
                    if job is None or job["id"] != "job-" + str(index):
                        raise RuntimeError("unexpected FIFO selection")
                    queue.ack(job["id"], job["token"], index * 2 + 1)
                for _ in range(history):
                    if queue.claim(jobs * 2, 1) is not None:
                        raise RuntimeError("acknowledged job redelivered")
                expected = (queue.sequence, queue.clock, queue.jobs(details=True))
            journal = path / "journal.jsonl"
            before_bytes = journal.stat().st_size

            def reopen():
                start = time.perf_counter_ns()
                opened = Queue(path)
                duration = time.perf_counter_ns() - start
                with opened:
                    if (opened.sequence, opened.clock, opened.jobs(details=True)) != expected:
                        raise RuntimeError("replay changed state")
                return duration

            before_ns = reopen()
            with Queue(path) as queue:
                start = time.perf_counter_ns()
                queue.compact()
                compact_ns = time.perf_counter_ns() - start
                if (queue.sequence, queue.clock, queue.jobs(details=True)) != expected:
                    raise RuntimeError("compaction changed state")
            after_bytes = journal.stat().st_size
            after_ns = reopen()
            results.append({"sample": sample, "sequence": expected[0],
                            "clock": expected[1], "journal_before_bytes": before_bytes,
                            "journal_after_bytes": after_bytes, "replay_before_ns": before_ns,
                            "compact_ns": compact_ns, "replay_after_ns": after_ns})
    source_hashes = {}
    for name in ("leasequeue/storage.py", "leasequeue/delivery.py",
                 "examples/replay_benchmark.py"):
        source_hashes[name] = hashlib.sha256((ROOT / name).read_bytes()).hexdigest()
    timer = time.get_clock_info("perf_counter")
    return {"format": 1, "parameters": {"jobs": jobs, "history": history, "samples": samples},
            "environment": {"python": platform.python_version(),
                            "implementation": platform.python_implementation(),
                            "system": platform.system(), "release": platform.release(),
                            "machine": platform.machine(), "timer": timer.implementation,
                            "timer_resolution_seconds": timer.resolution},
            "source_sha256": source_hashes, "samples": results}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jobs", type=int, default=128)
    parser.add_argument("--history", type=int, default=1024)
    parser.add_argument("--samples", type=int, default=3)
    args = parser.parse_args()
    try:
        report = measure(args.jobs, args.history, args.samples)
    except ValueError as exc:
        parser.error(str(exc))
    print(json.dumps(report, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
