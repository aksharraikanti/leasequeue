"""Run the public CLI in fresh processes and return a deterministic transcript."""

import json
import subprocess
import sys
import tempfile
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


def run_demo():
    transcript = []
    with tempfile.TemporaryDirectory(prefix="leasequeue-demo-") as directory:
        queue = Path(directory) / "queue"

        def command(name, *arguments, expected=0):
            result = subprocess.run(
                [sys.executable, "-B", "-m", "leasequeue", name, str(queue),
                 *map(str, arguments)], cwd=ROOT, capture_output=True,
                text=True, timeout=30)
            if result.returncode != expected:
                raise RuntimeError("demo command failed: " + name + ": " + result.stderr)
            entry = {"command": [name, "QUEUE", *map(str, arguments)],
                     "exit": result.returncode}
            if expected:
                if result.stdout or not result.stderr.startswith("leasequeue: "):
                    raise RuntimeError("invalid expected-error response")
                entry["error"] = result.stderr.strip()
            else:
                entry["result"] = json.loads(result.stdout)
            transcript.append(entry)
            return entry.get("result")

        command("enqueue", "report", '{"task":"report"}', "--max-attempts", 2)
        first = command("claim", "--now", 10, "--lease-seconds", 5)["job"]
        command("compact")
        command("list", "--details")
        second = command("claim", "--now", 15, "--lease-seconds", 5)["job"]
        before = (queue / "journal.jsonl").read_bytes()
        command("ack", "report", first["token"], "--now", 15, expected=2)
        if (queue / "journal.jsonl").read_bytes() != before:
            raise RuntimeError("rejected stale acknowledgment changed the journal")
        command("ack", "report", second["token"], "--now", 16)
        command("enqueue", "poison", '{"task":"fail"}', "--max-attempts", 1)
        poison = command("claim", "--now", 16, "--lease-seconds", 1)["job"]
        command("retry", "poison", poison["token"], "--now", 16)
        command("compact")
        command("dead")
        command("enqueue", "report", '{"task":"report"}', "--max-attempts", 2)
        command("claim", "--now", 100, "--lease-seconds", 1)
        command("list", "--details")
    return {"format": 1, "steps": transcript}


if __name__ == "__main__":
    print(json.dumps(run_demo(), sort_keys=True, indent=2))
