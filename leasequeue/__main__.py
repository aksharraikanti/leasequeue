import argparse
import json
import sys

from leasequeue import __version__
from leasequeue.delivery import DEFAULT_ATTEMPTS
from leasequeue.storage import DurabilityError, MAX_RECORD_BYTES, Queue, QueueError, parse_json


def main():
    parser = argparse.ArgumentParser(prog="leasequeue")
    parser.add_argument("--version", action="version", version=__version__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("init", "list", "enqueue", "claim", "ack", "retry", "dead", "compact"):
        command = commands.add_parser(name)
        command.add_argument("directory")
        if name == "enqueue":
            command.add_argument("job_id")
            command.add_argument("payload", help="JSON object; use '-' to read bounded stdin")
            command.add_argument("--max-attempts", type=int, default=DEFAULT_ATTEMPTS)
        if name == "list":
            command.add_argument("--details", action="store_true")
        if name in ("claim", "ack", "retry"):
            command.add_argument("--now", type=int, required=True)
        if name == "claim":
            command.add_argument("--lease-seconds", type=int, required=True)
        if name in ("ack", "retry"):
            command.add_argument("job_id")
            command.add_argument("token")
    args = parser.parse_args()
    try:
        if args.command == "enqueue":
            if args.payload == "-":
                raw = sys.stdin.buffer.read(MAX_RECORD_BYTES + 1)
            else:
                raw = args.payload.encode("utf-8")
            if len(raw) > MAX_RECORD_BYTES:
                raise QueueError("JSON input exceeds 131072 bytes")
            payload = parse_json(raw)
        with Queue(args.directory) as queue:
            if args.command == "enqueue":
                result = {"id": args.job_id,
                          "created": queue.enqueue(args.job_id, payload, args.max_attempts)}
            elif args.command == "list":
                result = {"sequence": queue.sequence, "jobs": queue.jobs(details=args.details)}
            elif args.command == "claim":
                job = queue.claim(args.now, args.lease_seconds)
                result = {"sequence": queue.sequence, "job": job}
            elif args.command in ("ack", "retry"):
                getattr(queue, args.command)(args.job_id, args.token, args.now)
                result = {"sequence": queue.sequence, "id": args.job_id}
            elif args.command == "compact":
                queue.compact()
                result = {"sequence": queue.sequence}
            elif args.command == "dead":
                result = {"sequence": queue.sequence, "clock": queue.clock,
                          "jobs": queue.dead_letters()}
            else:
                result = {"sequence": queue.sequence}
        print(json.dumps(result, ensure_ascii=False, sort_keys=True, allow_nan=False))
        return 0
    except (QueueError, OSError, UnicodeError) as exc:
        print("leasequeue: " + str(exc), file=sys.stderr)
        return 3 if isinstance(exc, DurabilityError) else 2


if __name__ == "__main__":
    sys.exit(main())
