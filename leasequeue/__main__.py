import argparse
import json
import sys

from leasequeue import __version__
from leasequeue.storage import DurabilityError, MAX_RECORD_BYTES, Queue, QueueError, parse_json


def main():
    parser = argparse.ArgumentParser(prog="leasequeue")
    parser.add_argument("--version", action="version", version=__version__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("init", "list", "enqueue"):
        command = commands.add_parser(name)
        command.add_argument("directory")
        if name == "enqueue":
            command.add_argument("job_id")
            command.add_argument("payload", help="JSON object; use '-' to read bounded stdin")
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
                result = {"id": args.job_id, "created": queue.enqueue(args.job_id, payload)}
            elif args.command == "list":
                result = {"sequence": queue.sequence, "jobs": queue.jobs()}
            else:
                result = {"sequence": queue.sequence}
        print(json.dumps(result, ensure_ascii=False, sort_keys=True, allow_nan=False))
        return 0
    except (QueueError, OSError, UnicodeError) as exc:
        print("leasequeue: " + str(exc), file=sys.stderr)
        return 3 if isinstance(exc, DurabilityError) else 2


if __name__ == "__main__":
    sys.exit(main())
