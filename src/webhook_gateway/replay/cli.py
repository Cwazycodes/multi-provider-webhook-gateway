"""What make dlq-inspect and make replay run: python -m webhook_gateway.replay.cli (WG-19).

Both find the stage's queues by the names template.yaml gives them. Neither prints a
payload: the summary counts messages, and each replay line names one by its IDs.
"""

import argparse
import sys

from webhook_gateway.common.clients import make_sqs_poller
from webhook_gateway.common.clock import utc_now
from webhook_gateway.common.envelope import Provider
from webhook_gateway.replay.dlq import RETRIES_EXHAUSTED, UNKNOWN, DeadLetterQueue
from webhook_gateway.replay.replayer import Outcome, Replayer, Selection
from webhook_gateway.replay.summary import describe

MAX_LIMIT = 1000  # messages in one run
# Messages a second. Faster than the processor's five invocations drain the queue, a
# replay would only make live events wait behind it.
MAX_RATE = 50


def queue_name(stage: str, queue: str) -> str:
    """The name template.yaml gives one of a stage's queues: "events" or "dlq"."""
    return f"webhook-gateway-{stage}-{queue}"


def _limit(text: str) -> int:
    limit = int(text)
    if not 1 <= limit <= MAX_LIMIT:
        raise argparse.ArgumentTypeError(f"must be from 1 to {MAX_LIMIT}")
    return limit


def _rate(text: str) -> float:
    rate = float(text)
    if not 1 <= rate <= MAX_RATE:
        raise argparse.ArgumentTypeError(f"must be from 1 to {MAX_RATE} messages a second")
    return rate


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m webhook_gateway.replay.cli",
        description="Count what's in a stage's DLQ, or send messages from it back to its queue.",
    )
    commands = parser.add_subparsers(dest="command", required=True)
    inspect = commands.add_parser("inspect", help="count by provider, error type and age")
    replay = commands.add_parser("replay", help="send messages back: a dry run without --apply")
    for command in (inspect, replay):
        command.add_argument("--stage", required=True)
    replay.add_argument("--apply", action="store_true", help="send them, not just list them")
    replay.add_argument("--provider", choices=[*Provider, UNKNOWN])
    replay.add_argument(
        "--error-type",
        help=f"PermanentError, say, or {RETRIES_EXHAUSTED} for what SQS moved after 5 receives",
    )
    replay.add_argument(
        "--limit",
        type=_limit,
        default=100,
        help=f"at most this many, oldest first (to {MAX_LIMIT})",
    )
    replay.add_argument(
        "--rate", type=_rate, default=10, help=f"messages a second, at most {MAX_RATE}"
    )
    return parser


def main(argv: list[str]) -> int:
    parser = _parser()
    args = parser.parse_args(argv)
    sqs = make_sqs_poller()
    try:
        dlq_url = sqs.get_queue_url(QueueName=queue_name(args.stage, "dlq"))["QueueUrl"]
        queue_url = sqs.get_queue_url(QueueName=queue_name(args.stage, "events"))["QueueUrl"]
    except sqs.exceptions.QueueDoesNotExist:
        parser.error(f"no queues for stage {args.stage}: is it deployed?")
    dlq = DeadLetterQueue(sqs, dlq_url)
    if args.command == "inspect":
        print(describe(dlq, utc_now()))
        return 0
    replayer = Replayer(sqs, dlq, queue_url, sys.stdout)
    selection = Selection(args.provider, args.error_type, args.limit)
    outcomes = replayer.run(selection, rate=args.rate, apply=args.apply)
    if not args.apply:
        print("A dry run: nothing was sent. Add --apply to send these.", file=sys.stderr)
    return 1 if outcomes[Outcome.SEND_FAILED] or outcomes[Outcome.DELETE_FAILED] else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
