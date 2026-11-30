"""make demo-local: a few hundred generated webhooks through the whole gateway (WG-20).

It all runs in this process on moto, so it needs no AWS account. The generator's faults
are switched on, and so is an outage: DynamoDB refuses, every time, to claim a share of
the events, so SQS moves them to the DLQ after their 5 receives.
"""

import argparse
import heapq
import json
import sys
import zlib
from collections import Counter
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from secrets import token_hex
from typing import TYPE_CHECKING, Any

from botocore.exceptions import ClientError

from webhook_gateway.common.envelope import Provider
from webhook_gateway.local.aws import offline
from webhook_gateway.local.gateway import Clock, LocalGateway
from webhook_gateway.replay.dlq import DeadLetterQueue
from webhook_gateway.synthetic.generator import FAKES, Delivery, FaultRates, generate

if TYPE_CHECKING:  # boto3-stubs is a dev dependency; Lambda doesn't have it
    from mypy_boto3_dynamodb import DynamoDBClient

START = datetime(2026, 11, 17, 10, 0, tzinfo=UTC)
MAX_COUNT = 3000  # a few seconds each hundred


def faults(provider: Provider) -> FaultRates:
    """5% each of the generator's faults, 10% duplicates; stale only if signatures are dated."""
    stale = 0.05 if FAKES[provider].signs_timestamp else 0.0
    return FaultRates(
        bad_signature=0.05,
        stale_timestamp=stale,
        malformed=0.05,
        schema_invalid=0.05,
        duplicate=0.1,
    )


def deliveries(signing: Mapping[Provider, str], count: int, seed: int) -> Iterator[Delivery]:
    """`count` deliveries, the three providers taking turns, one a second from START."""
    turns = len(Provider)
    each = [
        generate(
            provider,
            signing[provider],
            count=count // turns + (n < count % turns),
            seed=seed + n,
            start=START + timedelta(seconds=n),
            interval=timedelta(seconds=turns),
            faults=faults(provider),
        )
        for n, provider in enumerate(Provider)
    ]
    return heapq.merge(*each, key=lambda delivery: delivery.sent_at)


def refuse_claims(dynamodb: DynamoDBClient, share: float) -> None:
    """Make DynamoDB refuse every claim of `share` of the events, picked by their keys."""

    def refuse(params: dict[str, Any], **_: Any) -> None:
        if zlib.crc32(params["Item"]["pk"]["S"].encode()) < share * 2**32:
            throttled = "ProvisionedThroughputExceededException"
            raise ClientError({"Error": {"Code": throttled, "Message": "an outage"}}, "PutItem")

    dynamodb.meta.events.register("before-parameter-build.dynamodb.PutItem", refuse)


@dataclass(frozen=True)
class Tally:
    """What became of each delivery: from ingest's answers, the processor's log and the DLQ."""

    accepted: int
    rejected: Counter[str]  # by the error ingest answered with
    failed: int  # answered with a 5xx: none, if all is well
    outcomes: Counter[str]  # applied, stale or unhandled: what applying each event did
    duplicates: int
    dead_lettered: Counter[str]  # by error type
    retried_for: timedelta  # how long SQS's redeliveries took, had the run waited for them

    @property
    def settled(self) -> int:
        return self.outcomes.total() + self.duplicates + self.dead_lettered.total()

    def balanced(self) -> bool:
        """Every accepted event was applied once, skipped as a duplicate, or dead-lettered."""
        return self.failed == 0 and self.settled == self.accepted


def tally(gateway: LocalGateway, answers: Sequence[Mapping[str, Any]], waited: timedelta) -> Tally:
    statuses = [(answer["statusCode"], json.loads(answer["body"])) for answer in answers]
    logged = [json.loads(line) for line in gateway.logs.getvalue().splitlines()]
    processed = [line for line in logged if line["message"] == "processed"]
    letters = DeadLetterQueue(gateway.sqs, gateway.dlq_url, poll_seconds=0).receive_all(hide=60)
    return Tally(
        accepted=sum(status == 202 for status, _ in statuses),
        rejected=Counter(body["error"] for status, body in statuses if 400 <= status < 500),
        failed=sum(status >= 500 for status, _ in statuses),
        outcomes=Counter(line["outcome"] for line in processed if line["claim"] != "duplicate"),
        duplicates=sum(line["claim"] == "duplicate" for line in processed),
        dead_lettered=Counter(letter.error_type for letter in letters),
        retried_for=waited,
    )


def run(count: int, seed: int, outage: float) -> Tally:
    """`count` deliveries through a new gateway, in moto, which must be running already."""
    signing = {provider: token_hex(32) for provider in Provider}
    gateway = LocalGateway.start(signing, Clock(START))
    refuse_claims(gateway.processor.records.dynamodb, outage)
    answers = [gateway.send(delivery) for delivery in deliveries(signing, count, seed)]
    sent_by = gateway.clock.now
    gateway.drain()
    return tally(gateway, answers, waited=gateway.clock.now - sent_by)


def breakdown(counts: Counter[str]) -> str:
    return ", ".join(f"{name} {n}" for name, n in sorted(counts.items()))


def render(tally: Tally, count: int) -> str:
    rows = [
        ("accepted", tally.accepted, "answered 202 and queued"),
        ("rejected", tally.rejected.total(), breakdown(tally.rejected)),
        ("applied", tally.outcomes["applied"], ""),
        ("stale", tally.outcomes["stale"], "older than what was applied already"),
        ("unhandled", tally.outcomes["unhandled"], "an event type the gateway doesn't read"),
        ("duplicate", tally.duplicates, "applied already, so skipped"),
        ("dead-lettered", tally.dead_lettered.total(), breakdown(tally.dead_lettered)),
    ]
    table = [f"  {label:<14}{n:>5}  {note}".rstrip() for label, n, note in rows]
    if tally.balanced():
        minutes = tally.retried_for // timedelta(minutes=1)
        verdict = (
            "Every accepted event was applied, skipped or dead-lettered, once. Retries took "
            f"{minutes} minutes of SQS time, which the run skipped."
        )
    else:
        verdict = (
            f"These don't add up: {tally.accepted} accepted but {tally.settled} settled, "
            f"and {tally.failed} answered with a 5xx."
        )
    heading = (
        f"{count} signed webhooks from GitHub, Shopify and Stripe, through the gateway in moto:"
    )
    return "\n".join([heading, "", *table, "", verdict])


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="make demo-local", description="Run generated webhooks through the whole gateway."
    )
    parser.add_argument("--count", type=int, default=300, help=f"deliveries, at most {MAX_COUNT}")
    parser.add_argument("--seed", type=int, default=0, help="the same seed, the same counts")
    parser.add_argument(
        "--outage", type=float, default=0.03, help="the share of events DynamoDB never claims"
    )
    return parser


def main(argv: list[str]) -> int:
    parser = _parser()
    args = parser.parse_args(argv)
    if not 1 <= args.count <= MAX_COUNT:
        parser.error(f"--count must be from 1 to {MAX_COUNT}")
    if not 0 <= args.outage <= 1:
        parser.error("--outage is a share: from 0 to 1")
    with offline():
        result = run(args.count, args.seed, args.outage)
    print(render(result, args.count))
    return 0 if result.balanced() else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
