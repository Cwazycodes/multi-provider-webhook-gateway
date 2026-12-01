"""make drills: the failure drills (WG-21), each one thing going wrong in a new gateway.

Each drill runs the whole gateway on moto (see LocalGateway), makes one thing go wrong,
and reports what happened as a few facts. It passes only if every fact is the one it
expects. docs/reliability.md records what the drills print.

Failures are injected with botocore event hooks on the gateway's own clients. A hook
raises the error boto3 raises once its 3 attempts are used up, so a drill tests what the
gateway does next without sitting through boto3's backoff. botocore's Stubber can't do
this: it must answer every call its client makes, so none of them would reach moto.
"""

import io
import json
import sys
from collections import Counter
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from itertools import count, permutations
from typing import Any

from botocore.exceptions import ClientError, EndpointConnectionError

from webhook_gateway.common.clock import utc_text
from webhook_gateway.common.envelope import Envelope, EventType, Provider
from webhook_gateway.common.errors import PermanentError
from webhook_gateway.local.aws import REGION, offline
from webhook_gateway.local.demo import breakdown
from webhook_gateway.local.gateway import Clock, Killed, LocalGateway
from webhook_gateway.processor.idempotency import Outcome
from webhook_gateway.processor.subjects import Subjects
from webhook_gateway.replay.dlq import DeadLetter, DeadLetterQueue
from webhook_gateway.replay.replayer import Replayer, Selection
from webhook_gateway.synthetic import stripe
from webhook_gateway.synthetic.generator import Delivery

START = datetime(2026, 11, 17, 10, 0, tzinfo=UTC)
SECRET = "drill-secret-not-real"  # every drill's gateway, and every delivery, uses it
PAID = "payment_intent.succeeded"
FAILED = "payment_intent.payment_failed"
REFUNDED = "charge.refunded"

Facts = dict[str, str]  # what a drill saw: each fact's label, and its value


@dataclass(frozen=True)
class Drill:
    name: str
    script: Callable[[LocalGateway], Facts]  # makes the failure happen, and reports the facts
    expected: Facts


@dataclass(frozen=True)
class Result:
    drill: Drill
    got: Facts

    @property
    def passed(self) -> bool:
        return self.got == self.drill.expected


def run(drill: Drill) -> Result:
    """`drill`, in a new gateway on a moto of its own."""
    with offline():
        gateway = LocalGateway.start(dict.fromkeys(Provider, SECRET), Clock(START))
        return Result(drill, drill.script(gateway))


def payment(n: int, event_type: str, *, occurred: datetime, sent: datetime) -> Delivery:
    """A Stripe event about payment intent number `n`, which happened at `occurred`.

    The same `n` and `event_type` always make the same event, so sending one again is
    the provider retrying it: signed again, at `sent`, with the same event ID.
    """
    intent = f"pi_drill{n:03}"
    thing: dict[str, Any]
    if event_type == REFUNDED:
        thing = {"id": f"ch_drill{n:03}", "object": "charge", "payment_intent": intent}
        thing |= {"amount_refunded": 1999, "currency": "gbp"}
    else:
        declined = None if event_type == PAID else {"code": "card_declined"}
        status = "succeeded" if event_type == PAID else "requires_payment_method"
        thing = {"id": intent, "object": "payment_intent", "status": status}
        thing |= {"amount": 1999, "currency": "gbp", "last_payment_error": declined}
    event_id = f"evt_drill{n:03}_{event_type.replace('.', '_')}"
    created = int(occurred.timestamp())
    payload = {"id": event_id, "type": event_type, "created": created, "data": {"object": thing}}
    body = stripe.render(payload)
    return Delivery(
        provider=Provider.STRIPE,
        headers={**stripe.HEADERS, **stripe.sign(SECRET, body, sent)},
        body=body,
        sent_at=sent,
        request_id=f"req_{event_id}_{sent:%H%M%S}",  # API Gateway gives each request its own
        provider_event_id=event_id,
        fault=None,
    )


def logged(gateway: LocalGateway, message: str) -> list[dict[str, Any]]:
    """Every line ingest and the processor have logged with this message."""
    lines = [json.loads(line) for line in gateway.logs.getvalue().splitlines()]
    return [line for line in lines if line["message"] == message]


def items(gateway: LocalGateway, kind: str) -> list[dict[str, Any]]:
    """Every EVENT or SUBJECT item in the table, each attribute as its plain value."""
    records = gateway.processor.records
    scanned = records.dynamodb.scan(TableName=records.table_name, ConsistentRead=True)["Items"]
    return [
        {name: next(iter(value.values())) for name, value in item.items()}
        for item in scanned
        if item["pk"]["S"].startswith(f"{kind}#")
    ]


def parked(gateway: LocalGateway) -> list[DeadLetter]:
    """What's in the DLQ: read, then released, so whatever reads it next sees it all too."""
    dlq = DeadLetterQueue(gateway.sqs, gateway.dlq_url, poll_seconds=0)
    letters = dlq.receive_all(hide=60)
    dlq.release(letters)
    return letters


def seconds(delta: timedelta) -> str:
    return f"{delta // timedelta(seconds=1)} s"


def tally(values: Iterable[str]) -> str:
    """How many of each value, as "claimed 2, duplicate 1"; "none" if there are none."""
    return breakdown(Counter(values)) or "none"


def duplicate_storm(gateway: LocalGateway) -> Facts:
    """The same delivery 50 times at once: the first copy claimed, the other 49 skipped."""
    paid = payment(1, PAID, occurred=START, sent=START)
    answers = [gateway.send(paid) for _ in range(50)]
    gateway.drain()
    return {
        "answered 202": str(sum(answer["statusCode"] == 202 for answer in answers)),
        "claims": tally(line["claim"] for line in logged(gateway, "processed")),
        "event records": tally(item["status"] for item in items(gateway, "EVENT")),
        "payment states": tally(item["state"] for item in items(gateway, "SUBJECT")),
        "dead-lettered": str(len(parked(gateway))),
    }


DUPLICATE_STORM = Drill(
    "duplicate storm",
    duplicate_storm,
    expected={
        "answered 202": "50",
        "claims": "claimed 1, duplicate 49",
        "event records": "COMPLETED 1",
        "payment states": "paid 1",
        "dead-lettered": "0",
    },
)


class RefundBug(Subjects):
    """The bug the poison drill deploys: refunds can't be applied, and it says so permanently."""

    def apply(self, envelope: Envelope) -> Outcome:
        if envelope.event_type is EventType.PAYMENT_REFUNDED:
            raise PermanentError("bug: refunds can't be applied")
        return super().apply(envelope)


def poison_message(gateway: LocalGateway) -> Facts:
    """A deploy that can't apply refunds parks one at once, with its reason. Once the bug is
    fixed, the replay tool sends it back, and it's applied once."""
    subjects = gateway.processor.subjects
    bug = RefundBug(subjects.dynamodb, subjects.table_name, subjects.clock)
    buggy = replace(gateway, processor=replace(gateway.processor, subjects=bug))
    a_minute_later = START + timedelta(minutes=1)
    gateway.send(payment(1, PAID, occurred=START, sent=START))
    gateway.send(payment(1, REFUNDED, occurred=a_minute_later, sent=a_minute_later))
    started = gateway.clock.now
    buggy.drain()
    letters = parked(gateway)
    reasons = [letter.attributes.get("error_reason", "none") for letter in letters]
    waited = gateway.clock.now - started

    gateway.clock.now += timedelta(hours=1)  # the fix is deployed: the gateway without the bug
    dlq = DeadLetterQueue(gateway.sqs, gateway.dlq_url, poll_seconds=0)
    replayer = Replayer(gateway.sqs, dlq, gateway.queue_url, io.StringIO(), clock=gateway.clock)
    replayed = replayer.run(Selection(), rate=10, apply=True)
    gateway.drain()
    refunds = [
        line
        for line in logged(gateway, "processed")
        if line["event_type"] == EventType.PAYMENT_REFUNDED
    ]
    return {
        "parked": tally(letter.error_type for letter in letters),
        "with the reason": "; ".join(reasons),
        "SQS time first": seconds(waited),
        "after the fix": tally(replayed),
        "refund's claims": tally(line["claim"] for line in refunds),
        "refunds applied": str(sum(line.get("outcome") == Outcome.APPLIED for line in refunds)),
        "payment states": tally(item["state"] for item in items(gateway, "SUBJECT")),
        "left in the DLQ": str(len(parked(gateway))),
    }


POISON_MESSAGE = Drill(
    "poison message",
    poison_message,
    expected={
        "parked": "PermanentError 1",
        "with the reason": "bug: refunds can't be applied",
        "SQS time first": "0 s",
        "after the fix": "replayed 1",
        "refund's claims": "taken_over 1",
        "refunds applied": "1",
        "payment states": "refunded 1",
        "left in the DLQ": "0",
    },
)


def dynamodb_throttling(gateway: LocalGateway) -> Facts:
    """DynamoDB throttles the first 4 of 10 claims. Those 4 go back as batch item failures
    and the other 6 are applied; the 4 are applied when SQS delivers them again."""
    throttled = "ProvisionedThroughputExceededException"
    refusals = [
        ClientError({"Error": {"Code": throttled, "Message": "a drill"}}, "PutItem")
        for _ in range(4)
    ]

    def throttle(**_: Any) -> None:
        if refusals:
            raise refusals.pop()

    gateway.processor.records.dynamodb.meta.events.register(
        "before-parameter-build.dynamodb.PutItem", throttle
    )
    for n in range(10):
        gateway.send(payment(n, PAID, occurred=START, sent=START))
    started = gateway.clock.now
    gateway.drain()
    applied_at = Counter(item["processed_at"] for item in items(gateway, "EVENT"))
    return {
        "batch item failures": str(len(logged(gateway, "retrying"))),
        "applied at once": str(applied_at[utc_text(started)]),
        "applied 180 s later": str(applied_at[utc_text(started + gateway.visibility)]),
        "dead-lettered": str(len(parked(gateway))),
    }


DYNAMODB_THROTTLING = Drill(
    "DynamoDB throttling",
    dynamodb_throttling,
    expected={
        "batch item failures": "4",
        "applied at once": "6",
        "applied 180 s later": "4",
        "dead-lettered": "0",
    },
)


def sqs_unavailable(gateway: LocalGateway) -> Facts:
    """Ingest can't reach SQS for 2 minutes: it answers 503 and keeps nothing. The
    provider's retry, after SQS is back, is accepted and applied once."""
    back = START + timedelta(minutes=2)

    def unreachable(**_: Any) -> None:
        if gateway.clock() < back:
            raise EndpointConnectionError(endpoint_url=f"https://sqs.{REGION}.amazonaws.com")

    gateway.ingest.sqs.meta.events.register("before-parameter-build.sqs.SendMessage", unreachable)
    down = gateway.send(payment(1, PAID, occurred=START, sent=START))
    body = json.loads(down["body"])
    facts = {
        "answer while it's down": f"{down['statusCode']} {body.get('error', '')}".strip(),
        "event ID given out": "yes" if "event_id" in body else "no",
        "logged as accepted": str(len(logged(gateway, "accepted"))),
    }
    retry = gateway.send(payment(1, PAID, occurred=START, sent=START + timedelta(minutes=5)))
    gateway.drain()
    return facts | {
        "answer to the retry": str(retry["statusCode"]),
        "claims": tally(line["claim"] for line in logged(gateway, "processed")),
    }


SQS_UNAVAILABLE = Drill(
    "SQS unavailable at ingest",
    sqs_unavailable,
    expected={
        "answer while it's down": "503 try_again",
        "event ID given out": "no",
        "logged as accepted": "0",
        "answer to the retry": "202",
        "claims": "claimed 1",
    },
)


def crash_between_claim_and_complete(gateway: LocalGateway) -> Facts:
    """An invocation is killed after it claimed and applied an event, before it completed
    it. The whole batch comes back 180 s later, after the claim's 60 s lock has expired,
    so the next attempt takes the event over."""
    completes = count(1)

    def kill_at_the_second_complete(params: dict[str, Any], **_: Any) -> None:
        completing = ":completed" in params.get("ExpressionAttributeValues", {})
        if completing and next(completes) == 2:
            raise Killed("the invocation timed out")

    gateway.processor.records.dynamodb.meta.events.register(
        "before-parameter-build.dynamodb.UpdateItem", kill_at_the_second_complete
    )
    for n in range(3):
        gateway.send(payment(n, PAID, occurred=START, sent=START))
    started = gateway.clock.now
    gateway.drain()
    return {
        "claims": tally(line["claim"] for line in logged(gateway, "processed")),
        "SQS time": seconds(gateway.clock.now - started),
        "event records": tally(item["status"] for item in items(gateway, "EVENT")),
        "payment states": tally(item["state"] for item in items(gateway, "SUBJECT")),
        "dead-lettered": str(len(parked(gateway))),
    }


CRASH = Drill(
    "crash between claim and complete",
    crash_between_claim_and_complete,
    expected={
        "claims": "claimed 2, duplicate 1, taken_over 1",
        "SQS time": "180 s",
        "event records": "COMPLETED 3",
        "payment states": "paid 3",
        "dead-lettered": "0",
    },
)


def out_of_order_delivery(gateway: LocalGateway) -> Facts:
    """A payment fails, succeeds and is refunded, a minute apart. Six payments get those
    three events in each of the six possible orders, each processed before the next is
    sent. Every payment ends refunded, its newest event's state, and an event that comes
    after a newer one is recorded stale."""
    events = [(FAILED, 0), (PAID, 1), (REFUNDED, 2)]  # each with the minute it happened
    sent = START + timedelta(minutes=10)
    for n, order in enumerate(permutations(events)):
        for event_type, minute in order:
            occurred = START + timedelta(minutes=minute)
            gateway.send(payment(n, event_type, occurred=occurred, sent=sent))
            gateway.drain()
            sent += timedelta(seconds=1)
    return {
        "payment states": tally(item["state"] for item in items(gateway, "SUBJECT")),
        "outcomes": tally(line["outcome"] for line in logged(gateway, "processed")),
    }


OUT_OF_ORDER = Drill(
    "out-of-order delivery",
    out_of_order_delivery,
    expected={
        "payment states": "refunded 6",
        "outcomes": "applied 11, stale 7",
    },
)

DRILLS = (
    DUPLICATE_STORM,
    POISON_MESSAGE,
    DYNAMODB_THROTTLING,
    SQS_UNAVAILABLE,
    CRASH,
    OUT_OF_ORDER,
)


def render(results: Sequence[Result]) -> str:
    """Each drill's verdict and facts, with what was expected beside each fact that differs."""
    lines = ["Failure drills, each in a new gateway on moto with one thing going wrong:", ""]
    labels = [label for r in results for label in [*r.drill.expected, *r.got]]
    width = max(map(len, labels), default=0) + 2
    for result in results:
        lines.append(f"{'pass' if result.passed else 'FAIL'}  {result.drill.name}")
        expected, got = result.drill.expected, result.got
        for label in dict.fromkeys([*expected, *got]):
            want, saw = expected.get(label, "nothing"), got.get(label, "nothing")
            line = f"      {label:<{width}}{saw}"
            lines.append(line if saw == want else f"{line}  (expected {want})")
    passed = sum(result.passed for result in results)
    return "\n".join([*lines, "", f"{passed} of {len(results)} drills passed."])


def main() -> int:
    results = [run(drill) for drill in DRILLS]
    print(render(results))
    return 0 if all(result.passed for result in results) else 1


if __name__ == "__main__":
    sys.exit(main())
