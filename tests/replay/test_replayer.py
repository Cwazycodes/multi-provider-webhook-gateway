"""make replay: only the chosen messages go back, each with ingest's attributes, and each
leaves the DLQ only once it has been sent. Replaying one twice changes nothing (WG-19)."""

import io
import json
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest
from botocore.exceptions import ClientError
from mypy_boto3_dynamodb import DynamoDBClient
from mypy_boto3_sqs import SQSClient

from webhook_gateway.common.clients import make_s3_client, make_sqs_client
from webhook_gateway.common.envelope import Envelope, EventType, Provider
from webhook_gateway.common.log import make_logger
from webhook_gateway.common.message import QueueMessage
from webhook_gateway.common.metrics import Metrics, Service
from webhook_gateway.processor.archive import Archive
from webhook_gateway.processor.handler import Processor
from webhook_gateway.processor.idempotency import EventRecords
from webhook_gateway.processor.subjects import Subjects
from webhook_gateway.replay.dlq import RETRIES_EXHAUSTED, DeadLetter, DeadLetterQueue
from webhook_gateway.replay.replayer import Outcome, Pacer, Replayer, Selection

NOW = datetime(2026, 11, 28, 12, 0, tzinfo=UTC)
TABLE = "webhook-gateway-test"  # the table the dynamodb fixture makes
Park = Callable[..., str]  # conftest's park(body, **attributes)


class Clock:
    """A monotonic clock that moves only while something sleeps on it."""

    def __init__(self) -> None:
        self.now = 0.0
        self.slept: list[float] = []

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)
        self.now += seconds


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def out() -> io.StringIO:
    return io.StringIO()


@pytest.fixture
def replayer(
    sqs: SQSClient, dlq: DeadLetterQueue, queues: Any, out: io.StringIO, clock: Clock
) -> Replayer:
    return Replayer(
        sqs, dlq, queues.events, out, clock=lambda: NOW, monotonic=clock, sleep=clock.sleep
    )


def envelope(provider: Provider, key: str, event_type: EventType, subject: str) -> Envelope:
    return Envelope(
        schema_version=1,
        event_id=uuid4(),
        idempotency_key=f"{provider}:{key}",
        provider=provider,
        provider_event_id=key,
        event_type=event_type,
        subject_id=f"{provider}:{subject}",
        occurred_at=NOW,
        received_at=NOW,
        correlation_id=f"request-{key}",
        data={},
    )


PAID = envelope(Provider.STRIPE, "evt_1", EventType.PAYMENT_SUCCEEDED, "pi_1")
REFUNDED = envelope(Provider.STRIPE, "evt_2", EventType.PAYMENT_REFUNDED, "pi_2")
PUSHED = envelope(Provider.GITHUB, "d-1", EventType.CODE_PUSHED, "octo/hello")
POISON = "{not json"  # what the processor parks itself, at once
PARKED = {"error_type": "PermanentError", "error_reason": "not a queue message: json_invalid"}


def ingest(event: Envelope) -> tuple[str, dict[str, str]]:
    """The body and attributes ingest sends for `event`."""
    body = QueueMessage.of(event, b'{"id": "evt"}', {}).model_dump_json()
    return body, {"correlation_id": event.correlation_id, "provider": str(event.provider)}


def exhausted(park: Park, event: Envelope) -> str:
    """Put `event`'s message in the DLQ as SQS moves it after 5 failed receives: unchanged."""
    body, attributes = ingest(event)
    return park(body, **attributes)


def queued(sqs: SQSClient, url: str) -> list[tuple[str, dict[str, str]]]:
    """Each message in a queue, as its body and attributes, all of them left visible."""
    received = sqs.receive_message(
        QueueUrl=url, MaxNumberOfMessages=10, VisibilityTimeout=0, MessageAttributeNames=["All"]
    )
    messages = received.get("Messages", [])
    return sorted(
        (m["Body"], {k: v["StringValue"] for k, v in m.get("MessageAttributes", {}).items()})
        for m in messages
    )


def lines(out: io.StringIO) -> list[dict[str, Any]]:
    return [json.loads(line) for line in out.getvalue().splitlines()]


def refuse(sqs: SQSClient, operation: str) -> None:
    """Fail every `operation` call, as if boto3 had given up after its 3 attempts."""

    def fail(**_: Any) -> None:
        raise ClientError({"Error": {"Code": "ServiceUnavailable"}}, operation)

    sqs.meta.events.register(f"before-parameter-build.sqs.{operation}", fail)


# Choosing ----------------------------------------------------------------------------------


def letter(provider: str, error_type: str | None, minutes_old: int) -> DeadLetter:
    attributes = {"provider": provider} | ({"error_type": error_type} if error_type else {})
    return DeadLetter("id", "handle", "{}", attributes, NOW - timedelta(minutes=minutes_old))


OLDEST_FIRST = [
    letter("stripe", None, 3),
    letter("stripe", "PermanentError", 2),
    letter("github", None, 1),
]


@pytest.mark.parametrize(
    ("selection", "picked"),
    [
        (Selection(), [0, 1, 2]),
        (Selection(provider="stripe"), [0, 1]),
        (Selection(error_type=RETRIES_EXHAUSTED), [0, 2]),
        (Selection(provider="stripe", error_type="PermanentError"), [1]),
        (Selection(provider="shopify"), []),
        (Selection(limit=2), [0, 1]),  # the oldest first: SQS deletes those soonest
    ],
)
def test_a_selection_picks_what_matches_every_filter_oldest_first(
    selection: Selection, picked: list[int]
) -> None:
    newest_first = OLDEST_FIRST[::-1]  # whatever order the DLQ gave them in

    assert selection.pick(newest_first) == [OLDEST_FIRST[n] for n in picked]


# Pacing ------------------------------------------------------------------------------------


def test_the_pacer_lets_rate_calls_through_a_second_the_first_at_once(clock: Clock) -> None:
    pacer = Pacer(4, clock, clock.sleep)

    for _ in range(5):
        pacer.wait()

    assert clock.slept == [0.25, 0.25, 0.25, 0.25]


def test_the_pacer_waits_only_for_what_time_has_not_already_passed(clock: Clock) -> None:
    pacer = Pacer(2, clock, clock.sleep)

    pacer.wait()
    clock.now += 0.2
    pacer.wait()  # 0.3 s more makes the half second
    clock.now += 1
    pacer.wait()  # its half second has passed already

    assert clock.slept == [pytest.approx(0.3)]


def test_sends_are_paced_to_the_rate(replayer: Replayer, park: Park, clock: Clock) -> None:
    for n in range(4):
        park(f"body-{n}", provider="stripe")

    replayer.run(Selection(), rate=2, apply=True)

    assert clock.slept == [0.5, 0.5, 0.5]


def test_what_a_run_reads_stays_hidden_long_enough_to_send_it_all_at_the_rate(
    replayer: Replayer, sqs: SQSClient
) -> None:
    hides: list[int] = []
    sqs.meta.events.register(
        "before-parameter-build.sqs.ReceiveMessage",
        lambda params, **_: hides.append(params["VisibilityTimeout"]),
    )

    replayer.run(Selection(limit=100), rate=8, apply=True)

    assert hides == [13 + 60]  # 100 sends at 8 a second take 12.5 s; and a minute to read


# Replaying ---------------------------------------------------------------------------------


def test_a_dry_run_sends_and_deletes_nothing_and_says_what_it_would_send(
    replayer: Replayer, sqs: SQSClient, queues: Any, park: Park, out: io.StringIO, clock: Clock
) -> None:
    exhausted(park, PAID)
    exhausted(park, PUSHED)

    assert replayer.run(Selection(), rate=50, apply=False) == {Outcome.WOULD_REPLAY: 2}
    assert queued(sqs, queues.events) == []
    assert [line["message"] for line in lines(out)] == ["would_replay"] * 2 + ["replay_finished"]
    assert lines(out)[-1] == {
        "timestamp": "2026-11-28T12:00:00.000000Z",
        "message": "replay_finished",
        "dry_run": True,
        "in_dlq": 2,
        "outcomes": {"would_replay": 2},
    }
    assert clock.slept == []  # nothing sent, so nothing paced

    # Released, not left hidden: the real run can follow straight away.
    assert replayer.run(Selection(), rate=50, apply=True) == {Outcome.REPLAYED: 2}


def test_each_message_gets_one_audit_line_naming_it_by_its_ids_never_its_payload(
    replayer: Replayer, sqs: SQSClient, queues: Any, park: Park, out: io.StringIO
) -> None:
    dead_letter_id = park('{"customer": "Ada Lovelace"}', provider="shopify", correlation_id="r-7")

    replayer.run(Selection(), rate=50, apply=True)

    replayed, finished = lines(out)
    sent = sqs.receive_message(QueueUrl=queues.events)["Messages"][0]
    assert replayed == {
        "timestamp": "2026-11-28T12:00:00.000000Z",
        "message": "replayed",
        "dead_letter_id": dead_letter_id,
        "provider": "shopify",
        "error_type": RETRIES_EXHAUSTED,
        "correlation_id": "r-7",
        "first_queued_at": replayed["first_queued_at"],  # when SQS first took it
        "sent_message_id": sent["MessageId"],  # the copy in the main queue
    }
    assert finished["message"] == "replay_finished"
    assert "Lovelace" not in out.getvalue()


def test_a_message_leaves_the_dlq_only_once_its_send_has_succeeded(
    replayer: Replayer, sqs: SQSClient, queues: Any, park: Park, out: io.StringIO
) -> None:
    for n in range(3):
        park(f"body-{n}", provider="stripe")
    refuse(sqs, "SendMessage")

    # One failed send ends the run: boto3 has retried it, and the next would fail too.
    assert replayer.run(Selection(), rate=50, apply=True) == {Outcome.SEND_FAILED: 1}
    assert len(queued(sqs, queues.dlq)) == 3  # all still there, and visible
    assert {"message": "send_failed", "reason": "ClientError"}.items() <= lines(out)[0].items()


def test_a_message_sent_but_not_deleted_is_in_both_queues_and_the_line_says_so(
    replayer: Replayer, sqs: SQSClient, queues: Any, park: Park, out: io.StringIO
) -> None:
    park("body-1", provider="stripe")
    park("body-2", provider="stripe")
    refuse(sqs, "DeleteMessage")

    assert replayer.run(Selection(), rate=50, apply=True) == {Outcome.DELETE_FAILED: 2}
    # Replaying either again is safe: the processor finds it applied already.
    assert queued(sqs, queues.events) == queued(sqs, queues.dlq)
    assert all("sent_message_id" in line for line in lines(out)[:2])


def test_a_run_releases_what_it_kept_and_not_what_it_moved(
    replayer: Replayer, sqs: SQSClient, park: Park
) -> None:
    exhausted(park, PAID)
    exhausted(park, PUSHED)
    released: list[int] = []
    sqs.meta.events.register(
        "before-parameter-build.sqs.ChangeMessageVisibilityBatch",
        lambda params, **_: released.append(len(params["Entries"])),
    )

    replayer.run(Selection(provider="stripe"), rate=50, apply=True)

    assert released == [1]  # GitHub's: Stripe's has left the DLQ


# The ticket's "done when" ------------------------------------------------------------------


def test_a_replay_moves_only_the_matching_messages_with_ingests_attributes(
    replayer: Replayer, sqs: SQSClient, queues: Any, park: Park
) -> None:
    for event in (PAID, REFUNDED, PUSHED):
        exhausted(park, event)
    park(POISON, provider="stripe", correlation_id="request-9", **PARKED)

    chosen = Selection(provider="stripe", error_type=RETRIES_EXHAUSTED)

    assert replayer.run(chosen, rate=50, apply=True) == {Outcome.REPLAYED: 2}
    assert queued(sqs, queues.events) == sorted([ingest(PAID), ingest(REFUNDED)])
    assert [body for body, _ in queued(sqs, queues.dlq)] == sorted([ingest(PUSHED)[0], POISON])


def test_running_the_same_replay_again_finds_nothing_left_to_move(
    replayer: Replayer, sqs: SQSClient, queues: Any, park: Park
) -> None:
    exhausted(park, PAID)
    stripe = Selection(provider="stripe")

    assert replayer.run(stripe, rate=50, apply=True) == {Outcome.REPLAYED: 1}
    assert replayer.run(stripe, rate=50, apply=True) == {}
    assert queued(sqs, queues.events) == [ingest(PAID)]


@pytest.fixture
def processor(dynamodb: DynamoDBClient, archive_bucket: str, queues: Any) -> Processor:
    # A fresh service name per test: Powertools sets up each name once per process.
    logger = make_logger(f"test-{uuid4().hex[:8]}", stage="test", stream=io.StringIO())
    return Processor(
        records=EventRecords(dynamodb, TABLE),
        subjects=Subjects(dynamodb, TABLE),
        archive=Archive(make_s3_client(), archive_bucket),
        sqs=make_sqs_client(),
        dead_letter_queue_url=queues.dlq,
        logger=logger,
        metrics=Metrics("test", Service.PROCESSOR, io.StringIO()),
    )


def deliver(sqs: SQSClient, url: str, processor: Processor) -> None:
    """Lambda's part: one batch from the queue to the processor, deleted once it succeeds."""
    messages = sqs.receive_message(
        QueueUrl=url, MaxNumberOfMessages=10, MessageAttributeNames=["All"]
    )["Messages"]
    records = [
        {
            "messageId": m["MessageId"],
            "body": m["Body"],
            "messageAttributes": {
                name: {"stringValue": value["StringValue"], "dataType": value["DataType"]}
                for name, value in m.get("MessageAttributes", {}).items()
            },
        }
        for m in messages
    ]
    assert processor.handle({"Records": records}) == {"batchItemFailures": []}
    for m in messages:
        sqs.delete_message(QueueUrl=url, ReceiptHandle=m["ReceiptHandle"])


def everything(dynamodb: DynamoDBClient) -> list[dict[str, Any]]:
    """Every item in the table, every attribute of it, in key order."""
    items = dynamodb.scan(TableName=TABLE, ConsistentRead=True)["Items"]
    return sorted(items, key=lambda item: item["pk"]["S"])


def test_replaying_the_same_message_twice_applies_it_once(
    replayer: Replayer,
    sqs: SQSClient,
    queues: Any,
    park: Park,
    processor: Processor,
    dynamodb: DynamoDBClient,
) -> None:
    stripe = Selection(provider="stripe")
    exhausted(park, PAID)
    exhausted(park, PUSHED)
    replayer.run(stripe, rate=50, apply=True)
    deliver(sqs, queues.events, processor)
    applied = everything(dynamodb)
    assert [item["pk"]["S"] for item in applied] == ["EVENT#stripe:evt_1", "SUBJECT#stripe:pi_1"]

    exhausted(park, PAID)  # the same message, in the DLQ again
    assert replayer.run(stripe, rate=50, apply=True) == {Outcome.REPLAYED: 1}
    deliver(sqs, queues.events, processor)

    assert everything(dynamodb) == applied  # not one attribute changed: a duplicate, skipped
    assert queued(sqs, queues.dlq) == [ingest(PUSHED)]  # GitHub's was never chosen
