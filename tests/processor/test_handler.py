"""The processor function: one SQS batch in, only the failed message IDs out (WG-16, WG-17).

Batches are shaped as Lambda's SQS trigger passes them, and the table, both queues and
the archive are moto's. Every envelope() is a fresh delivery: a new event_id, and the
key it's given.
"""

import dataclasses
import io
import json
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import boto3
import pytest
from botocore.exceptions import ClientError, ReadTimeoutError
from mypy_boto3_dynamodb import DynamoDBClient

from webhook_gateway.common.clients import make_s3_client, make_sqs_client
from webhook_gateway.common.envelope import Envelope, EventType, Provider
from webhook_gateway.common.log import make_logger
from webhook_gateway.common.message import QueueMessage
from webhook_gateway.common.metrics import Metrics, Service
from webhook_gateway.processor.archive import Archive
from webhook_gateway.processor.handler import Processor, handler, processor_from_environment
from webhook_gateway.processor.idempotency import EventRecords
from webhook_gateway.processor.subjects import Subjects

TABLE = "webhook-gateway-test"  # the table conftest.py makes
START = datetime(2026, 11, 17, 10, 0, 0, tzinfo=UTC)
LOCK = timedelta(seconds=60)  # design note section 9


class Clock:
    def __init__(self) -> None:
        self.now = START

    def __call__(self) -> datetime:
        return self.now


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def dead_letter_queue(aws: None) -> str:
    return boto3.client("sqs").create_queue(QueueName="webhook-gateway-test-dlq")["QueueUrl"]


@pytest.fixture
def stream() -> io.StringIO:
    return io.StringIO()


@pytest.fixture
def emf() -> io.StringIO:
    """Where the processor's metrics go, as CloudWatch EMF lines."""
    return io.StringIO()


@pytest.fixture
def processor(
    dynamodb: DynamoDBClient,
    archive_bucket: str,
    dead_letter_queue: str,
    clock: Clock,
    stream: io.StringIO,
    emf: io.StringIO,
) -> Processor:
    # A fresh service name per test: Powertools sets up each name once per process.
    logger = make_logger(f"test-{uuid4().hex[:8]}", stage="test", stream=stream)
    return Processor(
        records=EventRecords(dynamodb, TABLE, clock),
        subjects=Subjects(dynamodb, TABLE, clock),
        archive=Archive(make_s3_client(), archive_bucket),
        sqs=make_sqs_client(),
        dead_letter_queue_url=dead_letter_queue,
        logger=logger,
        metrics=Metrics("test", Service.PROCESSOR, emf),
    )


def envelope(
    event_type: EventType = EventType.PAYMENT_SUCCEEDED,
    occurred_at: datetime = START,
    key: str = "evt_1",
    subject: str = "pi_1",
    provider: Provider = Provider.STRIPE,
    received_at: datetime = START,
) -> Envelope:
    return Envelope(
        schema_version=1,
        event_id=uuid4(),
        idempotency_key=f"{provider}:{key}",
        provider=provider,
        provider_event_id=key,
        event_type=event_type,
        subject_id=f"{provider}:{subject}",
        occurred_at=occurred_at,
        received_at=received_at,
        correlation_id=f"request-{key}",
        data={},
    )


def record(
    body: str, correlation_id: str = "request-1", provider: str = "stripe"
) -> dict[str, Any]:
    """One record of a batch from Lambda's SQS trigger, with ingest's message attributes."""

    def text(value: str) -> dict[str, Any]:
        return {
            "stringValue": value,
            "stringListValues": [],
            "binaryListValues": [],
            "dataType": "String",
        }

    return {
        "messageId": str(uuid4()),
        "receiptHandle": f"handle-{uuid4().hex}",
        "body": body,
        "attributes": {"ApproximateReceiveCount": "1", "SentTimestamp": "1794909600000"},
        "messageAttributes": {"correlation_id": text(correlation_id), "provider": text(provider)},
        "eventSource": "aws:sqs",
        "eventSourceARN": "arn:aws:sqs:eu-west-2:000000000000:webhook-gateway-test-events",
        "awsRegion": "eu-west-2",
    }


def queued(event: Envelope, body: bytes = b'{"id": "evt"}') -> dict[str, Any]:
    """The record for the message ingest sends for `event`, whose request had `body`."""
    message = QueueMessage.of(event, body, {}).model_dump_json()
    return record(message, correlation_id=event.correlation_id, provider=event.provider)


def batch(*records: dict[str, Any]) -> dict[str, Any]:
    return {"Records": list(records)}


def failed(*records: dict[str, Any]) -> dict[str, Any]:
    """The response that asks SQS to deliver exactly `records` again."""
    return {"batchItemFailures": [{"itemIdentifier": r["messageId"]} for r in records]}


def done(event: Envelope, outcome: str) -> dict[str, str]:
    """How an event's record reads once it has completed with `outcome`."""
    return {"status": "COMPLETED", "outcome": outcome, "event_id": str(event.event_id)}


def table(dynamodb: DynamoDBClient) -> dict[str, dict[str, str]]:
    """Every item in the table, by pk, as the attributes that say what happened to it."""
    shown = ("status", "outcome", "event_id", "state", "last_event_id")
    items = dynamodb.scan(TableName=TABLE, ConsistentRead=True)["Items"]
    return {item["pk"]["S"]: {k: item[k]["S"] for k in shown if k in item} for item in items}


def dead_letters(queue_url: str) -> list[tuple[str, dict[str, str]]]:
    """Each message in the DLQ, as its body and its attributes' values."""
    received = boto3.client("sqs").receive_message(
        QueueUrl=queue_url, MaxNumberOfMessages=10, MessageAttributeNames=["All"]
    )
    return [
        (m["Body"], {k: v["StringValue"] for k, v in m.get("MessageAttributes", {}).items()})
        for m in received.get("Messages", [])
    ]


def archived(bucket: str) -> dict[str, list[bytes]]:
    """Each archived object, by key, as the raw body of each line, in order."""
    s3 = boto3.client("s3")
    keys = [o["Key"] for o in s3.list_objects_v2(Bucket=bucket).get("Contents", [])]
    objects = {k: s3.get_object(Bucket=bucket, Key=k)["Body"].read().decode() for k in keys}
    return {
        k: [QueueMessage.model_validate_json(line).body() for line in text.splitlines()]
        for k, text in objects.items()
    }


def lines(stream: io.StringIO) -> list[dict[str, Any]]:
    return [json.loads(line) for line in stream.getvalue().splitlines()]


@pytest.fixture
def subject_writes(dynamodb: DynamoDBClient) -> list[str]:
    """The event_id of every write the processor sends to a SUBJECT item, in order."""
    writes: list[str] = []

    def spy(params: dict[str, Any], **_: Any) -> None:
        if params["Key"]["pk"]["S"].startswith("SUBJECT#"):
            writes.append(params["ExpressionAttributeValues"][":event_id"]["S"])

    dynamodb.meta.events.register("before-parameter-build.dynamodb.UpdateItem", spy)
    return writes


Picks = Callable[[dict[str, Any]], bool]


def fail_once(dynamodb: DynamoDBClient, error: Exception, when: Picks) -> None:
    """Make the next UpdateItem that `when` picks raise `error`, as if boto3 had given up."""
    left = [error]

    def fail(params: dict[str, Any], **_: Any) -> None:
        if left and when(params):
            raise left.pop()

    dynamodb.meta.events.register("before-parameter-build.dynamodb.UpdateItem", fail)


def applying_to(subject_id: str) -> Picks:
    return lambda params: params["Key"]["pk"]["S"] == f"SUBJECT#{subject_id}"


def completing(params: dict[str, Any]) -> bool:
    return ":completed" in params["ExpressionAttributeValues"]


# Applying --------------------------------------------------------------------------------


def test_a_new_event_is_applied_completed_and_acknowledged(
    processor: Processor, dynamodb: DynamoDBClient
) -> None:
    paid = envelope()

    assert processor.handle(batch(queued(paid))) == failed()
    assert table(dynamodb) == {
        "EVENT#stripe:evt_1": done(paid, "applied"),
        "SUBJECT#stripe:pi_1": {"state": "paid", "last_event_id": str(paid.event_id)},
    }


@pytest.mark.parametrize("apart", [False, True], ids=["same-batch", "next-batch"])
def test_a_duplicate_is_acknowledged_and_never_applied(
    processor: Processor, subject_writes: list[str], apart: bool
) -> None:
    first, again = envelope(), envelope()  # one key: the provider sent it twice
    deliveries = [queued(first), queued(again)]
    batches = [batch(d) for d in deliveries] if apart else [batch(*deliveries)]

    assert [processor.handle(b) for b in batches] == [failed()] * len(batches)
    assert subject_writes == [str(first.event_id)]


def test_an_older_event_arriving_later_never_regresses_the_state(
    processor: Processor, dynamodb: DynamoDBClient
) -> None:
    refunded = envelope(EventType.PAYMENT_REFUNDED, START, key="evt_2")
    paid = envelope(EventType.PAYMENT_SUCCEEDED, START - timedelta(minutes=5), key="evt_1")

    processor.handle(batch(queued(refunded)))
    processor.handle(batch(queued(paid)))

    assert table(dynamodb)["SUBJECT#stripe:pi_1"]["state"] == "refunded"
    assert table(dynamodb)["EVENT#stripe:evt_1"]["outcome"] == "stale"


# Archiving -------------------------------------------------------------------------------

THROTTLING = ClientError({"Error": {"Code": "ThrottlingException"}}, "UpdateItem")


def test_the_batch_is_archived_before_any_event_in_it_is_applied(
    processor: Processor, dynamodb: DynamoDBClient
) -> None:
    tables_at_put: list[dict[str, dict[str, str]]] = []

    def look(**_: Any) -> None:
        tables_at_put.append(table(dynamodb))

    processor.archive.s3.meta.events.register("before-parameter-build.s3.PutObject", look)
    processor.handle(batch(queued(envelope(key="evt_1")), queued(envelope(key="evt_2"))))

    assert tables_at_put == [{}]  # one PUT for the batch, made while the table was empty


def test_an_event_that_fails_later_still_has_its_raw_copy_and_a_retry_adds_another(
    processor: Processor, dynamodb: DynamoDBClient, archive_bucket: str, clock: Clock
) -> None:
    body = b'{"id": "evt_1", "type": "payment_intent.succeeded"}'
    paid = queued(envelope(), body)
    fail_once(dynamodb, THROTTLING, applying_to("stripe:pi_1"))

    assert processor.handle(batch(paid)) == failed(paid)
    assert list(archived(archive_bucket).values()) == [[body]]

    clock.now += LOCK
    assert processor.handle(batch(paid)) == failed()
    assert list(archived(archive_bucket).values()) == [[body], [body]]  # a new object each time


def test_if_the_archive_cant_be_written_the_whole_batch_goes_back_with_nothing_done(
    processor: Processor,
    dynamodb: DynamoDBClient,
    dead_letter_queue: str,
    archive_bucket: str,
    stream: io.StringIO,
) -> None:
    left = [ClientError({"Error": {"Code": "SlowDown"}}, "PutObject")]

    def refuse(**_: Any) -> None:  # as if boto3 had given up after its 3 attempts
        if left:
            raise left.pop()

    processor.archive.s3.meta.events.register("before-parameter-build.s3.PutObject", refuse)
    deliveries = batch(queued(envelope()), record("{not json"))

    with pytest.raises(ClientError, match="SlowDown"):
        processor.handle(deliveries)
    assert table(dynamodb) == {}
    assert dead_letters(dead_letter_queue) == []
    assert archived(archive_bucket) == {}
    (line,) = lines(stream)
    assert {"message": "archive_failed", "exception_name": "ClientError"}.items() <= line.items()
    assert "batch_id" in line

    # A raise fails the whole batch: Lambda counts an error, and SQS delivers it all again.
    assert processor.handle(deliveries) == failed()
    assert table(dynamodb)["EVENT#stripe:evt_1"]["outcome"] == "applied"
    assert len(dead_letters(dead_letter_queue)) == 1


# Failing: only the failed IDs go back ----------------------------------------------------


def test_only_the_failed_message_ids_are_returned(
    processor: Processor, dynamodb: DynamoDBClient, clock: Clock
) -> None:
    good, throttled, busy, also_good = (
        envelope(key=f"evt_{n}", subject=f"pi_{n}") for n in range(1, 5)
    )
    throttling = ClientError({"Error": {"Code": "ThrottlingException"}}, "UpdateItem")
    fail_once(dynamodb, throttling, applying_to("stripe:pi_2"))
    EventRecords(dynamodb, TABLE, clock).claim(busy)  # another invocation is applying it
    records = [queued(event) for event in (good, throttled, busy, also_good)]

    assert processor.handle(batch(*records)) == failed(records[1], records[2])


@pytest.mark.parametrize(
    "error",
    [
        ClientError({"Error": {"Code": "ThrottlingException"}}, "UpdateItem"),
        ReadTimeoutError(endpoint_url="https://dynamodb.eu-west-2.amazonaws.com/"),
        RuntimeError("a bug: not ours to dead-letter"),
    ],
    ids=["throttled", "timed-out", "a-bug"],
)
def test_a_transient_or_unknown_error_is_retried_and_the_retry_applies_it(
    processor: Processor,
    dynamodb: DynamoDBClient,
    dead_letter_queue: str,
    clock: Clock,
    error: Exception,
) -> None:
    paid = queued(envelope())
    fail_once(dynamodb, error, applying_to("stripe:pi_1"))

    assert processor.handle(batch(paid)) == failed(paid)
    assert table(dynamodb)["EVENT#stripe:evt_1"]["status"] == "PROCESSING"
    assert dead_letters(dead_letter_queue) == []

    clock.now += LOCK  # SQS redelivers after 180 s: the lock has long expired
    assert processor.handle(batch(paid)) == failed()
    assert table(dynamodb)["EVENT#stripe:evt_1"]["outcome"] == "applied"


def test_a_retry_after_apply_but_before_complete_still_records_applied(
    processor: Processor, dynamodb: DynamoDBClient, clock: Clock
) -> None:
    paid = queued(envelope())
    fail_once(dynamodb, ConnectionError("the network dropped mid-batch"), completing)

    assert processor.handle(batch(paid)) == failed(paid)
    assert table(dynamodb)["SUBJECT#stripe:pi_1"]["state"] == "paid"  # applied, not completed
    clock.now += LOCK
    assert processor.handle(batch(paid)) == failed()
    assert table(dynamodb)["EVENT#stripe:evt_1"]["outcome"] == "applied"


FUTURE = queued(envelope())["body"].replace('"schema_version":1', '"schema_version":2')
POISON = [
    pytest.param("{not json", "json_invalid at the top level", id="not-json"),
    pytest.param(json.dumps({"hello": "world"}), "missing at envelope", id="not-a-message"),
    pytest.param(FUTURE, "literal_error at envelope.schema_version", id="a-future-envelope"),
]


@pytest.mark.parametrize(("body", "reason"), POISON)
def test_a_poison_message_is_dead_lettered_with_its_reason_then_acknowledged(
    processor: Processor,
    dynamodb: DynamoDBClient,
    dead_letter_queue: str,
    body: str,
    reason: str,
) -> None:
    poison = record(body)

    assert processor.handle(batch(poison)) == failed()
    assert dead_letters(dead_letter_queue) == [
        (
            body,
            {
                "correlation_id": "request-1",
                "provider": "stripe",
                "error_type": "PermanentError",
                "error_reason": f"not a queue message: {reason}",
            },
        )
    ]
    assert table(dynamodb) == {}


def test_a_poison_message_the_dlq_cant_take_is_retried_instead(
    processor: Processor, dead_letter_queue: str, emf: io.StringIO
) -> None:
    missing = dataclasses.replace(
        processor, dead_letter_queue_url=dead_letter_queue.replace("dlq", "missing")
    )
    poison = record("{not json")

    assert missing.handle(batch(poison)) == failed(poison)
    assert emf.getvalue() == ""  # not dead-lettered, so not counted as dead-lettered


# The ticket's "done when" ----------------------------------------------------------------


def test_a_mixed_batch_leaves_exactly_the_expected_table_and_dlq(
    processor: Processor, dynamodb: DynamoDBClient, dead_letter_queue: str
) -> None:
    paid = envelope(EventType.PAYMENT_SUCCEEDED, START, key="evt_1")
    paid_again = envelope(EventType.PAYMENT_SUCCEEDED, START, key="evt_1")
    refunded = envelope(EventType.PAYMENT_REFUNDED, START + timedelta(hours=1), key="evt_2")
    failed_late = envelope(EventType.PAYMENT_FAILED, START - timedelta(hours=1), key="evt_3")
    created = envelope(EventType.ORDER_CREATED, START, key="evt_4", subject="pi_2")
    unhandled = envelope(EventType.UNHANDLED, START, key="evt_5", subject="cus_1")
    poison = record("{not json", correlation_id="request-poison")
    records = [queued(e) for e in (paid, paid_again, refunded, failed_late, created, unhandled)]

    response = processor.handle(batch(records[0], poison, *records[1:]))

    assert response == failed()
    assert table(dynamodb) == {
        "EVENT#stripe:evt_1": done(paid, "applied"),  # paid_again was a duplicate
        "EVENT#stripe:evt_2": done(refunded, "applied"),
        "EVENT#stripe:evt_3": done(failed_late, "stale"),  # older than the refund
        "EVENT#stripe:evt_4": done(created, "applied"),
        "EVENT#stripe:evt_5": done(unhandled, "unhandled"),
        "SUBJECT#stripe:pi_1": {"state": "refunded", "last_event_id": str(refunded.event_id)},
        "SUBJECT#stripe:pi_2": {"state": "created", "last_event_id": str(created.event_id)},
    }
    assert dead_letters(dead_letter_queue) == [
        (
            "{not json",
            {
                "correlation_id": "request-poison",
                "provider": "stripe",
                "error_type": "PermanentError",
                "error_reason": "not a queue message: json_invalid at the top level",
            },
        )
    ]


# Bodies exactly as providers might send them: spacing, CRLF, non-ASCII.
PUSHED = b'{"ref": "refs/heads/main",  "after": "d4c1"}\n'
ORDERED = '{"id": 820982911946154508, "note": "Caf\u00e9 \u2615"}'.encode()
SUCCEEDED = b'{\r\n  "id": "evt_1"\r\n}'
REFUNDED = b'{"id": "evt_2"}'
AT_MIDNIGHT = b'{"id": "evt_3"}'


def test_after_a_batch_the_archive_holds_every_raw_body_under_its_partition(
    processor: Processor, archive_bucket: str, stream: io.StringIO
) -> None:
    github, shopify = Provider.GITHUB, Provider.SHOPIFY
    pushed = envelope(EventType.CODE_PUSHED, key="d-1", subject="octo/hello", provider=github)
    ordered = envelope(
        EventType.ORDER_PAID,
        key="o-1",
        subject="o-1",
        provider=shopify,
        received_at=START + timedelta(minutes=59, seconds=59),
    )
    succeeded = envelope(key="evt_1")
    again = envelope(key="evt_1", received_at=START + timedelta(minutes=5))  # a duplicate
    refunded = envelope(
        EventType.PAYMENT_REFUNDED,
        START + timedelta(hours=1),
        key="evt_2",
        received_at=START + timedelta(hours=1),
    )
    at_midnight = envelope(key="evt_3", subject="pi_3", received_at=START + timedelta(hours=14))
    deliveries = [
        queued(pushed, PUSHED),
        queued(ordered, ORDERED),
        queued(succeeded, SUCCEEDED),
        record("{not json"),  # not a queue message: its copy is the one in the DLQ
        queued(again, SUCCEEDED),
        queued(refunded, REFUNDED),
        queued(at_midnight, AT_MIDNIGHT),
    ]

    assert processor.handle(batch(*deliveries)) == failed()

    batch_id = lines(stream)[0]["batch_id"]
    assert archived(archive_bucket) == {
        f"raw/provider=github/dt=2026-11-17/hour=10/{batch_id}.jsonl": [PUSHED],
        f"raw/provider=shopify/dt=2026-11-17/hour=10/{batch_id}.jsonl": [ORDERED],
        f"raw/provider=stripe/dt=2026-11-17/hour=10/{batch_id}.jsonl": [SUCCEEDED, SUCCEEDED],
        f"raw/provider=stripe/dt=2026-11-17/hour=11/{batch_id}.jsonl": [REFUNDED],
        f"raw/provider=stripe/dt=2026-11-18/hour=00/{batch_id}.jsonl": [AT_MIDNIGHT],
    }


# Metrics (design note section 11) --------------------------------------------------------


def test_a_batch_publishes_its_metrics_as_one_line(
    processor: Processor, dynamodb: DynamoDBClient, emf: io.StringIO, clock: Clock
) -> None:
    paid = envelope(received_at=START - timedelta(milliseconds=2500))  # completed at START
    busy = envelope(key="evt_2")
    EventRecords(dynamodb, TABLE, clock).claim(busy)  # another invocation is applying it

    processor.handle(batch(queued(paid), queued(envelope()), queued(busy), record("{not json")))

    (line,) = lines(emf)
    assert {k: v for k, v in line.items() if k != "_aws"} == {
        "service": "processor",
        "EndToEndLatency": [2500.0],  # processed_at minus received_at, in milliseconds
        "Duplicates": [1.0],
        "DeadLettered": [1.0],
    }


def test_a_batch_with_nothing_to_count_publishes_nothing(
    processor: Processor, dynamodb: DynamoDBClient, emf: io.StringIO, clock: Clock
) -> None:
    busy = envelope()
    EventRecords(dynamodb, TABLE, clock).claim(busy)

    processor.handle(batch(queued(busy)))

    assert emf.getvalue() == ""


# Logs and wiring -------------------------------------------------------------------------


def test_each_message_logs_one_line_bound_to_its_correlation_id(
    processor: Processor,
    dynamodb: DynamoDBClient,
    archive_bucket: str,
    stream: io.StringIO,
    clock: Clock,
) -> None:
    paid = envelope()
    busy = envelope(key="evt_2")
    EventRecords(dynamodb, TABLE, clock).claim(busy)  # another invocation is applying it
    good, poison = queued(paid), record("{not json", correlation_id="request-poison")

    processor.handle(batch(good, poison, queued(busy), queued(envelope())))

    processed, dead_lettered, waiting, duplicate = lines(stream)
    assert {
        "message": "processed",
        "correlation_id": "request-evt_1",
        "message_id": good["messageId"],
        "provider": "stripe",
        "event_id": str(paid.event_id),
        "claim": "claimed",
        "outcome": "applied",
    }.items() <= processed.items()
    assert {
        "message": "dead_lettered",
        "correlation_id": "request-poison",
        "reason": "not a queue message: json_invalid at the top level",
    }.items() <= dead_lettered.items()
    assert {"message": "busy", "correlation_id": "request-evt_2"}.items() <= waiting.items()
    assert {"message": "processed", "claim": "duplicate"}.items() <= duplicate.items()
    assert "outcome" not in duplicate
    # Every line names the batch, and so the archive object that holds its raw copy.
    (batch_id,) = {line["batch_id"] for line in lines(stream)}
    assert [key.rpartition("/")[2] for key in archived(archive_bucket)] == [f"{batch_id}.jsonl"]


@pytest.fixture
def environment(
    dynamodb: DynamoDBClient,
    archive_bucket: str,
    dead_letter_queue: str,
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[None]:
    settings = {
        "STAGE": "staging",  # not dev: a stage written into the code would show
        "PARAMETER_PATH": "/webhook-gateway/staging",
        "QUEUE_URL": dead_letter_queue.replace("dlq", "events"),
        "DEAD_LETTER_QUEUE_URL": dead_letter_queue,
        "TABLE_NAME": TABLE,
        "ARCHIVE_BUCKET": archive_bucket,
    }
    for name, value in settings.items():
        monkeypatch.setenv(name, value)
    processor_from_environment.cache_clear()  # built from this test's settings, not another's
    yield
    processor_from_environment.cache_clear()


def test_the_entry_point_builds_one_processor_from_the_settings(
    environment: None, dynamodb: DynamoDBClient, archive_bucket: str, dead_letter_queue: str
) -> None:
    paid, poison = queued(envelope()), record("{not json")

    assert handler(batch(paid), None) == failed()
    assert handler(batch(poison), None) == failed()
    assert processor_from_environment.cache_info().misses == 1  # built once, used twice
    metrics = processor_from_environment().metrics
    assert (metrics.namespace, metrics.service) == ("WebhookGateway/staging", "processor")
    assert table(dynamodb)["EVENT#stripe:evt_1"]["outcome"] == "applied"
    assert len(dead_letters(dead_letter_queue)) == 1
    assert len(archived(archive_bucket)) == 1  # the poison batch had nothing to archive
