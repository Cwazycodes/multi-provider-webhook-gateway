"""The raw archive: one JSON Lines object per batch and partition, every body exact (WG-17)."""

import json
from datetime import UTC, datetime, timedelta, timezone
from uuid import uuid4

import boto3
import pytest

from webhook_gateway.common.envelope import Envelope, EventType, Provider
from webhook_gateway.common.message import QueueMessage
from webhook_gateway.processor.archive import Archive, object_key

START = datetime(2026, 11, 17, 10, 0, 0, tzinfo=UTC)


@pytest.fixture
def archive(archive_bucket: str) -> Archive:
    return Archive(boto3.client("s3"), archive_bucket)


def message(
    provider: Provider = Provider.STRIPE,
    received_at: datetime = START,
    key: str = "evt_1",
    body: bytes = b'{"id": "evt_1"}',
) -> QueueMessage:
    """The queue message for one request: `body` as the provider sent it."""
    envelope = Envelope(
        schema_version=1,
        event_id=uuid4(),
        idempotency_key=f"{provider}:{key}",
        provider=provider,
        provider_event_id=key,
        event_type=EventType.UNHANDLED,
        subject_id=f"{provider}:thing_1",
        occurred_at=received_at - timedelta(days=3),  # the partition never depends on it
        received_at=received_at,
        correlation_id="request-1",
        data={},
    )
    return QueueMessage.of(envelope, body, {"content-type": "application/json"})


def objects(bucket: str) -> dict[str, bytes]:
    """Every object in the bucket, by key, as the bytes stored."""
    s3 = boto3.client("s3")
    listed = s3.list_objects_v2(Bucket=bucket).get("Contents", [])
    return {o["Key"]: s3.get_object(Bucket=bucket, Key=o["Key"])["Body"].read() for o in listed}


UTC_PLUS_5 = timezone(timedelta(hours=5))


@pytest.mark.parametrize(
    ("received_at", "partition"),
    [
        (START, "dt=2026-11-17/hour=10"),
        (START - timedelta(microseconds=1), "dt=2026-11-17/hour=09"),
        (START + timedelta(hours=14), "dt=2026-11-18/hour=00"),
        (datetime(2026, 11, 17, 1, 30, tzinfo=UTC_PLUS_5), "dt=2026-11-16/hour=20"),
    ],
    ids=["on-the-hour", "a-microsecond-before", "after-midnight", "received-at-utc+5"],
)
def test_a_message_is_partitioned_by_the_utc_hour_ingest_received_it(
    received_at: datetime, partition: str
) -> None:
    envelope = message(received_at=received_at).envelope

    assert object_key(envelope, "batch-1") == f"raw/provider=stripe/{partition}/batch-1.jsonl"


@pytest.mark.parametrize("provider", list(Provider))
def test_a_message_is_partitioned_by_its_provider(provider: Provider) -> None:
    envelope = message(provider).envelope

    assert object_key(envelope, "batch-1").startswith(f"raw/provider={provider.value}/dt=")


def test_a_batch_writes_one_object_per_partition_with_lines_in_batch_order(
    archive: Archive, archive_bucket: str
) -> None:
    first, second = message(key="evt_1"), message(key="evt_2")
    pushed = message(Provider.GITHUB, key="d-1")
    next_hour = message(received_at=START + timedelta(hours=1), key="evt_3")

    archive.store("batch-1", [first, pushed, second, next_hour])

    assert objects(archive_bucket) == {
        "raw/provider=stripe/dt=2026-11-17/hour=10/batch-1.jsonl": (
            f"{first.model_dump_json()}\n{second.model_dump_json()}\n".encode()
        ),
        "raw/provider=github/dt=2026-11-17/hour=10/batch-1.jsonl": (
            f"{pushed.model_dump_json()}\n".encode()
        ),
        "raw/provider=stripe/dt=2026-11-17/hour=11/batch-1.jsonl": (
            f"{next_hour.model_dump_json()}\n".encode()
        ),
    }


# Bodies a provider could send: spacing, CRLF, a trailing newline, non-ASCII, not UTF-8.
BODIES = [
    b'{"id":"evt_1",   "note":"spaced"}',
    b'{\r\n  "id": "evt_1"\r\n}\r\n',
    '{"name": "Caf\u00e9 \u2615", "emoji": "\U0001f680"}'.encode(),
    b'{"id": "evt_1"}\n\n',
    b"\xff\xfe not UTF-8 at all",
]


@pytest.mark.parametrize("body", BODIES, ids=["spaced", "crlf", "non-ascii", "newlines", "binary"])
def test_each_line_is_the_queue_message_with_the_body_exactly_as_received(
    archive: Archive, archive_bucket: str, body: bytes
) -> None:
    sent = message(body=body)

    archive.store("batch-1", [sent, sent])

    (stored,) = objects(archive_bucket).values()
    lines = stored.decode().splitlines()
    assert len(lines) == 2  # whatever the body holds, a message takes exactly one line
    assert [QueueMessage.model_validate_json(line) for line in lines] == [sent, sent]
    assert QueueMessage.model_validate_json(lines[0]).body() == body


def test_a_retried_message_is_archived_again_and_its_key_marks_the_duplicate(
    archive: Archive, archive_bucket: str
) -> None:
    archive.store("batch-1", [message(key="evt_1"), message(key="evt_2")])
    archive.store("batch-2", [message(key="evt_1")])  # evt_1 failed, and SQS delivered it again

    keys = [
        json.loads(line)["envelope"]["idempotency_key"]
        for stored in objects(archive_bucket).values()
        for line in stored.decode().splitlines()
    ]
    assert sorted(keys) == ["stripe:evt_1", "stripe:evt_1", "stripe:evt_2"]
    assert len(objects(archive_bucket)) == 2  # a new object: nothing is overwritten


def test_nothing_to_archive_writes_nothing(archive: Archive, archive_bucket: str) -> None:
    archive.store("batch-1", [])

    assert objects(archive_bucket) == {}
