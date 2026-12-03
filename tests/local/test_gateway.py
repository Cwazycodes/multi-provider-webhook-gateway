"""End to end in moto: a signed request through ingest, SQS and the processor, into
DynamoDB and the S3 archive (WG-20)."""

import json
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from itertools import count
from typing import Any

import boto3
import pytest
from botocore.exceptions import ClientError

from webhook_gateway.common.envelope import Provider
from webhook_gateway.common.message import QueueMessage
from webhook_gateway.local.gateway import BUCKET, TABLE, Clock, Killed, LocalGateway
from webhook_gateway.synthetic.generator import Delivery, generate

START = datetime(2026, 11, 17, 10, 0, tzinfo=UTC)


@pytest.fixture
def secret(signing_secret: str) -> str:
    return signing_secret


@pytest.fixture
def gateway(aws: None, secret: str) -> Iterator[LocalGateway]:
    yield LocalGateway.start(dict.fromkeys(Provider, secret), Clock(START))


def delivery(provider: Provider, secret: str, at: datetime = START) -> Delivery:
    return next(generate(provider, secret, count=1, seed=1, start=at))


def records() -> dict[str, dict[str, Any]]:
    """Every item in the table, by key, each attribute as its plain value."""
    items = boto3.client("dynamodb").scan(TableName=TABLE, ConsistentRead=True)["Items"]
    return {
        item["pk"]["S"]: {name: next(iter(value.values())) for name, value in item.items()}
        for item in items
    }


def logged(gateway: LocalGateway) -> list[dict[str, Any]]:
    return [json.loads(line) for line in gateway.logs.getvalue().splitlines()]


def archived() -> dict[str, list[QueueMessage]]:
    """Each archive object, by key, as the queue messages its lines hold."""
    s3 = boto3.client("s3")
    keys = [o["Key"] for o in s3.list_objects_v2(Bucket=BUCKET).get("Contents", [])]
    texts = {key: s3.get_object(Bucket=BUCKET, Key=key)["Body"].read().decode() for key in keys}
    return {
        key: [QueueMessage.model_validate_json(line) for line in text.splitlines()]
        for key, text in texts.items()
    }


def test_a_signed_request_from_each_provider_ends_up_in_dynamodb_and_the_archive(
    gateway: LocalGateway, secret: str
) -> None:
    sent = [delivery(provider, secret) for provider in Provider]

    assert [gateway.send(d)["statusCode"] for d in sent] == [202, 202, 202]
    assert gateway.drain() == 1  # one round: nothing went back to the queue
    left = gateway.sqs.get_queue_attributes(
        QueueUrl=gateway.queue_url,
        AttributeNames=["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"],
    )["Attributes"]
    assert left == {
        "ApproximateNumberOfMessages": "0",
        "ApproximateNumberOfMessagesNotVisible": "0",  # every message deleted, none in flight
    }

    stored = records()
    for d in sent:
        record = stored[f"EVENT#{d.provider}:{d.provider_event_id}"]
        assert record["status"] == "COMPLETED"
        assert record["outcome"] in {"applied", "unhandled"}  # an event type it reads, or not
    assert sum(key.startswith("SUBJECT#") for key in stored) >= 1
    # One batch, archived as an object for each provider: every body byte for byte.
    by_partition = {key.split("/")[1]: [m.body() for m in ms] for key, ms in archived().items()}
    assert by_partition == {f"provider={d.provider}": [d.body.encode()] for d in sent}
    # Ingest's message attributes reach the processor: each line names its request.
    processed = [line for line in logged(gateway) if line["message"] == "processed"]
    assert sorted(line["correlation_id"] for line in processed) == sorted(
        d.request_id for d in sent
    )


def test_each_request_reaches_ingest_at_the_time_it_was_sent(
    gateway: LocalGateway, secret: str
) -> None:
    gateway.send(delivery(Provider.GITHUB, secret, at=START + timedelta(hours=2)))
    gateway.drain()

    (key,) = archived()
    assert "/dt=2026-11-17/hour=12/" in key  # the archive's hour is when ingest received it


def test_the_processor_gets_its_messages_in_batches_as_lambda_would(
    gateway: LocalGateway, secret: str
) -> None:
    for sent in generate(Provider.STRIPE, secret, count=3, seed=1, start=START):
        gateway.send(sent)

    gateway.drain()

    assert [len(lines) for lines in archived().values()] == [3]  # one batch, one object


def test_a_rejected_request_never_reaches_the_queue_the_table_or_the_archive(
    gateway: LocalGateway, secret: str
) -> None:
    forged = delivery(Provider.STRIPE, "not-the-secret")

    assert gateway.send(forged)["statusCode"] == 401
    assert gateway.drain() == 0  # nothing to receive
    assert (records(), archived()) == ({}, {})


def test_a_message_handed_back_comes_again_once_its_visibility_timeout_has_passed(
    gateway: LocalGateway, secret: str
) -> None:
    paid = delivery(Provider.STRIPE, secret)
    left = [ClientError({"Error": {"Code": "InternalServerError"}}, "UpdateItem")]

    def fail_once(params: dict[str, Any], **_: Any) -> None:
        if left and params["Key"]["pk"]["S"].startswith("SUBJECT#"):  # after the claim
            raise left.pop()

    gateway.processor.subjects.dynamodb.meta.events.register(
        "before-parameter-build.dynamodb.UpdateItem", fail_once
    )
    gateway.send(paid)

    assert gateway.drain() == 2  # handed back once, then applied
    assert gateway.clock.now == paid.sent_at + gateway.visibility  # 180 s later, simulated
    claims = [line["claim"] for line in logged(gateway) if line["message"] == "processed"]
    assert claims == ["taken_over"]  # the failed attempt's lock had expired by then


def test_a_message_that_keeps_failing_is_moved_to_the_dlq_after_5_receives(
    gateway: LocalGateway, secret: str
) -> None:
    def throttle(**_: Any) -> None:
        raise ClientError({"Error": {"Code": "ProvisionedThroughputExceededException"}}, "PutItem")

    gateway.processor.records.dynamodb.meta.events.register(
        "before-parameter-build.dynamodb.PutItem", throttle
    )
    paid = delivery(Provider.STRIPE, secret)
    gateway.send(paid)

    assert gateway.drain() == 5  # five receives; on the sixth SQS moves it instead
    assert gateway.clock.now - paid.sent_at == 5 * timedelta(seconds=180)  # 15 minutes
    moved = boto3.client("sqs").receive_message(QueueUrl=gateway.dlq_url)["Messages"]
    assert QueueMessage.model_validate_json(moved[0]["Body"]).body() == paid.body.encode()


def test_a_killed_invocation_hands_back_its_whole_batch_even_what_it_finished(
    gateway: LocalGateway, secret: str
) -> None:
    claims = count(1)

    def kill_at_the_second_claim(**_: Any) -> None:
        if next(claims) == 2:
            raise Killed("timed out")

    gateway.processor.records.dynamodb.meta.events.register(
        "before-parameter-build.dynamodb.PutItem", kill_at_the_second_claim
    )
    for sent in generate(Provider.STRIPE, secret, count=3, seed=1, start=START):
        gateway.send(sent)

    assert gateway.drain() == 2  # the whole batch again, once its visibility timeout passed
    processed = [line["claim"] for line in logged(gateway) if line["message"] == "processed"]
    assert processed == ["claimed", "duplicate", "claimed", "claimed"]  # the first was done


def test_the_metrics_both_functions_publish_count_what_happened(
    gateway: LocalGateway, secret: str
) -> None:
    paid = delivery(Provider.STRIPE, secret)
    gateway.send(paid)
    gateway.send(paid)  # the provider again
    gateway.send(delivery(Provider.STRIPE, "not-the-secret"))
    gateway.drain()

    totals: dict[tuple[str, ...], float] = {}
    for line in map(json.loads, gateway.metrics.getvalue().splitlines()):
        (directive,) = line["_aws"]["CloudWatchMetrics"]
        (dimensions,) = directive["Dimensions"]
        labels = tuple(line[name] for name in dimensions)
        for metric in directive["Metrics"]:
            key = (metric["Name"], *labels)
            totals[key] = totals.get(key, 0) + sum(line[metric["Name"]])
    assert totals == {
        ("Accepted", "ingest"): 2,
        ("Rejected", "unauthorized", "ingest"): 1,
        ("Duplicates", "processor"): 1,
        ("EndToEndLatency", "processor"): 0,  # in moto, processed the moment it was received
    }
