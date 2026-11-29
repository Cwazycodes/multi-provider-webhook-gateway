"""Reading the DLQ: every message once, hidden while the tool works, then released (WG-19)."""

from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any

from mypy_boto3_sqs import SQSClient

from webhook_gateway.common.clients import POLL_SECONDS
from webhook_gateway.replay.dlq import RETRIES_EXHAUSTED, UNKNOWN, DeadLetter, DeadLetterQueue

# What ingest sends with every message, and what the processor adds when it parks one.
INGEST = {"correlation_id": "request-1", "provider": "stripe"}
PARKED = INGEST | {"error_type": "PermanentError", "error_reason": "not a queue message"}

Park = Callable[..., str]  # conftest's park(body, **attributes)


def letter(**attributes: str) -> DeadLetter:
    return DeadLetter("id-1", "handle-1", "{}", attributes, datetime(2026, 11, 28, tzinfo=UTC))


def test_a_message_the_processor_parked_has_its_error_type() -> None:
    assert letter(**PARKED).error_type == "PermanentError"


def test_a_message_sqs_moved_has_exhausted_its_retries() -> None:
    # After 5 failed receives SQS moves the message as it is: ingest's attributes only.
    assert letter(**INGEST).error_type == RETRIES_EXHAUSTED


def test_a_message_with_no_provider_attribute_has_an_unknown_provider() -> None:
    assert (letter(**INGEST).provider, letter().provider) == ("stripe", UNKNOWN)


def test_a_message_goes_back_with_ingests_attributes_not_those_of_its_last_failure() -> None:
    assert letter(**PARKED).ingest_attributes() == {
        "correlation_id": {"DataType": "String", "StringValue": "request-1"},
        "provider": {"DataType": "String", "StringValue": "stripe"},
    }


def test_reading_gets_every_message_once_with_its_attributes_and_when_it_was_queued(
    dlq: DeadLetterQueue, park: Park
) -> None:
    before = datetime.now(UTC) - timedelta(seconds=1)
    sent = {park(f"body-{n}", **PARKED): f"body-{n}" for n in range(12)}  # one read takes 10

    letters = dlq.receive_all(hide=60)

    assert {letter.message_id: letter.body for letter in letters} == sent
    assert all(letter.attributes == PARKED for letter in letters)
    assert all(before < letter.first_queued <= datetime.now(UTC) for letter in letters)


def test_what_was_read_stays_hidden_until_it_is_released(dlq: DeadLetterQueue, park: Park) -> None:
    for n in range(12):
        park(f"body-{n}", **INGEST)
    letters = dlq.receive_all(hide=60)

    assert dlq.receive_all(hide=60) == []  # no other reader sees them meanwhile
    dlq.release(letters)
    assert len(dlq.receive_all(hide=60)) == 12  # all of them: more than one release call takes


def test_a_read_ends_even_when_what_it_hid_comes_back(dlq: DeadLetterQueue, park: Park) -> None:
    for n in range(3):
        park(f"body-{n}", **INGEST)

    assert len(dlq.receive_all(hide=0)) == 3  # each message is visible again at once


def test_deleting_removes_that_message_only(dlq: DeadLetterQueue, park: Park) -> None:
    kept = park("kept", **INGEST)
    park("deleted", **INGEST)
    deleted = next(letter for letter in dlq.receive_all(hide=0) if letter.body == "deleted")

    dlq.delete(deleted)

    assert [letter.message_id for letter in dlq.receive_all(hide=60)] == [kept]


def test_each_long_poll_ends_before_the_client_stops_reading(
    sqs: SQSClient, dlq: DeadLetterQueue
) -> None:
    waits: list[int] = []
    sqs.meta.events.register(
        "before-parameter-build.sqs.ReceiveMessage",
        lambda params, **_: waits.append(params["WaitTimeSeconds"]),
    )

    DeadLetterQueue(sqs, dlq.url).receive_all(hide=60)  # one real long poll: 1 s in moto

    config: Any = sqs.meta.config  # botocore-stubs declares Config's options only as arguments
    assert waits == [POLL_SECONDS]
    assert 0 < POLL_SECONDS < config.read_timeout
