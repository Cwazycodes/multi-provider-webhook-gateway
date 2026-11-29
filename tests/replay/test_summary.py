"""make dlq-inspect: the DLQ counted by provider, error type and age, no payload shown (WG-19)."""

from collections.abc import Callable
from datetime import UTC, datetime, timedelta

import pytest

from webhook_gateway.replay.dlq import RETRIES_EXHAUSTED, DeadLetter, DeadLetterQueue
from webhook_gateway.replay.summary import band, describe, render, summarise

NOW = datetime(2026, 11, 28, 12, 0, tzinfo=UTC)
Park = Callable[..., str]  # conftest's park(body, **attributes)


def letter(provider: str, error_type: str | None, age: timedelta) -> DeadLetter:
    attributes = {"provider": provider} | ({"error_type": error_type} if error_type else {})
    return DeadLetter("id", "handle", "{}", attributes, NOW - age)


@pytest.mark.parametrize(
    ("age", "label"),
    [
        (timedelta(0), "<1h"),
        (timedelta(minutes=59, seconds=59), "<1h"),
        (timedelta(hours=1), "<1d"),
        (timedelta(days=1), "<7d"),
        (timedelta(days=6, hours=23), "<7d"),
        (timedelta(days=7), "7d+"),  # SQS deletes them at 14 days
    ],
)
def test_each_message_falls_in_one_age_band(age: timedelta, label: str) -> None:
    assert band(age) == label


def test_the_summary_has_a_row_per_provider_and_error_type_and_a_column_per_age() -> None:
    letters = [
        letter("stripe", None, timedelta(minutes=5)),
        letter("stripe", None, timedelta(hours=3)),
        letter("stripe", None, timedelta(days=9)),
        letter("stripe", "PermanentError", timedelta(minutes=1)),
        letter("github", None, timedelta(days=2)),
    ]

    assert render(summarise(letters, NOW)) == "\n".join(
        [
            "5 messages in the DLQ",
            "provider  error type         total  <1h  <1d  <7d  7d+",
            "github    retries-exhausted      1    0    0    1    0",
            "stripe    PermanentError         1    1    0    0    0",
            "stripe    retries-exhausted      3    1    1    0    1",
        ]
    )


def test_one_message_is_one_message() -> None:
    summary = render(summarise([letter("shopify", "PermanentError", timedelta(0))], NOW))

    assert summary.splitlines()[0] == "1 message in the DLQ"


def test_an_empty_dlq_says_so() -> None:
    assert render(summarise([], NOW)) == "The DLQ is empty."


def test_inspecting_prints_no_payload_and_leaves_every_message_where_it_was(
    dlq: DeadLetterQueue, park: Park
) -> None:
    for n in range(3):
        park(f'{{"customer": "Ada Lovelace", "n": {n}}}', provider="shopify")

    summary = describe(dlq, datetime.now(UTC))

    row = summary.splitlines()[2].split()
    assert row == ["shopify", RETRIES_EXHAUSTED, "3", "3", "0", "0", "0"]  # all of them <1h
    assert "Lovelace" not in summary
    assert len(dlq.receive_all(hide=60)) == 3  # released, and none deleted
