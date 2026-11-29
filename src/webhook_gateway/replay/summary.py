"""make dlq-inspect: what's in the DLQ, by provider, error type and age (WG-19).

A message's age counts from when it was first queued, which SQS keeps when it moves a
message to the DLQ, and SQS deletes it 14 days after that. No payload is ever shown.
"""

from collections import Counter
from collections.abc import Iterable
from datetime import datetime, timedelta

from webhook_gateway.replay.dlq import DeadLetter, DeadLetterQueue

BANDS = (("<1h", timedelta(hours=1)), ("<1d", timedelta(days=1)), ("<7d", timedelta(days=7)))
OLDEST = "7d+"  # a week or less before SQS deletes it
HIDE = 60  # seconds: long enough to count the queue, though each message is released after

Group = tuple[str, str, str]  # provider, error type and age band


def band(age: timedelta) -> str:
    return next((label for label, limit in BANDS if age < limit), OLDEST)


def summarise(letters: Iterable[DeadLetter], now: datetime) -> Counter[Group]:
    return Counter(
        (letter.provider, letter.error_type, band(now - letter.first_queued)) for letter in letters
    )


def render(counts: Counter[Group]) -> str:
    """A table: a row for each provider and error type, a column for each age band."""
    total = counts.total()
    if not total:
        return "The DLQ is empty."
    labels = [label for label, _ in BANDS] + [OLDEST]
    rows = [["provider", "error type", "total", *labels]]
    for provider, error_type in sorted({(p, e) for p, e, _ in counts}):
        by_age = [counts[provider, error_type, label] for label in labels]
        rows.append([provider, error_type, str(sum(by_age)), *map(str, by_age)])
    widths = [max(map(len, column)) for column in zip(*rows, strict=True)]

    def line(row: list[str]) -> str:  # names on the left, numbers on the right
        cells = zip(row, widths, strict=True)
        return "  ".join(c.ljust(w) if n < 2 else c.rjust(w) for n, (c, w) in enumerate(cells))

    heading = f"{total} message{'' if total == 1 else 's'} in the DLQ"
    return "\n".join([heading, *map(line, rows)])


def describe(dlq: DeadLetterQueue, now: datetime) -> str:
    """The summary of `dlq` at `now`. Counting hides each message, so each is released after."""
    letters = dlq.receive_all(hide=HIDE)
    try:
        return render(summarise(letters, now))
    finally:
        dlq.release(letters)
