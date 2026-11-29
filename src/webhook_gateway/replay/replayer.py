"""make replay: send chosen DLQ messages back to the main queue (WG-19).

A dry run unless told to apply. Each message goes back with the attributes ingest gave
it, and leaves the DLQ only once its send has succeeded. One JSON line per message is
the audit trail: it names the message by its IDs, never by its payload.
"""

import json
import math
import time
from collections import Counter
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import TYPE_CHECKING, Any, TextIO

from botocore.exceptions import BotoCoreError, ClientError

from webhook_gateway.common.clock import utc_now, utc_text
from webhook_gateway.replay.dlq import DeadLetter, DeadLetterQueue

if TYPE_CHECKING:  # boto3-stubs is a dev dependency; Lambda doesn't have it
    from mypy_boto3_sqs import SQSClient


class Outcome(StrEnum):
    WOULD_REPLAY = "would_replay"  # a dry run's line
    REPLAYED = "replayed"  # sent, then deleted from the DLQ
    SEND_FAILED = "send_failed"  # still in the DLQ, and nothing else is sent
    DELETE_FAILED = "delete_failed"  # sent, but in the DLQ too: replaying it again is harmless


@dataclass(frozen=True)
class Selection:
    """The messages to replay: those that match every filter given, oldest first."""

    provider: str | None = None
    error_type: str | None = None
    limit: int = 100

    def pick(self, letters: Iterable[DeadLetter]) -> list[DeadLetter]:
        matching = [
            letter
            for letter in letters
            if self.provider in (None, letter.provider)
            and self.error_type in (None, letter.error_type)
        ]
        # The oldest first: SQS deletes them soonest, 14 days after they were first queued.
        return sorted(matching, key=lambda letter: letter.first_queued)[: self.limit]


class Pacer:
    """wait() returns at most `rate` times a second, and at once the first time."""

    def __init__(
        self,
        rate: float,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.gap = 1 / rate
        self.clock = clock
        self.sleep = sleep
        self.next = -math.inf

    def wait(self) -> None:
        now = self.clock()
        if now < self.next:
            self.sleep(self.next - now)
            now = self.next
        self.next = now + self.gap


@dataclass(frozen=True)
class Replayer:
    sqs: SQSClient
    dlq: DeadLetterQueue
    queue_url: str  # the main queue: the processor reads it
    out: TextIO  # where the audit lines go
    clock: Callable[[], datetime] = utc_now
    monotonic: Callable[[], float] = time.monotonic  # the pacer's
    sleep: Callable[[float], None] = time.sleep

    def run(self, selection: Selection, *, rate: float, apply: bool) -> Counter[Outcome]:
        """Send what `selection` picks, at most `rate` a second; or, if not `apply`, say what."""
        # Hidden long enough to send every pick at the rate, plus a minute to read the queue.
        letters = self.dlq.receive_all(hide=math.ceil(selection.limit / rate) + 60)
        kept = {letter.message_id: letter for letter in letters}
        outcomes: Counter[Outcome] = Counter()
        pacer = Pacer(rate, self.monotonic, self.sleep)
        try:
            for letter in selection.pick(letters):
                outcome = self._replay(letter, pacer, apply=apply)
                outcomes[outcome] += 1
                if outcome is Outcome.REPLAYED:
                    del kept[letter.message_id]
                elif outcome is Outcome.SEND_FAILED:
                    break  # boto3 has retried it already: the next send would fail too
        finally:
            self.dlq.release(kept.values())  # visible again at once, not when the hide runs out
        finished = {"dry_run": not apply, "in_dlq": len(letters), "outcomes": outcomes}
        self._write("replay_finished", finished)
        return outcomes

    def _replay(self, letter: DeadLetter, pacer: Pacer, *, apply: bool) -> Outcome:
        if not apply:
            return self._log(Outcome.WOULD_REPLAY, letter)
        pacer.wait()
        try:
            sent = self.sqs.send_message(
                QueueUrl=self.queue_url,
                MessageBody=letter.body,
                MessageAttributes=letter.ingest_attributes(),
            )
        except (BotoCoreError, ClientError) as error:
            return self._log(Outcome.SEND_FAILED, letter, reason=type(error).__name__)
        try:
            self.dlq.delete(letter)
        except (BotoCoreError, ClientError) as error:
            reason = type(error).__name__
            return self._log(
                Outcome.DELETE_FAILED, letter, sent_message_id=sent["MessageId"], reason=reason
            )
        return self._log(Outcome.REPLAYED, letter, sent_message_id=sent["MessageId"])

    def _log(self, outcome: Outcome, letter: DeadLetter, **more: str) -> Outcome:
        """The audit line for one message: its IDs and labels, never its payload."""
        line = {
            "dead_letter_id": letter.message_id,
            "provider": letter.provider,
            "error_type": letter.error_type,
            "correlation_id": letter.attributes.get("correlation_id"),
            "first_queued_at": utc_text(letter.first_queued),
        }
        self._write(outcome, line | more)
        return outcome

    def _write(self, message: str, fields: Mapping[str, Any]) -> None:
        line = {"timestamp": utc_text(self.clock()), "message": message, **fields}
        print(json.dumps(line), file=self.out, flush=True)
