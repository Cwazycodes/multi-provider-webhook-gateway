"""The dead-letter queue as the replay tool reads it (WG-19).

Reading a message hides it from other readers for a while, as every SQS receive does.
The tool releases each message it keeps once it's done, so the next run sees them all.
"""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from itertools import batched
from typing import TYPE_CHECKING, Self

from webhook_gateway.common.clients import POLL_SECONDS

if TYPE_CHECKING:  # boto3-stubs is a dev dependency; Lambda doesn't have it
    from mypy_boto3_sqs import SQSClient
    from mypy_boto3_sqs.type_defs import (
        ChangeMessageVisibilityBatchRequestEntryTypeDef,
        MessageAttributeValueTypeDef,
        MessageTypeDef,
    )

# What the processor adds when it parks a message itself (WG-16). A message that SQS
# moved here after 5 failed receives has neither: only the attributes ingest sent.
ERROR_ATTRIBUTES = frozenset({"error_type", "error_reason"})
RETRIES_EXHAUSTED = "retries-exhausted"  # the error type of a message SQS moved
UNKNOWN = "unknown"  # the provider of a message with no provider attribute


@dataclass(frozen=True)
class DeadLetter:
    """One message in the DLQ, as it was read."""

    message_id: str
    receipt_handle: str
    body: str
    attributes: Mapping[str, str]  # each one's value: ingest and the processor send only strings
    first_queued: datetime  # its SentTimestamp, which SQS keeps when it moves a message here

    @classmethod
    def of(cls, message: MessageTypeDef) -> Self:
        attributes = message.get("MessageAttributes", {})
        sent = int(message["Attributes"]["SentTimestamp"]) / 1000  # in milliseconds
        return cls(
            message_id=message["MessageId"],
            receipt_handle=message["ReceiptHandle"],
            body=message["Body"],
            attributes={name: value["StringValue"] for name, value in attributes.items()},
            first_queued=datetime.fromtimestamp(sent, UTC),
        )

    @property
    def provider(self) -> str:
        return self.attributes.get("provider", UNKNOWN)

    @property
    def error_type(self) -> str:
        return self.attributes.get("error_type", RETRIES_EXHAUSTED)

    def ingest_attributes(self) -> dict[str, MessageAttributeValueTypeDef]:
        """The attributes it goes back with: ingest's, not those of its last failure."""
        return {
            name: {"DataType": "String", "StringValue": value}
            for name, value in self.attributes.items()
            if name not in ERROR_ATTRIBUTES
        }


@dataclass(frozen=True)
class DeadLetterQueue:
    sqs: SQSClient
    url: str
    poll_seconds: int = POLL_SECONDS

    def receive_all(self, hide: int) -> list[DeadLetter]:
        """Every message in the queue, each hidden from other readers for `hide` seconds."""
        found: dict[str, DeadLetter] = {}
        while True:
            received = self.sqs.receive_message(
                QueueUrl=self.url,
                MaxNumberOfMessages=10,
                VisibilityTimeout=hide,
                WaitTimeSeconds=self.poll_seconds,  # a long poll: it never answers empty falsely
                MessageAttributeNames=["All"],
                MessageSystemAttributeNames=["SentTimestamp"],
            )
            fresh = [m for m in received.get("Messages", []) if m["MessageId"] not in found]
            if not fresh:  # empty, or only messages whose hide ran out: all of them are here
                return list(found.values())
            found |= {message["MessageId"]: DeadLetter.of(message) for message in fresh}

    def release(self, letters: Iterable[DeadLetter]) -> None:
        """Make `letters` visible again now, rather than when their hide runs out."""
        for chunk in batched(letters, 10, strict=False):  # 10 is the most one call takes
            entries: list[ChangeMessageVisibilityBatchRequestEntryTypeDef] = [
                {"Id": str(n), "ReceiptHandle": letter.receipt_handle, "VisibilityTimeout": 0}
                for n, letter in enumerate(chunk)
            ]
            # An entry fails only if its hide has run out: it's visible already.
            self.sqs.change_message_visibility_batch(QueueUrl=self.url, Entries=entries)

    def delete(self, letter: DeadLetter) -> None:
        self.sqs.delete_message(QueueUrl=self.url, ReceiptHandle=letter.receipt_handle)
