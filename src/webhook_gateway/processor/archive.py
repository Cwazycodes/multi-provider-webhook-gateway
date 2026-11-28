"""The raw archive: an exact copy of every queue message, kept for audits and replays.

Messages are written as JSON Lines, one object per batch and partition, under keys that
Athena reads as partitions without changes (design note section 8):

    raw/provider=<p>/dt=<YYYY-MM-DD>/hour=<HH>/<batch-id>.jsonl

Each line is the queue message as ingest sent it: the envelope, the raw body in base64
and the archived headers. A retried message is archived again; its envelope's
idempotency key marks the duplicate.
"""

from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from typing import TYPE_CHECKING

from webhook_gateway.common.envelope import Envelope
from webhook_gateway.common.message import QueueMessage

if TYPE_CHECKING:  # boto3-stubs is a dev dependency; Lambda doesn't have it
    from mypy_boto3_s3 import S3Client


def object_key(envelope: Envelope, batch_id: str) -> str:
    """Where `envelope`'s line goes: its provider, and the UTC hour ingest received it."""
    received = envelope.received_at  # always UTC: the envelope converts it
    partition = f"provider={envelope.provider}/dt={received:%Y-%m-%d}/hour={received:%H}"
    return f"raw/{partition}/{batch_id}.jsonl"


@dataclass(frozen=True)
class Archive:
    """The archive bucket. The gateway only ever adds to it."""

    s3: S3Client
    bucket: str

    def store(self, batch_id: str, messages: Iterable[QueueMessage]) -> None:
        """Write `messages` as one object per partition, each line in batch order."""
        partitions: defaultdict[str, list[str]] = defaultdict(list)
        for message in messages:
            partitions[object_key(message.envelope, batch_id)].append(message.model_dump_json())
        for name, lines in partitions.items():
            body = "".join(f"{line}\n" for line in lines)  # JSON text has no raw newlines
            self.s3.put_object(Bucket=self.bucket, Key=name, Body=body.encode())
