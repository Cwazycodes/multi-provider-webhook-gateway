"""The processor function: archive an SQS batch, then claim, apply and complete each message.

One message's failure never makes the others retry: the response names only the
messages SQS should deliver again (design note section 4). The archive is the
exception, since nothing is applied before its raw copy is kept.
"""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import timedelta
from functools import cache
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from aws_lambda_powertools import Logger
from pydantic import ValidationError

from webhook_gateway.common.clients import make_dynamodb_client, make_s3_client, make_sqs_client
from webhook_gateway.common.errors import Disposition, PermanentError, disposition
from webhook_gateway.common.log import make_logger
from webhook_gateway.common.message import QueueMessage
from webhook_gateway.common.metrics import Metrics, Name, Service
from webhook_gateway.common.settings import Settings
from webhook_gateway.processor.archive import Archive
from webhook_gateway.processor.idempotency import Claim, EventRecords
from webhook_gateway.processor.subjects import Subjects

if TYPE_CHECKING:  # boto3-stubs is a dev dependency; Lambda doesn't have it
    from mypy_boto3_sqs import SQSClient
    from mypy_boto3_sqs.type_defs import MessageAttributeValueTypeDef


@dataclass(frozen=True)
class Processor:
    """Everything the processor depends on, passed in, so tests can use moto."""

    records: EventRecords
    subjects: Subjects
    archive: Archive
    sqs: SQSClient
    dead_letter_queue_url: str
    logger: Logger
    metrics: Metrics

    def handle(self, event: Mapping[str, Any]) -> dict[str, Any]:
        """One batch from Lambda's SQS trigger in; the messages to deliver again out."""
        records = event["Records"]
        messages = [decode(record["body"]) for record in records]
        batch_id = str(uuid4())  # names the batch's archive objects, and is on each log line
        with self.logger.append_context_keys(batch_id=batch_id):
            try:
                self.archive.store(batch_id, [m for m in messages if isinstance(m, QueueMessage)])
            except Exception:
                # Raising fails the whole batch, none of it applied yet: SQS delivers it all
                # again, and Lambda counts an error for the alarms to see.
                self.logger.exception("archive_failed")
                raise
            retry = [
                record["messageId"]
                for record, message in zip(records, messages, strict=True)
                if not self._settle(record, message)
            ]
        self.metrics.flush()  # the batch's metrics, as one line
        return {"batchItemFailures": [{"itemIdentifier": message_id} for message_id in retry]}

    def _settle(self, record: Mapping[str, Any], message: QueueMessage | PermanentError) -> bool:
        """Process one message. True means SQS can delete it; False, deliver it again."""
        with self.logger.append_context_keys(
            message_id=record["messageId"],
            correlation_id=_attribute(record, "correlation_id"),
            provider=_attribute(record, "provider"),
        ):
            if isinstance(message, PermanentError):
                return self._failed(record, message)
            envelope = message.envelope
            try:
                run = self.records.run_once(envelope, self.subjects.apply)
            except Exception as error:  # every failure stays with its own message: see _failed
                return self._failed(record, error)
            summary = {
                "event_id": str(envelope.event_id),
                "event_type": envelope.event_type,
                "claim": run.claim,
                "outcome": run.outcome,  # None, so left out, unless this invocation applied it
            }
            if run.claim is Claim.BUSY:  # another invocation holds a live lock: try again later
                self.logger.info("busy", extra=summary)
                return False
            if run.claim is Claim.DUPLICATE:
                self.metrics.record(Name.DUPLICATES)
            if run.processed_at is not None:  # this invocation completed it
                latency = run.processed_at - envelope.received_at
                self.metrics.record(Name.END_TO_END_LATENCY, latency / timedelta(milliseconds=1))
            self.logger.info("processed", extra=summary)
            return True

    def _failed(self, record: Mapping[str, Any], error: Exception) -> bool:
        if disposition(error) is Disposition.RETRY:
            self.logger.exception("retrying")
            return False
        try:
            self._dead_letter(record, error)
            self.metrics.record(Name.DEAD_LETTERED)
        except Exception:  # the message isn't parked anywhere yet, so SQS must keep it
            self.logger.exception("retrying", extra={"reason": "the DLQ refused the message"})
            return False
        self.logger.error("dead_lettered", extra={"reason": str(error)})
        return True

    def _dead_letter(self, record: Mapping[str, Any], error: Exception) -> None:
        """Park the message as it arrived, with ingest's attributes and why it failed."""
        attributes: dict[str, MessageAttributeValueTypeDef] = {
            name: {"DataType": value["dataType"], "StringValue": value["stringValue"]}
            for name, value in record.get("messageAttributes", {}).items()
            if "stringValue" in value
        }
        attributes["error_type"] = {"DataType": "String", "StringValue": type(error).__name__}
        attributes["error_reason"] = {"DataType": "String", "StringValue": str(error)}
        self.sqs.send_message(
            QueueUrl=self.dead_letter_queue_url,
            MessageBody=record["body"],
            MessageAttributes=attributes,
        )


def decode(body: str) -> QueueMessage | PermanentError:
    """The message ingest sent, or why it isn't one: permanent, as a retry reads the same bytes."""
    try:
        return QueueMessage.model_validate_json(body)
    except ValidationError as error:
        first = error.errors()[0]
        where = ".".join(str(part) for part in first["loc"]) or "the top level"
        # The type and place only: the error's input is a piece of the body. Returned, not
        # raised, so no traceback ever chains the ValidationError to it.
        return PermanentError(f"not a queue message: {first['type']} at {where}")


def _attribute(record: Mapping[str, Any], name: str) -> str | None:
    attribute: Mapping[str, Any] = record.get("messageAttributes", {}).get(name, {})
    return attribute.get("stringValue")


def create_processor(settings: Settings) -> Processor:
    """The processor's dependencies, built once per cold start."""
    dynamodb = make_dynamodb_client()
    return Processor(
        records=EventRecords(dynamodb, settings.table_name),
        subjects=Subjects(dynamodb, settings.table_name),
        archive=Archive(make_s3_client(), settings.archive_bucket),
        sqs=make_sqs_client(),
        dead_letter_queue_url=settings.dead_letter_queue_url,
        logger=make_logger("processor", settings.stage),
        metrics=Metrics(settings.stage, Service.PROCESSOR),
    )


@cache
def processor_from_environment() -> Processor:
    """The processor this container uses: built on its first batch, then kept."""
    return create_processor(Settings())


def handler(event: Mapping[str, Any], context: object) -> dict[str, Any]:
    """The entry point template.yaml names."""
    return processor_from_environment().handle(event)
