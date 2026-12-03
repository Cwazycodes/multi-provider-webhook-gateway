"""The whole gateway in one process, on moto's in-memory AWS (WG-20).

The queues and the table are made as template.yaml declares them, and ingest and the
processor run against them, given what API Gateway and Lambda would give them. Lambda's
waiting is the one thing left out: a clock jumps instead.
"""

import io
import json
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from functools import cache
from pathlib import Path
from typing import TYPE_CHECKING, Any, Self
from uuid import uuid4

from cfnlint.decode import decode_str

from webhook_gateway.common.clients import make_dynamodb_client, make_s3_client, make_sqs_client
from webhook_gateway.common.envelope import Provider
from webhook_gateway.common.log import make_logger
from webhook_gateway.common.metrics import Metrics, Service
from webhook_gateway.ingest.handler import Ingest
from webhook_gateway.ingest.secrets import CachedSecrets, StaticSecrets
from webhook_gateway.local.aws import REGION
from webhook_gateway.processor.archive import Archive
from webhook_gateway.processor.handler import Processor
from webhook_gateway.processor.idempotency import EventRecords
from webhook_gateway.processor.subjects import Subjects
from webhook_gateway.replay.cli import queue_name
from webhook_gateway.synthetic.formats import apigw_event
from webhook_gateway.synthetic.generator import Delivery

if TYPE_CHECKING:  # boto3-stubs is a dev dependency; Lambda doesn't have it
    from mypy_boto3_sqs import SQSClient
    from mypy_boto3_sqs.type_defs import MessageTypeDef

TEMPLATE = Path(__file__).resolve().parents[3] / "template.yaml"
STAGE = "local"
TABLE = f"webhook-gateway-{STAGE}"
BUCKET = f"webhook-gateway-{STAGE}-archive-000000000000"  # .env.example's placeholder account


class Killed(BaseException):
    """Lambda ending an invocation part-way, as a timeout or running out of memory does.

    A BaseException, so no `except Exception` in the processor can catch it.
    """


class Clock:
    """The one clock ingest and the processor share. Only the run moves it."""

    def __init__(self, now: datetime) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now


@cache
def declared(name: str) -> Mapping[str, Any]:
    """The properties template.yaml gives the resource `name`."""
    template, matches = decode_str(TEMPLATE.read_text())
    assert template is not None, matches  # tests/infra checks it parses
    properties: Mapping[str, Any] = template["Resources"][name]["Properties"]
    return properties


def lambda_record(message: MessageTypeDef) -> dict[str, Any]:
    """`message` as Lambda's SQS event source puts it in a batch."""
    attributes = message.get("MessageAttributes", {})
    return {
        "messageId": message["MessageId"],
        "receiptHandle": message["ReceiptHandle"],
        "body": message["Body"],
        "attributes": dict(message.get("Attributes", {})),
        "messageAttributes": {
            name: {"stringValue": value["StringValue"], "dataType": value["DataType"]}
            for name, value in attributes.items()
        },
        "eventSource": "aws:sqs",
        "awsRegion": REGION,
    }


@dataclass(frozen=True)
class LocalGateway:
    ingest: Ingest
    processor: Processor
    sqs: SQSClient
    queue_url: str
    dlq_url: str
    visibility: timedelta  # the main queue's visibility timeout
    clock: Clock
    logs: io.StringIO  # every line both functions log
    metrics: io.StringIO  # every EMF line both functions publish

    @classmethod
    def start(cls, secrets: Mapping[Provider, str], clock: Clock) -> Self:
        """Make the stack in moto, which must be running already (see offline())."""
        sqs, dynamodb, s3 = make_sqs_client(), make_dynamodb_client(), make_s3_client()
        dlq_url = sqs.create_queue(QueueName=queue_name(STAGE, "dlq"))["QueueUrl"]
        dlq = sqs.get_queue_attributes(QueueUrl=dlq_url, AttributeNames=["QueueArn"])
        events = declared("EventsQueue")
        redrive = {
            "deadLetterTargetArn": dlq["Attributes"]["QueueArn"],
            "maxReceiveCount": events["RedrivePolicy"]["maxReceiveCount"],
        }
        queue_url = sqs.create_queue(
            QueueName=queue_name(STAGE, "events"),
            Attributes={
                "VisibilityTimeout": str(events["VisibilityTimeout"]),
                "RedrivePolicy": json.dumps(redrive),
            },
        )["QueueUrl"]
        table = declared("EventsTable")
        dynamodb.create_table(
            TableName=TABLE,
            KeySchema=table["KeySchema"],
            AttributeDefinitions=table["AttributeDefinitions"],
            BillingMode=table["BillingMode"],
        )
        s3.create_bucket(Bucket=BUCKET, CreateBucketConfiguration={"LocationConstraint": REGION})

        logs, metrics = io.StringIO(), io.StringIO()
        run = uuid4().hex[:8]  # Powertools sets up each service name once per process
        signing = StaticSecrets({provider: [secret] for provider, secret in secrets.items()})
        ingest = Ingest(
            queue_url=queue_url,
            sqs=sqs,
            secrets=CachedSecrets(signing, clock=clock),
            logger=make_logger(f"ingest-{run}", STAGE, stream=logs),
            metrics=Metrics(STAGE, Service.INGEST, metrics),
            clock=clock,
        )
        processor = Processor(
            records=EventRecords(dynamodb, TABLE, clock),
            subjects=Subjects(dynamodb, TABLE, clock),
            archive=Archive(s3, BUCKET),
            sqs=sqs,
            dead_letter_queue_url=dlq_url,
            logger=make_logger(f"processor-{run}", STAGE, stream=logs),
            metrics=Metrics(STAGE, Service.PROCESSOR, metrics),
        )
        visibility = timedelta(seconds=events["VisibilityTimeout"])
        return cls(ingest, processor, sqs, queue_url, dlq_url, visibility, clock, logs, metrics)

    def send(self, delivery: Delivery) -> dict[str, Any]:
        """API Gateway's part: `delivery` to ingest, at the time it was sent. Ingest's answer."""
        self.clock.now = delivery.sent_at
        return self.ingest.handle(apigw_event(delivery))

    def drain(self) -> int:
        """Lambda's part: batches of 10 to the processor until the queue is empty.

        A message the processor hands back comes again once its visibility timeout has
        passed, which the clock jumps rather than waits. After maxReceiveCount receives,
        SQS moves a message to the DLQ itself. Returns how many rounds of receives it took.
        """
        rounds = 0
        while True:
            received, handed_back = self._round()
            if not received:
                return rounds
            rounds += 1
            if handed_back:  # SQS hides each one for the visibility timeout, then shows it again
                self.clock.now += self.visibility
            for handle in handed_back:
                self.sqs.change_message_visibility(
                    QueueUrl=self.queue_url, ReceiptHandle=handle, VisibilityTimeout=0
                )

    def _round(self) -> tuple[int, list[str]]:
        """Every message visible now: how many there were, and the handles of those handed back."""
        received, handed_back = 0, []
        while messages := self._receive():
            received += len(messages)
            try:
                response = self.processor.handle({"Records": [lambda_record(m) for m in messages]})
            except Killed:  # no response at all, so SQS delivers the whole batch again
                retry = {message["MessageId"] for message in messages}
            else:
                retry = {failure["itemIdentifier"] for failure in response["batchItemFailures"]}
            for message in messages:
                if message["MessageId"] in retry:
                    handed_back.append(message["ReceiptHandle"])
                else:
                    self.sqs.delete_message(
                        QueueUrl=self.queue_url, ReceiptHandle=message["ReceiptHandle"]
                    )
        return received, handed_back

    def _receive(self) -> list[MessageTypeDef]:
        received = self.sqs.receive_message(
            QueueUrl=self.queue_url,
            MaxNumberOfMessages=10,  # the event source's BatchSize
            MessageAttributeNames=["All"],
            MessageSystemAttributeNames=["All"],
        )
        return received.get("Messages", [])
