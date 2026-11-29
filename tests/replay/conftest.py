"""The replay tests' AWS: one stage's two queues in moto, named as template.yaml names them."""

from collections.abc import Callable
from typing import NamedTuple

import pytest
from mypy_boto3_sqs import SQSClient
from mypy_boto3_sqs.type_defs import MessageAttributeValueTypeDef

from webhook_gateway.common.clients import make_sqs_poller
from webhook_gateway.replay.dlq import DeadLetterQueue


class Queues(NamedTuple):
    events: str  # the main queue's URL
    dlq: str


Park = Callable[..., str]


@pytest.fixture
def sqs(aws: None) -> SQSClient:
    return make_sqs_poller()


@pytest.fixture
def queues(sqs: SQSClient) -> Queues:
    """The test stage's queues: webhook-gateway-test-events and webhook-gateway-test-dlq."""
    events, dlq = (
        sqs.create_queue(QueueName=f"webhook-gateway-test-{kind}") for kind in ("events", "dlq")
    )
    return Queues(events["QueueUrl"], dlq["QueueUrl"])


@pytest.fixture
def dlq(sqs: SQSClient, queues: Queues) -> DeadLetterQueue:
    # moto waits out a long poll on an empty queue, and every read of the DLQ ends with one.
    return DeadLetterQueue(sqs, queues.dlq, poll_seconds=0)


@pytest.fixture
def park(sqs: SQSClient, queues: Queues) -> Park:
    """park(body, **attributes) puts a message in the DLQ, and returns its message ID."""

    def send(body: str, **attributes: str) -> str:
        values: dict[str, MessageAttributeValueTypeDef] = {
            k: {"DataType": "String", "StringValue": v} for k, v in attributes.items()
        }
        sent = sqs.send_message(QueueUrl=queues.dlq, MessageBody=body, MessageAttributes=values)
        return sent["MessageId"]

    return send
