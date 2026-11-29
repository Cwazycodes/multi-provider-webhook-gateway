"""AWS clients for every function, all with the retry policy of docs/reliability.md."""

from typing import TYPE_CHECKING

import boto3
from botocore.config import Config

if TYPE_CHECKING:  # boto3-stubs is a dev dependency; Lambda doesn't have it
    from mypy_boto3_dynamodb import DynamoDBClient
    from mypy_boto3_s3 import S3Client
    from mypy_boto3_sqs import SQSClient

# Standard mode, 3 attempts in all. Config's max_attempts would count retries after
# the first try, so it would mean 4. AWS answers in milliseconds, so an attempt that
# takes 0.5 s to connect or 1 s to answer has stalled: botocore's defaults, 60 s each,
# would outlast both functions instead of leaving time to retry.
RETRIES = Config(
    connect_timeout=0.5,
    read_timeout=1,
    retries={"mode": "standard", "total_max_attempts": 3},
)

# A long poll holds back its answer until a message arrives or POLL_SECONDS pass, so a
# client that polls must read for longer than that (AWS's ReceiveMessage docs). Only the
# replay tool polls: Lambda's event source does it for the processor.
POLL_SECONDS = 1
POLLING = RETRIES.merge(Config(read_timeout=POLL_SECONDS + 1))


def make_sqs_client() -> SQSClient:
    return boto3.client("sqs", config=RETRIES)


def make_dynamodb_client() -> DynamoDBClient:
    return boto3.client("dynamodb", config=RETRIES)


def make_s3_client() -> S3Client:
    return boto3.client("s3", config=RETRIES)


def make_sqs_poller() -> SQSClient:
    """An SQS client that long-polls: see POLLING."""
    return boto3.client("sqs", config=POLLING)
