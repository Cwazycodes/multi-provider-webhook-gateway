"""Shared fixtures: moto's AWS, and the table and bucket as template.yaml declares them."""

import secrets
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import boto3
import pytest
from cfnlint.decode import decode_str
from moto import mock_aws
from mypy_boto3_dynamodb import DynamoDBClient

TEMPLATE = Path(__file__).resolve().parents[1] / "template.yaml"


@pytest.fixture
def signing_secret() -> str:
    """A new random signing secret for each test.

    Test secrets are generated like this, or are obviously fake strings such as
    "test-secret-not-real", so gitleaks never needs an allowlist.
    """
    return secrets.token_hex(32)


@pytest.fixture
def aws(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """moto's in-memory AWS, with fake credentials, so no test can reach a real account."""
    monkeypatch.delenv("AWS_PROFILE", raising=False)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "eu-west-2")
    with mock_aws():
        yield


@pytest.fixture
def events_table() -> dict[str, Any]:
    """EventsTable's properties in template.yaml."""
    decoded, matches = decode_str(TEMPLATE.read_text())
    assert decoded is not None, matches
    properties: dict[str, Any] = decoded["Resources"]["EventsTable"]["Properties"]
    return properties


@pytest.fixture
def dynamodb(aws: None, events_table: dict[str, Any]) -> DynamoDBClient:
    """moto's DynamoDB with one table, webhook-gateway-test, keyed as the template keys it."""
    client = boto3.client("dynamodb")
    client.create_table(
        TableName="webhook-gateway-test",
        KeySchema=events_table["KeySchema"],
        AttributeDefinitions=events_table["AttributeDefinitions"],
        BillingMode=events_table["BillingMode"],
    )
    return client


@pytest.fixture
def archive_bucket(aws: None) -> str:
    """moto's S3 with one empty bucket, webhook-gateway-test-archive. Returns its name."""
    name = "webhook-gateway-test-archive"
    boto3.client("s3").create_bucket(
        Bucket=name, CreateBucketConfiguration={"LocationConstraint": "eu-west-2"}
    )
    return name
