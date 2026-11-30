"""offline(): moto's AWS, with nothing that could reach a real account (WG-20)."""

import os

import boto3
import pytest

from webhook_gateway.local.aws import offline

# Each could point a client at a real account, or somewhere other than moto.
ELSEWHERE = ("AWS_PROFILE", "AWS_SESSION_TOKEN", "AWS_ENDPOINT_URL")


def test_offline_has_fake_keys_and_our_region_and_nothing_that_points_elsewhere(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    real = {name: f"from-your-shell-{name}" for name in ("AWS_ACCESS_KEY_ID", *ELSEWHERE)}
    for name, value in real.items():
        monkeypatch.setenv(name, value)

    with offline():
        assert os.environ["AWS_ACCESS_KEY_ID"] != real["AWS_ACCESS_KEY_ID"]  # moto's fake one
        assert os.environ["AWS_DEFAULT_REGION"] == "eu-west-2"
        assert not set(ELSEWHERE) & set(os.environ)
        assert boto3.client("sqs").list_queues().get("QueueUrls", []) == []  # moto's, empty

    assert {name: os.environ[name] for name in real} == real  # all back as they were


def test_nothing_made_offline_outlives_it() -> None:
    with offline():
        boto3.client("sqs").create_queue(QueueName="left-behind")

    with offline():
        assert boto3.client("sqs").list_queues().get("QueueUrls", []) == []
