"""What make dlq-inspect and make replay run: python -m webhook_gateway.replay.cli (WG-19)."""

import json
from collections.abc import Callable
from typing import Any

import pytest
from botocore.exceptions import ClientError
from mypy_boto3_sqs import SQSClient

from webhook_gateway.common.clients import make_sqs_poller
from webhook_gateway.replay import cli
from webhook_gateway.replay.cli import main

Park = Callable[..., str]  # conftest's park(body, **attributes)


def sent(sqs: SQSClient, queues: Any) -> list[str]:
    """The body of each message in the main queue."""
    return [m["Body"] for m in sqs.receive_message(QueueUrl=queues.events).get("Messages", [])]


def test_inspect_prints_the_stages_dlq_summary_and_no_payload(
    park: Park, capsys: pytest.CaptureFixture[str]
) -> None:
    park('{"customer": "Ada Lovelace"}', provider="stripe")

    assert main(["inspect", "--stage", "test"]) == 0

    printed = capsys.readouterr().out
    assert printed.splitlines()[0] == "1 message in the DLQ"
    assert "Lovelace" not in printed


def test_replay_is_a_dry_run_unless_told_to_apply(
    sqs: SQSClient, queues: Any, park: Park, capsys: pytest.CaptureFixture[str]
) -> None:
    park("body", provider="stripe")

    assert main(["replay", "--stage", "test"]) == 0

    out, err = capsys.readouterr()
    assert [json.loads(line)["message"] for line in out.splitlines()] == [
        "would_replay",
        "replay_finished",
    ]
    assert "Add --apply to send" in err
    assert sent(sqs, queues) == []


def test_replay_with_apply_sends_what_the_filters_choose(
    sqs: SQSClient, queues: Any, park: Park, capsys: pytest.CaptureFixture[str]
) -> None:
    park("stripe's", provider="stripe")
    park("github's", provider="github")
    choose = ["--provider", "github", "--error-type", "retries-exhausted", "--limit", "5"]

    assert main(["replay", "--stage", "test", "--apply", *choose, "--rate", "50"]) == 0

    assert sent(sqs, queues) == ["github's"]
    assert capsys.readouterr().err == ""


@pytest.mark.parametrize("operation", ["SendMessage", "DeleteMessage"])
def test_replay_exits_1_if_a_message_could_not_be_moved(
    queues: Any, park: Park, monkeypatch: pytest.MonkeyPatch, operation: str
) -> None:
    park("body", provider="stripe")
    refusing = make_sqs_poller()

    def fail(**_: Any) -> None:
        raise ClientError({"Error": {"Code": "ServiceUnavailable"}}, operation)

    refusing.meta.events.register(f"before-parameter-build.sqs.{operation}", fail)
    monkeypatch.setattr(cli, "make_sqs_poller", lambda: refusing)

    assert main(["replay", "--stage", "test", "--apply"]) == 1


def test_a_stage_with_no_queues_is_a_usage_error(
    aws: None, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as exit_:
        main(["inspect", "--stage", "nowhere"])

    assert exit_.value.code == 2
    assert "no queues for stage nowhere" in capsys.readouterr().err


@pytest.mark.parametrize(
    "args",
    [
        pytest.param([], id="no-command"),
        pytest.param(["inspect"], id="no-stage"),
        pytest.param(["inspect", "--stage", "dev", "--apply"], id="inspect-never-sends"),
        pytest.param(["replay", "--stage", "dev", "--rate", "0.5"], id="rate-under-1"),
        pytest.param(["replay", "--stage", "dev", "--rate", "51"], id="rate-over-50"),
        pytest.param(["replay", "--stage", "dev", "--limit", "0"], id="limit-under-1"),
        pytest.param(["replay", "--stage", "dev", "--limit", "1001"], id="limit-over-1000"),
        pytest.param(["replay", "--stage", "dev", "--provider", "paypal"], id="unknown-provider"),
    ],
)
def test_bad_arguments_exit_with_a_usage_error(args: list[str]) -> None:
    with pytest.raises(SystemExit) as exit_:
        main(args)

    assert exit_.value.code == 2
