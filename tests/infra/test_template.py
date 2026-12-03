"""How template.yaml is wired: the specifics the guardrails' general rules don't cover (WG-13)."""

import importlib
import json
import re
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from cfnlint.decode import decode_str

from webhook_gateway.common.clients import RETRIES
from webhook_gateway.common.metrics import METRICS, Name, namespace
from webhook_gateway.common.settings import Settings
from webhook_gateway.processor.idempotency import LOCK
from webhook_gateway.replay.cli import queue_name

ROOT = Path(__file__).resolve().parents[2]
TEMPLATE = ROOT / "template.yaml"


def template() -> dict[str, Any]:
    decoded, matches = decode_str(TEMPLATE.read_text())
    assert decoded is not None, matches
    loaded: dict[str, Any] = decoded
    return loaded


def resources(kind: str) -> dict[str, dict[str, Any]]:
    found: dict[str, dict[str, Any]] = template()["Resources"]
    return {name: r for name, r in found.items() if r["Type"] == kind}


def properties(name: str) -> dict[str, Any]:
    found: dict[str, Any] = template()["Resources"][name]["Properties"]
    return found


def functions() -> dict[str, dict[str, Any]]:
    return {name: r["Properties"] for name, r in resources("AWS::Serverless::Function").items()}


def default(value: Any) -> Any:
    """A literal, or the default of the parameter it refers to."""
    if isinstance(value, dict) and "Ref" in value:
        return template()["Parameters"][value["Ref"]]["Default"]
    return value


def test_it_is_a_sam_template() -> None:
    assert template()["Transform"] == "AWS::Serverless-2016-10-31"


def test_ingest_is_routed_from_post_webhooks_provider() -> None:
    assert functions()["IngestFunction"]["Events"] == {
        "Webhook": {
            "Type": "HttpApi",
            "Properties": {
                "ApiId": {"Ref": "WebhookApi"},
                "Method": "POST",
                "Path": "/webhooks/{provider}",
                "PayloadFormatVersion": "2.0",
            },
        }
    }


# The design note's numbers (section 9) ------------------------------------------------


def test_the_api_is_throttled_to_20_a_second_with_bursts_of_40() -> None:
    route = properties("WebhookApi")["DefaultRouteSettings"]

    assert default(route["ThrottlingRateLimit"]) == 20
    assert default(route["ThrottlingBurstLimit"]) == 40


def test_functions_run_the_projects_python() -> None:
    version = (ROOT / ".python-version").read_text().strip()

    assert template()["Globals"]["Function"]["Runtime"] == f"python{version}"
    for name, props in functions().items():
        assert "Runtime" not in props, name


def test_ingest_answers_within_5_seconds_on_256_mb() -> None:
    function_globals = template()["Globals"]["Function"]

    assert (function_globals["Timeout"], function_globals["MemorySize"]) == (5, 256)
    assert not {"Timeout", "MemorySize"} & set(functions()["IngestFunction"])


def test_ingest_reserves_10_concurrent_executions() -> None:
    assert default(functions()["IngestFunction"]["ReservedConcurrentExecutions"]) == 10


def test_the_processor_gets_30_seconds_on_256_mb() -> None:
    assert functions()["ProcessorFunction"]["Timeout"] == 30
    assert "MemorySize" not in functions()["ProcessorFunction"]


def test_the_processor_reads_batches_of_10_with_no_batching_window() -> None:
    source = functions()["ProcessorFunction"]["Events"]["Batches"]["Properties"]

    assert (source["BatchSize"], source["MaximumBatchingWindowInSeconds"]) == (10, 0)


def test_the_processor_runs_at_most_5_at_once_both_reserved_and_from_the_queue() -> None:
    processor = functions()["ProcessorFunction"]
    scaling = processor["Events"]["Batches"]["Properties"]["ScalingConfig"]

    assert default(processor["ReservedConcurrentExecutions"]) == 5
    assert scaling["MaximumConcurrency"] == processor["ReservedConcurrentExecutions"]


def test_the_claim_lock_outlasts_the_processor_and_is_gone_before_a_retry() -> None:
    timeout = timedelta(seconds=functions()["ProcessorFunction"]["Timeout"])
    visibility = timedelta(seconds=properties("EventsQueue")["VisibilityTimeout"])

    assert timeout < LOCK  # a live invocation never loses its claim
    # A failed attempt leaves its lock behind. The retry must find it expired and take
    # over, not find it busy and spend one of the message's 5 receives on nothing.
    assert visibility > LOCK


def test_the_main_queue_moves_a_message_to_the_dlq_after_5_receives() -> None:
    assert properties("EventsQueue")["RedrivePolicy"] == {
        "deadLetterTargetArn": {"Fn::GetAtt": ["DeadLetterQueue", "Arn"]},
        "maxReceiveCount": 5,
    }


def test_a_message_that_always_fails_reaches_the_dlq_15_minutes_after_it_was_first_read() -> None:
    queue = properties("EventsQueue")
    # Each failed receive hides the message for the visibility timeout, and the receive
    # after the 5th moves it instead (docs/reliability.md has the timeline).
    receives = queue["RedrivePolicy"]["maxReceiveCount"]

    assert receives * timedelta(seconds=queue["VisibilityTimeout"]) == timedelta(minutes=15)


def test_a_call_that_keeps_stalling_gives_up_in_time_for_ingest_to_answer_503() -> None:
    retries: Any = RETRIES  # botocore-stubs declares Config's options only as arguments
    attempts = retries.retries["total_max_attempts"]
    stalled = attempts * (retries.connect_timeout + retries.read_timeout)
    # After a timeout, standard mode waits at most 50 ms, then twice that, and so on.
    waits = sum(0.05 * 2**retry for retry in range(attempts - 1))

    assert stalled + waits < template()["Globals"]["Function"]["Timeout"]  # ingest's: 5 s


def test_queue_timings_follow_the_design_note() -> None:
    assert properties("EventsQueue")["VisibilityTimeout"] == 180
    assert properties("DeadLetterQueue")["MessageRetentionPeriod"] == 14 * 24 * 60 * 60


# The table (design note section 8) -----------------------------------------------------


def test_the_table_is_keyed_by_pk_alone_with_no_indexes() -> None:
    table = properties("EventsTable")

    assert table["KeySchema"] == [{"AttributeName": "pk", "KeyType": "HASH"}]
    assert table["AttributeDefinitions"] == [{"AttributeName": "pk", "AttributeType": "S"}]
    assert not {"GlobalSecondaryIndexes", "LocalSecondaryIndexes"} & set(table)


def test_event_records_expire_by_ttl_on_expires_at() -> None:
    assert properties("EventsTable")["TimeToLiveSpecification"] == {
        "AttributeName": "expires_at",
        "Enabled": True,
    }


def test_point_in_time_recovery_is_off_until_production() -> None:
    # It bills per GB-month for backups nobody here needs. A production stack turns it on.
    assert properties("EventsTable")["PointInTimeRecoverySpecification"] == {
        "PointInTimeRecoveryEnabled": False
    }


# The archive (design note sections 8 and 12) ------------------------------------------


def test_the_archive_bucket_is_named_for_its_stage_and_account() -> None:
    # Bucket names are global: the account ID keeps this one free, and !Sub keeps the ID
    # itself out of the repo (design note section 10).
    assert properties("ArchiveBucket")["BucketName"] == {
        "Fn::Sub": "webhook-gateway-${Stage}-archive-${AWS::AccountId}"
    }


def test_archived_objects_expire_after_30_days_and_stalled_uploads_after_1() -> None:
    assert properties("ArchiveBucket")["LifecycleConfiguration"] == {
        "Rules": [
            {
                "Id": "expire-after-30-days",
                "Status": "Enabled",
                "ExpirationInDays": 30,
                "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": 1},
            }
        ]
    }


# Alarms, their emails and the dashboard (design note section 11) ---------------------

# Each alarm: the AWS metric it watches, of which resource, by which statistic, above what.
ALARMS = {
    "DeadLetterQueueAlarm": (
        "AWS/SQS",
        "ApproximateNumberOfMessagesVisible",
        {"QueueName": {"Fn::GetAtt": ["DeadLetterQueue", "QueueName"]}},
        "Maximum",
        0,
    ),
    "ProcessorErrorsAlarm": (
        "AWS/Lambda",
        "Errors",
        {"FunctionName": {"Ref": "ProcessorFunction"}},
        "Sum",
        0,
    ),
    "Ingest5xxAlarm": ("AWS/ApiGateway", "5xx", {"ApiId": {"Ref": "WebhookApi"}}, "Sum", 0),
    "IngestThrottlesAlarm": (
        "AWS/Lambda",
        "Throttles",
        {"FunctionName": {"Ref": "IngestFunction"}},
        "Sum",
        0,
    ),
    "ProcessorThrottlesAlarm": (
        "AWS/Lambda",
        "Throttles",
        {"FunctionName": {"Ref": "ProcessorFunction"}},
        "Sum",
        0,
    ),
    "OldestMessageAlarm": (
        "AWS/SQS",
        "ApproximateAgeOfOldestMessage",
        {"QueueName": {"Fn::GetAtt": ["EventsQueue", "QueueName"]}},
        "Maximum",
        900,
    ),
}


def alarms() -> dict[str, dict[str, Any]]:
    return {name: r["Properties"] for name, r in resources("AWS::CloudWatch::Alarm").items()}


def test_the_alarms_watch_what_the_design_note_lists() -> None:
    watched = {
        name: (
            alarm["Namespace"],
            alarm["MetricName"],
            {dimension["Name"]: dimension["Value"] for dimension in alarm["Dimensions"]},
            alarm["Statistic"],
            alarm["Threshold"],
        )
        for name, alarm in alarms().items()
    }

    assert watched == ALARMS


def test_each_alarm_fires_on_one_bad_5_minutes_emails_the_topic_and_is_quiet_when_idle() -> None:
    for name, alarm in alarms().items():
        assert (alarm["Period"], alarm["EvaluationPeriods"]) == (300, 1), name
        assert alarm["ComparisonOperator"] == "GreaterThanThreshold", name
        # An idle gateway publishes no data points, and that's healthy, not unknown.
        assert alarm["TreatMissingData"] == "notBreaching", name
        assert alarm["AlarmActions"] == [{"Ref": "AlarmTopic"}], name


def test_a_message_is_too_old_only_once_it_has_outlived_its_5_receives() -> None:
    queue = properties("EventsQueue")
    retried_for = queue["RedrivePolicy"]["maxReceiveCount"] * queue["VisibilityTimeout"]

    assert alarms()["OldestMessageAlarm"]["Threshold"] == retried_for  # 900 s


def test_alarms_email_an_address_the_deploy_passes_and_cloudformation_never_shows() -> None:
    address = template()["Parameters"]["AlarmEmail"]

    assert properties("AlarmEmailSubscription") == {
        "TopicArn": {"Ref": "AlarmTopic"},
        "Protocol": "email",
        "Endpoint": {"Ref": "AlarmEmail"},
    }
    assert address["NoEcho"] is True
    assert "Default" not in address


def dashboard() -> dict[str, dict[str, Any]]:
    """Each widget's properties, by title, with every ${Name} in the body read as Name."""
    body = properties("Dashboard")["DashboardBody"]["Fn::Sub"]
    widgets = json.loads(re.sub(r"\$\{([^}]*)\}", r"\1", body))["widgets"]
    return {widget["properties"]["title"]: widget["properties"] for widget in widgets}


def shown(widget: dict[str, Any]) -> list[list[Any]]:
    """The metric rows of a widget, leaving out its expressions."""
    return [row for row in widget["metrics"] if isinstance(row[0], str)]


def test_the_dashboard_shows_requests_error_rates_p95_durations_and_both_queues() -> None:
    widgets = dashboard()

    assert list(widgets) == ["Requests", "Error rates", "p95 duration", "Queue depth", "DLQ depth"]
    assert widgets["p95 duration"]["stat"] == "p95"
    assert [row[3] for row in shown(widgets["Queue depth"])] == ["EventsQueue.QueueName"]
    assert [row[3] for row in shown(widgets["DLQ depth"])] == ["DeadLetterQueue.QueueName"]


def test_the_dashboards_own_metrics_are_ones_the_functions_publish() -> None:
    ours = [row for w in dashboard().values() for row in shown(w) if row[0] == namespace("Stage")]

    assert [row[1] for row in ours] == ["Accepted", "EndToEndLatency"]
    for row in ours:  # by name, and by the dimension Powertools gives it
        assert row[2:4] == ["service", METRICS[Name(row[1])].service]


# Wiring ---------------------------------------------------------------------------------


def test_ingest_may_send_to_the_main_queue_and_nothing_else() -> None:
    assert functions()["IngestFunction"]["Policies"] == [
        {"SQSSendMessagePolicy": {"QueueName": {"Fn::GetAtt": ["EventsQueue", "QueueName"]}}}
    ]


def test_the_processor_is_fed_by_the_main_queue_and_reports_partial_failures() -> None:
    source = functions()["ProcessorFunction"]["Events"]["Batches"]

    assert source["Type"] == "SQS"
    assert source["Properties"]["Queue"] == {"Fn::GetAtt": ["EventsQueue", "Arn"]}
    assert source["Properties"]["FunctionResponseTypes"] == ["ReportBatchItemFailures"]


def test_the_processor_may_write_the_table_the_archive_and_the_dlq_and_nothing_else() -> None:
    assert functions()["ProcessorFunction"]["Policies"] == [
        {
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Action": ["dynamodb:PutItem", "dynamodb:UpdateItem"],
                    "Resource": {"Fn::GetAtt": ["EventsTable", "Arn"]},
                },
                {
                    "Effect": "Allow",
                    "Action": ["s3:PutObject"],
                    "Resource": {"Fn::Sub": "${ArchiveBucket.Arn}/raw/*"},
                },
            ],
        },
        {"SQSSendMessagePolicy": {"QueueName": {"Fn::GetAtt": ["DeadLetterQueue", "QueueName"]}}},
    ]


def test_the_replay_tool_finds_each_queue_by_the_name_the_template_gives_it() -> None:
    for resource, queue in [("EventsQueue", "events"), ("DeadLetterQueue", "dlq")]:
        assert properties(resource)["QueueName"] == {"Fn::Sub": queue_name("${Stage}", queue)}


def test_each_log_group_is_named_after_its_function() -> None:
    for props in functions().values():
        group = properties(props["LoggingConfig"]["LogGroup"]["Ref"])
        function_name = props["FunctionName"]["Fn::Sub"]
        assert group["LogGroupName"] == {"Fn::Sub": f"/aws/lambda/{function_name}"}


def test_every_function_gets_every_setting() -> None:
    variables = template()["Globals"]["Function"]["Environment"]["Variables"]

    assert set(variables) == {name.upper() for name in Settings.model_fields}
    assert variables["QUEUE_URL"] == {"Ref": "EventsQueue"}
    assert variables["DEAD_LETTER_QUEUE_URL"] == {"Ref": "DeadLetterQueue"}
    assert variables["TABLE_NAME"] == {"Ref": "EventsTable"}
    assert variables["ARCHIVE_BUCKET"] == {"Ref": "ArchiveBucket"}
    assert variables["PARAMETER_PATH"] == {"Fn::Sub": "/webhook-gateway/${Stage}"}


def test_the_stage_parameter_allows_only_stages_settings_accepts() -> None:
    (constraints,) = Settings.model_fields["stage"].metadata

    assert template()["Parameters"]["Stage"]["AllowedPattern"] == constraints.pattern


def test_every_handler_module_is_in_its_code_uri() -> None:
    for name, props in functions().items():
        module = props["Handler"].rpartition(".")[0]
        source = ROOT / props["CodeUri"] / f"{module.replace('.', '/')}.py"
        assert source.is_file(), name


@pytest.mark.xfail(strict=True, reason="the entry point arrives with the SSM secret source, WG-24")
def test_every_handler_resolves_to_a_function() -> None:
    for name, props in functions().items():
        module, _, attribute = props["Handler"].rpartition(".")
        assert callable(getattr(importlib.import_module(module), attribute, None)), name


def test_no_output_can_leak_the_endpoint() -> None:
    # sam deploy prints outputs, and the URL must stay out of CI logs (design note section 10).
    assert "WebhookApi" not in json.dumps(template().get("Outputs", {}))
