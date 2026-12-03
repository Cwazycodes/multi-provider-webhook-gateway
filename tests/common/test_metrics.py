"""The custom metrics: declared, published as CloudWatch EMF, and nothing else (WG-22)."""

import ast
import io
import json
from pathlib import Path

import pytest

from webhook_gateway.common import metrics
from webhook_gateway.common.metrics import Metrics, Name, Service, billed

SRC = Path(metrics.__file__).resolve().parents[1]  # src/webhook_gateway

Line = tuple[str, dict[str, str], dict[str, list[float]]]


def published(stream: io.StringIO) -> list[Line]:
    """Each EMF line as CloudWatch reads it: its namespace, dimensions and metric values."""
    found = []
    for line in map(json.loads, stream.getvalue().splitlines()):
        (directive,) = line["_aws"]["CloudWatchMetrics"]
        (dimensions,) = directive["Dimensions"]
        names = [metric["Name"] for metric in directive["Metrics"]]
        found.append(
            (
                directive["Namespace"],
                {name: line[name] for name in dimensions},
                {name: line[name] for name in names},
            )
        )
    return found


def units(stream: io.StringIO) -> dict[str, str]:
    lines = [json.loads(line) for line in stream.getvalue().splitlines()]
    directives = [d for line in lines for d in line["_aws"]["CloudWatchMetrics"]]
    return {metric["Name"]: metric["Unit"] for d in directives for metric in d["Metrics"]}


def test_metrics_without_dimensions_wait_and_go_out_together_on_flush() -> None:
    stream = io.StringIO()
    processor = Metrics("dev", Service.PROCESSOR, stream)

    processor.record(Name.DUPLICATES)
    processor.record(Name.DUPLICATES)
    processor.record(Name.END_TO_END_LATENCY, 2500)
    assert stream.getvalue() == ""
    processor.flush()

    assert published(stream) == [
        (
            "WebhookGateway/dev",
            {"service": "processor"},
            {"Duplicates": [1.0, 1.0], "EndToEndLatency": [2500.0]},
        )
    ]
    assert units(stream) == {"Duplicates": "Count", "EndToEndLatency": "Milliseconds"}


def test_a_metric_with_a_dimension_goes_out_at_once_on_a_line_of_its_own() -> None:
    stream = io.StringIO()
    ingest = Metrics("dev", Service.INGEST, stream)

    ingest.record(Name.ACCEPTED)
    ingest.record(Name.REJECTED, reason="unauthorized")
    rejected = published(stream)
    ingest.flush()

    assert rejected == [
        ("WebhookGateway/dev", {"reason": "unauthorized", "service": "ingest"}, {"Rejected": [1.0]})
    ]
    assert published(stream)[1:] == [
        ("WebhookGateway/dev", {"service": "ingest"}, {"Accepted": [1.0]})
    ]


@pytest.mark.filterwarnings("error")  # Powertools warns of an empty flush
def test_flush_publishes_only_what_is_waiting() -> None:
    stream = io.StringIO()
    ingest = Metrics("dev", Service.INGEST, stream)

    ingest.flush()
    ingest.record(Name.ACCEPTED)
    ingest.flush()
    ingest.flush()

    assert [values for _, _, values in published(stream)] == [{"Accepted": [1.0]}]


def test_without_a_stream_the_lines_go_to_stdout_for_lambda_to_log(
    capsys: pytest.CaptureFixture[str],
) -> None:
    ingest = Metrics("dev", Service.INGEST)

    ingest.record(Name.ACCEPTED)
    ingest.flush()

    assert '"Accepted":[1.0]' in capsys.readouterr().out


@pytest.mark.parametrize(
    ("name", "dimensions"),
    [
        pytest.param(Name.DUPLICATES, {}, id="the-processors-metric"),
        pytest.param(Name.REJECTED, {}, id="without-its-reason"),
        pytest.param(Name.REJECTED, {"reason": "try_again"}, id="a-5xx-as-a-reason"),
        pytest.param(Name.ACCEPTED, {"event_id": "a1b2"}, id="an-undeclared-dimension"),
    ],
)
def test_only_declared_metrics_and_values_can_be_published(
    name: Name, dimensions: dict[str, str]
) -> None:
    stream = io.StringIO()
    ingest = Metrics("dev", Service.INGEST, stream)

    with pytest.raises(ValueError, match=name):
        ingest.record(name, **dimensions)
    ingest.flush()

    assert stream.getvalue() == ""


def test_the_metrics_bill_as_9_custom_metrics_a_stage() -> None:
    # Accepted, Duplicates, DeadLettered and EndToEndLatency, and Rejected for 5 reasons.
    assert billed() == 9


# Powertools' metrics module, and the two names its package exports from it.
POWERTOOLS_METRICS = (
    "aws_lambda_powertools.metrics",
    "aws_lambda_powertools.Metrics",
    "aws_lambda_powertools.single_metric",
)


def importers_of_powertools_metrics() -> list[str]:
    """Every module that imports Powertools' metrics, by its path from src/webhook_gateway."""
    found = set()
    for path in SRC.rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.Import):
                names = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom) and node.module:
                names = [f"{node.module}.{alias.name}" for alias in node.names]
            else:
                continue
            if any(name.startswith(POWERTOOLS_METRICS) for name in names):
                found.add(path.relative_to(SRC).as_posix())
    return sorted(found)


def test_only_metrics_py_uses_powertools_metrics_so_every_metric_is_declared() -> None:
    assert importers_of_powertools_metrics() == ["common/metrics.py"]
