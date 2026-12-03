"""The gateway's custom metrics, published as CloudWatch EMF lines in each function's logs.

CloudWatch bills each metric name and dimension value combination as a custom metric of
its own, and the free tier has 10 (design note section 11). So every metric is declared
here, with every value its dimensions can take, and tests/infra/test_guardrails.py counts
them. Nothing else in src/ imports Powertools' metrics.
"""

import sys
from collections.abc import Mapping
from contextlib import redirect_stdout
from dataclasses import dataclass, field
from enum import StrEnum
from math import prod
from typing import IO, Final

from aws_lambda_powertools.metrics import MetricUnit
from aws_lambda_powertools.metrics.provider.cloudwatch_emf.cloudwatch import (
    AmazonCloudWatchEMFProvider,
)

from webhook_gateway.common.errors import REJECTIONS


class Service(StrEnum):
    """The function publishing a metric. Powertools adds it to each as a dimension."""

    INGEST = "ingest"
    PROCESSOR = "processor"


class Name(StrEnum):
    ACCEPTED = "Accepted"
    REJECTED = "Rejected"
    DUPLICATES = "Duplicates"
    DEAD_LETTERED = "DeadLettered"
    END_TO_END_LATENCY = "EndToEndLatency"  # processed_at minus received_at


@dataclass(frozen=True)
class Declared:
    service: Service
    unit: MetricUnit
    # Every value each dimension can take: a finite set, so never an ID.
    dimensions: Mapping[str, frozenset[str]] = field(default_factory=dict)


METRICS: Final[Mapping[Name, Declared]] = {
    Name.ACCEPTED: Declared(Service.INGEST, MetricUnit.Count),
    Name.REJECTED: Declared(Service.INGEST, MetricUnit.Count, {"reason": REJECTIONS}),
    Name.DUPLICATES: Declared(Service.PROCESSOR, MetricUnit.Count),
    Name.DEAD_LETTERED: Declared(Service.PROCESSOR, MetricUnit.Count),
    Name.END_TO_END_LATENCY: Declared(Service.PROCESSOR, MetricUnit.Milliseconds),
}


def billed() -> int:
    """How many custom metrics CloudWatch bills for each stage: one per combination."""
    return sum(prod(map(len, metric.dimensions.values())) for metric in METRICS.values())


def namespace(stage: str) -> str:
    return f"WebhookGateway/{stage}"


class Metrics:
    """One function's metrics, which only it can publish, and only as declared above.

    A metric without dimensions waits for flush(), which publishes everything waiting as
    one line. A metric with dimensions is published at once, on a line of its own: every
    metric on a line has that line's dimensions.
    """

    def __init__(self, stage: str, service: Service, stream: IO[str] | None = None) -> None:
        self.namespace = namespace(stage)
        self.service = service
        self.stream = stream  # None for stdout, which Lambda sends to CloudWatch Logs
        self._waiting = self._line()

    def record(self, name: Name, value: float = 1, /, **dimensions: str) -> None:
        declared = METRICS[name]
        if declared.service is not self.service:
            raise ValueError(f"{name} is published by {declared.service}, not {self.service}")
        allowed = declared.dimensions
        if dimensions.keys() != allowed.keys() or any(
            value not in allowed[key] for key, value in dimensions.items()
        ):
            raise ValueError(f"{name} with {dimensions} isn't declared, so isn't budgeted for")
        if not dimensions:
            self._waiting.add_metric(name, declared.unit, value)
            return
        line = self._line()
        for key, dimension in dimensions.items():
            line.add_dimension(key, dimension)
        line.add_metric(name, declared.unit, value)
        self._publish(line)

    def flush(self) -> None:
        """Publish what's waiting, if anything."""
        if self._waiting.metric_set:
            self._publish(self._waiting)

    def _line(self) -> AmazonCloudWatchEMFProvider:
        # Powertools' Metrics class shares its metrics between instances; a provider doesn't.
        return AmazonCloudWatchEMFProvider(namespace=self.namespace, service=self.service)

    def _publish(self, line: AmazonCloudWatchEMFProvider) -> None:
        with redirect_stdout(self.stream or sys.stdout):  # Powertools prints each line
            line.flush_metrics()  # and then forgets it
