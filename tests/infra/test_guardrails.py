"""Cost, safety and retry guardrails over template.yaml, as rules for each type (WG-14, WG-18).

A rule names the resource types it covers, so it applies to the first table or bucket
the moment a later ticket adds one. A failure names the resource, its line and the
rule it broke.
"""

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from math import inf
from pathlib import Path
from typing import Any

import pytest
from cfnlint.decode import decode_str

ROOT = Path(__file__).resolve().parents[2]
TEMPLATE = ROOT / "template.yaml"

FUNCTIONS = frozenset({"AWS::Serverless::Function", "AWS::Lambda::Function"})
LOG_GROUPS = frozenset({"AWS::Logs::LogGroup"})
REST_APIS = frozenset({"AWS::Serverless::Api", "AWS::ApiGateway::RestApi"})
HTTP_APIS = frozenset({"AWS::Serverless::HttpApi"})
QUEUES = frozenset({"AWS::SQS::Queue"})
TABLES = frozenset({"AWS::DynamoDB::Table", "AWS::Serverless::SimpleTable"})
BUCKETS = frozenset({"AWS::S3::Bucket"})
TAGGED = FUNCTIONS | LOG_GROUPS | HTTP_APIS | QUEUES | TABLES | BUCKETS
# The Globals section that applies to each SAM resource type.
GLOBALS = {
    "AWS::Serverless::Function": "Function",
    "AWS::Serverless::HttpApi": "HttpApi",
    "AWS::Serverless::SimpleTable": "SimpleTable",
}
PROJECT_TAG = ("project", "webhook-gateway")


@dataclass(frozen=True)
class Resource:
    name: str
    type: str
    properties: Mapping[str, Any]  # with SAM's Globals merged in, as SAM merges them
    attributes: Mapping[str, Any]  # DeletionPolicy and the like
    template: Mapping[str, Any]


@dataclass(frozen=True)
class Rule:
    id: str
    says: str  # what every resource it covers must do; failures quote it
    types: frozenset[str]
    holds: Callable[[Resource], bool]


def forbidden(resource: Resource) -> bool:
    return False


def merged(globals_: Mapping[str, Any], own: Mapping[str, Any]) -> dict[str, Any]:
    """SAM's rule: primitives are replaced, maps are merged, lists are additive."""
    result = dict(globals_)
    for key, value in own.items():
        base = result.get(key)
        if isinstance(base, Mapping) and isinstance(value, Mapping):
            result[key] = {**base, **value}
        elif isinstance(base, list) and isinstance(value, list):
            result[key] = [*base, *value]
        else:
            result[key] = value
    return result


def resources(template: Mapping[str, Any]) -> list[Resource]:
    found = []
    for name, body in template.get("Resources", {}).items():
        section = GLOBALS.get(body["Type"])
        defaults = template.get("Globals", {}).get(section, {}) if section else {}
        properties = merged(defaults, body.get("Properties", {}))
        attributes = {
            key: value for key, value in body.items() if key not in {"Type", "Properties"}
        }
        found.append(Resource(name, body["Type"], properties, attributes, template))
    return found


def logs_to_a_declared_group(function: Resource) -> bool:
    group = function.properties.get("LoggingConfig", {}).get("LogGroup")
    declared = function.template.get("Resources", {})
    return (
        isinstance(group, Mapping) and declared.get(group.get("Ref"), {}).get("Type") in LOG_GROUPS
    )


def throttled(api: Resource) -> bool:
    route = api.properties.get("DefaultRouteSettings", {})
    return {"ThrottlingRateLimit", "ThrottlingBurstLimit"} <= set(route)


def on_demand(table: Resource) -> bool:
    if table.type == "AWS::Serverless::SimpleTable":
        return "ProvisionedThroughput" not in table.properties  # SAM's default is on-demand
    return table.properties.get("BillingMode") == "PAY_PER_REQUEST"


def expires_within_30_days(bucket: Resource) -> bool:
    rules = bucket.properties.get("LifecycleConfiguration", {}).get("Rules", [])
    return any(r.get("Status") == "Enabled" and r.get("ExpirationInDays", 31) <= 30 for r in rules)


def blocks_public_access(bucket: Resource) -> bool:
    flags = ("BlockPublicAcls", "BlockPublicPolicy", "IgnorePublicAcls", "RestrictPublicBuckets")
    block = bucket.properties.get("PublicAccessBlockConfiguration", {})
    return all(block.get(flag) is True for flag in flags)


def encrypted_by_s3(bucket: Resource) -> bool:
    rules = bucket.properties.get("BucketEncryption", {}).get("ServerSideEncryptionConfiguration")
    defaults = [rule.get("ServerSideEncryptionByDefault", {}) for rule in rules or []]
    return [default.get("SSEAlgorithm") for default in defaults] == ["AES256"]


def aborts_stalled_uploads(bucket: Resource) -> bool:
    rules = bucket.properties.get("LifecycleConfiguration", {}).get("Rules", [])
    return any(
        r.get("Status") == "Enabled"
        and r.get("AbortIncompleteMultipartUpload", {}).get("DaysAfterInitiation", 2) <= 1
        for r in rules
    )


def sqs_sources(function: Resource) -> list[Mapping[str, Any]]:
    """The properties of each SQS event that invokes `function`."""
    events = function.properties.get("Events", {}).values()
    return [event.get("Properties", {}) for event in events if event.get("Type") == "SQS"]


def readers(queue: Resource) -> list[tuple[Resource, Mapping[str, Any]]]:
    """Each function `queue` invokes, with the properties of the SQS event between them."""
    arn = {"Fn::GetAtt": [queue.name, "Arn"]}
    return [
        (function, source)
        for function in resources(queue.template)
        if function.type in FUNCTIONS
        for source in sqs_sources(function)
        if source.get("Queue") == arn
    ]


def outlasts_its_readers(queue: Resource) -> bool:
    """AWS's advice: six times each reader's timeout, plus its batching window."""
    visibility = queue.properties.get("VisibilityTimeout", 30)  # SQS's default
    for function, source in readers(queue):
        timeout = function.properties.get("Timeout", 3)  # Lambda's default
        window = source.get("MaximumBatchingWindowInSeconds", 0)
        if visibility < 6 * timeout + window:
            return False
    return True


def redrives_after_5_receives(queue: Resource) -> bool:
    """AWS's advice for a queue a function reads: a DLQ, but only after 5 receives or more."""
    receives = queue.properties.get("RedrivePolicy", {}).get("maxReceiveCount", 0)
    return not readers(queue) or receives >= 5


def parameter(resource: Resource, value: Any) -> Mapping[str, Any] | None:
    """The parameter `value` refers to, if it's a !Ref to one."""
    if isinstance(value, Mapping) and "Ref" in value:
        found: Mapping[str, Any] = resource.template.get("Parameters", {}).get(value["Ref"], {})
        return found
    return None


def least(resource: Resource, value: Any) -> float:
    """The smallest `value` can be: a number is itself, a parameter whatever its MinValue allows."""
    found = parameter(resource, value)
    smallest: float = value if found is None else found.get("MinValue", -inf)
    return smallest


def most(resource: Resource, value: Any) -> float:
    """The largest `value` can be: a number is itself, a parameter whatever its MaxValue allows."""
    found = parameter(resource, value)
    largest: float = value if found is None else found.get("MaxValue", inf)
    return largest


def concurrency_caps(function: Resource) -> list[Any]:
    """Each SQS event source's MaximumConcurrency: inf where it has none."""
    scaling = [source.get("ScalingConfig", {}) for source in sqs_sources(function)]
    return [config.get("MaximumConcurrency", inf) for config in scaling]


def reserves_enough_for_its_queues(function: Resource) -> bool:
    """AWS's advice: reserved concurrency at least the caps of all its SQS event sources."""
    reserved = function.properties.get("ReservedConcurrentExecutions", 0)
    caps = concurrency_caps(function)
    if caps == [reserved]:  # one cap, the very value reserved: equal whatever a deploy passes
        return True
    return least(function, reserved) >= sum(most(function, cap) for cap in caps)


def tagged(resource: Resource) -> bool:
    tags = resource.properties.get("Tags", {})
    if isinstance(tags, list):  # plain CloudFormation: [{Key, Value}]; SAM: a map
        tags = {tag["Key"]: tag["Value"] for tag in tags}
    return PROJECT_TAG in tags.items()


RULES = [
    # Lambda functions (design note section 12)
    Rule(
        "arm64",
        "every function runs on arm64",
        FUNCTIONS,
        lambda r: r.properties.get("Architectures") == ["arm64"],
    ),
    Rule(
        "reserved-concurrency",
        "every function has a reserved concurrency cap",
        FUNCTIONS,
        lambda r: "ReservedConcurrentExecutions" in r.properties,
    ),
    Rule(
        "no-vpc",
        "no function runs in a VPC: it would need a NAT gateway",
        FUNCTIONS,
        lambda r: "VpcConfig" not in r.properties,
    ),
    Rule(
        "declared-log-group",
        "every function logs to a log group the stack declares",
        FUNCTIONS,
        logs_to_a_declared_group,
    ),
    # Logs
    Rule(
        "seven-day-logs",
        "every log group keeps logs for 7 days",
        LOG_GROUPS,
        lambda r: r.properties.get("RetentionInDays") == 7,
    ),
    # API
    Rule(
        "http-api-only",
        "no REST API: an HTTP API is cheaper per request",
        REST_APIS,
        forbidden,
    ),
    Rule(
        "throttled-api",
        "every HTTP API throttles its default route",
        HTTP_APIS,
        throttled,
    ),
    # Queues and the functions they invoke (docs/reliability.md)
    Rule(
        "queue-outlasts-readers",
        "every queue hides a message for 6 times its reader's timeout, plus the batching window",
        QUEUES,
        outlasts_its_readers,
    ),
    Rule(
        "queue-redrives",
        "every queue a function reads moves a message to a DLQ, after at least 5 receives",
        QUEUES,
        redrives_after_5_receives,
    ),
    Rule(
        "queue-concurrency-cap",
        "every SQS event source caps its concurrency at 5, whatever a deploy passes",
        FUNCTIONS,
        lambda r: all(most(r, cap) <= 5 for cap in concurrency_caps(r)),
    ),
    Rule(
        "reserved-covers-queues",
        "every function reserves at least the concurrency its SQS event sources may use",
        FUNCTIONS,
        reserves_enough_for_its_queues,
    ),
    # Things that cost money just by existing
    Rule(
        "no-nat-gateway",
        "no NAT gateway: one costs more than everything else here",
        frozenset({"AWS::EC2::NatGateway"}),
        forbidden,
    ),
    Rule(
        "no-secrets-manager",
        "no Secrets Manager secret: SSM's standard parameters are free",
        frozenset({"AWS::SecretsManager::Secret"}),
        forbidden,
    ),
    Rule(
        "no-kms-keys",
        "no customer-managed KMS key: each has a monthly charge",
        frozenset({"AWS::KMS::Key"}),
        forbidden,
    ),
    Rule(
        "sse-sqs",
        "every queue is encrypted with SSE-SQS, not a KMS key",
        QUEUES,
        lambda r: (
            r.properties.get("SqsManagedSseEnabled") is True
            and "KmsMasterKeyId" not in r.properties
        ),
    ),
    # Storage: the table arrived in WG-15, and WG-17 adds the bucket
    Rule(
        "on-demand-table",
        "every table bills on demand",
        TABLES,
        on_demand,
    ),
    Rule(
        "bucket-lifecycle",
        "every bucket expires its objects within 30 days",
        BUCKETS,
        expires_within_30_days,
    ),
    Rule(
        "bucket-not-public",
        "every bucket blocks all public access",
        BUCKETS,
        blocks_public_access,
    ),
    Rule(
        "bucket-sse-s3",
        "every bucket encrypts with SSE-S3, not a KMS key",
        BUCKETS,
        encrypted_by_s3,
    ),
    Rule(
        "bucket-unversioned",
        "no bucket keeps old versions: an expired object would stay, and be billed, as one",
        BUCKETS,
        lambda r: "VersioningConfiguration" not in r.properties,
    ),
    Rule(
        "bucket-aborts-uploads",
        "every bucket aborts incomplete multipart uploads within a day",
        BUCKETS,
        aborts_stalled_uploads,
    ),
    # make destroy leaves nothing behind (design note section 13)
    Rule(
        "deleted-with-stack",
        "everything that holds data is deleted with the stack",
        LOG_GROUPS | TABLES | BUCKETS,
        lambda r: (
            {r.attributes.get("DeletionPolicy"), r.attributes.get("UpdateReplacePolicy")}
            <= {None, "Delete"}
        ),
    ),
    # Cost tracking
    Rule(
        "tagged",
        "everything taggable carries the tag project=webhook-gateway",
        TAGGED,
        tagged,
    ),
]
BY_ID = {rule.id: rule for rule in RULES}
# Resource types with nothing to guard. Add one here only after deciding it needs no rule.
NO_RULES_NEEDED: frozenset[str] = frozenset()


def load(text: str) -> dict[str, Any]:
    """The template as cfn-lint reads it: !Ref, !GetAtt and !Sub in their long forms."""
    template, matches = decode_str(text)
    assert template is not None, matches
    loaded: dict[str, Any] = template
    return loaded


def broken(rule: Rule, template: Mapping[str, Any]) -> list[str]:
    """`Name (line N): rule` for every resource the rule covers that breaks it."""
    lines = {str(name): getattr(name, "start_mark", None) for name in template["Resources"]}
    failures = []
    for resource in resources(template):
        if resource.type in rule.types and not rule.holds(resource):
            mark = lines[resource.name]
            where = f" (line {mark.line + 1})" if mark else ""
            failures.append(f"{resource.name}{where}: {rule.says}")
    return failures


@pytest.fixture(scope="module")
def template() -> dict[str, Any]:
    return load(TEMPLATE.read_text())


@pytest.mark.parametrize("rule", RULES, ids=[rule.id for rule in RULES])
def test_the_template_keeps_every_guardrail(rule: Rule, template: dict[str, Any]) -> None:
    failures = broken(rule, template)

    assert not failures, "\n".join(failures)


def test_every_resource_type_in_the_template_has_been_considered(template: dict[str, Any]) -> None:
    considered = {kind for rule in RULES for kind in rule.types} | NO_RULES_NEEDED
    used = {resource.type for resource in resources(template)}

    assert used <= considered, f"decide which guardrails apply to {sorted(used - considered)}"


# Each rule catches what it forbids, including on resource types the template doesn't
# have yet. These templates are tiny: one resource, and Globals where that matters.


def one(kind: str, properties: Mapping[str, Any], **extra: Any) -> dict[str, Any]:
    return {"Resources": {"Thing": {"Type": kind, "Properties": dict(properties)} | extra}}


def with_globals(
    section: str, values: Mapping[str, Any], template: dict[str, Any]
) -> dict[str, Any]:
    return template | {"Globals": {section: dict(values)}}


SAM_FUNCTION = "AWS::Serverless::Function"
LOG_GROUP = {"RetentionInDays": 7, "Tags": [{"Key": "project", "Value": "webhook-gateway"}]}
BUCKET_RULE = {"Status": "Enabled", "ExpirationInDays": 30}
PUBLIC_BLOCK = dict.fromkeys(
    ["BlockPublicAcls", "BlockPublicPolicy", "IgnorePublicAcls", "RestrictPublicBuckets"], True
)


def encryption(algorithm: str) -> dict[str, Any]:
    by_default = {"ServerSideEncryptionByDefault": {"SSEAlgorithm": algorithm}}
    return {"BucketEncryption": {"ServerSideEncryptionConfiguration": [by_default]}}


def lifecycle(rule: Mapping[str, Any]) -> dict[str, Any]:
    return {"LifecycleConfiguration": {"Rules": [dict(rule)]}}


def aborting_after(days: int) -> dict[str, Any]:
    return BUCKET_RULE | {"AbortIncompleteMultipartUpload": {"DaysAfterInitiation": days}}


def sqs(queue: str, **source: Any) -> dict[str, Any]:
    """A SAM function's SQS event, reading `queue`, with `source`'s other properties."""
    return {"Type": "SQS", "Properties": {"Queue": {"Fn::GetAtt": [queue, "Arn"]}} | source}


def read_by(function: Mapping[str, Any], queue: Mapping[str, Any], **source: Any) -> dict[str, Any]:
    """Thing, a queue, and Reader, a function its SQS event invokes."""
    reader = dict(function) | {"Events": {"Batches": sqs("Thing", **source)}}
    return {
        "Resources": {
            "Thing": {"Type": "AWS::SQS::Queue", "Properties": dict(queue)},
            "Reader": {"Type": SAM_FUNCTION, "Properties": reader},
        }
    }


def reading(function: Mapping[str, Any], **source: Any) -> dict[str, Any]:
    """Thing, a function that an SQS event invokes."""
    return one(SAM_FUNCTION, dict(function) | {"Events": {"Batches": sqs("Queue", **source)}})


def capped(cap: Any) -> dict[str, Any]:
    return {"ScalingConfig": {"MaximumConcurrency": cap}}


def redrive(receives: int) -> dict[str, Any]:
    target = {"Fn::GetAtt": ["DeadLetters", "Arn"]}
    return {"RedrivePolicy": {"deadLetterTargetArn": target, "maxReceiveCount": receives}}


LIMIT = {"Ref": "Limit"}


def with_limit(allowed: Mapping[str, int], template: dict[str, Any]) -> dict[str, Any]:
    """`template` with Limit, a Number parameter: `allowed` says what a deploy may pass."""
    return template | {"Parameters": {"Limit": {"Type": "Number", "Default": 5} | dict(allowed)}}


BREAKS = [
    pytest.param("arm64", one(SAM_FUNCTION, {"Architectures": ["x86_64"]}), id="arm64-x86"),
    pytest.param("arm64", one("AWS::Lambda::Function", {}), id="arm64-lambda-default"),
    pytest.param(
        "arm64",
        with_globals("Function", {"Architectures": ["x86_64"]}, one(SAM_FUNCTION, {})),
        id="arm64-from-globals",
    ),
    pytest.param("reserved-concurrency", one(SAM_FUNCTION, {}), id="no-reserved-concurrency"),
    pytest.param("no-vpc", one(SAM_FUNCTION, {"VpcConfig": {}}), id="vpc"),
    pytest.param(
        "no-vpc",
        with_globals("Function", {"VpcConfig": {}}, one(SAM_FUNCTION, {})),
        id="vpc-from-globals",
    ),
    pytest.param("declared-log-group", one(SAM_FUNCTION, {}), id="lambdas-own-log-group"),
    pytest.param(
        "declared-log-group",
        one(SAM_FUNCTION, {"LoggingConfig": {"LogGroup": "/aws/lambda/thing"}}),
        id="log-group-by-name",
    ),
    pytest.param("seven-day-logs", one("AWS::Logs::LogGroup", {}), id="logs-kept-forever"),
    pytest.param(
        "seven-day-logs", one("AWS::Logs::LogGroup", {"RetentionInDays": 14}), id="logs-14-days"
    ),
    pytest.param(
        "deleted-with-stack",
        one("AWS::Logs::LogGroup", LOG_GROUP, DeletionPolicy="Retain"),
        id="log-group-retained",
    ),
    pytest.param(
        "deleted-with-stack",
        one("AWS::DynamoDB::Table", {}, UpdateReplacePolicy="Retain"),
        id="table-left-behind-on-replace",
    ),
    pytest.param("http-api-only", one("AWS::Serverless::Api", {}), id="sam-rest-api"),
    pytest.param("http-api-only", one("AWS::ApiGateway::RestApi", {}), id="rest-api"),
    pytest.param("throttled-api", one("AWS::Serverless::HttpApi", {}), id="unthrottled"),
    pytest.param("no-nat-gateway", one("AWS::EC2::NatGateway", {}), id="nat-gateway"),
    pytest.param("no-secrets-manager", one("AWS::SecretsManager::Secret", {}), id="secret"),
    pytest.param("no-kms-keys", one("AWS::KMS::Key", {}), id="kms-key"),
    pytest.param("sse-sqs", one("AWS::SQS::Queue", {}), id="queue-unencrypted"),
    pytest.param(
        "sse-sqs",
        one("AWS::SQS::Queue", {"SqsManagedSseEnabled": True, "KmsMasterKeyId": "alias/x"}),
        id="queue-kms",
    ),
    pytest.param(
        "on-demand-table", one("AWS::DynamoDB::Table", {}), id="table-provisioned-default"
    ),
    pytest.param(
        "on-demand-table",
        one("AWS::Serverless::SimpleTable", {"ProvisionedThroughput": {}}),
        id="simple-table-provisioned",
    ),
    pytest.param("bucket-lifecycle", one("AWS::S3::Bucket", {}), id="bucket-kept-forever"),
    pytest.param(
        "bucket-lifecycle",
        one(
            "AWS::S3::Bucket",
            {"LifecycleConfiguration": {"Rules": [BUCKET_RULE | {"Status": "Disabled"}]}},
        ),
        id="bucket-rule-disabled",
    ),
    pytest.param(
        "bucket-lifecycle",
        one(
            "AWS::S3::Bucket",
            {"LifecycleConfiguration": {"Rules": [BUCKET_RULE | {"ExpirationInDays": 90}]}},
        ),
        id="bucket-90-days",
    ),
    pytest.param("bucket-not-public", one("AWS::S3::Bucket", {}), id="bucket-public"),
    pytest.param(
        "bucket-not-public",
        one(
            "AWS::S3::Bucket",
            {"PublicAccessBlockConfiguration": PUBLIC_BLOCK | {"RestrictPublicBuckets": False}},
        ),
        id="bucket-three-of-four",
    ),
    pytest.param("bucket-sse-s3", one("AWS::S3::Bucket", {}), id="bucket-encryption-unstated"),
    pytest.param("bucket-sse-s3", one("AWS::S3::Bucket", encryption("aws:kms")), id="bucket-kms"),
    pytest.param(
        "bucket-unversioned",
        one("AWS::S3::Bucket", {"VersioningConfiguration": {"Status": "Enabled"}}),
        id="bucket-versioned",
    ),
    pytest.param(
        "bucket-aborts-uploads",
        one("AWS::S3::Bucket", lifecycle(BUCKET_RULE)),
        id="bucket-uploads-kept",
    ),
    pytest.param(
        "bucket-aborts-uploads",
        one("AWS::S3::Bucket", lifecycle(aborting_after(7))),
        id="bucket-uploads-kept-7-days",
    ),
    pytest.param(
        "bucket-aborts-uploads",
        one("AWS::S3::Bucket", lifecycle(aborting_after(1) | {"Status": "Disabled"})),
        id="bucket-abort-rule-disabled",
    ),
    pytest.param(
        "queue-outlasts-readers",
        read_by({"Timeout": 30}, {"VisibilityTimeout": 179}),
        id="visibility-under-6x",
    ),
    pytest.param(
        "queue-outlasts-readers", read_by({"Timeout": 30}, {}), id="visibility-sqs-default"
    ),
    pytest.param(
        "queue-outlasts-readers",
        with_globals("Function", {"Timeout": 30}, read_by({}, {"VisibilityTimeout": 179})),
        id="visibility-under-6x-global-timeout",
    ),
    pytest.param(
        "queue-outlasts-readers",
        read_by({"Timeout": 30}, {"VisibilityTimeout": 180}, MaximumBatchingWindowInSeconds=2),
        id="visibility-without-the-window",
    ),
    pytest.param("queue-redrives", read_by({}, {}), id="queue-without-dlq"),
    pytest.param("queue-redrives", read_by({}, redrive(4)), id="dlq-after-4-receives"),
    pytest.param("queue-concurrency-cap", reading({}), id="queue-uncapped"),
    pytest.param("queue-concurrency-cap", reading({}, **capped(6)), id="queue-cap-6"),
    pytest.param(
        "queue-concurrency-cap",
        with_limit({"MinValue": 2}, reading({}, **capped(LIMIT))),
        id="queue-cap-a-deploy-can-raise",
    ),
    pytest.param(
        "reserved-covers-queues",
        reading({"ReservedConcurrentExecutions": 4}, **capped(5)),
        id="reserved-below-cap",
    ),
    pytest.param("reserved-covers-queues", reading({}, **capped(5)), id="reserved-none"),
    pytest.param(
        "reserved-covers-queues",
        with_limit({}, reading({"ReservedConcurrentExecutions": LIMIT}, **capped(5))),
        id="reserved-a-deploy-can-lower",
    ),
    pytest.param(
        "reserved-covers-queues",
        one(
            SAM_FUNCTION,
            {
                "ReservedConcurrentExecutions": 5,
                "Events": {"A": sqs("A", **capped(3)), "B": sqs("B", **capped(3))},
            },
        ),
        id="reserved-below-two-caps",
    ),
    pytest.param("tagged", one("AWS::SQS::Queue", {}), id="queue-untagged"),
    pytest.param(
        "tagged",
        with_globals("Function", {"Tags": {"team": "x"}}, one(SAM_FUNCTION, {})),
        id="function-untagged",
    ),
]

KEEPS = [
    pytest.param(
        "arm64",
        with_globals("Function", {"Architectures": ["arm64"]}, one(SAM_FUNCTION, {})),
        id="arm64-from-globals",
    ),
    pytest.param(
        "tagged",
        with_globals("Function", {"Tags": dict([PROJECT_TAG])}, one(SAM_FUNCTION, {"Tags": {}})),
        id="tags-merge-with-globals",
    ),
    pytest.param(
        "on-demand-table",
        one("AWS::DynamoDB::Table", {"BillingMode": "PAY_PER_REQUEST"}),
        id="table-on-demand",
    ),
    pytest.param("on-demand-table", one("AWS::Serverless::SimpleTable", {}), id="simple-table"),
    pytest.param(
        "bucket-lifecycle",
        one("AWS::S3::Bucket", {"LifecycleConfiguration": {"Rules": [BUCKET_RULE]}}),
        id="bucket-30-days",
    ),
    pytest.param(
        "bucket-not-public",
        one("AWS::S3::Bucket", {"PublicAccessBlockConfiguration": PUBLIC_BLOCK}),
        id="bucket-private",
    ),
    pytest.param("bucket-sse-s3", one("AWS::S3::Bucket", encryption("AES256")), id="bucket-sse-s3"),
    pytest.param(
        "bucket-aborts-uploads",
        one("AWS::S3::Bucket", lifecycle(aborting_after(1))),
        id="bucket-aborts-after-1-day",
    ),
    pytest.param(
        "queue-outlasts-readers",
        read_by({"Timeout": 30}, {"VisibilityTimeout": 182}, MaximumBatchingWindowInSeconds=2),
        id="visibility-6x-plus-the-window",
    ),
    pytest.param("queue-outlasts-readers", read_by({}, {}), id="sqs-and-lambda-defaults"),
    pytest.param("queue-outlasts-readers", one("AWS::SQS::Queue", {}), id="queue-nothing-reads"),
    pytest.param("queue-redrives", read_by({}, redrive(5)), id="dlq-after-5-receives"),
    pytest.param("queue-redrives", one("AWS::SQS::Queue", {}), id="the-dlq-itself"),
    pytest.param(
        "queue-concurrency-cap",
        with_limit({"MinValue": 2, "MaxValue": 5}, reading({}, **capped(LIMIT))),
        id="queue-cap-at-most-5",
    ),
    pytest.param(
        "reserved-covers-queues",
        with_limit(
            {"MinValue": 2}, reading({"ReservedConcurrentExecutions": LIMIT}, **capped(LIMIT))
        ),
        id="reserved-and-cap-one-parameter",
    ),
    pytest.param(
        "reserved-covers-queues",
        with_limit({"MinValue": 5}, reading({"ReservedConcurrentExecutions": LIMIT}, **capped(5))),
        id="reserved-at-least-the-cap",
    ),
]


@pytest.mark.parametrize(("rule_id", "template"), BREAKS)
def test_each_rule_names_the_resource_that_breaks_it(
    rule_id: str, template: dict[str, Any]
) -> None:
    assert broken(BY_ID[rule_id], template) == [f"Thing: {BY_ID[rule_id].says}"]


@pytest.mark.parametrize(("rule_id", "template"), KEEPS)
def test_each_rule_accepts_what_it_asks_for(rule_id: str, template: dict[str, Any]) -> None:
    assert broken(BY_ID[rule_id], template) == []


def test_a_failure_points_at_the_line_in_template_yaml() -> None:
    # Only the first log group's retention, IngestLogGroup's: the processor's stays at 7.
    text = TEMPLATE.read_text().replace("RetentionInDays: 7", "RetentionInDays: 14", 1)
    line = next(n for n, row in enumerate(text.splitlines(), 1) if row == "  IngestLogGroup:")

    assert broken(BY_ID["seven-day-logs"], load(text)) == [
        f"IngestLogGroup (line {line}): every log group keeps logs for 7 days"
    ]
