"""Every AWS client is made in clients.py and retries the same way (WG-16 to WG-20).

docs/reliability.md explains the policy, and why boto3 and SQS do all the waiting.
"""

import ast
import inspect
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from webhook_gateway.common import clients

SRC = Path(clients.__file__).resolve().parents[1]  # src/webhook_gateway
MAKERS = [
    function
    for name, function in inspect.getmembers(clients, inspect.isfunction)
    if name.startswith("make_")
]

# How long each client waits for an answer: 1 s, except the poller, which waits out its
# long poll first.
READ_TIMEOUTS = {"make_sqs_poller": clients.POLL_SECONDS + 1}

# Command-line tools run on a laptop, not in a function, so they may wait (the replay
# tool paces its sends) and use the dev dependencies. Everything else is code a function
# can run.
TOOLS = {"local", "replay", "synthetic"}
# Packages that only the dev dependencies bring: Lambda's bundle doesn't have them.
DEV_ONLY = {"cfnlint", "moto"}


def modules() -> dict[str, ast.Module]:
    """Every module in src/webhook_gateway, parsed, by its path from there."""
    return {
        path.relative_to(SRC).as_posix(): ast.parse(path.read_text()) for path in SRC.rglob("*.py")
    }


def imports(module: ast.Module) -> set[str]:
    """The top-level packages `module` imports, TYPE_CHECKING blocks included."""
    found = set()
    for node in ast.walk(module):
        if isinstance(node, ast.Import):
            found |= {alias.name.partition(".")[0] for alias in node.names}
        elif isinstance(node, ast.ImportFrom) and node.module:
            found.add(node.module.partition(".")[0])
    return found


@pytest.mark.parametrize("make_client", MAKERS, ids=lambda make_client: make_client.__name__)
def test_each_client_retries_in_standard_mode_and_gives_up_on_a_slow_attempt(
    aws: None, make_client: Callable[[], Any]
) -> None:
    config = make_client().meta.config

    # Config(retries={"max_attempts": 3}) would mean three *retries*: four attempts.
    assert config.retries == {"mode": "standard", "total_max_attempts": 3}
    # botocore's defaults are 60 s each: longer than either function is allowed to run.
    assert config.connect_timeout == 0.5
    assert config.read_timeout == READ_TIMEOUTS.get(make_client.__name__, 1)


def test_only_clients_py_imports_boto3_so_every_client_has_the_policy() -> None:
    importers = [path for path, module in modules().items() if "boto3" in imports(module)]

    assert importers == ["common/clients.py"]


def test_only_tools_import_the_dev_dependencies_which_lambda_doesnt_have() -> None:
    importers = {path for path, module in modules().items() if DEV_ONLY & imports(module)}

    assert importers  # the local gateway does
    assert {path.partition("/")[0] for path in importers} <= TOOLS


def test_no_function_sleeps_boto3_waits_between_attempts_and_sqs_between_receives() -> None:
    sleeps = [
        f"{path}:{node.lineno}"
        for path, module in modules().items()
        if path.partition("/")[0] not in TOOLS
        for node in ast.walk(module)
        if isinstance(node, ast.Call) and ast.unparse(node.func).rpartition(".")[2] == "sleep"
    ]

    assert sleeps == []
