"""Guards for the project scaffold set up in WG-03."""

import importlib
import re
import subprocess
import sys
import tomllib
from pathlib import Path
from typing import Any

import pytest
from packaging.requirements import Requirement
from packaging.specifiers import SpecifierSet

ROOT = Path(__file__).resolve().parents[1]
SUBPACKAGES = ["providers", "ingest", "processor", "replay", "common"]


def _pyproject() -> dict[str, Any]:
    return tomllib.loads((ROOT / "pyproject.toml").read_text())


@pytest.mark.parametrize("name", SUBPACKAGES)
def test_subpackage_is_importable(name: str) -> None:
    importlib.import_module(f"webhook_gateway.{name}")


def test_python_version_is_pinned_consistently() -> None:
    pinned = (ROOT / ".python-version").read_text().strip()
    running = f"{sys.version_info.major}.{sys.version_info.minor}"
    allowed = SpecifierSet(_pyproject()["project"]["requires-python"])

    assert running == pinned, f"venv runs {running}, .python-version says {pinned}"
    assert f"{pinned}.0" in allowed, f"requires-python {allowed} excludes {pinned}"


def test_boto3_is_not_a_runtime_dependency() -> None:
    runtime = {Requirement(dep).name.lower() for dep in _pyproject()["project"]["dependencies"]}
    assert not runtime & {"boto3", "botocore"}, "the Lambda runtime already ships boto3"


# Anything shaped like an email address. The public repo holds no real one (design note
# section 10), so examples are at example.com, which is reserved for them.
EMAIL = re.compile(r"[\w.+-]+@([\w-]+(?:\.[\w-]+)+)")


def in_the_repo() -> list[Path]:
    """Every file git tracks, and every new one it would: whatever isn't ignored."""
    listed = subprocess.run(
        ["git", "ls-files", "--cached", "--others", "--exclude-standard"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
    ).stdout.splitlines()
    return [ROOT / name for name in listed if (ROOT / name).is_file()]


def test_no_file_in_the_repo_holds_a_real_email_address() -> None:
    found = [
        f"{path.relative_to(ROOT)}: {match.group()}"
        for path in in_the_repo()
        for match in EMAIL.finditer(path.read_text(errors="ignore"))
        if match.group(1) != "example.com"
    ]

    assert found == []
