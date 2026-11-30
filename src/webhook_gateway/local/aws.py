"""moto's in-memory AWS, for tests and local runs, where nothing can reach a real account."""

import os
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Final
from unittest.mock import patch

from moto import mock_aws

REGION: Final = "eu-west-2"  # design note section 13
# mock_aws() puts fake keys in place of any real ones, but leaves these alone. Each could
# point a client at a real account, or somewhere other than moto.
UNSET = ("AWS_PROFILE", "AWS_SESSION_TOKEN", "AWS_ENDPOINT_URL")


@contextmanager
def offline() -> Iterator[None]:
    """moto's AWS until the block ends, and then the environment as it was."""
    with patch.dict(os.environ, {"AWS_DEFAULT_REGION": REGION}), mock_aws():
        for name in UNSET:
            os.environ.pop(name, None)
        yield
