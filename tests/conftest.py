"""Shared pytest fixtures."""

from __future__ import annotations

from collections.abc import Iterator

import pytest
from prefect.testing.utilities import prefect_test_harness


@pytest.fixture(scope="session")
def prefect_harness() -> Iterator[None]:
    """Share one ephemeral Prefect test server across the test session."""
    with prefect_test_harness():
        yield
