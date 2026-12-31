"""Fixtures of every unit test."""

from __future__ import annotations

from collections.abc import Iterator

import pytest

from torca import prefect_io


@pytest.fixture(autouse=True)
def _no_prefect_address_left_behind() -> Iterator[None]:
    """A command under test calls ``prefect_io.configure``, which stays for the whole process. A
    later test that then asked Prefect waited 30 s per call for a server that is not there."""
    yield
    prefect_io.reset()
