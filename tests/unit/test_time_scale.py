"""``TORCA_TEST_TIME_SCALE`` stretches the slow tests' wait limits (CI sets 2)."""

import time

import pytest

from torca.testing.prefect_harness import TIME_SCALE_ENV, scaled, time_scale, wait_until


@pytest.mark.parametrize(
    ("value", "factor"),
    [(None, 1.0), ("2", 2.0), ("1.5", 1.5), ("0.5", 1.0), ("fast", 1.0), ("", 1.0)],
)
def test_time_scale_reads_the_env(
    monkeypatch: pytest.MonkeyPatch, value: str | None, factor: float
) -> None:
    if value is None:
        monkeypatch.delenv(TIME_SCALE_ENV, raising=False)
    else:
        monkeypatch.setenv(TIME_SCALE_ENV, value)
    assert time_scale() == factor
    assert scaled(10) == 10 * factor


def test_wait_until_waits_the_scaled_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(TIME_SCALE_ENV, "3")
    started = time.monotonic()
    with pytest.raises(TimeoutError, match=r"timed out after 0\.6 s"):
        wait_until(lambda: False, timeout=0.2, interval=0.05)
    assert time.monotonic() - started >= 0.6


@pytest.mark.timeout(7)
def test_own_time_limit_is_scaled(request: pytest.FixtureRequest) -> None:
    """The root conftest stretched this test's limit when the session started."""
    limit = request.node.get_closest_marker("timeout")
    assert limit is not None
    assert limit.args[0] == pytest.approx(7 * time_scale())
