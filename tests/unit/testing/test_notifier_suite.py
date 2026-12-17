"""The notifier conformance suite catches a channel that breaks the contract."""

import pytest

pytest_plugins = ["pytester"]

BROKEN = """
from torca.plugins import CheckResult
from torca.testing.conformance.notifier import NotifierConformance


class Raising:
    def send(self, n):
        raise ConnectionRefusedError("FAKE endpoint down")

    def healthcheck(self):
        return CheckResult(ok=False)


class TestRaising(NotifierConformance):
    def make_notifier(self):
        return Raising()

    def make_failing_notifier(self):
        return Raising()

    def delivered(self):
        return []
"""


def test_suite_catches_raising_notifier(pytester: pytest.Pytester) -> None:
    pytester.makepyfile(BROKEN)
    result = pytester.runpytest()
    result.assert_outcomes(passed=4, failed=5)
    result.stdout.fnmatch_lines(["FAILED *test_failing_endpoint_returns_false?refused?*"])
