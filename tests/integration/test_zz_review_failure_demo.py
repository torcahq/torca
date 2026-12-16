"""Reviewer check for M1-E2-S4: a failing integration test must upload server and worker logs. Removed again."""

from torca.testing.prefect_harness import PrefectServer


def test_deliberate_failure(prefect_server: PrefectServer) -> None:
    assert prefect_server is None, "deliberate failure: CI must upload this module's logs"
