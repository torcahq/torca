"""The notifier conformance suite, run against the ``slack`` channel with a mocked webhook."""

import json
from collections.abc import Iterator
from typing import Any

import httpx
import pytest
import respx

from torca.notifiers.slack import SlackNotifier
from torca.plugins import SecretResolver
from torca.testing.conformance.notifier import NotifierConformance

_URL = "https://hooks.example.org/services/FAKE/FAKE/FAKE"


class TestSlackNotifier(NotifierConformance):
    """The endpoint is a ``respx`` route."""

    @pytest.fixture(autouse=True)
    def _webhook(self) -> Iterator[None]:
        with respx.mock(assert_all_called=False) as router:
            self.route = router.post(_URL).respond(200, text="ok")
            yield

    def make_notifier(self) -> SlackNotifier:
        return SlackNotifier(
            SlackNotifier.Config(webhook_url="env:SLACK_WEBHOOK_URL"),
            resolver=SecretResolver(environ={"SLACK_WEBHOOK_URL": _URL}),
        )

    def make_failing_notifier(self) -> SlackNotifier:
        if self.failure == "refused":
            self.route.mock(side_effect=httpx.ConnectError)
        elif self.failure == "timeout":
            self.route.mock(side_effect=httpx.ReadTimeout)
        else:
            self.route.respond(500)
        return self.make_notifier()

    def delivered(self) -> list[dict[str, Any]]:
        return [json.loads(call.request.content) for call in self.route.calls]
