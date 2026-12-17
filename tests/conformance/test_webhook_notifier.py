"""The notifier conformance suite, run against the ``webhook`` channel."""

import json
from collections.abc import Iterator
from typing import Any

import httpx
import pytest
import respx

from torca.notifiers.webhook import WebhookNotifier
from torca.testing.conformance.notifier import NotifierConformance

_URL = "http://127.0.0.1:4210/notify"


class TestWebhookNotifier(NotifierConformance):
    """The endpoint is a mocked HTTP route."""

    @pytest.fixture(autouse=True)
    def _endpoint(self) -> Iterator[None]:
        with respx.mock(assert_all_called=False) as router:
            self.route = router.post(_URL).respond(204)
            yield

    def make_notifier(self) -> WebhookNotifier:
        return WebhookNotifier(WebhookNotifier.Config(url=_URL, timeout_s=1))

    def make_failing_notifier(self) -> WebhookNotifier:
        if self.failure == "http_500":
            self.route.respond(500)
        else:
            errors = {"refused": httpx.ConnectError, "timeout": httpx.ReadTimeout}
            self.route.mock(side_effect=errors[self.failure])
        return self.make_notifier()

    def delivered(self) -> list[dict[str, Any]]:
        return [json.loads(call.request.content) for call in self.route.calls]
