"""The notifier conformance suite, run against the ``ntfy`` channel with a mocked server."""

from collections.abc import Iterator
from email.header import decode_header, make_header
from typing import Any

import httpx
import pytest
import respx

from torca.notifiers.ntfy import NtfyNotifier
from torca.testing.conformance.notifier import NotifierConformance

URL = "http://127.0.0.1:8090"


class TestNtfyNotifier(NotifierConformance):
    """The endpoint is a respx router that records each accepted publication."""

    @pytest.fixture(autouse=True)
    def _server(self) -> Iterator[None]:
        with respx.mock(assert_all_called=False) as router:
            self.publish = router.post(f"{URL}/torca").respond(200, json={})
            self.health = router.get(f"{URL}/v1/health").respond(200, json={"healthy": True})
            yield

    def make_notifier(self) -> NtfyNotifier:
        return NtfyNotifier(NtfyNotifier.Config(url=URL, topic="torca", timeout_s=1))

    def make_failing_notifier(self) -> NtfyNotifier:
        for route in (self.publish, self.health):
            if self.failure == "http_500":
                route.respond(500)
            elif self.failure == "refused":
                route.mock(side_effect=httpx.ConnectError)
            else:
                route.mock(side_effect=httpx.ReadTimeout)
        return self.make_notifier()

    def delivered(self) -> list[dict[str, Any]]:
        return [
            {
                "title": str(make_header(decode_header(call.request.headers["Title"]))),
                "body": call.request.content.decode(),
            }
            for call in self.publish.calls
        ]
