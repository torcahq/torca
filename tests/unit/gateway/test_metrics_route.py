"""``GET /metrics`` on the gateway: the token check, the text and the 15 s cache."""

import logging
from collections.abc import Iterable
from datetime import UTC, datetime
from pathlib import Path

import pytest
from starlette.testclient import TestClient

from torca.config.schema import TorcaConfig
from torca.contracts.hostreport import HostReport
from torca.contracts.pauses import PausesEnvelope
from torca.gateway import tokens
from torca.gateway.app import create_app, store_verifier
from torca.gateway.metrics_route import METRICS_CACHE_S, metrics_text
from torca.prefect_io import PrefectError, RunInfo, StateType
from torca.store import DB_NAME, Store

UPSTREAM = "http://127.0.0.1:9/api"  # never called: /metrics is not forwarded


class DownPrefect:
    """A Prefect server that cannot be reached; counts the collections."""

    def __init__(self) -> None:
        self.reads = 0

    def find_runs(
        self,
        tags: Iterable[str],
        states: Iterable[StateType] | None = None,
        *,
        limit: int = 0,
    ) -> list[RunInfo]:
        self.reads += 1
        raise PrefectError("unreachable")

    def read_pauses(self) -> PausesEnvelope:
        raise PrefectError("unreachable")

    def read_host_reports(self) -> dict[str, HostReport]:
        raise PrefectError("unreachable")


class Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def store(tmp_path: Path) -> Store:
    return Store(tmp_path / DB_NAME, clock=lambda: datetime(2026, 1, 1, tzinfo=UTC))


@pytest.fixture
def token(store: Store) -> str:
    return tokens.issue(store, "scraper-test", "cli:octo-maintainer")[0]


@pytest.fixture
def prefect() -> DownPrefect:
    return DownPrefect()


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def client(store: Store, prefect: DownPrefect, clock: Clock) -> TestClient:
    cfg = TorcaConfig.model_validate({"bridge": {"installation": "test"}})
    app = create_app(
        store_verifier(store),
        UPSTREAM,
        clock=clock,
        metrics=metrics_text(cfg, store, prefect),
    )
    return TestClient(app)


def _auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def test_metrics_need_token(
    client: TestClient, token: str, prefect: DownPrefect, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger="torca.gateway")
    for headers in ({}, _auth("torca_h_wrong"), {"Authorization": f"Basic {token}"}):
        response = client.get("/metrics", headers=headers)
        assert response.status_code == 401, headers
        assert response.content == b""
        assert response.headers["www-authenticate"] == "Bearer"
    assert prefect.reads == 0
    assert client.get("/metrics", headers=_auth(token)).status_code == 200
    assert "GET /metrics 401 host=-" in caplog.text
    assert "GET /metrics 200 host=scraper-test" in caplog.text
    assert token not in caplog.text


def test_metrics_text(client: TestClient, token: str) -> None:
    response = client.get("/metrics", headers=_auth(token))
    assert response.status_code == 200
    assert response.headers["content-type"] == "text/plain; version=0.0.4"
    assert "# TYPE torca_info gauge\n" in response.text
    assert 'torca_up{component="prefect"} 0\n' in response.text


def test_cached_15s(client: TestClient, token: str, prefect: DownPrefect, clock: Clock) -> None:
    first = client.get("/metrics", headers=_auth(token)).text
    clock.now += METRICS_CACHE_S - 0.1
    assert client.get("/metrics", headers=_auth(token)).text == first
    assert prefect.reads == 1
    clock.now += 0.1
    client.get("/metrics", headers=_auth(token))
    assert prefect.reads == 2


def test_no_metrics_source(store: Store, token: str) -> None:
    client = TestClient(create_app(store_verifier(store), UPSTREAM))
    assert client.get("/metrics").status_code == 401
    assert client.get("/metrics", headers=_auth(token)).status_code == 404
