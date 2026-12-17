"""``GET /metrics`` on the gateway: the text of ``torca metrics`` behind a host token.

Any host token is accepted (``docs/metrics.md``). The text is cached for :data:`METRICS_CACHE_S`
seconds, so that frequent scrapes do not read the store and the Prefect API each time.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable

from starlette.concurrency import run_in_threadpool
from starlette.requests import Request
from starlette.responses import Response

from torca import metrics
from torca.config.schema import TorcaConfig
from torca.store import Store

__all__ = ["CONTENT_TYPE", "METRICS_CACHE_S", "metrics_endpoint", "metrics_text"]

METRICS_CACHE_S = 15.0
CONTENT_TYPE = "text/plain; version=0.0.4"

log = logging.getLogger("torca.gateway")


def metrics_text(cfg: TorcaConfig, store: Store, prefect: metrics.MetricsPort) -> Callable[[], str]:
    """A function that collects and renders the metrics of this installation."""

    def text() -> str:
        return metrics.render(metrics.collect(cfg, store, prefect))

    return text


def metrics_endpoint(
    authorize: Callable[[Request], Awaitable[str | None]],
    source: Callable[[], str] | None,
    *,
    clock: Callable[[], float] = time.monotonic,
) -> Callable[[Request], Awaitable[Response]]:
    """The ``/metrics`` handler.

    ``authorize`` returns the host of the request's token, or None. ``source`` gives the metrics
    text (:func:`metrics_text`); without one, a request with a valid token gets a 404.
    """
    lock = asyncio.Lock()  # scrapes that arrive together share one collection
    cached: tuple[str, float] | None = None

    async def current(collect: Callable[[], str]) -> str:
        nonlocal cached
        async with lock:
            if cached is None or clock() >= cached[1]:
                # SQLite and the Prefect client block: off the event loop.
                text = await run_in_threadpool(collect)
                cached = (text, clock() + METRICS_CACHE_S)
            return cached[0]

    async def endpoint(request: Request) -> Response:
        host = await authorize(request)
        if host is None:
            response = Response(status_code=401, headers={"WWW-Authenticate": "Bearer"})
        elif source is None:
            response = Response(status_code=404)
        else:
            # Set as a header: `media_type` would append a charset.
            response = Response(await current(source), headers={"Content-Type": CONTENT_TYPE})
        log.info(
            "%s %s %d host=%s",
            request.method,
            request.url.path,
            response.status_code,
            host or "-",
        )
        return response

    return endpoint
