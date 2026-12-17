"""Git smart HTTP for torca repos behind the gateway's token check (``docs/gateway-git.md``).

``/git/<name>.git/info/refs?service=git-upload-pack|git-receive-pack`` (GET) and
``/git/<name>.git/git-upload-pack|git-receive-pack`` (POST) run ``git http-backend`` as a CGI
subprocess on one entry of the repos folder; request and response bodies are streamed. The rules
are those of ``torca repos serve`` (:mod:`torca.codestore_serve`): only fetch and push, only an
existing ``<root>/<name>.git``, and the entry's ``pre-receive`` hook limits the refs a push may
update. Anything else is a 404; a missing or wrong token is a 401.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import re
from collections.abc import AsyncIterator, Awaitable, Callable
from pathlib import Path

from starlette.datastructures import Headers
from starlette.requests import ClientDisconnect, Request
from starlette.responses import Response, StreamingResponse
from starlette.routing import Route
from starlette.types import Receive, Scope, Send

from torca.codestore_serve import Refused, git_environment, resolve_entry

__all__ = ["PATH", "route"]

PATH = "/git/{repo}/{rest:path}"
"""The route; ``repo`` is ``<name>.git``."""

_SERVICES = frozenset({"git-upload-pack", "git-receive-pack"})
_GIT_PROTOCOL = re.compile(r"^version=[0-9]+$")
_ENCODINGS = frozenset({"gzip", "x-gzip"})
_MAX_HEADER_BYTES = 64 * 1024
_CHUNK = 64 * 1024
_STDERR_SHOWN = 2000

Authorize = Callable[[Headers], Awaitable[str | None]]
"""Maps request headers to the host of their bearer token, or None."""

log = logging.getLogger("torca.gateway")


def _not_found() -> Response:
    return Response(status_code=404)


def _service(request: Request, rest: str) -> str | None:
    """The git service ``request`` asks for, or None if it is not a smart HTTP request."""
    if rest == "info/refs":
        if request.method != "GET":
            return None
        service = request.query_params.getlist("service")
        return service[0] if len(service) == 1 and service[0] in _SERVICES else None
    if rest in _SERVICES and request.method == "POST":
        return rest
    return None


def _cgi_env(request: Request, root: Path, name: str, rest: str, host: str) -> dict[str, str]:
    env = git_environment(os.environ)
    env.pop("GIT_PROTOCOL", None)  # the client's protocol comes from its Git-Protocol header
    env.update(
        GIT_PROJECT_ROOT=str(root),
        GIT_HTTP_EXPORT_ALL="1",
        REMOTE_USER=host,
        PATH_INFO=f"/{name}.git/{rest}",
        REQUEST_METHOD=request.method,
        QUERY_STRING=request.url.query,
        CONTENT_TYPE=request.headers.get("content-type", ""),
        GATEWAY_INTERFACE="CGI/1.1",
        SERVER_PROTOCOL="HTTP/1.1",
    )
    length = request.headers.get("content-length")
    if length is not None and length.isdigit():
        env["CONTENT_LENGTH"] = length
    encoding = request.headers.get("content-encoding", "").strip().lower()
    if encoding in _ENCODINGS:
        env["HTTP_CONTENT_ENCODING"] = encoding  # http-backend inflates the body itself
    protocol = request.headers.get("git-protocol", "")
    if _GIT_PROTOCOL.fullmatch(protocol):
        env["HTTP_GIT_PROTOCOL"] = protocol
    return env


async def _feed(request: Request, stdin: asyncio.StreamWriter) -> None:
    """Copy the request body to ``stdin``, unchanged (a gzip body stays gzip), then close it."""
    try:
        async for chunk in request.stream():
            if chunk:
                stdin.write(chunk)
                await stdin.drain()
    except (ClientDisconnect, ConnectionError):
        pass
    finally:
        stdin.close()
        with contextlib.suppress(ConnectionError):
            await stdin.wait_closed()


async def _read_headers(stdout: asyncio.StreamReader) -> tuple[int, list[tuple[str, str]], bytes]:
    """The status, the headers and the first body bytes of a CGI response."""
    data = b""
    while True:
        for separator in (b"\r\n\r\n", b"\n\n"):
            head, found, rest = data.partition(separator)
            if found:
                return (*_parse_headers(head), rest)
        if len(data) > _MAX_HEADER_BYTES:
            raise ValueError("CGI headers too long")
        chunk = await stdout.read(_CHUNK)
        if not chunk:
            raise ValueError("CGI response ended before its headers")
        data += chunk


def _parse_headers(head: bytes) -> tuple[int, list[tuple[str, str]]]:
    status = 200
    headers: list[tuple[str, str]] = []
    for line in head.decode("latin-1").splitlines():
        key, sep, value = line.partition(":")
        if not sep:
            continue
        key, value = key.strip(), value.strip()
        if key.lower() == "status":
            status = int(value.split()[0])
        else:
            headers.append((key, value))
    return status, headers


class _CGIResponse(StreamingResponse):
    """A streaming response that leaves ``receive`` to the request body.

    git's receive-pack answers with headers before it has read the whole pack; Starlette's
    :class:`StreamingResponse` would then read ``receive`` to watch for a disconnect and drop the
    rest of the body (ASGI spec < 2.4). Here only :func:`_feed` reads ``receive``; a disconnect
    ends it with :class:`ClientDisconnect` and a failed send ends the response.
    """

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        try:
            await self.stream_response(send)
        except OSError:
            raise ClientDisconnect() from None


async def _stop(process: asyncio.subprocess.Process) -> None:
    if process.returncode is None:
        with contextlib.suppress(ProcessLookupError):
            process.kill()
    await process.wait()


async def _drain_stderr(stderr: asyncio.StreamReader, name: str) -> None:
    text = (await stderr.read()).decode("utf-8", "replace").strip()
    if text:
        log.warning("git http-backend on %s: %s", name, text[:_STDERR_SHOWN])


async def _backend(request: Request, root: Path, name: str, rest: str, host: str) -> Response:
    process = await asyncio.create_subprocess_exec(
        "git",
        "-c",
        "http.receivepack=true",
        "-c",
        "http.uploadpack=true",
        "http-backend",
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=_cgi_env(request, root, name, rest, host),
    )
    if (
        process.stdin is None or process.stdout is None or process.stderr is None
    ):  # pragma: no cover
        raise RuntimeError("git http-backend has no pipes")
    feeder = asyncio.create_task(_feed(request, process.stdin))
    errors = asyncio.create_task(_drain_stderr(process.stderr, name))
    stdout = process.stdout
    try:
        status, headers, first = await _read_headers(stdout)
    except (ValueError, ConnectionError) as error:
        feeder.cancel()
        await _stop(process)
        await asyncio.gather(feeder, errors, return_exceptions=True)
        log.warning("git http-backend on %s: %s", name, error)
        return Response(status_code=502)

    async def body() -> AsyncIterator[bytes]:
        try:
            if first:
                yield first
            while chunk := await stdout.read(_CHUNK):
                yield chunk
            await feeder
        finally:
            feeder.cancel()
            await _stop(process)
            await asyncio.gather(feeder, errors, return_exceptions=True)

    response = _CGIResponse(body(), status_code=status)
    for key, value in headers:
        response.headers.append(key, value)
    return response


def route(repos_root: Path, authorize: Authorize) -> Route:
    """The ``/git/...`` route serving the entries of ``repos_root`` to hosts ``authorize`` accepts.

    Every valid host token may reach every entry (no per-host allow list yet).
    """

    async def serve(request: Request) -> Response:
        path = request.url.path
        host = await authorize(request.headers)
        if host is None:
            log.info("%s %s 401 host=-", request.method, path)
            return Response(status_code=401, headers={"WWW-Authenticate": "Bearer"})
        repo: str = request.path_params["repo"]
        rest: str = request.path_params["rest"]
        service = _service(request, rest)
        entry: Path | None = None
        if service is not None and repo.endswith(".git"):
            try:
                entry = await asyncio.to_thread(resolve_entry, repos_root, repo[: -len(".git")])
            except Refused:
                entry = None
        if entry is None:
            log.info("%s %s 404 host=%s", request.method, path, host)
            return _not_found()
        response = await _backend(
            request, entry.parent, entry.name.removesuffix(".git"), rest, host
        )
        log.info("%s %s %d host=%s", request.method, path, response.status_code, host)
        return response

    # Every method reaches ``serve``, so anything but fetch and push is a 404, not a 405.
    return Route(PATH, serve, methods=["GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"])
