"""A TCP proxy that a chaos test can cut, to partition one process from a server (SPEC §12.2 C2).

:class:`TcpProxy` listens on ``127.0.0.1:<free port>`` and forwards every connection to
``target_host:target_port``. :meth:`TcpProxy.block` cuts it: the listening socket is closed, so
new connections are refused, and every open connection is reset. :meth:`TcpProxy.unblock` listens
again on the same port. One proxy per worker, with the worker's ``host.toml`` ``[bridge] api_url``
pointing through it (:meth:`TcpProxy.url_for`), partitions that worker from Prefect alone::

    with TcpProxy.for_url("http://127.0.0.1:4210/api") as proxy:
        api_url = proxy.url_for("http://127.0.0.1:4210/api")  # http://127.0.0.1:<port>/api
        ...
        proxy.block()
        ...
        proxy.unblock()

The proxy runs in threads of the test process: one accepts, one per connection copies bytes.
"""

from __future__ import annotations

import contextlib
import select
import socket
import struct
import threading
from types import TracebackType
from typing import Self
from urllib.parse import urlsplit, urlunsplit

from torca.testing.prefect_harness import free_port

__all__ = ["TcpProxy"]

_LISTEN_HOST = "127.0.0.1"
_CHUNK = 65536
_POLL_S = 0.2
_CONNECT_TIMEOUT_S = 5.0


def _reset(sock: socket.socket) -> None:
    """Close ``sock`` with a TCP reset (``SO_LINGER`` 0), so the peer sees the cut at once."""
    with contextlib.suppress(OSError):
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    with contextlib.suppress(OSError):
        sock.close()


class TcpProxy:
    """Forwards ``127.0.0.1:<port>`` to ``target_host:target_port`` until :meth:`block`."""

    def __init__(self, target_host: str, target_port: int) -> None:
        self.target_host = target_host
        self.target_port = target_port
        self.host = _LISTEN_HOST
        self.port = free_port()
        self._lock = threading.Lock()
        self._listener: socket.socket | None = None
        self._accept_thread: threading.Thread | None = None
        self._pairs: set[tuple[socket.socket, socket.socket]] = set()
        self._blocked = False
        self._closed = False
        self.connections = 0
        """Connections forwarded so far (a test can check that traffic went through)."""
        self.refused = 0
        """Connections accepted while blocked and reset at once (a race with :meth:`block`)."""
        self._listen()

    @classmethod
    def for_url(cls, url: str) -> Self:
        """A proxy to the host and port of ``url`` (``http://`` and ``https://`` only)."""
        parts = urlsplit(url)
        if parts.hostname is None:
            raise ValueError(f"no host in {url!r}")
        port = parts.port or {"http": 80, "https": 443}.get(parts.scheme)
        if port is None:
            raise ValueError(f"no port in {url!r}")
        return cls(parts.hostname, port)

    # ---------------------------------------------------------------------------------- public

    @property
    def address(self) -> tuple[str, int]:
        return self.host, self.port

    @property
    def blocked(self) -> bool:
        return self._blocked

    def url_for(self, url: str) -> str:
        """``url`` with its host and port replaced by the proxy's."""
        parts = urlsplit(url)
        netloc = f"{self.host}:{self.port}"
        if parts.username or parts.password:
            netloc = f"{parts.netloc.rsplit('@', 1)[0]}@{netloc}"
        return urlunsplit(parts._replace(netloc=netloc))

    def block(self) -> None:
        """Refuse new connections and reset every open one."""
        with self._lock:
            self._blocked = True
            listener, self._listener = self._listener, None
            pairs, self._pairs = self._pairs, set()
        if listener is not None:
            with contextlib.suppress(OSError):
                listener.close()
        for client, upstream in pairs:
            _reset(client)
            _reset(upstream)
        self._join_accept()

    def unblock(self) -> None:
        """Listen again on the same port."""
        with self._lock:
            if self._closed:
                raise RuntimeError("the proxy is closed")
            if not self._blocked:
                return
            self._blocked = False
        self._listen()

    def close(self) -> None:
        """Stop for good (as :meth:`block`, and :meth:`unblock` is no longer allowed)."""
        self._closed = True
        self.block()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def __repr__(self) -> str:
        state = "blocked" if self._blocked else "open"
        return (
            f"TcpProxy({self.host}:{self.port} -> {self.target_host}:{self.target_port}, {state})"
        )

    # -------------------------------------------------------------------------------- internals

    def _listen(self) -> None:
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            listener.bind((self.host, self.port))
        except OSError:
            listener.close()
            raise
        listener.listen(64)
        listener.settimeout(_POLL_S)
        with self._lock:
            self._listener = listener
        thread = threading.Thread(
            target=self._accept_loop, args=(listener,), name=f"tcp-proxy-{self.port}", daemon=True
        )
        self._accept_thread = thread
        thread.start()

    def _join_accept(self) -> None:
        thread, self._accept_thread = self._accept_thread, None
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=5)

    def _accept_loop(self, listener: socket.socket) -> None:
        while True:
            with self._lock:
                if self._listener is not listener:
                    return
            try:
                client, _ = listener.accept()
            except TimeoutError:
                continue
            except OSError:
                return  # closed by block()
            self._open(client)

    def _open(self, client: socket.socket) -> None:
        if self._blocked:
            self.refused += 1
            _reset(client)
            return
        try:
            upstream = socket.create_connection(
                (self.target_host, self.target_port), timeout=_CONNECT_TIMEOUT_S
            )
        except OSError:
            _reset(client)
            return
        client.settimeout(None)
        upstream.settimeout(None)
        pair = (client, upstream)
        with self._lock:
            if self._blocked:
                stale = True
            else:
                stale = False
                self._pairs.add(pair)
                self.connections += 1
        if stale:
            _reset(client)
            _reset(upstream)
            return
        threading.Thread(
            target=self._pump, args=(pair,), name=f"tcp-proxy-{self.port}-pump", daemon=True
        ).start()

    def _pump(self, pair: tuple[socket.socket, socket.socket]) -> None:
        """Copy bytes both ways until one side closes, then close both."""
        client, upstream = pair
        peer = {client: upstream, upstream: client}
        open_reads = {client, upstream}
        try:
            while open_reads:
                with self._lock:
                    if pair not in self._pairs:
                        return  # block() reset both sockets
                try:
                    ready, _, _ = select.select(list(open_reads), [], [], _POLL_S)
                except (OSError, ValueError):
                    return
                for sock in ready:
                    try:
                        data = sock.recv(_CHUNK)
                    except OSError:
                        return
                    if not data:
                        # Half-close: pass the end of stream on, keep reading the other way.
                        open_reads.discard(sock)
                        with contextlib.suppress(OSError):
                            peer[sock].shutdown(socket.SHUT_WR)
                        continue
                    try:
                        peer[sock].sendall(data)
                    except OSError:
                        return
        finally:
            with self._lock:
                owned = pair in self._pairs
                self._pairs.discard(pair)
            if owned:
                for sock in pair:
                    with contextlib.suppress(OSError):
                        sock.close()
