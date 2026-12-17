"""The TCP proxy of the chaos tests (``torca.testing.net_proxy``)."""

from __future__ import annotations

import contextlib
import socket
import threading
from collections.abc import Iterator

import pytest

from torca.testing.net_proxy import TcpProxy


@pytest.fixture
def echo_server() -> Iterator[int]:
    """A TCP server on 127.0.0.1 that echoes every connection; yields its port."""
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.bind(("127.0.0.1", 0))
    server.listen(16)
    server.settimeout(0.2)
    stop = threading.Event()

    def echo(conn: socket.socket) -> None:
        with conn, contextlib.suppress(OSError):  # the proxy may reset the connection
            while data := conn.recv(4096):
                conn.sendall(data)

    def serve() -> None:
        while not stop.is_set():
            try:
                conn, _ = server.accept()
            except TimeoutError:
                continue
            except OSError:
                return
            threading.Thread(target=echo, args=(conn,), daemon=True).start()

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    try:
        yield int(server.getsockname()[1])
    finally:
        stop.set()
        thread.join(timeout=5)
        server.close()


def _roundtrip(proxy: TcpProxy, payload: bytes = b"hello") -> bytes:
    with socket.create_connection(proxy.address, timeout=5) as conn:
        conn.sendall(payload)
        return conn.recv(4096)


def test_forwards_until_blocked_and_again_after_unblock(echo_server: int) -> None:
    with TcpProxy("127.0.0.1", echo_server) as proxy:
        assert _roundtrip(proxy) == b"hello"
        proxy.block()
        assert proxy.blocked
        with pytest.raises(ConnectionRefusedError):
            socket.create_connection(proxy.address, timeout=5)
        proxy.unblock()
        assert _roundtrip(proxy, b"again") == b"again"
        assert proxy.connections == 2


def test_block_closes_open_connections(echo_server: int) -> None:
    with TcpProxy("127.0.0.1", echo_server) as proxy:
        conn = socket.create_connection(proxy.address, timeout=5)
        with conn:
            conn.sendall(b"one")
            assert conn.recv(4096) == b"one"
            proxy.block()
            # The proxy reset the connection: the peer sees a reset (or an end of stream).
            try:
                conn.sendall(b"two")
                got = conn.recv(4096)
            except ConnectionError:
                got = b""
            assert got == b""


def test_url_for_and_for_url(echo_server: int) -> None:
    with TcpProxy.for_url(f"http://127.0.0.1:{echo_server}/api") as proxy:
        assert (proxy.target_host, proxy.target_port) == ("127.0.0.1", echo_server)
        assert proxy.url_for(f"http://127.0.0.1:{echo_server}/api") == (
            f"http://127.0.0.1:{proxy.port}/api"
        )


def test_closed_proxy_cannot_unblock(echo_server: int) -> None:
    proxy = TcpProxy("127.0.0.1", echo_server)
    proxy.close()
    with pytest.raises(RuntimeError):
        proxy.unblock()
