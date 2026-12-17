"""The notifier program behind a ``command`` channel, checked with torca's notifier suite."""

import json
import socket
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest
from torca.notifiers.command import CommandNotifier
from torca.testing.conformance import NotifierConformance

NOTIFY = Path(__file__).resolve().parents[1] / "notify.py"


class _Webhook(BaseHTTPRequestHandler):
    """``/ok`` takes a message, ``/http_500`` refuses it, ``/timeout`` does not answer in time."""

    def do_POST(self):
        payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if self.path == "/timeout":
            self.server.release.wait(30)
            return
        if self.path == "/ok":
            self.server.received.append(payload)
        self.send_response(200 if self.path == "/ok" else 500)
        self.end_headers()

    def log_message(self, *args):
        pass


class TestCommandChannel(NotifierConformance):
    @pytest.fixture(autouse=True)
    def _webhook(self):
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), _Webhook)
        self.server.received = []
        self.server.release = threading.Event()
        thread = threading.Thread(target=self.server.serve_forever)
        thread.start()
        yield
        self.server.release.set()
        self.server.shutdown()
        self.server.server_close()
        thread.join()

    def _channel(self, url):
        # What `argv` of the channel in torca.toml holds (see the README).
        return CommandNotifier([sys.executable, str(NOTIFY), "--url", url, "--timeout", "2"])

    def make_notifier(self):
        return self._channel(f"http://127.0.0.1:{self.server.server_port}/ok")

    def make_failing_notifier(self):
        if self.failure != "refused":
            return self._channel(f"http://127.0.0.1:{self.server.server_port}/{self.failure}")
        with socket.socket() as unused:
            unused.bind(("127.0.0.1", 0))
            port = unused.getsockname()[1]
        return self._channel(f"http://127.0.0.1:{port}/ok")

    def delivered(self):
        return self.server.received
