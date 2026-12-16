import io

from torca.notifiers.stdout import StdoutNotifier
from torca.plugins import Notification, Notifier


def test_stdout_writes_notice() -> None:
    buf = io.StringIO()
    n = Notification(
        kind="auth_expired",
        severity="error",
        title="Log in again",
        body_md="run claude login",
        links={"run": "http://127.0.0.1/r"},
        dedup_key="k",
    )
    notifier = StdoutNotifier(buf)
    assert isinstance(notifier, Notifier)
    assert notifier.send(n) is True
    out = buf.getvalue()
    assert "ERROR auth_expired: Log in again" in out
    assert "run claude login" in out
    assert "http://127.0.0.1/r" in out
    assert notifier.healthcheck().ok


def test_stdout_closed_stream_returns_false() -> None:
    buf = io.StringIO()
    buf.close()
    n = Notification(kind="resumed", severity="info", title="t", dedup_key="k")
    assert StdoutNotifier(buf).send(n) is False
