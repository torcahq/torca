"""torca.prefect_server starts and stops the real ``prefect server start`` in a temporary HOME."""

from __future__ import annotations

from pathlib import Path

import httpx
import pytest

from torca import prefect_server as ps
from torca.testing.prefect_harness import descendants, free_port, pid_alive


def test_real_server_starts_and_stops(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.setenv("PREFECT_API_URL", "http://127.0.0.1:4200/api")  # never used
    spec = ps.ServerSpec(home=tmp_path / "data" / "prefect", bind=f"127.0.0.1:{free_port()}")
    handle = ps.start(spec, timeout_s=90)
    try:
        st = ps.status(spec)
        assert st.running
        assert st.healthy
        assert st.pid == handle.pid
        assert httpx.get(f"{spec.api_url}/health", timeout=5).status_code == 200
        assert (spec.home / "prefect.db").exists()
        tree = [handle.pid, *descendants(handle.pid)]
    finally:
        stopped = ps.stop(spec)
        handle.popen.wait(timeout=10)
    assert stopped
    assert [p for p in tree if pid_alive(p)] == []
    assert not spec.pid_path.exists()
    assert ps.port_free(spec.bind)
    assert not (tmp_path / "home" / ".prefect").exists()
