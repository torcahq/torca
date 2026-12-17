"""Git smart HTTP through the gateway: real git clients against a real uvicorn server."""

import gzip
import os
import subprocess
import threading
import time
from collections.abc import Iterator
from pathlib import Path

import httpx
import pytest
import uvicorn

from torca.codestore import CodeStore
from torca.gateway.app import create_app

TOKEN = "torca_h_example-token"  # noqa: S105 - a fake value
HOST = "worker-1"


def _git_env(home: Path) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    env.update(
        HOME=str(home),
        GIT_CONFIG_NOSYSTEM="1",
        GIT_TERMINAL_PROMPT="0",
        GIT_AUTHOR_NAME="Example",
        GIT_AUTHOR_EMAIL="dev@example.org",
        GIT_COMMITTER_NAME="Example",
        GIT_COMMITTER_EMAIL="dev@example.org",
    )
    return env


def _git(env: dict[str, str], *args: str, cwd: Path | None = None, check: bool = True) -> str:
    result = subprocess.run(  # noqa: S603 - fixed program, test input only
        ["git", *args],  # noqa: S607
        cwd=cwd,
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    if check:
        assert result.returncode == 0, result.stderr
    return result.stdout + result.stderr


@pytest.fixture
def env(tmp_path: Path) -> dict[str, str]:
    home = tmp_path / "home"
    home.mkdir()
    return _git_env(home)


@pytest.fixture
def repos(tmp_path: Path, env: dict[str, str]) -> Path:
    """A repos folder with the entry ``app`` whose base branch ``main`` has one commit."""
    work = tmp_path / "origin"
    _git(env, "init", "--quiet", "--initial-branch=main", str(work))
    (work / "README.md").write_text("example-org/app\n")
    _git(env, "add", "README.md", cwd=work)
    _git(env, "commit", "--quiet", "-m", "first", cwd=work)
    root = tmp_path / "repos"
    store = CodeStore(root, installation="test")
    store.ensure_entry("app", str(work))
    store.refresh_base("app", "main")
    (tmp_path / "secret.git").mkdir()  # outside the repos folder
    return root


@pytest.fixture
def base_url(repos: Path) -> Iterator[str]:
    app = create_app(
        lambda token: HOST if token == TOKEN else None,
        "http://127.0.0.1:9/api",  # unused here
        repos_root=repos,
    )
    config = uvicorn.Config(
        app, host="127.0.0.1", port=0, log_level="warning", timeout_graceful_shutdown=1
    )
    server = uvicorn.Server(config)
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    deadline = time.monotonic() + 10
    while not server.started:
        assert time.monotonic() < deadline, "gateway did not start"
        time.sleep(0.01)
    port = server.servers[0].sockets[0].getsockname()[1]
    yield f"http://127.0.0.1:{port}"
    server.should_exit = True
    thread.join(5)


def _auth() -> list[str]:
    return ["-c", f"http.extraHeader=Authorization: Bearer {TOKEN}"]


def _clone(env: dict[str, str], base_url: str, dest: Path) -> Path:
    _git(env, *_auth(), "clone", "--quiet", f"{base_url}/git/app.git", str(dest))
    return dest


def _commit(env: dict[str, str], work: Path, name: str) -> None:
    (work / name).write_text(name)
    _git(env, "add", name, cwd=work)
    _git(env, "commit", "--quiet", "-m", name, cwd=work)


def test_clone_with_token(tmp_path: Path, env: dict[str, str], base_url: str) -> None:
    work = _clone(env, base_url, tmp_path / "clone")
    assert (work / "README.md").read_text() == "example-org/app\n"
    assert _git(env, "rev-parse", "--abbrev-ref", "HEAD", cwd=work).strip() == "main"


def test_clone_protocol_v0(tmp_path: Path, env: dict[str, str], base_url: str) -> None:
    dest = tmp_path / "clone"
    _git(env, *_auth(), "-c", "protocol.version=0", "clone", "--quiet",
         f"{base_url}/git/app.git", str(dest))  # fmt: skip
    assert (dest / "README.md").is_file()


def test_push_result_branch(
    tmp_path: Path, env: dict[str, str], base_url: str, repos: Path
) -> None:
    work = _clone(env, base_url, tmp_path / "clone")
    _git(env, "switch", "--quiet", "-c", "torca/job-1", cwd=work)
    _commit(env, work, "result.txt")
    # A large-ish push makes git send a gzip-encoded or chunked body.
    (work / "big.bin").write_bytes(os.urandom(2 * 1024 * 1024))
    _git(env, "add", "big.bin", cwd=work)
    _git(env, "commit", "--quiet", "-m", "big", cwd=work)
    _git(env, *_auth(), "-c", "http.postBuffer=65536", "push", "--quiet", "origin",
         "torca/job-1", cwd=work)  # fmt: skip
    head = _git(env, "rev-parse", "HEAD", cwd=work).strip()
    entry = repos / "app.git"
    pushed = _git(env, "--git-dir", str(entry), "rev-parse", "refs/heads/torca/job-1")
    assert pushed.strip() == head


def test_push_base_refused_by_hook(
    tmp_path: Path, env: dict[str, str], base_url: str, repos: Path
) -> None:
    entry = repos / "app.git"
    before = _git(env, "--git-dir", str(entry), "rev-parse", "refs/heads/main").strip()
    work = _clone(env, base_url, tmp_path / "clone")
    _commit(env, work, "sneaky.txt")
    out = _git(env, *_auth(), "push", "origin", "main", cwd=work, check=False)
    assert "only branches under refs/heads/torca/ may be pushed" in out
    after = _git(env, "--git-dir", str(entry), "rev-parse", "refs/heads/main").strip()
    assert after == before


def test_no_token_401(tmp_path: Path, env: dict[str, str], base_url: str) -> None:
    url = f"{base_url}/git/app.git/info/refs?service=git-upload-pack"
    assert httpx.get(url).status_code == 401
    wrong = httpx.get(url, headers={"Authorization": "Bearer nope"})
    assert wrong.status_code == 401
    assert wrong.headers["www-authenticate"] == "Bearer"
    out = _git(env, "clone", f"{base_url}/git/app.git", str(tmp_path / "c"), check=False)
    assert not (tmp_path / "c" / "README.md").exists(), out


@pytest.mark.parametrize(
    "path",
    [
        "/git/..%2Fsecret.git/info/refs?service=git-upload-pack",
        "/git/%2E%2E/secret.git/info/refs?service=git-upload-pack",
        "/git/app.git/../../secret.git/info/refs?service=git-upload-pack",
        "/git/app.git/HEAD",
        "/git/app.git/config",
        "/git/app.git/objects/info/packs",
        "/git/app.git/hooks/pre-receive",
        "/git/app.git/info/refs",  # dumb HTTP
        "/git/app.git/info/refs?service=git-upload-archive",
        "/git/app/info/refs?service=git-upload-pack",
    ],
)
def test_path_traversal_404(base_url: str, path: str) -> None:
    headers = {"Authorization": f"Bearer {TOKEN}"}
    # Raw path: no client-side normalisation of ``..``.
    with httpx.Client(base_url=base_url, headers=headers) as client:
        request = client.build_request("GET", "/")
        request.url = request.url.copy_with(raw_path=path.encode())
        assert client.send(request).status_code == 404


def test_wrong_method_404(base_url: str) -> None:
    headers = {"Authorization": f"Bearer {TOKEN}"}
    url = f"{base_url}/git/app.git/git-upload-pack"
    assert httpx.get(url, headers=headers).status_code == 404
    url = f"{base_url}/git/app.git/info/refs?service=git-upload-pack"
    assert httpx.post(url, headers=headers).status_code == 404


def test_unknown_entry_404(tmp_path: Path, env: dict[str, str], base_url: str) -> None:
    headers = {"Authorization": f"Bearer {TOKEN}"}
    url = f"{base_url}/git/other.git/info/refs?service=git-upload-pack"
    assert httpx.get(url, headers=headers).status_code == 404
    out = _git(env, *_auth(), "clone", f"{base_url}/git/other.git", str(tmp_path / "c"),
               check=False)  # fmt: skip
    assert "404" in out or "not found" in out.lower()


def test_entry_symlink_outside_root_404(tmp_path: Path, repos: Path, base_url: str) -> None:
    (repos / "escape.git").symlink_to(tmp_path / "secret.git")
    headers = {"Authorization": f"Bearer {TOKEN}"}
    url = f"{base_url}/git/escape.git/info/refs?service=git-upload-pack"
    assert httpx.get(url, headers=headers).status_code == 404


def _pkt(line: str) -> bytes:
    return f"{len(line) + 4:04x}{line}".encode()


def test_gzip_request_body_passed_through(env: dict[str, str], base_url: str, repos: Path) -> None:
    sha = _git(env, "--git-dir", str(repos / "app.git"), "rev-parse", "refs/heads/main").strip()
    body = gzip.compress(_pkt(f"want {sha}\n") + b"0000" + _pkt("done\n"))
    response = httpx.post(
        f"{base_url}/git/app.git/git-upload-pack",
        content=body,
        headers={
            "Authorization": f"Bearer {TOKEN}",
            "Content-Type": "application/x-git-upload-pack-request",
            "Content-Encoding": "gzip",
        },
    )
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/x-git-upload-pack-result"
    assert response.content.startswith(b"0008NAK\n")
    assert b"PACK" in response.content
