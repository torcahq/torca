"""``torca repos serve``: the forced command of worker keys (M1-E6-S8c)."""

from __future__ import annotations

import io
from collections.abc import Mapping, Sequence
from pathlib import Path

import pytest

from torca.codestore_serve import serve


class Recorder:
    """Stands in for ``os.execvpe``."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, list[str], dict[str, str]]] = []

    def __call__(self, file: str, argv: Sequence[str], env: Mapping[str, str]) -> None:
        self.calls.append((file, list(argv), dict(env)))


@pytest.fixture
def root(tmp_path: Path) -> Path:
    folder = tmp_path / "repos"
    (folder / "app.git").mkdir(parents=True)
    (folder / "lib.git").mkdir()
    return folder


def run(
    request: str | None,
    root: Path,
    allow: list[str] | None = None,
    environ: Mapping[str, str] | None = None,
) -> tuple[int, Recorder, str]:
    recorder, err = Recorder(), io.StringIO()
    code = serve(request, root, allow, exec_=recorder, environ=environ or {}, err=err)
    return code, recorder, err.getvalue()


def assert_refused(code: int, recorder: Recorder, err: str) -> None:
    assert code == 1
    assert recorder.calls == []
    assert err.startswith("torca repos serve: refused: ")
    assert err.count("\n") == 1


@pytest.mark.parametrize(
    "request_",
    [
        "git-upload-pack 'app.git'",
        "git upload-pack 'app.git'",
        "git-upload-pack '~/app.git'",
        "git-upload-pack 'repos/app.git'",
        "git-upload-pack app.git",
    ],
)
def test_upload_pack_allowed(root: Path, request_: str) -> None:
    code, recorder, err = run(request_, root)
    assert (code, err) == (0, "")
    assert recorder.calls == [("git", ["git", "upload-pack", str(root / "app.git")], {})]


def test_absolute_path_inside_root_allowed(root: Path) -> None:
    code, recorder, _ = run(f"git-upload-pack '{root}/app.git'", root)
    assert code == 0
    assert recorder.calls[0][1] == ["git", "upload-pack", str(root / "app.git")]


@pytest.mark.parametrize("request_", ["git-receive-pack 'app.git'", "git receive-pack 'app.git'"])
def test_receive_pack_allowed(root: Path, request_: str) -> None:
    code, recorder, _ = run(request_, root)
    assert code == 0
    assert recorder.calls == [("git", ["git", "receive-pack", str(root / "app.git")], {})]


def test_client_git_environment_dropped(root: Path) -> None:
    environ = {"PATH": "/usr/bin", "GIT_DIR": "/srv/other.git", "GIT_PROTOCOL": "version=2"}
    _, recorder, _ = run("git-upload-pack 'app.git'", root, environ=environ)
    assert recorder.calls[0][2] == {"PATH": "/usr/bin", "GIT_PROTOCOL": "version=2"}
    _, recorder, _ = run("git-upload-pack 'app.git'", root, environ={"GIT_PROTOCOL": "x;y"})
    assert recorder.calls[0][2] == {}


def test_path_outside_root_refused(root: Path, tmp_path: Path) -> None:
    outside = tmp_path / "other"
    (outside / "app.git").mkdir(parents=True)
    (root / "link.git").symlink_to(outside / "app.git")
    (root / "nested").mkdir()
    (root / "nested" / "deep.git").mkdir()
    for request in [
        "git-upload-pack '../other/app.git'",
        "git-upload-pack '../../repos/../other/app.git'",
        "git-upload-pack 'link.git'",
        f"git-upload-pack '{outside}/app.git'",
        "git-upload-pack '/etc'",
        "git-upload-pack 'nested/deep.git'",
        "git-upload-pack '~other/app.git'",
        "git-upload-pack '~'",
        "git-upload-pack '.'",
    ]:
        assert_refused(*run(request, root))


@pytest.mark.parametrize(
    "request_",
    [
        "sh",
        "sh -c 'git-upload-pack app.git'",
        "git-upload-archive 'app.git'",
        "git-receive-pack --foo 'app.git'",
        "git-receive-pack --foo",
        "git-upload-pack 'app.git' 'lib.git'",
        "git-upload-pack",
        "git upload-pack",
        "git -c core.x=y upload-pack 'app.git'",
        "git-upload-pack 'app.git",
        "",
        "   ",
        None,
    ],
)
def test_unknown_command_refused(root: Path, request_: str | None) -> None:
    assert_refused(*run(request_, root))


def test_refusal_echoes_at_most_200_characters(root: Path) -> None:
    code, recorder, err = run("x" * 1000 + "\nsecond line", root)
    assert_refused(code, recorder, err)
    assert "x" * 200 in err
    assert "x" * 201 not in err


def test_allow_list(root: Path) -> None:
    assert run("git-upload-pack 'app.git'", root, allow=["app"])[0] == 0
    assert_refused(*run("git-receive-pack 'lib.git'", root, allow=["app"]))
    assert run("git-receive-pack 'lib.git'", root, allow=["app", "lib"])[0] == 0


def test_not_a_directory_refused(root: Path) -> None:
    (root / "file.git").write_text("", encoding="utf-8")
    assert_refused(*run("git-upload-pack 'file.git'", root))
    assert_refused(*run("git-upload-pack 'missing.git'", root))
    (root / "plain").mkdir()
    assert_refused(*run("git-upload-pack 'plain'", root))
    (root / ".hidden.git").mkdir()
    assert_refused(*run("git-upload-pack '.hidden.git'", root))


def test_exec_failure_is_one_line(root: Path) -> None:
    def broken(*_: object) -> None:
        raise FileNotFoundError(2, "No such file or directory")

    err = io.StringIO()
    assert serve("git-upload-pack 'app.git'", root, exec_=broken, environ={}, err=err) == 1
    assert err.getvalue() == "torca repos serve: cannot run git: No such file or directory\n"
