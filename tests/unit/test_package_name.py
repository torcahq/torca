"""The PyPI package is ``torca-cli``; the command and the import package stay ``torca``."""

from __future__ import annotations

import re
import shutil
import subprocess
import tomllib
import zipfile
from importlib.metadata import version
from pathlib import Path

import pytest
from typer.testing import CliRunner

import torca
from torca import plugins
from torca.cli.main import app

ROOT = Path(__file__).resolve().parents[2]
PYPROJECT = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))


def test_the_project_is_torca_cli_and_the_command_is_torca() -> None:
    project = PYPROJECT["project"]
    assert project["name"] == "torca-cli"
    assert project["scripts"] == {"torca": "torca.cli.main:app"}
    assert "Homepage" not in project["urls"]  # until the website is up
    assert PYPROJECT["tool"]["hatch"]["build"]["targets"]["wheel"]["packages"] == ["src/torca"]


def test_the_plugins_depend_on_torca_cli() -> None:
    for path in sorted((ROOT / "plugins").glob("*/pyproject.toml")):
        data = tomllib.loads(path.read_text(encoding="utf-8"))
        assert data["project"]["dependencies"] == ["torca-cli"], path
        assert data["tool"]["uv"]["sources"]["torca-cli"] == {"workspace": True}, path


def test_version_is_read_from_torca_cli() -> None:
    assert torca.__version__ == version("torca-cli")
    assert torca.__version__ != "0.0.0"
    result = CliRunner().invoke(app, ["--version"])
    assert result.exit_code == 0, result.output
    assert torca.__version__ in result.output


# ------------------------------------------------------------------------------- the docs


_COMMAND = re.compile(r"(?:uv tool (?:install|upgrade)|pip (?:install|wheel)|uv pip install)\b")
_OLD_REQUIREMENT = re.compile(r"torca(?:\[[a-z,]+\])?(?:==.*|@)?")
_OLD_EXTRA = re.compile(r"(?<![\w-])torca\[[a-z,]+\]")
#: What may stand before the requirement in an install command: the command itself, an option or
#: the value of ``--python`` or ``--find-links``. Prose such as "gives torca an environment" is not.
_BEFORE = re.compile(r"(?:install|upgrade|wheel|-[\w-]+|3\.\d+|<folder>|<[a-z-]+>)")


def _old_name(line: str) -> bool:
    """Whether ``line`` tells to install ``torca`` or ``torca[...]``, which is not on the index."""
    if _OLD_EXTRA.search(line):
        return True
    match = _COMMAND.search(line)
    if match is None:
        return False
    tokens = [t.strip("`'\",.()") for t in line[match.start() :].split()]
    return any(
        _OLD_REQUIREMENT.fullmatch(token) and _BEFORE.fullmatch(tokens[i - 1])
        for i, token in enumerate(tokens)
        if i > 0
    )


def _texts() -> list[Path]:
    files = [ROOT / "README.md", *(ROOT / "docs").rglob("*.md"), *(ROOT / "src").rglob("*.py")]
    return sorted(files)


def _outside_the_move(path: Path, text: str) -> str:
    """``docs/upgrade.md`` without its section on moving to 1.10, the one place that names it."""
    if path.name != "upgrade.md":
        return text
    return re.sub(r"(?ms)^## Moving to 1\.10.*?(?=^## |\Z)", "", text)


def test_nothing_tells_to_install_the_old_package_name() -> None:
    found = []
    for path in _texts():
        text = _outside_the_move(path, path.read_text(encoding="utf-8"))
        for number, line in enumerate(text.splitlines(), 1):
            if _old_name(line):
                found.append(f"{path.relative_to(ROOT)}:{number}: {line.strip()}")
    assert not found, "install `torca-cli`, not `torca`:\n" + "\n".join(found)


def test_the_check_notices_the_old_name() -> None:
    for line in (
        "uv tool install 'torca[claude]'",
        "uv tool install --python 3.12 torca",
        "pip install torca",
        'run `pip install "torca[mcp]"`',
        "install the torca[keyring] extra",
        "uv tool install --offline --find-links <folder> torca",
        "uv tool install --force --python 3.12 'torca @ git+https://example.org/x@v1'",
    ):
        assert _old_name(line), line
    for line in (
        "uv tool install 'torca-cli[claude]'",
        "uv tool install --with torca-runner-codex 'torca-cli'",
        "uv tool install torca-cli",
        "`uv tool install` gives torca an environment of its own",
        "add `--with torca-runner-codex` to the `uv tool install` of torca-cli",
    ):
        assert not _old_name(line), line


def test_no_plugin_is_installed_by_its_bare_name() -> None:
    """The plug-in names are not on PyPI: a hint with a bare name could install foreign code."""
    names = sorted(p.parent.name for p in (ROOT / "plugins").glob("*/pyproject.toml"))
    bare = re.compile(rf"(?:--with|pip install)[ =][`'\"]?(?:{'|'.join(names)})(?! @ git\+)\b")
    for name in names:
        hint = plugins.how_to_install(name)
        assert f"--with '{name} @ git+https://github.com/torcahq/torca@" in hint
        assert not bare.search(hint)
        assert "keeping the extras and the other --with packages you use" in hint
    documents = [*_texts(), *(ROOT / "plugins").rglob("*.md")]
    found = [str(p.relative_to(ROOT)) for p in documents if bare.search(p.read_text("utf-8"))]
    assert not found


@pytest.mark.parametrize(("version", "ref"), [("1.10.0", "v1.10.0"), ("1.10.1.dev3", "<ref>")])
def test_the_hint_names_the_tag_of_a_release(
    monkeypatch: pytest.MonkeyPatch, version: str, ref: str
) -> None:
    monkeypatch.setattr(torca, "__version__", version)
    assert plugins.how_to_install("torca-runner-codex").count(f"torca@{ref}") == 2


def test_the_readme_says_what_the_package_is_called() -> None:
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    assert "package is `torca-cli`" in readme
    assert "command is `torca`" in readme


# ---------------------------------------------------------------------------- the release


@pytest.mark.skipif(shutil.which("uv") is None, reason="needs uv to build")
def test_build_release_builds_torca_cli_and_the_plugins(tmp_path: Path) -> None:
    copy = tmp_path / "copy"
    listed = subprocess.run(
        ["git", "ls-files", "-z"],  # noqa: S607
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
    ).stdout.split("\0")
    for name in filter(None, listed):
        if (ROOT / name).is_file():
            (copy / name).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(ROOT / name, copy / name)
    build = subprocess.run(  # noqa: S603 - the script of this repository
        [str(copy / "scripts" / "build_release.sh"), "1.10.0-rc1"],
        cwd=copy,
        capture_output=True,
        text=True,
        check=False,
        timeout=480,
    )
    assert build.returncode == 0, build.stderr[-2000:]
    wheels = sorted((copy / "dist").glob("*.whl"))
    names = [w.name for w in wheels]
    main = [w for w in wheels if w.name.startswith("torca_cli-")]
    assert len(main) == 1, names
    assert main[0].name.startswith("torca_cli-1.10.0rc1-"), names
    for stem in ("runner_codex", "runner_gemini", "runner_shell", "forge_gitea", "forge_gitlab"):
        assert any(n.startswith(f"torca_{stem}-") for n in names), (stem, names)
    assert any(n.startswith("torca_tracker_github_issues-") for n in names), names
    # The release workflow's pattern matches the main package only.
    assert [w.name for w in (copy / "dist").glob("torca_cli-*.whl")] == [main[0].name]

    with zipfile.ZipFile(main[0]) as wheel:
        files = wheel.namelist()
        entry_points = next(wheel.read(n) for n in files if n.endswith("entry_points.txt"))
        metadata = next(wheel.read(n) for n in files if n.endswith(".dist-info/METADATA"))
    assert "torca/__init__.py" in files
    assert b"torca = torca.cli.main:app" in entry_points
    assert b"Name: torca-cli\n" in metadata
    assert b"Project-URL: Repository, https://github.com/torcahq/torca" in metadata
    for wheel_path in wheels:
        if wheel_path in main:
            continue
        with zipfile.ZipFile(wheel_path) as wheel:
            meta = next(wheel.read(n) for n in wheel.namelist() if n.endswith("/METADATA"))
        assert re.search(rb"Requires-Dist: torca-cli==1\.10\.0-?rc1\n", meta), wheel_path.name
