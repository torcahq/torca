"""Domain helpers and types in ``torca.model``."""

import shutil
import subprocess
from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from torca.contracts.parts import ItemRef
from torca.model import (
    OUTCOME_COUNTED,
    ClaimResult,
    Counted,
    Outcome,
    Pause,
    PauseScope,
    TicketOverrides,
    WorkItem,
    branch_name,
    job_key,
    slugify,
)

NOW = datetime(2026, 12, 16, 10, 0, tzinfo=UTC)


def _valid_ref(name: str) -> bool:
    git = shutil.which("git")
    assert git is not None
    done = subprocess.run(  # noqa: S603 - fixed program, test input only
        [git, "check-ref-format", f"refs/heads/{name}"], check=False, capture_output=True
    )
    return done.returncode == 0


@pytest.mark.skipif(shutil.which("git") is None, reason="needs git")
@pytest.mark.parametrize(
    ("prefix", "id", "title", "run", "expected"),
    [
        ("torca", "42", "Fix login", 3, "torca/42-fix-login/r3"),
        ("torca", "7", "  Add  CSV   export!! ", 1, "torca/7-add-csv-export/r1"),
        ("torca", "7", "Café crème brûlée", 2, "torca/7-cafe-creme-brulee/r2"),
        ("torca", "7", "日本語のタイトル", 1, "torca/7/r1"),
        ("torca", "7", "fix: a/b\\c..d~e^f:g?h*i[j", 1, "torca/7-fix-a-b-c-d-e-f-g-h-i-j/r1"),
        ("torca", "7", "x" * 60, 1, f"torca/7-{'x' * 40}/r1"),
        ("torca", "7", "y" * 39 + " tail", 1, f"torca/7-{'y' * 39}/r1"),
        ("team/bots", "7", "Fix", 1, "team/bots/7-fix/r1"),
        ("torca", "PROJ-12", "Fix", 1, "torca/PROJ-12-fix/r1"),
        ("torca", "a/b", "Fix", 1, None),
        ("torca", "#42", "Fix #42 now", 1, None),
        ("torca", "with space", "Fix", 1, None),
        ("torca", "ü-ñ", "Fix", 1, None),
        ("torca", "..", "Fix", 1, None),
        ("torca", "x.lock", "y.lock", 1, None),
        ("torca", "@{", "@{", 1, None),
    ],
)
def test_job_key_and_branch(
    prefix: str, id: str, title: str, run: int, expected: str | None
) -> None:
    assert job_key("a1b2", "tickets", "42", 3) == "torca:a1b2:tickets:42:r3"
    name = branch_name(prefix, id, title, run)
    if expected is not None:
        assert name == expected
    assert _valid_ref(name), name
    assert name.startswith(f"{prefix}/")
    assert name.endswith(f"/r{run}")


def test_branch_unsafe_ids_do_not_collide() -> None:
    names = {branch_name("torca", i, "Fix", 1) for i in ("a/b", "a-b", "a b", "a#b")}
    assert len(names) == 4
    assert branch_name("torca", "a-b", "Fix", 1) == "torca/a-b-fix/r1"


@pytest.mark.parametrize(
    "args",
    [
        ("", "42", "t", 1),
        ("torca", "", "t", 1),
        ("torca", "42", "t", 0),
        ("bad prefix", "1", "t", 1),
    ],
)
def test_branch_name_rejects(args: tuple[str, str, str, int]) -> None:
    with pytest.raises(ValueError, match=r"."):
        branch_name(*args)


@pytest.mark.parametrize(
    "args",
    [
        ("", "t", "1", 1),
        ("a", "", "1", 1),
        ("a", "t", "", 1),
        ("a:b", "t", "1", 1),
        ("a", "t", "1", 0),
    ],
)
def test_job_key_rejects(args: tuple[str, str, str, int]) -> None:
    with pytest.raises(ValueError, match=r"."):
        job_key(*args)


def test_slugify_limits() -> None:
    assert slugify("A--B__C") == "a-b-c"
    assert len(slugify("word " * 30)) <= 40
    assert not slugify("word " * 30).endswith("-")


def test_outcome_counted() -> None:
    # The "counts as attempt" column of SPEC §4.5.
    expected = {
        "success": Counted.ATTEMPT,
        "no_changes": Counted.ATTEMPT,
        "task_failed": Counted.ATTEMPT,
        "timeout": Counted.ATTEMPT,
        "infra_failure": Counted.INFRA,
        "quota_exhausted": Counted.NONE,
        "auth_expired": Counted.NONE,
        "declined": Counted.NONE,
        "cancelled": Counted.NONE,
    }
    assert {o.value for o in Outcome} == set(expected)
    assert {o.value: c for o, c in OUTCOME_COUNTED.items()} == expected


def test_outcome_read_degrades_unknown() -> None:
    assert Outcome.read("cancelled") == (Outcome.CANCELLED, None)
    assert Outcome.read(Outcome.SUCCESS) == (Outcome.SUCCESS, None)
    assert Outcome.read("exploded") == (Outcome.INFRA_FAILURE, "exploded")
    assert Outcome.read(None) == (Outcome.INFRA_FAILURE, "None")


@pytest.mark.parametrize(
    ("text", "kind", "value"),
    [
        ("all", "all", None),
        ("project:web", "repo", "web"),
        ("repo:web", "repo", "web"),
        ("host:host-a", "host", "host-a"),
        ("runner:claude", "runner", "claude"),
        (" runner:claude ", "runner", "claude"),
    ],
)
def test_pause_scope_parse(text: str, kind: str, value: str | None) -> None:
    scope = PauseScope.parse(text)
    assert (scope.kind, scope.value) == (kind, value)
    # The old `project:` form is read as `repo:`; the others are shown as given.
    assert str(scope) == text.strip().replace("project:", "repo:")
    assert PauseScope.parse(str(scope)) == scope


@pytest.mark.parametrize(
    "text",
    [
        "account:x",
        "foo:bar",
        "route:default",
        "budget:global",
        "all:x",
        "project:",
        "project",
        "host: a",
        "",
        "ALL",
    ],
)
def test_pause_scope_rejects(text: str) -> None:
    with pytest.raises(ValueError, match="pause scope"):
        PauseScope.parse(text)


def test_pause_model_scope_and_activity() -> None:
    pause = Pause(scope="project:web", reason="manual", since=NOW, set_by="cli:u@h")
    assert pause.scope == PauseScope("repo", "web")  # the old form is read as repo:
    assert pause.model_dump(mode="json")["scope"] == "repo:web"
    assert pause.active_at(NOW)
    timed = pause.model_copy(update={"until": NOW})
    assert not timed.active_at(NOW)
    with pytest.raises(ValidationError):
        Pause(scope="account:x", reason="quota", since=NOW, set_by="report")


def _item(**kw: object) -> WorkItem:
    data: dict[str, object] = {
        "ref": {"tracker": "tickets", "id": "42"},
        "project": "web",
        "title": "Fix login",
        "created_at": NOW,
        "updated_at": NOW,
    }
    data.update(kw)
    return WorkItem.model_validate(data)


def test_work_item_external_ref_kept_in_step() -> None:
    item = _item(external_ref="EXT-1")
    assert item.ref.external_ref == "EXT-1"
    item = _item(ref={"tracker": "tickets", "id": "42", "external_ref": "EXT-2"})
    assert item.external_ref == "EXT-2"
    with pytest.raises(ValidationError, match="differs"):
        _item(external_ref="A", ref={"tracker": "tickets", "id": "42", "external_ref": "B"})


def test_work_item_defaults_and_overrides() -> None:
    item = _item(runs=2, start_ref="torca/41-x/r1", push_to="feature/x", overrides={"model": "m"})
    assert item.next_run == 3
    assert item.overrides == TicketOverrides(model="m")
    assert (item.start_ref, item.push_to) == ("torca/41-x/r1", "feature/x")
    with pytest.raises(ValidationError):
        _item(overrides={"kind": "docs"})
    with pytest.raises(ValidationError):
        _item(priority=101)


def test_item_ref_identity_ignores_external_ref() -> None:
    a = ItemRef(tracker="tickets", id="42")
    b = ItemRef(tracker="tickets", id="42", external_ref="EXT-1")
    assert a == b
    assert hash(a) == hash(b)
    assert {a: 1}[b] == 1
    assert a != ItemRef(tracker="other", id="42")
    assert str(a) == "tickets:42"


def test_claim_result() -> None:
    assert ClaimResult(ok=True).reason == ""
    assert not ClaimResult(ok=False, reason="already claimed").ok
