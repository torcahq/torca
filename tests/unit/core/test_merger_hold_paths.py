"""MERGER-HOLD-PATHS: pull requests that change named paths wait for a person."""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest

from tests.unit.core.test_step_merger import REPO, Env, make_config
from torca import merger_store
from torca.config.schema import TorcaConfig
from torca.control import ControlError
from torca.control import merger as control
from torca.core.merger import Reason, held_detail, held_files
from torca.core.pull_snapshots import PassPulls
from torca.core.reconcile_steps import StepContext
from torca.core.steps import merger
from torca.merger_model import EntryState
from torca.plugins import Notification
from torca.testing.fake_forge import FakeForge

SCHEMA = ["src/db/schema/**", "!**/*.test.ts"]


def let_go(env: Env, number: int) -> None:
    """Release the head that is stored now, as a person who just looked at it."""
    head = env.entry(number).head_sha
    control.release(env.store, "app", number, by="cli:t", head=head)


class HoldEnv(Env):
    def __init__(self, tmp_path: Path, config: TorcaConfig | None = None) -> None:
        super().__init__(tmp_path, config)
        self.notices: list[Notification] = []

    def run(self) -> None:
        deps = SimpleNamespace(config=self.config, store=self.store, code_store=None)
        ctx = StepContext(
            deps=deps,  # type: ignore[arg-type]
            now=self.clock[0],
            notice=self.notices.append,
            repair=lambda *a: None,
            pulls=PassPulls(lambda name: cast("Any", self.forge)),
        )
        merger.step(ctx)
        self.clock[0] += timedelta(minutes=1)

    def waits(self) -> list[Notification]:
        """The notices that a pull request waits for a person."""
        return [n for n in self.notices if n.dedup_key.endswith(":paths")]

    def reads(self) -> int:
        return self.forge.names().count("pull_files")


def held_env(tmp_path: Path, **keys: Any) -> HoldEnv:
    return HoldEnv(tmp_path, make_config({"hold_paths": SCHEMA, **keys}))


# ---------------------------------------------------------------------------------- matching


def test_matching_and_exclusion_the_last_match_wins() -> None:
    paths = [
        "src/db/schema/users.sql",
        "src/db/schema/deep/orders.sql",
        "src/db/schema/users.test.ts",
        "src/app/main.py",
    ]
    assert held_files(paths, SCHEMA) == ["src/db/schema/users.sql", "src/db/schema/deep/orders.sql"]
    # A later plain pattern takes an excluded file back in.
    assert held_files(paths, [*SCHEMA, "src/db/schema/users.test.ts"]) == [
        "src/db/schema/users.sql",
        "src/db/schema/deep/orders.sql",
        "src/db/schema/users.test.ts",
    ]
    assert held_files(["migrations/0001.sql"], ["migrations/"]) == ["migrations/0001.sql"]
    assert held_files(["a/x.sql"], ["*.sql"]) == []  # ``*`` stays inside one segment
    assert held_files(["a/x.sql"], ["**/*.sql"]) == ["a/x.sql"]
    assert held_files(["x.sql"], ["/x.sql"]) == ["x.sql"]


def test_detail_names_the_first_five() -> None:
    files = [f"f{n}" for n in range(7)]
    assert held_detail(files) == "f0, f1, f2, f3, f4 (+2 more)"


def test_config_refuses_an_empty_pattern() -> None:
    with pytest.raises(ValueError, match="names no path"):
        make_config({"hold_paths": ["!"]})


def test_project_value_overrides_the_default() -> None:
    config = TorcaConfig.model_validate(
        {
            **make_config().model_dump(exclude_none=True, exclude_defaults=True),
            "merger": {"hold_paths": ["db/**"]},
        }
    )
    assert config.merger_of("app").hold_paths == ["db/**"]


# ------------------------------------------------------------------------------------- the step


def test_held_file_waits_and_a_release_lets_this_head_go(tmp_path: Path) -> None:
    env = held_env(tmp_path)
    held = env.pr(1)
    free = env.pr(2)
    env.forge.files[held] = ["src/app/x.py", "src/db/schema/users.sql"]
    env.forge.files[free] = ["src/app/y.py", "src/db/schema/users.test.ts"]
    env.run()
    assert env.forge.merged() == [free]
    entry = env.entry(held)
    assert (entry.state, entry.reason) == (EntryState.WAITING, Reason.HELD_PATHS)
    assert entry.detail == "src/db/schema/users.sql"
    assert "src/db/schema/users.sql" in control.why(entry, None)
    assert len(env.waits()) == 1
    assert "#1" in env.waits()[0].title
    env.run()
    env.run()
    assert env.reads() == 2  # once per pull request and head, not per pass
    assert len(env.waits()) == 1

    let_go(env, held)
    released = env.entry(held)
    assert released.paths_released_sha == released.head_sha
    assert released.paths_released_by == "cli:t"
    assert released.paths_released_at is not None
    env.run()
    assert sorted(env.forge.merged()) == [held, free]
    assert env.reads() == 2


def test_renamed_and_deleted_files_count(tmp_path: Path) -> None:
    env = held_env(tmp_path)
    renamed = env.pr(1)
    deleted = env.pr(2)
    # The forge gives the old name of a renamed file next to the new one, and deleted files.
    env.forge.files[renamed] = ["src/db/schema/old.sql", "src/db/legacy/old.sql"]
    env.forge.files[deleted] = ["src/db/schema/gone.sql"]
    env.run()
    assert env.forge.merged() == []
    assert env.entry(renamed).detail == "src/db/schema/old.sql"
    assert env.entry(deleted).reason == Reason.HELD_PATHS


def test_a_new_head_after_a_release_waits_again(tmp_path: Path) -> None:
    env = held_env(tmp_path, require=["ticket"])
    number = env.pr(1)
    env.forge.files[number] = ["src/db/schema/users.sql"]
    env.run()
    let_go(env, number)
    env.forge.push(REPO, "torca/1-fix/r1")
    env.run()
    entry = env.entry(number)
    assert entry.reason == Reason.HELD_PATHS
    assert entry.paths_released_sha != entry.head_sha
    assert env.forge.merged() == []
    assert env.reads() == 2
    assert len(env.waits()) == 2  # one per head
    let_go(env, number)
    env.run()
    assert env.forge.merged() == [number]


def test_a_head_that_came_meanwhile_is_not_released_unseen(tmp_path: Path) -> None:
    env = held_env(tmp_path, require=["ticket"])
    number = env.pr(1)
    env.forge.files[number] = ["src/db/schema/users.sql"]
    env.run()
    seen = env.entry(number)
    assert control.release_command(seen) in env.waits()[0].body_md
    with pytest.raises(ControlError, match=f"--head {seen.head_sha}"):
        control.release(env.store, "app", number, by="cli:t")
    with pytest.raises(ControlError, match="whole commit id"):
        control.release(env.store, "app", number, by="cli:t", head=seen.head_sha[:12])
    env.forge.push(REPO, "torca/1-fix/r1")
    env.run()  # the new head is judged, and stored, before the person answers
    with pytest.raises(ControlError, match="nothing was released"):
        control.release(env.store, "app", number, by="cli:t", head=seen.head_sha)
    env.run()
    assert env.forge.merged() == []
    assert env.entry(number).paths_released_sha is None
    let_go(env, number)
    env.run()
    assert env.forge.merged() == [number]


def test_a_head_that_comes_back_can_be_released_again(tmp_path: Path) -> None:
    env = held_env(tmp_path, require=["ticket"], dry_run=True)
    number = env.pr(1)
    env.forge.files[number] = ["src/db/schema/users.sql"]
    env.run()
    first = env.entry(number).head_sha
    let_go(env, number)
    env.forge.push(REPO, "torca/1-fix/r1")
    env.run()
    let_go(env, number)
    assert env.entry(number).paths_released_sha != first
    env.forge._heads[(REPO.url, "torca/1-fix/r1")] = first  # a force-push back to the first
    env.run()
    assert (env.entry(number).head_sha, env.entry(number).reason) == (first, Reason.HELD_PATHS)
    let_go(env, number)
    assert env.entry(number).paths_released_sha == first
    env.run()
    assert env.entry(number).state is EntryState.READY


def test_a_hold_by_hand_is_not_lifted_by_the_paths_release(tmp_path: Path) -> None:
    env = held_env(tmp_path)
    number = env.pr(1)
    env.forge.files[number] = ["src/db/schema/users.sql"]
    env.run()
    let_go(env, number)  # the paths
    control.hold(env.store, "app", number, by="cli:t")
    env.run()
    assert env.entry(number).state is EntryState.HELD
    assert env.forge.merged() == []
    control.release(env.store, "app", number, by="cli:t")
    env.run()
    assert env.forge.merged() == [number]


def test_a_hand_release_does_not_release_the_paths(tmp_path: Path) -> None:
    env = held_env(tmp_path)
    number = env.pr(1)
    env.forge.files[number] = ["src/db/schema/users.sql"]
    env.run()
    control.hold(env.store, "app", number, by="cli:t")
    control.release(env.store, "app", number, by="cli:t")
    env.run()
    assert env.entry(number).reason == Reason.HELD_PATHS
    assert env.forge.merged() == []
    assert env.reads() == 1


def test_an_incomplete_list_is_not_free(tmp_path: Path) -> None:
    env = held_env(tmp_path)
    number = env.pr(1)
    env.forge.files[number] = ["src/app/x.py"]
    env.forge.files_incomplete.add(number)
    env.run()
    entry = env.entry(number)
    assert entry.reason == Reason.FILES_UNKNOWN
    assert env.forge.merged() == []
    assert len(env.waits()) == 1
    env.run()
    assert env.reads() == 1


def test_an_unreadable_list_is_not_free_and_asked_again_later(tmp_path: Path) -> None:
    env = held_env(tmp_path)
    number = env.pr(1)
    env.forge.files_fail.add(number)
    env.run()
    assert env.entry(number).reason == Reason.FILES_UNKNOWN
    env.run()
    assert env.reads() == 1
    assert env.waits() == []  # it is tried again: nobody has to do anything yet
    env.forge.files_fail.clear()
    env.clock[0] += merger.FILES_RETRY
    env.run()
    assert env.reads() == 2
    assert env.forge.merged() == [number]


def test_a_forge_without_the_read_leaves_the_files_unknown(tmp_path: Path) -> None:
    env = held_env(tmp_path)
    env.forge = cast("Any", _NoFiles())
    env.forge.seed_branch(REPO, "develop")
    number = env.pr(1)
    env.run()
    assert env.entry(number).reason == Reason.FILES_UNKNOWN
    assert env.forge.merged() == []
    assert len(env.waits()) == 1  # only a person can let it go


class _NoFiles(FakeForge):
    pull_files = None  # type: ignore[assignment]

    def merged(self) -> list[int]:
        return [p.number for p in self.prs if p.state == "merged"]


def test_only_pull_requests_that_pass_everything_else_are_read(tmp_path: Path) -> None:
    env = held_env(tmp_path)
    env.pr(1, passed=False)  # verify failed
    env.pr(2, ticket=False)  # no ticket
    env.run()
    assert env.reads() == 0


def test_dry_run_shows_the_reason_and_writes_nothing(tmp_path: Path) -> None:
    env = held_env(tmp_path, dry_run=True)
    number = env.pr(1)
    env.forge.files[number] = ["src/db/schema/users.sql"]
    env.run()
    assert env.entry(number).reason == Reason.HELD_PATHS
    assert env.writes() == []
    let_go(env, number)
    env.run()
    assert env.entry(number).state is EntryState.READY
    assert env.writes() == []


def test_without_hold_paths_the_calls_are_the_same(tmp_path: Path) -> None:
    def calls(path: Path, keys: dict[str, Any]) -> list[str]:
        env = HoldEnv(path, make_config(keys))
        env.forge.files[env.pr(1)] = ["src/db/schema/users.sql"]
        env.pr(2)
        env.run()
        env.run()
        return env.forge.names()

    (tmp_path / "a").mkdir()
    (tmp_path / "b").mkdir()
    plain = calls(tmp_path / "a", {})
    assert "pull_files" not in plain
    assert calls(tmp_path / "b", {"hold_paths": []}) == plain


def test_the_stored_list_survives_a_new_lane_object(tmp_path: Path) -> None:
    env = held_env(tmp_path)
    number = env.pr(1)
    env.forge.files[number] = ["src/app/x.py"]
    env.run()
    kept = merger_store.pull_files(env.store, "app", number)
    assert kept is not None
    assert kept.base == "develop"
    assert kept.paths == ("src/app/x.py",)
    assert kept.complete


def test_files_of_another_base_are_not_taken(tmp_path: Path) -> None:
    """The base changed while the list was read: that list says nothing about this base."""
    env = held_env(tmp_path)
    number = env.pr(1)
    env.forge.files[number] = ["src/app/x.py"]
    read = env.forge.pull_files
    other = lambda repo, pr_url: read(repo, pr_url).model_copy(  # noqa: E731
        update={"base": "milestone/x"}
    )
    env.forge.pull_files = other  # type: ignore[method-assign]
    env.run()
    assert env.entry(number).reason == Reason.FILES_UNKNOWN
    assert merger_store.pull_files(env.store, "app", number) is None
    assert env.forge.merged() == []
    assert env.waits() == []
    env.forge.pull_files = read  # type: ignore[method-assign]
    env.run()
    assert env.forge.merged() == [number]
