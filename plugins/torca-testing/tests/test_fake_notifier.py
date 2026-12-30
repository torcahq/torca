from pathlib import Path

from torca_testing.fake_notifier import FakeNotifier

from torca.plugins import Notification, Notifier, load


def note(key: str) -> Notification:
    return Notification(kind="flag", severity="info", title="T", body_md="b", dedup_key=key)


def test_fake_notifier_records_and_fails_on_demand(tmp_path: Path) -> None:
    path = tmp_path / "n" / "notes.json"
    n = FakeNotifier(path)
    assert isinstance(n, Notifier)
    assert n.healthcheck().ok

    assert n.send(note("a")) is True
    assert [x.dedup_key for x in n.sent()] == ["a"]

    n.set_failing()
    assert n.send(note("b")) is False  # never raises
    assert not n.healthcheck().ok
    assert [x.dedup_key for x in n.sent()] == ["a"]

    # Another instance on the same file sees the switch, and can flip it back.
    other = FakeNotifier(path)
    assert other.send(note("c")) is False
    other.set_failing(False)
    assert n.send(note("d")) is True
    assert [x.dedup_key for x in n.sent()] == ["a", "d"]
    assert n.attempts == 4


def test_fake_notifier_failing_from_the_start(tmp_path: Path) -> None:
    n = FakeNotifier(tmp_path / "n.json", fail=True)
    assert n.send(note("a")) is False
    assert n.sent() == []


def test_unwritable_path_returns_false(tmp_path: Path) -> None:
    n = FakeNotifier(tmp_path / "n.json")
    n.path.unlink()
    n.path.mkdir()  # a directory where the file should be
    assert n.send(note("a")) is False


def test_builtin_table_entry() -> None:
    assert load("notifier", "fake") is FakeNotifier
