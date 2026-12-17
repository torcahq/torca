"""The feeder test kit passes an idempotent feeder and fails one that imports twice."""

import itertools
import subprocess

import pytest

from torca.testing.conformance import SUITE_VERSION
from torca.testing.feeder import assert_idempotent_import, temp_bridge


def _add(store, external_ref):
    store.add_ticket(project="app", title="t", created_by="test", external_ref=external_ref)


def test_idempotent_import_passes(tmp_path):
    bridge = temp_bridge(tmp_path)
    _add(bridge.store, "other:1")  # a ticket that was there before is left out

    def feed():
        _add(bridge.store, "example:1")
        _add(bridge.store, "example:2")

    added = assert_idempotent_import(feed, bridge.store)
    assert sorted(str(t.external_ref) for t in added) == ["example:1", "example:2"]
    assert SUITE_VERSION == "1"


def test_duplicate_import_fails(tmp_path):
    bridge = temp_bridge(tmp_path)
    runs = itertools.count()

    def feed():
        _add(bridge.store, f"example:{next(runs)}")  # a new ref on every run

    with pytest.raises(AssertionError, match="second run added"):
        assert_idempotent_import(feed, bridge.store)


@pytest.mark.parametrize(
    ("refs", "message"), [((), "no ticket"), ((None,), "without an external_ref")]
)
def test_unusable_import_fails(tmp_path, refs, message):
    bridge = temp_bridge(tmp_path)

    def feed():
        for ref in refs:
            _add(bridge.store, ref)

    with pytest.raises(AssertionError, match=message):
        assert_idempotent_import(feed, bridge.store)


def test_temp_bridge_is_what_the_cli_uses(tmp_path, monkeypatch):
    monkeypatch.setenv("TORCA_CONFIG", str(tmp_path / "not-this-one.toml"))
    bridge = temp_bridge(tmp_path, projects=["api"])

    def feed():
        subprocess.run(
            ["torca", "ticket", "add", "--json", "-"],  # noqa: S607 - found on the kit's PATH
            input=b'{"title": "t", "repo": "api", "external_ref": "example:1"}\n',
            env=bridge.env,
            check=True,
        )

    assert [t.project for t in assert_idempotent_import(feed, bridge.store)] == ["api"]
