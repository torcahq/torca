"""Protocol ``torca.cloud/1`` (R3-PROTO): golden examples, schema, forward compatibility, signed
bytes and the plug-in seams.

The golden examples in this directory are shared with the fake service (R3-FAKECLOUD) and the
service's own tests; the keys in ``signing.json`` are fake and public.
"""

from __future__ import annotations

import importlib
import json
import sys
import textwrap
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import jsonschema
import pytest
from pydantic import ValidationError

from torca.cloud import registry
from torca.contracts.base import ContractVersionError
from torca.contracts.cloud.base import PROTOCOL, KindData, Record
from torca.contracts.cloud.kinds import all_kinds, parse_record
from torca.contracts.cloud.messages import (
    MESSAGES,
    Hello,
    RefusalAnswer,
    RefusalCode,
    Request,
    Sync,
    SyncAnswer,
    parse_message,
)
from torca.contracts.cloud.requests import RequestArgs, all_requests
from torca.contracts.cloud.schema import json_schema, render
from torca.contracts.cloud.signing import (
    CanonicalJsonError,
    DuplicateMemberError,
    canonical_json,
    from_b64url,
    loads_strict,
    record_rev,
    signed_bytes,
)

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
SCHEMA_FILE = ROOT / "docs" / "schemas" / "cloud-1.json"
NOW = datetime(2026, 12, 16, 10, 0, tzinfo=UTC)

R30_KINDS = {
    "host",
    "queue",
    "tqueue",
    "ticket",
    "ticket_text",
    "run",
    "result",
    "pause",
    "budget",
    "quota",
    "project",
    "repo",
    "notice",
    "sample",
    "plan",
}
MERGER_KINDS = {"merge_lane", "merge_entry", "merge_run", "merge_cause"}

# Golden examples that round-trip exactly; the *_forward ones carry fields from the future.
GOLDEN = [
    "hello",
    "hello_answer",
    "sync",
    "sync_refused",
    "sync_answer",
    "sync_answer_host",
    "sync_host_results",
    "sync_answer_tickets",
    "sync_ticket_results",
    "sync_answer_queues",
    "sync_queue_results",
    "sync_answer_projects",
    "sync_project_results",
    "sync_project_refused",
    "logs",
    "logs_answer",
    "rotate",
    "rotate_answer",
    "bye",
    "bye_answer",
    "refusal",
]
FORWARD = ["sync_forward", "sync_answer_forward", "hello_1_5"]


def _load(name: str) -> dict[str, Any]:
    data: dict[str, Any] = json.loads((HERE / f"{name}.json").read_text(encoding="utf-8"))
    return data


@pytest.mark.parametrize("name", GOLDEN)
def test_golden_examples_round_trip(name: str) -> None:
    data = _load(name)
    message = parse_message(data)
    assert type(message) is MESSAGES[data["message"]]
    assert message.schema_ == PROTOCOL == data["schema"]

    # Parsed and dumped again, the example is unchanged, field for field.
    assert message.model_dump(mode="json") == data
    assert parse_message(json.loads(message.to_json())) == message

    # Every typed record is a known kind whose data round-trips, and its rev is the hash of data.
    if isinstance(message, Sync):
        for record in message.records:
            typed = parse_record(record)
            assert typed is not None
            assert typed.model_dump(mode="json") == record.data
            assert typed.record_key() == record.key
            assert record.rev == record_rev(record.data)
            assert typed.to_record(record.as_of) == record

    # A different major is a version error, as for every torca contract.
    with pytest.raises(ContractVersionError):
        parse_message({**data, "schema": "torca.cloud/2"})


def test_golden_examples_cover_every_message_and_kind() -> None:
    seen = {_load(name)["message"] for name in GOLDEN}
    assert seen == set(MESSAGES)
    kinds = {record["kind"] for record in _load("sync")["records"]}
    assert kinds == R30_KINDS | MERGER_KINDS == set(all_kinds())
    refusal = RefusalAnswer.model_validate(_load("refusal")).refusal
    assert refusal.code == RefusalCode.UPGRADE_REQUIRED
    refused = Sync.model_validate(_load("sync_refused")).results[0]
    assert refused.state == "refused"
    assert refused.refusal is not None
    assert refused.refusal.code == RefusalCode.CHANGED


@pytest.mark.parametrize("name", GOLDEN + FORWARD)
def test_golden_examples_match_schema(name: str) -> None:
    validator = jsonschema.Draft202012Validator(json_schema())
    validator.validate(_load(name))
    for record in _load(name).get("records", []):
        ref = json_schema()["x-torca-kinds"].get(record["kind"])
        if ref is not None:
            sub = {**json_schema(), "$ref": ref}
            sub.pop("oneOf")
            jsonschema.Draft202012Validator(sub).validate(record["data"])


def test_schema_file_is_current() -> None:
    published = SCHEMA_FILE.read_text(encoding="utf-8")
    assert published == render(), (
        "docs/schemas/cloud-1.json is out of date; regenerate it with:\n"
        "uv run python -m torca.contracts.cloud.schema > docs/schemas/cloud-1.json"
    )
    schema = json.loads(published)
    jsonschema.Draft202012Validator.check_schema(schema)
    assert schema["title"] == PROTOCOL
    assert set(schema["x-torca-kinds"]) == set(all_kinds())


def test_unknown_kind_and_field_are_ignored() -> None:
    raw = _load("sync_forward")
    sync = Sync.model_validate(raw)

    # The unknown top-level field is dropped; nothing fails.
    assert "compression_hint" not in sync.model_dump()

    # The record of an unknown kind stays an untyped Record and is kept out of typed data.
    assert [record.kind for record in sync.records] == ["host", "hologram"]
    typed = [parse_record(record) for record in sync.records]
    assert typed[1] is None
    host = typed[0]
    assert isinstance(host, KindData)
    assert host.KIND == "host"
    # Unknown fields in the envelope and in data are not in the typed data.
    assert "gpu" not in host.model_dump()
    assert "shard" not in sync.records[0].model_dump()

    # An event of an unknown type with an unknown field parses.
    assert sync.events[0].type == "warp.engaged"
    assert "warp_factor" not in sync.events[0].model_dump()

    # The service side: an answer with unknown fields, an unknown request field and a topic field.
    raw_answer = _load("sync_answer_forward")
    answer = SyncAnswer.model_validate(raw_answer)
    assert "dark_mode" not in answer.model_dump()
    assert "priority" not in answer.requests[0].model_dump()
    assert answer.topics[0].source == "log"

    # The signature covers the request as received, unknown member included: verifying the raw
    # object works, rebuilding it from the model would not.
    raw_request = raw_answer["requests"][0]
    assert "priority" in raw_request
    rebuilt = answer.requests[0].model_dump(mode="json")
    assert signed_bytes(raw_request) != signed_bytes(rebuilt)
    _verify(raw_request["signature"], signed_bytes(raw_request))

    # Unknown values of enumerated fields are kept as text.
    record = Record.model_validate(
        {
            "kind": "run",
            "key": "t1-r1",
            "rev": "x",
            "as_of": "2026-12-16T10:00:00Z",
            "data": {"job_key": "t1-r1", "state": "teleporting", "phase": "warp"},
        }
    )
    run = parse_record(record)
    assert run is not None
    assert run.model_dump()["state"] == "teleporting"


def _verify(signature: str, data: bytes) -> None:
    """Check an example signature with the fake public key (the primitive is R3-CMDCORE's)."""
    ed25519 = pytest.importorskip("cryptography.hazmat.primitives.asymmetric.ed25519")
    public = from_b64url(_load("signing")["test_key"]["public_key"])
    ed25519.Ed25519PublicKey.from_public_bytes(public).verify(from_b64url(signature), data)


def test_ticket_request_examples_verify_and_fit_their_arguments() -> None:
    for raw in _load("sync_answer_tickets")["requests"]:
        _verify(raw["signature"], signed_bytes(raw))
        model = all_requests()[raw["name"]]
        assert model.SCOPE == raw["scope"] == "tickets"
        model.model_validate(raw["args"])
    results = Sync.model_validate(_load("sync_ticket_results")).results
    assert [r.state for r in results] == ["done", "refused", "done", "refused"]


def test_queue_request_examples_verify_and_fit_their_arguments() -> None:
    names = []
    for raw in _load("sync_answer_queues")["requests"]:
        _verify(raw["signature"], signed_bytes(raw))
        model = all_requests()[raw["name"]]
        assert model.SCOPE == raw["scope"] == "tickets"
        model.model_validate(raw["args"])
        key = {"queue.add": "projects", "host.labels": "labels"}.get(raw["name"], "queue")
        assert raw["args"][key]
        names.append(raw["name"])
    assert sorted(set(names)) == sorted(
        n for n in all_requests() if n.startswith("queue.") or n == "host.labels"
    )
    results = Sync.model_validate(_load("sync_queue_results")).results
    assert [r.state for r in results].count("refused") == 2


def test_a_service_that_does_not_know_tqueue_ignores_it(monkeypatch: pytest.MonkeyPatch) -> None:
    from torca.contracts.cloud import kinds

    older = {k: v for k, v in all_kinds().items() if k != "tqueue"}
    monkeypatch.setattr(kinds, "all_kinds", lambda: older)
    message = parse_message(_load("sync"))
    assert isinstance(message, Sync)
    tqueue = next(r for r in message.records if r.kind == "tqueue")
    assert kinds.parse_record(tqueue) is None
    # The route record ``queue`` that an older web app reads is still there, unchanged.
    route = next(r for r in message.records if r.kind == "queue")
    assert kinds.parse_record(route) is not None
    assert set(route.data) == {"route", "unstarted", "running", "hosts", "no_host"}


def test_a_service_that_does_not_know_the_merger_kinds_ignores_them(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from torca.contracts.cloud import kinds

    older = {k: v for k, v in all_kinds().items() if k not in MERGER_KINDS}
    monkeypatch.setattr(kinds, "all_kinds", lambda: older)
    message = parse_message(_load("sync"))
    assert isinstance(message, Sync)
    merger = [r for r in message.records if r.kind in MERGER_KINDS]
    assert {r.kind for r in merger} == MERGER_KINDS
    assert all(kinds.parse_record(r) is None for r in merger)
    others = [r for r in message.records if r.kind not in MERGER_KINDS]
    assert all(kinds.parse_record(r) is not None for r in others)


def test_a_hello_of_an_older_bridge_still_parses() -> None:
    hello = parse_message(_load("hello_1_5"))
    assert isinstance(hello, Hello)
    assert hello.policy.host_actions is True
    assert hello.policy.ticket_actions is False
    assert hello.policy.requests == []


def test_signed_bytes_match_example() -> None:
    fixture = _load("signing")

    for case in fixture["canonical"]:
        assert canonical_json(case["value"]) == case["bytes_utf8"].encode("utf-8")
    for case in fixture["not_canonical"]:
        with pytest.raises(CanonicalJsonError):
            canonical_json(case["value"])

    request = fixture["request"]
    expected = request["signed_bytes_utf8"].encode("utf-8")
    assert signed_bytes(request["raw"]) == expected
    assert expected.startswith(b"torca.cloud/1 request\n{")
    assert b'"signature"' not in expected
    # The request in the sync answer is this very request.
    assert _load("sync_answer")["requests"][0] == request["raw"]
    Request.model_validate(request["raw"])
    _verify(request["raw"]["signature"], expected)

    chain = fixture["next_key_chain"]
    chained = chain["signed_bytes_utf8"].encode("utf-8")
    assert signed_bytes(chain["raw"], "key") == chained
    assert chained.startswith(b"torca.cloud/1 key\n{")
    assert _load("hello_answer")["keys"][1] == chain["raw"]
    _verify(chain["raw"]["signature"], chained)

    # The fake keys are what the fixture says they are.
    ed25519 = pytest.importorskip("cryptography.hazmat.primitives.asymmetric.ed25519")
    serialization = pytest.importorskip("cryptography.hazmat.primitives.serialization")
    for name in ("test_key", "next_key"):
        seed = fixture[name]["seed_utf8"].encode("ascii")
        public = ed25519.Ed25519PrivateKey.from_private_bytes(seed).public_key()
        raw = public.public_bytes(serialization.Encoding.Raw, serialization.PublicFormat.Raw)
        assert raw == from_b64url(fixture[name]["public_key"])

    # Any change to a signed member changes the bytes.
    tampered = {**request["raw"], "args": {"ticket_id": 43}}
    assert signed_bytes(tampered) != expected


# Registry -----------------------------------------------------------------------------------------


@pytest.fixture
def plugin_root(tmp_path: Path) -> Iterator[Path]:
    """A temporary import root; packages written into it are importable during the test."""
    sys.path.insert(0, str(tmp_path))
    before = set(sys.modules)
    try:
        yield tmp_path
    finally:
        sys.path.remove(str(tmp_path))
        for name in set(sys.modules) - before:
            del sys.modules[name]


def _package(root: Path, name: str, modules: dict[str, str]) -> str:
    package = root / name
    package.mkdir()
    (package / "__init__.py").write_text("", encoding="utf-8")
    for module, source in modules.items():
        (package / f"{module}.py").write_text(textwrap.dedent(source), encoding="utf-8")
    # The finder caches directory listings; on coarse mtimes it would not see the new package.
    importlib.invalidate_caches()
    return name


_COLLECTOR = """
    from torca.cloud.registry import Collector
    from torca.contracts.cloud.kinds.queue import QueueData

    class Queues(Collector):
        KIND = "queue"

        def collect(self, ctx):
            return [QueueData(route="default")]
"""

_HANDLER = """
    from torca.cloud.registry import RequestHandler
    from torca.contracts.cloud.requests import RequestArgs

    class CancelArgs(RequestArgs):
        NAME = "ticket.cancel"
        SCOPE = "tickets"
        ticket_id: int

    class Cancel(RequestHandler[CancelArgs]):
        NAME = "ticket.cancel"
        SCOPE = "tickets"
        Args = CancelArgs

        def run(self, ctx, args, expect):
            return {"cancelled": args.ticket_id}
"""

_TOPIC = """
    from torca.cloud.registry import TopicSource

    class RunLog(TopicSource):
        SOURCE = "log"
        SHARE = "logs"

        def answer(self, ctx, topic):
            yield from ()
"""


def test_registry_discovers_modules(plugin_root: Path) -> None:
    # Record kinds: every R3.0 kind, one module each, found by scanning.
    assert set(registry.kinds()) == R30_KINDS | MERGER_KINDS
    for kind, model in registry.kinds().items():
        assert model.__module__ == f"torca.contracts.cloud.kinds.{kind}"

    # The shipped collectors are one per state kind (R3-ONE-COLLECT); one topic source answers
    # ``log:<run key>`` (R3-LOGS); one request handler per request of the contract.
    assert set(registry.collectors()) == {
        "budget",
        "host",
        "pause",
        "plan",
        "project",
        "quota",
        "repo",
        "run",
        "ticket",
        "ticket_text",
        "tqueue",
    }  # fmt: skip  (the merger's four kinds stay in the contract, with no collector)
    assert set(registry.handlers()) == set(all_requests()) == {
        "pause_host", "resume_host",
        "ticket.approve", "ticket.hold", "ticket.set_priority", "ticket.move",
        "project.set", "host.labels",
        "queue.add", "queue.set", "queue.rename", "queue.delete", "queue.restore",
        "queue.assign", "queue.pause", "queue.resume",
    }  # fmt: skip
    assert set(registry.topic_sources()) == {"log"}
    # A package that does not exist (yet) is an empty seam, not an error.
    assert registry.collectors("torca.cloud.no_such_package") == {}

    # One new file per entry is all it takes; helpers starting with "_" are skipped.
    pkg = _package(
        plugin_root,
        "seams_ok",
        {
            "queues": _COLLECTOR,
            "cancel": _HANDLER,
            "run_log": _TOPIC,
            "_helpers": "raise RuntimeError('helpers are not entries')\n",
        },
    )
    collectors = registry.collectors(pkg)
    handlers = registry.handlers(pkg)
    topics = registry.topic_sources(pkg)
    assert list(collectors) == ["queue"]
    assert list(handlers) == ["ticket.cancel"]
    assert list(topics) == ["log"]

    # The entries work through the seam interfaces.
    collected = list(collectors["queue"]().collect(None))  # type: ignore[arg-type]
    assert collected[0].to_record(NOW).key == "default"
    handler = handlers["ticket.cancel"]
    args = handler.Args.model_validate({"ticket_id": 7})
    assert handler().run(None, args, {}) == {"cancelled": 7}  # type: ignore[arg-type]
    with pytest.raises(ValidationError):  # request arguments are strict
        handler.Args.model_validate({"ticket_id": 7, "force": True})
    assert issubclass(handler.Args, RequestArgs)


def test_registry_refuses_bad_entries(plugin_root: Path) -> None:
    dup = _package(plugin_root, "seams_dup", {"a": _COLLECTOR, "b": _COLLECTOR})
    with pytest.raises(ValueError, match="two collector entries named 'queue'"):
        registry.collectors(dup)

    unknown = _package(
        plugin_root, "seams_kind", {"x": _COLLECTOR.replace('KIND = "queue"', 'KIND = "nope"')}
    )
    with pytest.raises(registry.SeamError, match="unknown record kind 'nope'"):
        registry.collectors(unknown)

    share = _package(
        plugin_root, "seams_scope", {"x": _HANDLER.replace('SCOPE = "tickets"', 'SCOPE = "share"')}
    )
    with pytest.raises(registry.SeamError, match="SCOPE"):
        registry.handlers(share)


def test_duplicate_member_names_are_refused() -> None:
    assert loads_strict('{"a":1,"b":{"c":2}}') == {"a": 1, "b": {"c": 2}}
    with pytest.raises(DuplicateMemberError):
        loads_strict('{"args":{"ticket_id":1,"ticket_id":2},"signature":"x"}')
    with pytest.raises(DuplicateMemberError):
        loads_strict('{"signature":"x","signature":"y"}')


def test_project_request_examples_verify_and_fit_their_arguments() -> None:
    for raw in _load("sync_answer_projects")["requests"]:
        _verify(raw["signature"], signed_bytes(raw))
        model = all_requests()[raw["name"]]
        assert raw["name"] == "project.set"
        assert model.SCOPE == raw["scope"] == "tickets"
        model.model_validate(raw["args"])
    results = Sync.model_validate(_load("sync_project_results")).results
    assert [r.state for r in results] == ["done", "done", "refused"]
    # Undo is built from the result alone: ``old`` set again, ``old_unset`` reset.
    undo = results[0].result
    assert undo["old"] == {"weight": 2}
    assert undo["old_unset"] == ["max_running"]
    model = all_requests()["project.set"]
    model.model_validate({"project": "api", **undo["old"], "reset": undo["old_unset"]})


def test_project_set_refused_example_says_the_setting_moved_to_the_queue() -> None:
    (result,) = Sync.model_validate(_load("sync_project_refused")).results
    assert result.state == "refused"
    assert result.refusal is not None
    assert result.refusal.code == RefusalCode.CHANGED
    assert "moved to the queue" in result.refusal.reason
    assert result.result["moved_to"] == "queue"
    # What it points to exists.
    assert set(result.result["use"]) <= set(all_requests())


# The previous version of the contract: the examples as they were stored before ``repo``.
PREVIOUS = HERE / "previous"


def _previous(name: str) -> dict[str, Any]:
    data: dict[str, Any] = json.loads((PREVIOUS / f"{name}.json").read_text(encoding="utf-8"))
    return data


def test_previous_examples_still_pass_the_schema_and_parse() -> None:
    validator = jsonschema.Draft202012Validator(json_schema())
    for name in ("sync", "sync_answer_projects", "sync_project_results"):
        validator.validate(_previous(name))
    sync = Sync.model_validate(_previous("sync"))
    for record in sync.records:
        typed = parse_record(record)
        assert typed is not None
        sub = {**json_schema(), "$ref": json_schema()["x-torca-kinds"][record.kind]}
        sub.pop("oneOf")
        jsonschema.Draft202012Validator(sub).validate(record.data)
        # Additive: every field of the old record is still there with the value it had.
        shown = typed.model_dump(mode="json")
        for field in record.data:
            assert field in shown, (record.kind, field)


def test_new_records_keep_every_field_an_older_web_app_reads() -> None:
    """The new example against the previous one: only the project's share and limit changed."""
    old = {(r["kind"], r["key"]): r["data"] for r in _previous("sync")["records"]}
    new = {(r["kind"], r["key"]): r["data"] for r in _load("sync")["records"]}
    assert set(old) <= set(new)
    assert ("repo", "web") in new
    assert ("repo", "web") not in old
    fixed = {"weight", "max_running", "set_by", "set_at", "digest"}
    for key, data in old.items():
        for field, value in data.items():
            if key == ("project", "web") and field in fixed:
                assert new[key][field] is None  # the fixed value of "not set"
            else:
                assert new[key][field] == value, (key, field)
    assert new[("ticket", "42")]["repo"] == new[("ticket", "42")]["project"]


def test_a_service_that_does_not_know_repo_ignores_it(monkeypatch: pytest.MonkeyPatch) -> None:
    from torca.contracts.cloud import kinds

    older = {k: v for k, v in all_kinds().items() if k != "repo"}
    monkeypatch.setattr(kinds, "all_kinds", lambda: older)
    message = parse_message(_load("sync"))
    assert isinstance(message, Sync)
    repo = next(r for r in message.records if r.kind == "repo")
    assert kinds.parse_record(repo) is None
    project = next(r for r in message.records if r.kind == "project")
    assert kinds.parse_record(project) is not None


def test_previous_project_set_requests_still_fit_their_arguments() -> None:
    """The new Bridge on an older web app: its stored requests parse; the Bridge refuses them
    (``tests/unit/cloud/test_project_actions.py`` runs them)."""
    for raw in _previous("sync_answer_projects")["requests"]:
        all_requests()[raw["name"]].model_validate(raw["args"])
