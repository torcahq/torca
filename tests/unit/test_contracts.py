"""Wire contracts (SPEC §4): golden fixtures, version checks, degradation and size limits."""

import importlib
import json
import pkgutil
import typing
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from pydantic import BaseModel, SecretBytes, SecretStr, ValidationError

import torca.contracts
import torca.model
from torca.contracts.base import (
    CONTRACT_MAJOR,
    DETAIL_MAX_BYTES,
    JOBSPEC_MAX_BYTES,
    SUMMARY_MAX_BYTES,
    TRUNCATION_MARKER,
    Contract,
    ContractVersionError,
    check_schema,
    truncate_utf8,
    truncate_utf8_tail,
)
from torca.contracts.event import JobEvent
from torca.contracts.hostreport import (
    HOSTREPORT_MAX_BYTES,
    GuardStatus,
    HostReport,
    HostReportTooLarge,
    HostSettings,
    RunnerStatus,
    RunningJob,
    fit_host_report,
    host_variable_name,
)
from torca.contracts.jobresult import MAX_RESULT_EVENTS, VERIFY_TAIL_MAX_BYTES, JobResult
from torca.contracts.jobspec import JobSpec
from torca.contracts.pauses import PausesEnvelope
from torca.model import JobPhase, Outcome

FIXTURES = Path(__file__).resolve().parents[1] / "contracts" / "v1"
NOW = datetime(2026, 12, 16, 10, 0, tzinfo=UTC)

CONTRACTS: dict[str, type[Contract]] = {
    "jobspec": JobSpec,
    "jobresult": JobResult,
    "hostreport": HostReport,
    "pauses": PausesEnvelope,
    "event": JobEvent,
}


def _fixture(name: str) -> dict[str, Any]:
    data: dict[str, Any] = json.loads((FIXTURES / f"{name}.json").read_text(encoding="utf-8"))
    return data


@pytest.mark.parametrize("name", sorted(CONTRACTS))
def test_contract_fixtures(name: str) -> None:
    model = CONTRACTS[name]
    data = _fixture(name)

    # Each golden fixture parses, and round-trips through JSON unchanged.
    parsed = model.model_validate(data)
    assert parsed.schema_ == f"torca.{name}/{CONTRACT_MAJOR}"
    assert model.model_validate_json(parsed.to_json()) == parsed
    assert json.loads(parsed.to_json())["schema"] == f"torca.{name}/1"

    # An extra field (top level and nested) is ignored.
    extra = {**data, "added_in_a_later_minor": {"x": 1}}
    assert model.model_validate(extra) == parsed
    assert "added_in_a_later_minor" not in parsed.to_json()

    # A major mismatch raises ContractVersionError (not a ValidationError), even when other fields
    # changed shape in that major.
    with pytest.raises(ContractVersionError) as err:
        model.model_validate({"schema": f"torca.{name}/2", "something": "else"})
    assert (err.value.name, err.value.major, err.value.expected) == (name, 2, 1)

    # Another contract's schema, or a malformed one, is a plain validation error.
    other = "event" if name != "event" else "pauses"
    for bad in (f"torca.{other}/1", "torca.thing", f"{name}/1"):
        with pytest.raises(ValidationError):
            model.model_validate({**data, "schema": bad})


def test_contract_fixtures_nested_extra_ignored() -> None:
    data = _fixture("jobspec")
    data["runner"] = {**data["runner"], "region": "eu", "tier": "pro"}
    data["repo"] = {**data["repo"], "local_path": "/srv/repo"}
    data["tier"], data["queue"] = "high", "default@claude"
    spec = JobSpec.model_validate(data)
    dumped = json.loads(spec.to_json())
    assert "region" not in dumped["runner"]
    assert "tier" not in dumped
    assert "queue" not in dumped


def test_contract_fixtures_unknown_outcome_degrades() -> None:
    data = {**_fixture("jobresult"), "outcome": "exploded_in_v1_7"}
    result = JobResult.model_validate(data)
    assert result.outcome is Outcome.INFRA_FAILURE
    assert "exploded_in_v1_7" in result.detail
    assert result.detail.endswith("usage window five_hour exhausted")

    bare = JobResult.model_validate({"job_key": "k", "outcome": "nope"})
    assert bare.outcome is Outcome.INFRA_FAILURE
    assert bare.detail == "unknown outcome 'nope'"


def test_contract_fixtures_optional_r31_fields_round_trip() -> None:
    data = _fixture("jobspec")
    full = JobSpec.model_validate(data)
    assert full.repo.start_ref == "torca/41-add-login/r1"
    assert full.item.external_ref == "EXT-7"
    assert full.publish.push_to is None

    pushed = {**data, "publish": {**data["publish"], "push_to": "feature/login"}}
    spec = JobSpec.model_validate(pushed)
    assert JobSpec.model_validate_json(spec.to_json()).publish.push_to == "feature/login"

    # All three are optional: absent fields read as None and round-trip as such.
    trimmed = json.loads(full.to_json())
    del trimmed["repo"]["start_ref"]
    del trimmed["publish"]["push_to"]
    del trimmed["item"]["external_ref"]
    spec = JobSpec.model_validate(trimmed)
    assert (spec.repo.start_ref, spec.publish.push_to, spec.item.external_ref) == (None, None, None)
    again = JobSpec.model_validate_json(spec.to_json())
    assert again == spec
    assert again.repo.start_ref is None
    assert again.item.external_ref is None

    event = JobEvent.model_validate(_fixture("event"))
    assert event.item is not None
    assert event.item.external_ref == "EXT-7"
    assert JobEvent.model_validate_json(event.to_json()).item == event.item


def test_jobresult_without_windows_still_parses() -> None:
    data = _fixture("jobresult")
    assert "windows" not in data
    assert JobResult.model_validate(data).windows == []

    resets = datetime(2026, 12, 16, 15, 0, tzinfo=UTC)
    data["windows"] = [
        {"window": "five_hour", "utilization": 0.85, "resets_at": resets.isoformat(), "x": 1}
    ]
    result = JobResult.model_validate_json(JobResult.model_validate(data).to_json())
    assert [(w.window, w.utilization, w.resets_at) for w in result.windows] == [
        ("five_hour", 0.85, resets)
    ]


def test_jobresult_base_commit_optional() -> None:
    data = _fixture("jobresult")
    assert "base_commit" not in data
    assert JobResult.model_validate(data).base_commit is None

    data["base_commit"] = "a" * 40
    result = JobResult.model_validate_json(JobResult.model_validate(data).to_json())
    assert result.base_commit == "a" * 40


def test_old_result_without_field_still_parses() -> None:
    data = _fixture("jobresult")
    assert "changed_files" not in data
    assert JobResult.model_validate(data).changed_files == []

    data["changed_files"] = ["README.md"]
    result = JobResult.model_validate_json(JobResult.model_validate(data).to_json())
    assert result.changed_files == ["README.md"]


def test_contract_defaults_fill_schema() -> None:
    envelope = PausesEnvelope(installation="a1b2")
    assert json.loads(envelope.to_json()) == {
        "schema": "torca.pauses/1",
        "installation": "a1b2",
        "pauses": [],
    }
    assert PausesEnvelope.model_validate({"schema_": "torca.pauses/1", "installation": "x"})


def test_check_schema() -> None:
    assert check_schema("torca.jobspec/1", "jobspec") == 1
    with pytest.raises(ContractVersionError):
        check_schema("torca.jobspec/0", "jobspec")
    with pytest.raises(ValueError, match="malformed"):
        check_schema("torca.jobspec/v1", "jobspec")
    with pytest.raises(ValueError, match="must be a string"):
        check_schema(1, "jobspec")


def test_jobspec_consistency_checks() -> None:
    data = _fixture("jobspec")
    with pytest.raises(ValidationError, match="does not match"):
        JobSpec.model_validate({**data, "job_key": "torca:a1b2:tickets:42:r2"})
    for url in ("https://user:FAKEpass@example.org/x.git", "https://FAKEtoken@example.org/x.git"):
        with pytest.raises(ValidationError, match="credentials"):
            JobSpec.model_validate({**data, "repo": {**data["repo"], "url": url}})
    ok = {**data["repo"], "url": "ssh://git@example.org/example-org/web.git"}
    assert JobSpec.model_validate({**data, "repo": ok}).repo.url.startswith("ssh://")
    for dest in ("/etc", "../up", "a/../../b", ""):
        bad = [{"url": "git@example.org:example-org/docs.git", "dest": dest}]
        with pytest.raises(ValidationError, match="dest"):
            JobSpec.model_validate({**data, "context_repos": bad})
    with pytest.raises(ValidationError):
        JobSpec.model_validate({**data, "runner": {**data["runner"], "limits": {}}})


def test_jobspec_new_fields_optional() -> None:
    data = _fixture("jobspec")
    assert "local_path" not in data["repo"]
    assert "type" not in data["publish"]
    spec = JobSpec.model_validate(data)
    assert spec.repo.local_path is None
    assert spec.publish.type is None
    repo = {**data["repo"], "url": "file:///srv/torca/repos/web.git"}
    with_fields = {
        **data,
        "repo": {**repo, "local_path": "/srv/torca/repos/web.git"},
        "publish": {**data["publish"], "type": "repos"},
    }
    parsed = JobSpec.model_validate(with_fields)
    assert parsed.repo.local_path == "/srv/torca/repos/web.git"
    assert parsed.publish.type == "repos"
    assert JobSpec.model_validate_json(parsed.to_json()) == parsed
    with pytest.raises(ValidationError, match="absolute"):
        JobSpec.model_validate({**data, "repo": {**repo, "local_path": "repos/web.git"}})


def test_jobspec_repo_http_path() -> None:
    data = _fixture("jobspec")
    assert "http_path" not in data["repo"]
    assert JobSpec.model_validate(data).repo.http_path is None
    spec = JobSpec.model_validate({**data, "repo": {**data["repo"], "http_path": "/git/web.git"}})
    assert spec.repo.http_path == "/git/web.git"
    assert JobSpec.model_validate_json(spec.to_json()) == spec
    for bad in ("git/web.git", "/git/web", "/git/../web.git", "/api/web.git", "/git/a/b.git"):
        with pytest.raises(ValidationError, match="http_path"):
            JobSpec.model_validate({**data, "repo": {**data["repo"], "http_path": bad}})


def test_size_limits() -> None:
    data = _fixture("jobspec")

    # A JobSpec just under the limit is fine; over it raises.
    base = JobSpec.model_validate(data).wire_size()
    fits = {**data, "prompt": data["prompt"] + "p" * (JOBSPEC_MAX_BYTES - base)}
    assert JobSpec.model_validate(fits).wire_size() == JOBSPEC_MAX_BYTES
    with pytest.raises(ValidationError, match="limit is 262144"):
        JobSpec.model_validate(
            {**data, "prompt": data["prompt"] + "p" * (JOBSPEC_MAX_BYTES - base + 1)}
        )
    with pytest.raises(ValidationError, match="limit"):
        JobSpec.model_validate({**data, "item": {**data["item"], "body": "ü" * JOBSPEC_MAX_BYTES}})

    # detail and summary_md are truncated to their limits, with a marker.
    result = JobResult.model_validate(
        {**_fixture("jobresult"), "detail": "d" * 10_000, "summary_md": "s" * 50_000}
    )
    assert len(result.detail.encode()) == DETAIL_MAX_BYTES
    assert len(result.summary_md.encode()) == SUMMARY_MAX_BYTES
    assert result.detail.endswith(TRUNCATION_MARKER)
    assert result.summary_md.startswith("s" * 100)
    assert result.summary_md.endswith(TRUNCATION_MARKER)
    # Multi-byte text is cut on a character boundary.
    wide = JobResult(job_key="k", outcome=Outcome.TASK_FAILED, detail="€" * 2000)
    assert len(wide.detail.encode()) <= DETAIL_MAX_BYTES
    assert wide.detail.endswith(TRUNCATION_MARKER)
    # Short text is untouched; the limit holds on assignment through model_validate only.
    assert JobResult(job_key="k", outcome=Outcome.SUCCESS, detail="ok").detail == "ok"

    tail = JobResult.model_validate(
        {
            "job_key": "k",
            "outcome": "task_failed",
            "verify": {"ran": True, "tail": "x" * 9000 + "END"},
        }
    )
    assert tail.verify.tail.endswith("END")
    assert tail.verify.tail.startswith(TRUNCATION_MARKER)
    assert len(tail.verify.tail.encode()) == VERIFY_TAIL_MAX_BYTES


def test_truncate_helpers() -> None:
    assert truncate_utf8("abc", 3) == "abc"
    assert truncate_utf8("abcdef", 3, marker="~") == "ab~"
    assert truncate_utf8("abcdef", 4, marker="…") == "a…"  # the marker is 3 bytes
    assert truncate_utf8("abcdef", 2, marker="[cut]") == "[c"
    assert truncate_utf8_tail("abcdef", 4, marker="…") == "…f"
    assert truncate_utf8_tail("abcdef", 2, marker="[cut]") == "[c"
    assert truncate_utf8_tail("abc", 9) == "abc"


def test_result_keeps_last_events() -> None:
    event = _fixture("jobresult")["events"][0]
    events = [{**event, "id": f"e{i}"} for i in range(MAX_RESULT_EVENTS + 5)]
    result = JobResult.model_validate({"job_key": "k", "outcome": "success", "events": events})
    assert [e.id for e in result.events] == [f"e{i}" for i in range(5, MAX_RESULT_EVENTS + 5)]


def _realistic_report() -> HostReport:
    guards = [
        GuardStatus(
            name=name, ok=True, detail=f"{name}: ok, measured 123.4 of 500 at {NOW:%H:%M:%S}"
        )
        for name in (
            "disk_free",
            "memory_free",
            "load",
            "runner_auth",
            "scratch_writable",
            "clock",
            "prefect_api",
            "git",
        )
    ]
    runners = {
        name: RunnerStatus(
            type=kind,
            available=True,
            authenticated=True,
            version="2.1.0",
            detail="logged in with the agent's own login; last probe 12 s ago",
        )
        for name, kind in (("claude", "claude_agent"), ("fake", "fake"))
    }
    running = [
        RunningJob(
            job_key=f"torca:a1b2:tickets:{1000 + n}:r1", phase=JobPhase.AGENT_RUNNING, slot=n
        )
        for n in range(4)
    ]
    data = _fixture("hostreport")
    return HostReport.model_validate(
        {
            **data,
            "guards": [g.model_dump() for g in guards],
            "runners": {k: v.model_dump() for k, v in runners.items()},
            "running": [r.model_dump() for r in running],
            "slots": {"limit": 4, "used": 4},
        }
    )


def test_host_report_realistic_fits() -> None:
    report = _realistic_report()
    assert report.compact_size() <= HOSTREPORT_MAX_BYTES
    assert fit_host_report(report) is report
    # The measure is the compact JSON of the variable value (V6), as in docs/prefect-notes.md.
    value = report.model_dump(mode="json")
    assert report.compact_size() == len(json.dumps(value, separators=(",", ":")).encode())


def test_host_report_trims_details_then_raises() -> None:
    report = _realistic_report()
    noisy = report.model_copy(
        update={
            "guards": [g.model_copy(update={"detail": "é" * 400}) for g in report.guards],
            "runners": {
                k: r.model_copy(update={"detail": "x" * 1500}) for k, r in report.runners.items()
            },
        }
    )
    assert noisy.compact_size() > HOSTREPORT_MAX_BYTES
    fitted = fit_host_report(noisy)
    assert fitted.compact_size() <= HOSTREPORT_MAX_BYTES
    assert all(g.detail.endswith(TRUNCATION_MARKER) for g in fitted.guards)
    assert [g.name for g in fitted.guards] == [g.name for g in noisy.guards]
    assert fitted.running == noisy.running

    huge = report.model_copy(update={"capabilities": [f"cap-{n:04d}" for n in range(600)]})
    with pytest.raises(HostReportTooLarge, match="limit is 5000"):
        fit_host_report(huge)


def test_host_report_drops_settings_when_details_are_not_enough() -> None:
    report = _realistic_report()
    settings = HostSettings(limit=2, allowed_repos=[f"acme/repo-{n:04d}" for n in range(400)])
    big = report.model_copy(update={"settings": settings})
    assert big.compact_size() > HOSTREPORT_MAX_BYTES
    fitted = fit_host_report(big)
    assert fitted.settings is None
    assert fitted.compact_size() <= HOSTREPORT_MAX_BYTES
    assert [g.name for g in fitted.guards] == [g.name for g in report.guards]


def test_host_report_non_ascii_measured_escaped() -> None:
    report = _realistic_report().model_copy(update={"capabilities": ["ü"]})
    assert "\\u00fc" in report.compact_json()


@pytest.mark.parametrize(
    ("host", "expected"),
    [
        ("host-a", "torca_host_host-a"),
        ("Worker 1", "torca_host_worker_1"),
        ("build.example.internal", "torca_host_build_example_internal"),
    ],
)
def test_host_variable_name(host: str, expected: str) -> None:
    assert host_variable_name(host) == expected


def test_host_variable_name_rejects_empty() -> None:
    with pytest.raises(ValueError, match="usable"):
        host_variable_name("...")


def _models() -> list[type[BaseModel]]:
    modules = [torca.model]
    for info in pkgutil.iter_modules(torca.contracts.__path__, "torca.contracts."):
        modules.append(importlib.import_module(info.name))
    found: list[type[BaseModel]] = []
    for module in modules:
        for value in vars(module).values():
            if isinstance(value, type) and issubclass(value, BaseModel) and value is not BaseModel:
                found.append(value)
    return found


def _types_in(annotation: object) -> list[object]:
    out = [annotation]
    for arg in typing.get_args(annotation):
        out.extend(_types_in(arg))
    return out


def test_no_secret_fields() -> None:
    models = _models()
    assert {JobSpec, JobResult, HostReport, PausesEnvelope, JobEvent} <= set(models)
    assert torca.model.WorkItem in models
    offenders = [
        f"{model.__module__}.{model.__name__}.{name}"
        for model in models
        for name, field in model.model_fields.items()
        if any(t in (SecretStr, SecretBytes) for t in _types_in(field.annotation))
    ]
    assert offenders == []


def test_no_secret_fields_detector_works() -> None:
    class Leaky(BaseModel):
        token: SecretStr | None = None
        keys: dict[str, list[SecretBytes]] = {}

    found = [
        name
        for name, field in Leaky.model_fields.items()
        if any(t in (SecretStr, SecretBytes) for t in _types_in(field.annotation))
    ]
    assert found == ["token", "keys"]


def test_contracts_import_no_prefect() -> None:
    root = Path(torca.contracts.__file__).parent
    sources = [*root.glob("*.py"), Path(torca.model.__file__)]
    for path in sources:
        text = path.read_text(encoding="utf-8")
        assert "import prefect" not in text, path
        assert "from prefect" not in text, path
