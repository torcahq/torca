"""Checks on the Agent SDK spike's recorded fixtures and notes (M0-E2-S4).

These tests read files only; they do not need the Agent SDK.
"""

import json
import re
import socket
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "tests" / "fixtures" / "runner_output" / "claude_agent"
NOTES = ROOT / "docs" / "agent-sdk-notes.md"

# Message types the bundled CLI sends in stream-json mode (the SDK parses these).
KNOWN_TYPES = {"system", "assistant", "user", "result", "rate_limit_event", "stream_event"}

_FAKE_UUID = re.compile(r"^00000000-0000-4000-8000-\d{12}$")
_UUID = re.compile(r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b", re.I)
_EMAIL = re.compile(r"[\w.+-]+@[\w-]+(?:\.[\w-]+)+")
_TOKENS = (
    re.compile(r"sk-ant-[A-Za-z0-9_-]+"),  # Anthropic API keys and OAuth tokens
    re.compile(r"eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+"),  # JWT
    re.compile(r"\b(?:ghp|gho|ghs|github_pat)_[A-Za-z0-9_]{10,}"),
)
_IPV4 = re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}\b")
_DOMAIN = re.compile(
    r"\b(?:[a-z0-9-]+\.)+(?:com|org|net|io|ai|dev|local|lan|internal|home|corp|cloud|arpa)\b",
    re.I,
)
_ALLOWED_DOMAINS = {
    "claude.ai",
    "claude.com",
    "code.claude.com",
    "docs.claude.com",
    "anthropic.com",
    "docs.anthropic.com",
    "api.anthropic.com",
    "example.org",
    "example.com",
    "example.internal",
}
_HOME = re.compile(r"/(?:home|Users)/(?!worker\b)[A-Za-z0-9._-]+")
_ACCOUNT_KEYS = {"accountUuid", "organizationUuid", "orgId", "orgName", "email", "account_uuid"}


def _fixture_files() -> list[Path]:
    return sorted(FIXTURES.glob("*.jsonl"))


def _walk_keys(value: object) -> set[str]:
    keys: set[str] = set()
    if isinstance(value, dict):
        for k, v in value.items():
            keys.add(str(k))
            keys |= _walk_keys(v)
    elif isinstance(value, list):
        for v in value:
            keys |= _walk_keys(v)
    return keys


def test_sdk_fixtures_scrubbed() -> None:
    files = _fixture_files()
    assert len(files) >= 5, f"expected at least five fixture streams, found {len(files)}"
    host = socket.gethostname().split(".")[0].lower()
    for path in files:
        text = path.read_text()
        name = path.name
        for rx in _TOKENS:
            leaked = [t for t in rx.findall(text) if "FAKE" not in t]
            assert not leaked, f"{name}: token-shaped value {leaked[:1]}"
        emails = [e for e in _EMAIL.findall(text) if not e.endswith("@example.org")]
        assert not emails, f"{name}: e-mail address {emails[:1]}"
        real_uuids = [u for u in _UUID.findall(text) if not _FAKE_UUID.match(u)]
        assert not real_uuids, f"{name}: unscrubbed id {real_uuids[:1]}"
        ips = [ip for ip in _IPV4.findall(text) if ip != "127.0.0.1"]
        assert not ips, f"{name}: IP address {ips[:1]}"
        domains = {d.lower() for d in _DOMAIN.findall(text)} - _ALLOWED_DOMAINS
        assert not domains, f"{name}: host name {sorted(domains)[:1]}"
        homes = _HOME.findall(text)
        assert not homes, f"{name}: home path {homes[:1]}"
        if len(host) > 3 and host not in {"localhost", "worker"}:
            assert host not in text.lower(), f"{name}: contains this machine's host name"
        for line in text.splitlines():
            keys = _walk_keys(json.loads(line))
            assert not (keys & _ACCOUNT_KEYS), f"{name}: account field {keys & _ACCOUNT_KEYS}"


def test_sdk_fixtures_parse() -> None:
    files = _fixture_files()
    assert files
    for path in files:
        lines = [ln for ln in path.read_text().splitlines() if ln.strip()]
        assert lines, f"{path.name} is empty"
        for n, line in enumerate(lines, 1):
            msg = json.loads(line)
            assert isinstance(msg, dict), f"{path.name}:{n} is not an object"
            assert msg.get("type") in KNOWN_TYPES, f"{path.name}:{n} type {msg.get('type')!r}"
        last = json.loads(lines[-1])
        assert last["type"] == "result", f"{path.name}: last message is not a result"


@pytest.mark.parametrize(
    ("name", "subtype", "is_error"),
    [
        ("success", "success", False),
        ("max_turns", "error_max_turns", True),
        ("budget_stop", "error_max_budget_usd", True),
        ("invalid_key", "success", True),
        ("auth_expired", "success", True),
    ],
)
def test_sdk_fixture_results_match_case(name: str, subtype: str, is_error: bool) -> None:
    result = json.loads((FIXTURES / f"{name}.jsonl").read_text().splitlines()[-1])
    assert result["subtype"] == subtype
    assert result["is_error"] is is_error


_CHECKS = [
    "Check 1",
    "Check 2",
    "Check 3",
    "Check 4",
    "Check 5",
    "Check 6",
    "Check 7",
    "Check 8",
    "Check 9",
    "Check 10",
]
_CLOSING = [
    "Recommendation",
    "Permission mode",
    "instructions_only options",
    "F17 answer",
    "V12 (e) answer",
]
_VERDICT = re.compile(r"\*\*Verdict:\*\*\s*(confirmed|differs: .+|not reachable|TODO\(worker1\).*)")


def test_sdk_notes_have_verdicts() -> None:
    text = NOTES.read_text()
    sections = re.split(r"(?m)^### ", text)
    for check in _CHECKS:
        body = next((s for s in sections if s.startswith((check + " ", check + ":"))), None)
        assert body is not None, f"no section for {check}"
        assert _VERDICT.search(body), f"{check} has no verdict line"
    closing = text.split("## Closing answers", 1)
    assert len(closing) == 2, "no '## Closing answers' section"
    for answer in _CLOSING:
        assert re.search(rf"(?m)^- \*\*{re.escape(answer)}:\*\* \S", closing[1]), (
            f"closing answer {answer!r} missing"
        )
