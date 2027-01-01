"""The public docs name no private hosts, addresses or e-mails, and cover what operators need."""

from __future__ import annotations

import ipaddress
import re
import types
import typing
from pathlib import Path

import pytest
from pydantic import BaseModel

from torca.config.schema import HostConfig, TorcaConfig

ROOT = Path(__file__).resolve().parents[2]
DOCS_DIR = ROOT / "docs"
DOCS = [
    ROOT / "README.md",
    *sorted(p for p in DOCS_DIR.rglob("*") if p.is_file()),
    *sorted((ROOT / "plugins").glob("*/docs/*.md")),
]
TEXT_DOCS = [p for p in DOCS if p.suffix not in {".png", ".jpg", ".gif"}]

#: Public sites the docs may link to. Reserved example names are allowed as well.
PUBLIC_HOSTS = {
    "pypi.org",
    "astral.sh",
    "claude.ai",
    "docs.astral.sh",
    "github.com",
    "gitlab.com",
    "img.shields.io",
    "json-schema.org",
    "prefect.io",
    "raw.githubusercontent.com",
    "torcahq.com",
    "www.prefect.io",
}
#: GitHub's own committer of commits made in the browser: nobody's address, the same everywhere.
#: And the project's public contact.
PUBLIC_EMAILS = {"noreply@github.com", "hello@torcahq.com"}
#: Names that look like hosts but are not: the protocol `torca.cloud/1` and Python module paths.
NOT_HOSTS = {"torca.cloud", "torca.contracts.cloud"}
_RESERVED = re.compile(r"(?:^|\.)(?:example\.(?:com|org|net|internal)|localhost)$")
_URL_HOST = re.compile(r"\b(?:https?|ssh|git|wss?)://(?:[^/\s@'\"`]*@)?([^/\s:'\"`)\]]+)")
_BARE_HOST = re.compile(
    r"(?<![\w./-])((?:[a-z0-9-]+\.)+"
    r"(?:com|org|net|io|ai|dev|app|cloud|local|lan|internal|home|arpa|de|uk|eu))(?![\w-])",
    re.IGNORECASE,
)
_EMAIL = re.compile(r"[\w.+-]+@(?:[\w-]+\.)+[a-z]{2,}", re.IGNORECASE)
_IPV4 = re.compile(r"(?<![\w.])(\d{1,3}(?:\.\d{1,3}){3})(?![\w.]*\d)")
_IPV6 = re.compile(r"(?<![\w:])((?:[0-9a-f]{0,4}:){2,7}[0-9a-f]{0,4})(?![\w:])", re.IGNORECASE)


def _allowed_host(host: str) -> bool:
    host = host.lower().rstrip(".")
    if host.startswith("<") or host in PUBLIC_HOSTS | NOT_HOSTS or _RESERVED.search(host):
        return True
    try:
        return ipaddress.ip_address(host.strip("[")).is_loopback
    except ValueError:
        return False


def problems(text: str) -> list[str]:
    found = [f"e-mail {m}" for m in _EMAIL.findall(text) if m not in PUBLIC_EMAILS]
    found += [f"host {h}" for h in _URL_HOST.findall(text) if not _allowed_host(h)]
    found += [f"host {h}" for h in _BARE_HOST.findall(text) if not _allowed_host(h)]
    for candidate in _IPV4.findall(text) + _IPV6.findall(text):
        try:
            address = ipaddress.ip_address(candidate)
        except ValueError:
            continue
        if not address.is_loopback:
            found.append(f"address {candidate}")
    return found


@pytest.mark.parametrize("path", TEXT_DOCS, ids=lambda p: str(p.relative_to(ROOT)))
def test_docs_hygiene(path: Path) -> None:
    assert problems(path.read_text(encoding="utf-8")) == []


@pytest.mark.parametrize(
    "text",
    [
        "ssh build-box.lan",
        "1+someone@users.noreply.github.com",
        "someone@github.com",
        "http://buildbox:4210",
        "see host.example-corp.com",
        "listen on 10.1.2.3",
        "address fd00::12",
        "mail someone@example.org",
        "mail someone@torcahq.com",
    ],
)
def test_hygiene_check_catches(text: str) -> None:
    assert problems(text)


def test_operations_doc_sections() -> None:
    operations = (DOCS_DIR / "operations.md").read_text(encoding="utf-8")
    headings = re.findall(r"^## (.+)$", operations, re.MULTILINE)
    wanted = [
        "Bridge",
        "Linux worker",
        "WSL2 worker",
        "Tokens",
        "Runbook",
        "Upgrade",
        "Security limits",
    ]
    assert set(wanted) <= set(headings)
    wsl = operations.split("\n## WSL2 worker\n")[1].split("\n## ")[0]
    assert "scheduled task" in wsl
    assert "torca worker run" in wsl

    configuration = (DOCS_DIR / "configuration.md").read_text(encoding="utf-8")
    for name in (*TorcaConfig.model_fields, *HostConfig.model_fields):
        assert re.search(rf"\[{name}[\].]|`{name}`", configuration), f"table or key {name}"


def _models(annotation: object) -> list[type[BaseModel]]:
    if isinstance(annotation, type) and issubclass(annotation, BaseModel):
        return [annotation]
    if typing.get_origin(annotation) in (dict, list, typing.Union, types.UnionType):
        return [m for a in typing.get_args(annotation) for m in _models(a)]
    return []


def _keys(model: type[BaseModel]) -> set[str]:
    keys: set[str] = set()
    for name, field in model.model_fields.items():
        nested = _models(field.annotation)
        if not nested:
            keys.add(name)
        for inner in nested:
            keys |= _keys(inner)
    return keys


def test_configuration_doc_names_every_key() -> None:
    configuration = (DOCS_DIR / "configuration.md").read_text(encoding="utf-8")
    missing = sorted(
        key
        for key in _keys(TorcaConfig) | _keys(HostConfig)
        if not re.search(rf"[`{{\[ ]{key}[`,}}\] ]", configuration)
    )
    assert missing == []
