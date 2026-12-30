"""``docs/configuration.md`` names every key of ``torca.toml``, ``host.toml`` and the plug-ins.

A table's keys must appear as `` `key` `` in the section of that table, a plug-in's in the section
of that plug-in.
"""

from __future__ import annotations

import re
import typing
from collections.abc import Iterator
from pathlib import Path

from pydantic import BaseModel

from torca import plugins
from torca.config.schema import HostConfig, TorcaConfig
from torca.runners.merge import MergeOptions

DOC = Path(__file__).resolve().parents[2] / "docs" / "configuration.md"

PLUGIN_TITLES: dict[plugins.PluginKind, str] = {
    "notifier": "Channel",
    "publisher": "Publisher",
    "runner": "Runner",
}
#: The nested models a plug-in class may declare.
MODEL_ATTRIBUTES = ("Config", "ConfigModel", "OptionsModel")
#: Option models that their plug-in class does not point to.
OTHER_MODELS: dict[tuple[str, str], type[BaseModel]] = {
    ("runner", "merge"): MergeOptions,
}


def _sections() -> dict[str, str]:
    """``{heading: text up to the next heading}``; fenced code holds no headings."""
    sections: dict[str, str] = {}
    heading, fenced = "", False
    for line in DOC.read_text(encoding="utf-8").splitlines():
        fenced ^= line.startswith("```")
        match = None if fenced else re.match(r"#+ (.+)$", line)
        if match:
            heading = match[1]
            assert heading not in sections, f"two headings {heading!r}"
            sections[heading] = ""
        elif heading:
            sections[heading] += line + "\n"
    return sections


def _nested(annotation: object, path: str) -> Iterator[tuple[type[BaseModel], str]]:
    """The models inside ``annotation``, each with the name of its table."""
    if isinstance(annotation, type) and issubclass(annotation, BaseModel):
        yield annotation, path
        return
    args = typing.get_args(annotation)
    # A dict of models is one table per name; ``[tickets.kinds]`` holds them as inline tables.
    if typing.get_origin(annotation) is dict and path != "tickets.kinds":
        path += ".<name>"
    for arg in args:
        yield from _nested(arg, path)


def _tables(model: type[BaseModel], path: str = "") -> Iterator[tuple[str, type[BaseModel]]]:
    yield path, model
    for name, field in model.model_fields.items():
        for inner, table in _nested(field.annotation, f"{path}.{name}" if path else name):
            yield from _tables(inner, table)


def _section(sections: dict[str, str], file: str, table: str) -> str:
    if not table:
        return sections.get(f"{file}: top level", "")
    names = (f"`[{table}]`", f"`[[{table}]]`")
    for heading, text in sections.items():
        if heading.startswith(f"{file}: ") and any(name in heading for name in names):
            return text
    return ""


def _documented(name: str) -> str:
    """The word the document uses: a repository profile is ``repos`` (LEAN-REPOS-CONFIG)."""
    return "repos" + name.removeprefix("projects") if name.split(".")[0] == "projects" else name


def test_every_config_key_documented() -> None:
    sections = _sections()
    missing = [
        f"{file} [{_documented(table)}] {_documented(key)}"
        for file, root in (("torca.toml", TorcaConfig), ("host.toml", HostConfig))
        for table, model in _tables(root)
        for key in model.model_fields
        if f"`{_documented(key)}`" not in _section(sections, file, _documented(table))
    ]
    assert missing == []


def test_every_plugin_key_documented() -> None:
    sections = _sections()
    missing = []
    for kind, title in PLUGIN_TITLES.items():
        for name in plugins.available(kind):
            cls = plugins.load(kind, name)
            models = [getattr(cls, attr, None) for attr in MODEL_ATTRIBUTES]
            models.append(OTHER_MODELS.get((kind, name)))
            section = sections.get(f"{title} `{name}`", "")
            missing += [
                f"{kind} {name}: {key}"
                for model in models
                if model is not None
                for key in model.model_fields
                if f"`{key}`" not in section
            ]
    assert missing == []
