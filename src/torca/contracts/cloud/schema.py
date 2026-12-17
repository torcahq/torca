"""The JSON Schema of ``torca.cloud/1``, published as ``docs/schemas/cloud-1.json``.

Regenerate the file with::

    uv run python -m torca.contracts.cloud.schema > docs/schemas/cloud-1.json

``tests/contracts/cloud`` fails while the file is stale.
"""

from __future__ import annotations

import json
from typing import Any, Literal

from pydantic import BaseModel
from pydantic.json_schema import models_json_schema

from torca.contracts.cloud.base import PROTOCOL
from torca.contracts.cloud.kinds import all_kinds
from torca.contracts.cloud.messages import MESSAGES
from torca.contracts.cloud.requests import all_requests


def json_schema() -> dict[str, Any]:
    """One document: every message under ``oneOf``, and every record kind's and request's
    arguments under ``$defs`` (named in ``x-torca-kinds`` and ``x-torca-requests``).

    Receivers must not reject unknown fields: the models ignore them, and the schema does not set
    ``additionalProperties: false`` (except for request arguments, which are strict).
    """
    messages = list(MESSAGES.values())
    kinds = all_kinds()
    requests = all_requests()
    models: list[type[BaseModel]] = [*messages, *kinds.values(), *requests.values()]
    entries: list[tuple[type[BaseModel], Literal["validation"]]] = [
        (model, "validation") for model in models
    ]
    refs, schema = models_json_schema(entries, ref_template="#/$defs/{model}")
    return {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "title": PROTOCOL,
        "description": "Messages of the torca Cloud connector protocol (docs/cloud-protocol.md).",
        "oneOf": [refs[(model, "validation")] for model in messages],
        "x-torca-kinds": {
            kind: refs[(model, "validation")]["$ref"] for kind, model in kinds.items()
        },
        "x-torca-requests": {
            name: refs[(model, "validation")]["$ref"] for name, model in requests.items()
        },
        "$defs": schema.get("$defs", {}),
    }


def render() -> str:
    """The file content: indented JSON with a final newline."""
    return json.dumps(json_schema(), indent=2, ensure_ascii=False) + "\n"


if __name__ == "__main__":
    print(render(), end="")
