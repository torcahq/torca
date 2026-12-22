"""Reading a forge's JSON answers into small models (FORGE-ERRORS).

Each model holds only the fields torca reads; the others are ignored. An answer that does not fit
raises the caller's error class with a message that names the request and the fields, never their
values (they may hold a secret).
"""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict, ValidationError

__all__ = ["Answer", "parse", "parse_list"]


class Answer(BaseModel):
    """Part of a forge's answer. Unknown fields are ignored; inputs never enter error messages."""

    model_config = ConfigDict(extra="ignore", frozen=True, hide_input_in_errors=True)


def parse[A: Answer](model: type[A], data: object, what: str, error: type[Exception]) -> A:
    """``data`` read into ``model``; else ``error`` naming ``what`` (the request) and the fields."""
    try:
        return model.model_validate(data)
    except ValidationError as e:
        raise error(_message(what, e)) from None


def parse_list[A: Answer](
    model: type[A], data: object, what: str, error: type[Exception]
) -> list[A]:
    """``data``, a JSON list, read item by item into ``model``; else ``error`` as :func:`parse`."""
    if not isinstance(data, list):
        raise error(f"the answer to {what} is not a list")
    found = []
    for index, item in enumerate(data):
        try:
            found.append(model.model_validate(item))
        except ValidationError as e:
            raise error(_message(what, e, index)) from None
    return found


def _message(what: str, e: ValidationError, index: int | None = None) -> str:
    """Names the fields that do not fit, as ``head.sha`` or ``3.html_url`` (item 3 of a list)."""
    first = [] if index is None else [str(index)]
    fields = sorted({".".join(first + [str(p) for p in err["loc"]]) for err in e.errors()})
    return f"the answer to {what} does not fit: {', '.join(f or 'answer' for f in fields)}"
