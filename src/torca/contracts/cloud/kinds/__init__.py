"""Record kinds of ``torca.cloud/1``: one module per kind, found by scanning this package.

Adding a kind is one new module here with one :class:`~torca.contracts.cloud.base.KindData`
subclass; nothing else is edited (plan decision B3). A receiver that meets a kind it does not know
keeps the record untyped and ignores it (:func:`parse_record` returns ``None``).
"""

from __future__ import annotations

from functools import cache

from torca.contracts.cloud.base import KindData, Record
from torca.contracts.cloud.discover import classes_in, index_by


@cache
def all_kinds() -> dict[str, type[KindData]]:
    """Every known record kind: ``KIND`` to its data model, sorted by kind."""
    found = classes_in(__name__, KindData, lambda cls: isinstance(cls.__dict__.get("KIND"), str))
    return index_by(found, "KIND", "record kind")


def parse_record(record: Record) -> KindData | None:
    """The typed ``data`` of ``record``, or ``None`` for a kind this torca does not know.

    Unknown fields inside ``data`` are dropped. Bad data of a known kind raises
    ``pydantic.ValidationError``.
    """
    model = all_kinds().get(record.kind)
    if model is None:
        return None
    return model.model_validate(record.data)
