"""The ``queue`` of a new ticket (LEAN-TICKET-QUEUE): ``new``, the name of a queue that exists, or
either with the details of ``torca queue add``. Used by ``ticket add --json -``, story files and
``ticket add --queue``.

Only the shape is checked here, with the rules of :mod:`torca.queues`; whether the queue exists,
or its name is held by another queue, is read from the store (:mod:`torca.queue_store`).
"""

from typing import Annotated, Literal

from pydantic import (
    BaseModel,
    BeforeValidator,
    ConfigDict,
    WithJsonSchema,
    field_validator,
)

from torca import queues as rules
from torca.bases import check_base

__all__ = ["NEW", "QueueRef", "QueueSpec"]

#: The name that asks for a new queue with a generated name (reserved: no queue has it).
NEW = "new"


class QueueSpec(BaseModel):
    """A queue named by a new ticket, with the details to make it with when it is missing."""

    model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True, frozen=True)

    #: Left out: the same as ``new``.
    name: str = NEW
    priority: str | None = None
    weight: int | None = None
    #: A number, or ``"none"`` / ``null`` for no limit.
    max_running: int | Literal["none"] | None = None
    #: The base branch of the queue's tickets that name none (LEAN-TICKET-BASE).
    base: str | None = None
    #: What the queue is about (QUEUE-TAGS): used when the queue is made, kept sorted. Tags decide
    #: nothing. Of an existing queue they are not applied (``settings_kept``).
    tags: tuple[str, ...] | None = None

    @field_validator("name")
    @classmethod
    def _name(cls, value: str) -> str:
        # ``default`` may be named when it exists; only making a queue of that name is refused
        # (:func:`torca.queue_store.hand_over_in`). ``new`` asks for a queue with a generated name
        # (:mod:`torca.auto_queue`); no queue can have it.
        return value if value == NEW else rules.check_name(value, default=True)

    @field_validator("priority")
    @classmethod
    def _priority(cls, value: str | None) -> str | None:
        if value is not None and value not in rules.PRIORITIES:
            raise ValueError(f"priority must be one of {', '.join(rules.PRIORITIES)}")
        return value

    @field_validator("weight")
    @classmethod
    def _weight(cls, value: int | None) -> int | None:
        return None if value is None else rules.check_weight(value)

    @field_validator("base")
    @classmethod
    def _base(cls, value: str | None) -> str | None:
        return None if value is None else check_base(value)

    @field_validator("tags", mode="before")
    @classmethod
    def _tags(cls, value: object) -> object:
        if value is None:
            return None
        if not isinstance(value, list | tuple) or not all(isinstance(t, str) for t in value):
            raise ValueError("tags must be a list of strings")
        try:
            return rules.check_tags(value)
        except rules.QueueRuleError as error:
            raise ValueError(str(error)) from None

    @field_validator("max_running")
    @classmethod
    def _max_running(cls, value: int | str | None) -> int | str | None:
        if isinstance(value, int):
            rules.check_max_running(value)
        return value

    @property
    def is_new(self) -> bool:
        """The spec asks for a new queue with a generated name."""
        return self.name == NEW

    def details(self) -> dict[str, str | int | list[str] | None]:
        """The details the writer gave, as the queue stores them (``max_running`` ``None`` is no
        limit). A key that was left out is not here."""
        given = self.model_fields_set
        out: dict[str, str | int | list[str] | None] = {}
        if "priority" in given and self.priority is not None:
            out["priority"] = self.priority
        if "weight" in given and self.weight is not None:
            out["weight"] = self.weight
        if "max_running" in given:
            out["max_running"] = None if self.max_running in (None, "none") else self.max_running
        if "base" in given and self.base is not None:
            out["base"] = self.base
        if "tags" in given and self.tags is not None:
            out["tags"] = list(self.tags)
        return out


def _spec(value: object) -> object:
    return {"name": value} if isinstance(value, str) else value


_SCHEMA: dict[str, object] = {
    "description": "`new` (a new queue with two drawn words) or the name of a queue that exists, "
    "or an object that also gives details for a new queue; `name` left out means `new`.",
    "anyOf": [
        {"type": "string"},
        {
            "type": "object",
            "additionalProperties": False,
            "properties": {
                "name": {"type": "string"},
                "priority": {"enum": list(rules.PRIORITIES)},
                "weight": {"type": "integer", "minimum": 1},
                "max_running": {"anyOf": [{"type": "integer", "minimum": 0}, {"const": "none"}]},
                "base": {"type": "string", "minLength": 1},
                "tags": {
                    "type": "array",
                    "maxItems": rules.MAX_TAGS,
                    "items": {
                        "type": "string",
                        "pattern": "^[a-z0-9]+(-[a-z0-9]+)*$",
                        "maxLength": 32,
                    },
                    "description": "What the queue is about; kept sorted. Tags decide nothing.",
                },
            },
        },
        {"type": "null"},
    ],
}

#: ``queue`` as a field: a name or an object, read into a :class:`QueueSpec`.
QueueRef = Annotated[QueueSpec | None, BeforeValidator(_spec), WithJsonSchema(_SCHEMA)]
