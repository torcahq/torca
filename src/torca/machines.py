"""Which machines a ticket queue may use, and the labels of hosts (QUEUES-MACHINES,
``docs/ticket-queues.md``).

A queue's ``machines`` is ``None`` (any machine, the default) or a list of selectors
``host:<name>`` and ``label:<label>``. A host matches when its name or one of its labels is
listed. People set labels on hosts; the Bridge keeps them in its store.

The workers pull their runs, so the Bridge alone cannot bind a run to a machine. It publishes the
bindings and the labels in the Prefect variable :data:`MACHINES_VARIABLE` (as the pauses are
published), and marks every run of a bound queue with :data:`BOUND_TAG` at submission. A worker
(:func:`allowed`) never takes a run of a bound queue it does not match; one that cannot read the
variable (or finds none) leaves marked runs alone and takes the others as before. The variable
lists every queue, bound or not, so a worker tells "no longer bound" (listed with ``None``) from
"bound after the variable was written" (not listed): it leaves a marked run of the second kind.
"""

from __future__ import annotations

import re
from collections.abc import Collection, Iterable, Mapping, Sequence

from pydantic import Field

from torca.contracts.base import WireModel

__all__ = [
    "BOUND_TAG",
    "FEATURE",
    "MACHINES_SCHEMA",
    "MACHINES_VARIABLE",
    "MachinesEnvelope",
    "MachinesError",
    "allowed",
    "check_label",
    "format_machines",
    "matches",
    "parse_machines",
]

MACHINES_VARIABLE = "torca_machines"
"""The Prefect variable with the bindings of the queues and the labels of the hosts."""

MACHINES_SCHEMA = "torca.machines/1"

BOUND_TAG = "torca-machines"
"""The tag of a run submitted from a queue that was bound to machines at that time."""

FEATURE = "queue_machines"
"""The name of this feature in :data:`torca.compat.FEATURE_MIN_VERSION`."""

MAX_SELECTORS = 50
MAX_LABELS = 50
LABEL_MAX = 32

_LABEL = re.compile(r"[a-z0-9]+(?:-[a-z0-9]+)*")
_HOST = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,62}")


class MachinesError(ValueError):
    """A selector or a label that is not valid."""


def check_label(label: str) -> str:
    """``label`` if it is valid: lower-case letters, digits and single hyphens, at most
    :data:`LABEL_MAX` characters."""
    if not _LABEL.fullmatch(label) or len(label) > LABEL_MAX:
        raise MachinesError(
            f"{label!r} is not a valid label (lower-case letters, digits and single hyphens,"
            f" at most {LABEL_MAX})"
        )
    return label


def _check_host(name: str) -> str:
    if not _HOST.fullmatch(name):
        raise MachinesError(f"{name!r} is not a valid host name")
    return name


def check_selectors(selectors: Iterable[str]) -> tuple[str, ...]:
    """The selectors, checked, without repeats, in the order given. At least one."""
    out: list[str] = []
    for raw in selectors:
        kind, sep, value = raw.strip().partition(":")
        if not sep or kind not in ("host", "label"):
            raise MachinesError(f"{raw!r} is not a selector: give host:<name> or label:<label>")
        value = _check_host(value) if kind == "host" else check_label(value)
        selector = f"{kind}:{value}"
        if selector not in out:
            out.append(selector)
    if not out:
        raise MachinesError("give 'any' or at least one host:<name> or label:<label>")
    if len(out) > MAX_SELECTORS:
        raise MachinesError(f"at most {MAX_SELECTORS} selectors")
    return tuple(out)


def parse_machines(text: str) -> tuple[str, ...] | None:
    """``any`` → ``None``; ``host:worker-1,label:gpu`` → the selectors."""
    if text.strip() == "any":
        return None
    if not text.strip():
        return check_selectors(())
    return check_selectors(text.split(","))


def format_machines(machines: Sequence[str] | None) -> str:
    return "any" if machines is None else ",".join(machines)


def matches(machines: Collection[str] | None, host: str, labels: Iterable[str] = ()) -> bool:
    """Whether ``host`` with ``labels`` may take runs of a queue bound to ``machines``."""
    if machines is None:
        return True
    return f"host:{host}" in machines or any(f"label:{label}" in machines for label in labels)


class MachinesEnvelope(WireModel):
    """The value of :data:`MACHINES_VARIABLE`: every queue (queue id → selectors, ``None`` for
    any machine) and the labels of the hosts (host → labels)."""

    schema_: str = Field(default=MACHINES_SCHEMA, alias="schema")
    queues: dict[str, list[str] | None] = Field(default_factory=dict)
    labels: dict[str, list[str]] = Field(default_factory=dict)

    def machines_of(self, queue_id: str) -> tuple[str, ...] | None:
        found = self.queues.get(queue_id)
        return None if found is None else tuple(found)

    def bound(self) -> dict[str, list[str]]:
        """The queues that are bound (queue id → selectors)."""
        return {q: m for q, m in self.queues.items() if m is not None}


def queue_of_tags(tags: Iterable[str]) -> str:
    """The ticket queue id of a run, from its ``torca-queue:<id>`` tag; ``""`` without one."""
    return next((t.removeprefix("torca-queue:") for t in tags if t.startswith("torca-queue:")), "")


def allowed(tags: Collection[str], host: str, envelope: MachinesEnvelope | None) -> bool:
    """Whether the worker on ``host`` may take a run with ``tags``.

    ``envelope`` ``None`` means the bindings could not be read (or none were published): a marked
    run is left alone, an unmarked one is taken as before. With the bindings, a run of a bound
    queue is taken only by a matching host, marked or not (a run submitted before the binding
    follows it too), and a run of a queue that is no longer bound is taken by anyone. A marked run
    of a queue the bindings do not list (it was bound after they were written) is left alone.
    """
    if envelope is None:
        return BOUND_TAG not in tags
    queue = queue_of_tags(tags)
    if queue not in envelope.queues:
        return BOUND_TAG not in tags
    machines = envelope.machines_of(queue)
    return matches(machines, host, envelope.labels.get(host, ()))


def matching_hosts(
    machines: Collection[str] | None, hosts: Iterable[str], labels: Mapping[str, Iterable[str]]
) -> list[str]:
    return [h for h in hosts if matches(machines, h, labels.get(h, ()))]
