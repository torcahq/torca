"""The base branch of a ticket and of a queue (LEAN-TICKET-BASE, ``docs/ticket-queues.md``).

``tickets.base`` and ``queues.base`` are ``NULL`` (nothing named: the project's ``base_branch``
decides, as before) or a branch name. ``tickets.base_pin`` is the base a ticket resolved to when it
was first claimed from its own ``base`` or its queue's, and ``base_pin_from`` says which (``ticket``
or ``queue:<name>``): a later change of the queue's base does not move a ticket that has run.
``base_pin`` ``''`` means it resolved to its project's base. A ticket that was claimed before
this migration got ``''``, so it is resolved as it was and a queue's base never moves it; a fresh
start (``ticket requeue --reset``) clears the pin.
"""

STATEMENTS: tuple[str, ...] = (
    "ALTER TABLE tickets ADD COLUMN base TEXT",
    "ALTER TABLE tickets ADD COLUMN base_pin TEXT",
    "ALTER TABLE tickets ADD COLUMN base_pin_from TEXT",
    "ALTER TABLE queues ADD COLUMN base TEXT",
    "UPDATE tickets SET base_pin = '' WHERE runs > 0",
)
