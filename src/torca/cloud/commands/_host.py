"""What the two host actions share (not a handler: modules starting with ``_`` are skipped)."""

from __future__ import annotations

import contextlib
from collections.abc import Iterator

from torca.cloud.registry import HandlerError
from torca.contracts.cloud.messages import RefusalCode
from torca.control import ControlError
from torca.prefect_io import PrefectError
from torca.redact import redact


@contextlib.contextmanager
def host_errors() -> Iterator[None]:
    """An error of the pause functions is ``failed`` with its message, redacted."""
    try:
        yield
    except (ControlError, PrefectError) as error:
        raise HandlerError(RefusalCode.FAILED, redact(str(error))[:300]) from None
