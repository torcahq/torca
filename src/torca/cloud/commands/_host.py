"""What the two host actions share (not a handler: modules starting with ``_`` are skipped)."""

from __future__ import annotations

import contextlib
from collections.abc import Iterator

from torca.cloud.registry import HandlerError
from torca.contracts.cloud.messages import RefusalCode
from torca.control import ControlError
from torca.control.pauses import PauseChanged
from torca.prefect_io import PrefectError
from torca.redact import redact


@contextlib.contextmanager
def host_errors() -> Iterator[None]:
    """An error of the pause functions is ``failed`` with its message, redacted; a stale
    ``expect.pause_changed_at`` is ``changed``."""
    try:
        yield
    except PauseChanged as error:
        raise HandlerError(RefusalCode.CHANGED, redact(str(error))[:300]) from None
    except (ControlError, PrefectError) as error:
        raise HandlerError(RefusalCode.FAILED, redact(str(error))[:300]) from None
