"""The layer between the command line and torca's logic.

Every CLI command calls a function in ``torca.control.<group>`` that returns a
:class:`ViewModel`; the command only formats it, as text or as JSON. Control functions do not
print or exit. They report failure by raising one of the errors below (or
:class:`torca.config.load.ConfigError`), which :mod:`torca.cli.main` turns into an exit code.
"""

from pydantic import BaseModel, ConfigDict


class ViewModel(BaseModel):
    """What a control function returns: plain data, already redacted."""

    model_config = ConfigDict(frozen=True, extra="forbid")


class ControlError(Exception):
    """A command that cannot do what was asked. The message is shown to the user."""


class PrefectUnavailable(ControlError):
    """The Prefect API is unreachable or rejects the credentials."""


class ChecksFailed(ControlError):
    """One or more checks failed."""


class PolicyRefused(ControlError):
    """Refused by policy: paused, over budget, or it would duplicate an active job."""


class NotFound(ControlError):
    """A named object does not exist."""


class PartialSuccess(ControlError):
    """Some items or hosts succeeded and others failed."""
