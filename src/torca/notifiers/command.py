"""The ``command`` notification channel: pipe each notice to a command (SPEC §5.4, R22).

``argv`` is run without a shell through :class:`torca.host.process.ProcessHost` (own session,
scrubbed environment, timeout, redacted log). ``{title}`` and ``{severity}`` in ``argv`` are
substituted; the Markdown body goes to standard input; ``TORCA_NOTIFY_TITLE``,
``TORCA_NOTIFY_SEVERITY`` and ``TORCA_NOTIFY_KIND`` are set in the environment.
"""

from __future__ import annotations

import logging
import os
import shutil
import tempfile
from collections.abc import Sequence
from pathlib import Path
from typing import Self

from pydantic import BaseModel, ConfigDict, model_validator

from torca.host.process import ProcessHost, scrub_env
from torca.plugins import CheckResult, Notification

__all__ = ["TIMEOUT_S", "CommandNotifier"]

TIMEOUT_S = 30.0
_log = logging.getLogger(__name__)


class CommandNotifier:
    """Runs ``argv`` once per notice; False on a non-zero exit, a timeout or a start error."""

    PLUGIN_NAME = "command"
    type = "command"

    class Config(BaseModel):
        """The keys of a ``[notify.channels.<c>]`` table with ``type = "command"``."""

        model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True)

        argv: list[str] = []

        @model_validator(mode="after")
        def _needs_argv(self) -> Self:
            if not (self.argv and self.argv[0]):
                raise ValueError('a "command" channel needs argv')
            return self

    def __init__(
        self,
        argv: Sequence[str] | None = None,
        *,
        config: Config | None = None,
        timeout_s: float = TIMEOUT_S,
        host: ProcessHost | None = None,
    ) -> None:
        if argv is None and config is not None:
            argv = config.argv
        if not argv or not argv[0]:
            raise ValueError("a command notifier needs argv")
        self._argv = list(argv)
        self._timeout_s = timeout_s
        self._host = host or ProcessHost(term_grace_s=1.0)

    def _expand(self, n: Notification) -> list[str]:
        # str.replace, not str.format: a title with braces must not break the command.
        return [a.replace("{title}", n.title).replace("{severity}", n.severity) for a in self._argv]

    def send(self, n: Notification) -> bool:
        work = Path(tempfile.mkdtemp(prefix="torca-notify-"))
        try:
            env = scrub_env(os.environ, runner_env={}, pass_env=[], job_dir=work, keep_home=False)
            env["TORCA_NOTIFY_TITLE"] = n.title
            env["TORCA_NOTIFY_SEVERITY"] = n.severity
            env["TORCA_NOTIFY_KIND"] = n.kind
            result = self._host.run(
                self._expand(n),
                timeout_s=self._timeout_s,
                log_path=work / "notify.log",
                env=env,
                cwd=work,
                stdin=n.body_md.encode(),
            )
        except Exception as exc:  # a broken channel never breaks a flow
            _log.warning("command notifier failed to run: %s", type(exc).__name__)
            return False
        finally:
            shutil.rmtree(work, ignore_errors=True)
        if result.timed_out or result.exit_code != 0:
            _log.warning(
                "command notifier failed (exit=%s, timed_out=%s)",
                result.exit_code,
                result.timed_out,
            )
            return False
        return True

    def healthcheck(self) -> CheckResult:
        found = shutil.which(self._argv[0])
        return CheckResult(ok=found is not None, detail=found or f"{self._argv[0]}: not found")
