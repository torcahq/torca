"""The ``repos`` publisher: push the result branch into torca repos on the Bridge (no forge token).

A worker pushes its result branch to the project's entry in torca repos over SSH (or ``file://``
when the worker runs on the Bridge itself), through :meth:`Workspace.push`, so the push rules
apply. A worker with a gateway token (``host.toml [bridge] token``) uses
``<gateway>/git/<project>.git`` over HTTP(S) instead when the JobSpec has ``repo.http_path``; the
token goes to git as an ``http.extraHeader`` in ``GIT_CONFIG_*`` variables, never on a command
line. No pull request is opened here: the Bridge promotes the branch later. The store's own hook
may refuse a push; its reason is passed on in :class:`~torca.plugins.PublisherError`.

SSH failures are :class:`~torca.plugins.PublisherError` with a hint, never
:class:`~torca.plugins.PublisherAuthError`: that one pauses the project as a forge-token problem.
"""

from __future__ import annotations

import json
import logging
import os
import re
import shlex
import subprocess
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import TYPE_CHECKING

from torca.contracts.jobspec import RepoRef
from torca.host.workspace import DEFAULT_DENY_GLOBS, GitError, PushRefused
from torca.plugins import (
    CheckResult,
    PublisherError,
    PublishRequest,
    PublishResult,
    PullRequest,
    PullRequestState,
)

if TYPE_CHECKING:
    from torca.host.workspace import Workspace

__all__ = ["ENTRY_MARKER", "LsRemoteFailure", "ReposPublisher"]

log = logging.getLogger(__name__)

ENTRY_MARKER = "torca-entry.json"
"""File in a torca repos entry naming the installation that owns it."""

SSH_HINT = (
    "check host.toml [repos] ssh_key and that the Bridge's host key is in this worker's known_hosts"
)
_SSH_FAILURE = re.compile(
    r"permission denied \(publickey|host key verification failed"
    r"|no matching host key|remote host identification has changed",
    re.IGNORECASE,
)
_HOOK_REFUSED = re.compile(
    r"\[remote rejected\]|pre-receive hook declined|update hook declined|hook declined",
    re.IGNORECASE,
)
_PUSH_FAILED = re.compile(r"failed to push some refs", re.IGNORECASE)
# ``remote:`` lines of git's stderr; the first one follows the workspace's "...: " prefix.
_REMOTE_LINE = re.compile(r"(?:^|(?<=: ))remote:[ \t]?(.*)$", re.MULTILINE)


class LsRemoteFailure(CheckResult):
    """A failed :meth:`ReposPublisher.healthcheck`, with all of ``git ls-remote``'s stderr."""

    stderr: str


class ReposPublisher:
    """Pushes the result branch into the project's torca repos entry; never opens a pull request.

    ``ssh_key`` is a private key path (``~`` is expanded); ``ssh_command`` replaces the whole SSH
    command. ``installation`` is this torca installation's id, used to recognise a local entry.
    """

    PLUGIN_NAME = "repos"

    def __init__(
        self,
        *,
        ssh_key: str | None = None,
        ssh_command: str | None = None,
        installation: str | None = None,
        timeout_s: float = 30.0,
        gateway_url: str | None = None,
        gateway_token: str | None = None,
    ) -> None:
        self.type = "repos"
        # Both or neither: the gateway's base URL (``[bridge] api_url`` without ``/api``) and the
        # host's token for it.
        if gateway_url and gateway_token:
            self._gateway: tuple[str, str] | None = (gateway_url.rstrip("/"), gateway_token)
        else:
            self._gateway = None
        self._ssh_key = ssh_key
        self._ssh_command = ssh_command
        self._installation = installation
        self._timeout_s = timeout_s

    # ---------------------------------------------------------------------------------------- git

    def git_auth(self, repo: RepoRef) -> None:
        """No token: torca repos is reached over SSH or ``file://``."""
        return None

    def git_env(self) -> dict[str, str]:
        """``GIT_SSH_COMMAND`` for pushes and ``ls-remote`` (non-interactive SSH); with a gateway
        token also the ``Authorization`` header as git config in ``GIT_CONFIG_COUNT``,
        ``GIT_CONFIG_KEY_0`` and ``GIT_CONFIG_VALUE_0`` (so it is on no command line).

        The header is scoped to the gateway (``http.<gateway>/.extraHeader``): the workspace's
        other git commands, such as context-repo clones from another host, never send it."""
        env = {"GIT_SSH_COMMAND": self._ssh()}
        if self._gateway is not None:
            env.update(
                GIT_CONFIG_COUNT="1",
                GIT_CONFIG_KEY_0=f"http.{self._gateway[0]}/.extraHeader",
                GIT_CONFIG_VALUE_0=f"Authorization: Bearer {self._gateway[1]}",
            )
        return env

    def _ssh(self) -> str:
        if self._ssh_command:
            command = self._ssh_command
        elif self._ssh_key:
            key = os.path.expanduser(self._ssh_key)
            command = shlex.join(
                ["ssh", "-o", "BatchMode=yes", "-o", "IdentitiesOnly=yes", "-i", key]
            )
        else:
            command = shlex.join(["ssh", "-o", "BatchMode=yes"])
        return command

    def remote_url(self, repo: RepoRef) -> str:
        """The URL to reach ``repo`` from this host: ``<gateway>/git/<project>.git`` with a gateway
        token and a ``repo.http_path``, else ``repo.url``."""
        if self._gateway is not None and repo.http_path:
            return self._gateway[0] + repo.http_path
        return repo.url

    def clone_source(self, repo: RepoRef, local_path: str | None) -> str:
        """``file://<local_path>`` when that path is this installation's entry, else
        :meth:`remote_url`.

        The entry is recognised by ``<local_path>/torca-entry.json`` whose ``installation`` equals
        this publisher's; anything else (missing, unreadable, another installation) uses the URL.
        """
        if (
            local_path
            and self._installation
            and self._entry_installation(local_path) == self._installation
        ):
            source = f"file://{local_path}"
            log.info("repos: using the local entry %s", source)
            return source
        url = self.remote_url(repo)
        log.info("repos: using %s", url)
        return url

    @staticmethod
    def _entry_installation(local_path: str) -> str | None:
        try:
            data = json.loads((Path(local_path) / ENTRY_MARKER).read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return None
        if not isinstance(data, dict):
            return None
        value = data.get("installation")
        return value if isinstance(value, str) else None

    # ------------------------------------------------------------------------------------ publish

    def publish(
        self,
        req: PublishRequest,
        *,
        workspace: Workspace | None = None,
        fence: Callable[[], bool] = lambda: True,
        branch_prefix: str = "torca",
        deny_globs: Sequence[str] = DEFAULT_DENY_GLOBS,
    ) -> PublishResult:
        """Push ``req.branch`` to the torca repos entry; no pull request, whatever ``req.open_pr``.

        ``req.push_to`` is refused. The push rules are those of :meth:`Workspace.push`.
        """
        if req.push_to is not None:
            raise PublisherError("push_to is not supported with the repos publisher")
        if workspace is None:
            raise PublisherError("publish() needs the job's workspace")
        workspace.check_push_ref(
            req.branch, branch_prefix=branch_prefix, push_to=None, base_branch=req.base
        )
        try:
            commit = workspace.push(
                req.branch,
                None,
                fence=fence,
                branch_prefix=branch_prefix,
                push_to=None,
                base_branch=req.base,
                deny_globs=deny_globs,
            )
        except (PushRefused, GitError) as e:
            text = str(e)
            if _SSH_FAILURE.search(text):
                raise PublisherError(
                    f"cannot reach torca repos over SSH ({SSH_HINT}): {text}"
                ) from e
            if _hook_refused(text):
                raise PublisherError(f"torca repos refused the push: {_hook_reason(text)}") from e
            raise
        return PublishResult(branch=req.branch, commit=commit, pr_url=None)

    # ----------------------------------------------------------------------------------- lookups

    def find_pr(self, repo: RepoRef, head: str) -> PullRequest | None:
        """Always ``None``: this publisher opens no pull requests."""
        return None

    def pr_state(self, repo: RepoRef, head: str) -> PullRequestState:
        """Always ``none``."""
        return "none"

    # ------------------------------------------------------------------------------- healthcheck

    def healthcheck(self, repo: RepoRef | None = None) -> CheckResult:
        """With ``repo``, ``git ls-remote --heads`` its URL; ok if the remote answers."""
        if repo is None:
            return CheckResult(ok=True, detail="no token needed")
        env = {**os.environ, **self.git_env(), "GIT_TERMINAL_PROMPT": "0"}
        try:
            done = subprocess.run(  # noqa: S603 - fixed program, URL passed after "--"
                ["git", "ls-remote", "--heads", "--", repo.url],  # noqa: S607 - git from PATH
                env=env,
                capture_output=True,
                text=True,
                timeout=self._timeout_s,
                check=False,
            )
        except subprocess.TimeoutExpired:
            return CheckResult(
                ok=False, detail=f"{repo.url} did not answer in {self._timeout_s:g} s"
            )
        except OSError as e:
            return CheckResult(ok=False, detail=f"could not run git: {e}")
        if done.returncode == 0:
            return CheckResult(ok=True, detail=f"{repo.url} is reachable")
        err = done.stderr.strip().splitlines()
        last = err[-1] if err else f"exit {done.returncode}"
        detail = f"{repo.url} is not reachable: {last}"
        if _SSH_FAILURE.search(done.stderr):
            detail += f" ({SSH_HINT})"
        return LsRemoteFailure(ok=False, detail=detail, stderr=done.stderr)


def _hook_refused(text: str) -> bool:
    """The remote's hook declined the push (with ``--porcelain`` git prints only ``remote:`` lines
    and "failed to push some refs" on stderr)."""
    return bool(_HOOK_REFUSED.search(text)) or (
        bool(_PUSH_FAILED.search(text)) and bool(_hook_lines(text))
    )


def _hook_lines(text: str) -> list[str]:
    return [line for m in _REMOTE_LINE.finditer(text) if (line := m.group(1).strip())]


def _hook_reason(text: str) -> str:
    """The hook's own ``remote:`` lines, else the whole error text."""
    lines = _hook_lines(text)
    return "; ".join(lines) if lines else text
