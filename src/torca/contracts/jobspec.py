"""``JobSpec`` (``torca.jobspec/1``): the payload of one job run.

It is the only thing sent to a worker, and it holds no secrets.
"""

from __future__ import annotations

import re
from pathlib import PurePosixPath
from typing import Annotated, Any, ClassVar, Literal, Self
from urllib.parse import urlsplit

from pydantic import AfterValidator, Field, model_validator

from torca.contracts.base import JOBSPEC_MAX_BYTES, Contract, ContractSizeError, WireModel
from torca.contracts.parts import ItemRef, Limits
from torca.model import Outcome, job_key


def _no_credentials(url: str) -> str:
    """Refuse a URL that carries credentials."""
    if "://" in url:
        parts = urlsplit(url)
        if parts.password is not None or (
            parts.username is not None and parts.scheme in ("http", "https")
        ):
            raise ValueError("repository URL must not contain credentials")
    return url


def _relative_dest(dest: str) -> str:
    path = PurePosixPath(dest)
    if not dest or path.is_absolute() or ".." in path.parts or "\\" in dest:
        raise ValueError(f"dest must be a relative path inside the workspace, got {dest!r}")
    return dest


def _absolute_path(path: str) -> str:
    if not PurePosixPath(path).is_absolute():
        raise ValueError(f"local_path must be an absolute path, got {path!r}")
    return path


_HTTP_PATH = re.compile(r"/git/[A-Za-z0-9][A-Za-z0-9._-]*\.git")


def _http_path(path: str) -> str:
    if not _HTTP_PATH.fullmatch(path) or ".." in path:
        raise ValueError(f"http_path must look like /git/<name>.git, got {path!r}")
    return path


CleanUrl = Annotated[str, Field(min_length=1), AfterValidator(_no_credentials)]
"""A repository URL without credentials."""

WorkspacePath = Annotated[str, AfterValidator(_relative_dest)]
"""A relative path inside the job's workspace."""


class JobItem(ItemRef):
    """The item a job works on: its reference plus the task text (no secrets)."""

    title: str
    body: str = ""
    url: str | None = None


class RepoRef(WireModel):
    """Where the job's code comes from.

    ``url`` is the clone URL without credentials. ``start_ref`` is checked out instead of
    the tip of ``base_branch``, for fix and sync jobs on an existing branch. ``local_path`` is
    the path of the project's torca repos entry on the Bridge (absolute), set only for a project
    whose publisher has ``type = "repos"``; ``url`` is then the entry's clone URL. ``http_path``
    (``/git/<project>.git``, set with ``local_path``) is the entry's path on the gateway: a worker
    with a gateway token clones and pushes ``<gateway>/git/<project>.git`` instead of ``url``.
    """

    url: CleanUrl
    base_branch: str = Field(min_length=1)
    start_ref: str | None = None
    slug: str = ""
    local_path: Annotated[str, AfterValidator(_absolute_path)] | None = None
    http_path: Annotated[str, AfterValidator(_http_path)] | None = None


class RunnerSpec(WireModel):
    """Which runner runs the agent and how.

    ``name`` is the ``[runners.<name>]`` table; ``model`` is opaque to the core; ``options`` is
    checked by the runner's own options model. ``provider`` (the runner class's ``provider``) and
    ``account`` (``[runners.<name>] account``) form the quota account key; both are ``None`` in
    specs written before they existed.
    """

    name: str = Field(min_length=1)
    type: str = Field(min_length=1)
    model: str | None = None
    limits: Limits
    options: dict[str, Any] = Field(default_factory=dict)
    provider: str | None = None
    account: str | None = None
    credentials: str = "host_login"
    """``[runners.<name>] credentials``: ``"host_login"`` or a secret REFERENCE (``env:``,
    ``file:``, ``keyring:``), never the secret; the worker resolves it with its own secrets. A
    worker that does not know the field would run the job with the machine's login, so ``bridge
    apply`` raises ``min_worker_version`` when a runner sets it (``torca.compat``). Added within
    major 1."""

    @property
    def account_key(self) -> str | None:
        """``<provider>/<account>``, the quota account; ``None`` without a provider."""
        if self.provider is None:
            return None
        return f"{self.provider}/{self.account or 'main'}"


class VerifySpec(WireModel):
    """Commands run after the agent."""

    commands: list[str] = Field(default_factory=list)
    timeout_s: int = Field(default=1800, gt=0)
    on_fail: Literal["draft_pr", "fail", "ignore"] = "draft_pr"


PUBLISH_NONE = "none"
"""``publish.type`` of a job that publishes nothing (a test of a commit that exists already)."""


class PublishSpec(WireModel):
    """How the result is published.

    ``push_to`` pushes onto this existing branch (fast-forward only, never force) and
    opens no new pull request. ``type`` is the publisher's ``type`` (``"github"``, ``"repos"``),
    or ``None`` for a publisher without a ``[publishers.<name>]`` table such as ``fake``.

    ``type = "none"`` (:data:`PUBLISH_NONE`) publishes nothing: the job ends after its verify,
    nothing is pushed and no pull request is opened. The publisher named in ``publisher`` (of
    kind ``clone_type``) only lends its credentials to the clone. A worker older than this value
    does not know the type and ends the job ``infra_failure`` before it clones: it never pushes.
    """

    publisher: str = Field(min_length=1)
    type: str | None = None
    clone_type: str | None = None
    """With ``type = "none"``: the kind of ``publisher`` whose credentials the clone uses
    (``"github"``, ``"repos"``, or None as for ``type``). Added within major 1."""
    open_pr: bool = True
    draft: bool = False
    pr_labels: list[str] = Field(default_factory=list)
    protected_branches: list[str] | None = None
    """Names and globs a job never pushes to, besides the base branch and the remote's default
    branch. ``None`` (a spec from an older Bridge) keeps the former fixed names ``main``,
    ``stage`` and ``dev``. Added within major 1."""
    push_to: str | None = None
    workflow_push: bool = False
    """The worker's token may change CI workflow files; added within major 1."""
    title: str | None = None
    """The pull request's title; ``None`` is the item's title. Added within major 1."""
    credentials: Literal["bridge"] | None = None
    """``"bridge"``: the worker asks the Bridge's gateway for a short-lived GitHub token for each
    repository of the job (``auth = "app"``); ``None``: the host's own ``[secrets]``, as before.
    Never a token. Added within major 1."""


class CleanupPolicy(WireModel):
    """The resolved clean-up policy of the job's workspace."""

    rebuildable: list[str] = Field(default_factory=list)
    delete_repo_on: list[Outcome] = Field(
        default_factory=lambda: [Outcome.SUCCESS, Outcome.NO_CHANGES]
    )
    keep_failed_h: int = Field(default=48, ge=0)


class ContextRepo(WireModel):
    """A private repository cloned into the workspace, git-excluded and never pushed."""

    url: CleanUrl
    dest: WorkspacePath


DEFAULT_GIT_NAME = "torca"
"""Commit author and committer name when no ``[git]`` identity is configured."""

DEFAULT_GIT_EMAIL = "torca@localhost"
"""Commit author and committer e-mail when no ``[git]`` identity is configured."""


class GitSpec(WireModel):
    """The commit identity of the job (``[projects.<p>.git]`` over ``[defaults.git]``).

    Every commit in the clone, by the agent, its tools or torca, carries ``name`` and ``email``.
    A push is refused when a commit being published has an author or committer e-mail that matches
    none of ``allowed_emails`` (``fnmatch`` globs, case-insensitive); ``email`` itself always
    matches, and an empty list allows only ``email``.
    """

    name: str = Field(default=DEFAULT_GIT_NAME, min_length=1)
    email: str = Field(default=DEFAULT_GIT_EMAIL, min_length=1)
    allowed_emails: list[str] = Field(default_factory=list)


class JobSpec(Contract):
    """The payload of one job run (``torca.jobspec/1``).

    At most :data:`~torca.contracts.base.JOBSPEC_MAX_BYTES` of compact JSON; a larger spec fails
    validation.
    """

    contract_name: ClassVar[str] = "jobspec"

    schema_: str = Field(default="torca.jobspec/1", alias="schema")
    installation: str = Field(min_length=1)
    job_key: str
    item: JobItem
    run: int = Field(ge=1)
    project: str = Field(min_length=1)
    route: str = Field(min_length=1)
    requires: list[str] = Field(default_factory=list)
    repo: RepoRef
    branch: str = Field(min_length=1)
    prompt: str
    runner: RunnerSpec
    verify: VerifySpec = Field(default_factory=VerifySpec)
    publish: PublishSpec
    cleanup: CleanupPolicy = Field(default_factory=CleanupPolicy)
    after_job: list[str] = Field(default_factory=list)
    context_repos: list[ContextRepo] = Field(default_factory=list)
    mirror_path: str | None = None
    git: GitSpec = Field(default_factory=GitSpec)

    @model_validator(mode="after")
    def _consistent_and_small(self) -> Self:
        expected = job_key(self.installation, self.item.tracker, self.item.id, self.run)
        if self.job_key != expected:
            raise ValueError(f"job_key {self.job_key!r} does not match {expected!r}")
        size = self.wire_size()
        if size > JOBSPEC_MAX_BYTES:
            raise ContractSizeError(f"JobSpec is {size} bytes; the limit is {JOBSPEC_MAX_BYTES}")
        return self
