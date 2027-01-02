"""What torca reads of GitHub's answers, as Pydantic models.

Each model holds **only the fields torca reads**; unknown fields are ignored. A field GitHub may
leave out or send as null is optional. :func:`read` and :func:`read_list` turn a response into
models; an answer that does not fit raises :class:`~torca.plugins.PublisherError` naming the request
and the field, never the body (it can hold private text or a token).
"""

from __future__ import annotations

import httpx
from pydantic import BaseModel, ConfigDict, TypeAdapter, ValidationError

from torca.plugins import PublisherError

__all__ = [
    "AppInfo",
    "BranchProtection",
    "ChangedFile",
    "CheckRun",
    "CheckRunsPage",
    "CommitRef",
    "CommitStatus",
    "CompareAnswer",
    "ContentsAnswer",
    "Installation",
    "InstallationToken",
    "ManifestConversion",
    "MergeAnswer",
    "Page",
    "PullDetail",
    "PullNumber",
    "PullSummary",
    "RefAnswer",
    "RepoAnswer",
    "RequiredCheck",
    "StatusPage",
    "read",
    "read_list",
]


class _Model(BaseModel):
    model_config = ConfigDict(extra="ignore")


# ---------------------------------------------------------------------------------- pull requests


class BranchEnd(_Model):
    """``head`` or ``base`` of a pull request."""

    ref: str | None = None
    sha: str | None = None


class PullSummary(_Model):
    """A pull request of ``GET /pulls`` (and ``POST /pulls``)."""

    html_url: str
    number: int | None = None
    state: str | None = None
    merged_at: str | None = None
    updated_at: str | None = None
    head: BranchEnd | None = None


class PullDetail(_Model):
    """A pull request of ``GET /pulls/<n>`` or ``GET /commits/<sha>/pulls``."""

    html_url: str | None = None
    number: int | None = None
    state: str | None = None
    merged: bool | None = None
    merged_at: str | None = None
    merge_commit_sha: str | None = None
    mergeable: bool | None = None
    mergeable_state: str | None = None
    draft: bool | None = None
    changed_files: int | None = None
    head: BranchEnd | None = None
    base: BranchEnd | None = None


class ReviewRef(_Model):
    """A review of ``GET /pulls/<n>/reviews`` (only its id is read)."""

    id: int | None = None


class PullNumber(_Model):
    """A pull request of which only the number is read."""

    number: int | None = None


class ChangedFile(_Model):
    """A file of ``GET /pulls/<n>/files``."""

    filename: str
    status: str | None = None
    previous_filename: str | None = None
    sha: str | None = None


class MergeAnswer(_Model):
    """The answer of ``PUT /pulls/<n>/merge`` that merged."""

    sha: str


# ------------------------------------------------------------------------------------------ checks


class CheckRun(_Model):
    name: str
    status: str | None = None
    conclusion: str | None = None


class CommitStatus(_Model):
    context: str
    state: str | None = None


class Page(_Model):
    """What a paged list answer has besides its items."""

    sha: str | None = None
    total_count: int | None = None


class CheckRunsPage(Page):
    """``GET /commits/<ref>/check-runs``."""

    check_runs: list[CheckRun] | None = None


class StatusPage(Page):
    """``GET /commits/<ref>/status`` (the combined status)."""

    statuses: list[CommitStatus] | None = None


class RequiredCheck(_Model):
    context: str


class BranchProtection(_Model):
    """``GET /branches/<b>/protection/required_status_checks``."""

    contexts: list[str] | None = None
    checks: list[RequiredCheck] | None = None


# ------------------------------------------------------------------------------ refs, repos, files


class CommitRef(_Model):
    """A commit (``sha``) of ``GET /commits`` or ``GET /commits/<ref>``."""

    sha: str | None = None


class RefAnswer(_Model):
    """``GET /git/ref/heads/<b>``."""

    object: CommitRef | None = None


class CompareAnswer(_Model):
    """``GET /compare/<base>...<head>``."""

    status: str | None = None
    merge_base_commit: CommitRef | None = None


class ContentsAnswer(_Model):
    """``GET /contents/<path>`` of a file."""

    sha: str | None = None


class RepoAnswer(_Model):
    """``GET /repos/<o>/<r>``."""

    permissions: dict[str, bool | None] | None = None
    default_branch: str | None = None


# ---------------------------------------------------------------------------------------- the app


class AppInfo(_Model):
    """``GET /app``."""

    html_url: str | None = None
    slug: str | None = None


class Installation(_Model):
    """``GET /users/<owner>/installation``."""

    id: int


class InstallationToken(_Model):
    """``POST /app/installations/<id>/access_tokens``."""

    token: str
    expires_at: str
    permissions: dict[str, str] | None = None


class ManifestConversion(_Model):
    """``POST /app-manifests/<code>/conversions``."""

    id: int
    slug: str
    html_url: str
    pem: str
    client_secret: str | None = None
    webhook_secret: str | None = None


# ---------------------------------------------------------------------------------------- reading


def _fields(error: ValidationError) -> str:
    """The fields and reasons of ``error`` without the values (they may be private)."""
    seen: list[str] = []
    for item in error.errors(include_input=False, include_url=False, include_context=False):
        where = ".".join(str(part) for part in item["loc"]) or "the answer"
        text = f"{where} ({item['type']})"
        if text not in seen:
            seen.append(text)
    return ", ".join(seen[:5])


def _request_of(resp: httpx.Response) -> str:
    try:
        return f"{resp.request.method} {resp.request.url.path}"
    except RuntimeError:  # a response that was not made by a client
        return "a request"


def _json(resp: httpx.Response) -> object:
    try:
        data: object = resp.json()
    except ValueError:
        raise PublisherError(f"GitHub's answer to {_request_of(resp)} is not JSON") from None
    return data


def read[M: _Model](resp: httpx.Response, model: type[M]) -> M:
    """``resp`` as ``model``; the error names the request (method and path) and the fields."""
    try:
        return model.model_validate(_json(resp))
    except ValidationError as e:
        raise PublisherError(
            f"GitHub's answer to {_request_of(resp)} does not fit: {_fields(e)}"
        ) from None


def read_list[M: _Model](resp: httpx.Response, model: type[M]) -> list[M]:
    """``resp``, a JSON list, as a list of ``model``; errors as in :func:`read`."""
    try:
        return TypeAdapter(list[model]).validate_python(_json(resp))  # type: ignore[valid-type]
    except ValidationError as e:
        raise PublisherError(
            f"GitHub's answer to {_request_of(resp)} does not fit: {_fields(e)}"
        ) from None
