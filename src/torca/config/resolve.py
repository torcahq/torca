"""Resolve one ticket and the configuration into one ``JobSpec``.

Settings come in three layers, each beating the one before: ``[defaults]``, the project, the
ticket's overrides. A key a layer does not set falls to the layer below.
The result depends only on the arguments: no I/O, no clock, no randomness.
"""

import re
from collections.abc import Mapping
from typing import Any
from urllib.parse import urlsplit

from torca import plugins
from torca.bases import BaseUnknown, item_base, project_base
from torca.config.schema import ProjectConfig, RunnerConfig, TorcaConfig
from torca.contracts.jobspec import (
    PUBLISH_NONE,
    CleanupPolicy,
    ContextRepo,
    GitSpec,
    JobItem,
    JobSpec,
    PublishSpec,
    RepoRef,
    RunnerSpec,
    VerifySpec,
)
from torca.contracts.parts import Limits
from torca.model import Delivers, Outcome, WorkItem, branch_name, job_key, ticket_title

DEFAULT_TEMPLATE = """\
You are working on ticket {item.id}: {item.title}

{item.body}

Work in the current directory (a fresh clone of {repo.slug}, branch {branch}).
Commit your changes locally. Do not push. Do not open a pull request: torca publishes your \
commits after you finish.
Finish with a short summary of what you changed and how you tested it, \
for the person who reviews it.
Finish with lines that start with `DECIDE:` or `GAP:` for anything a person must judge; \
write none if there is nothing.
"""
"""The built-in prompt template (used when a project sets no ``prompt.template``)."""

TRUNCATION_MARKER = "\n\n[body truncated]"

_ITEM_FIELDS = ("tracker", "id", "external_ref", "title", "body", "url")
_REPO_FIELDS = ("url", "base_branch", "start_ref", "slug")
_PLACEHOLDER = re.compile(r"\{(?:(item|repo)\.([A-Za-z_]\w*)|(branch))\}")
# Anything shaped like a name placeholder: used to refuse typos such as ``{item.titel}``.
_NAMELIKE = re.compile(r"\{\s*[A-Za-z_]\w*(?:\.\w+)?\s*\}")


class ResolveError(ValueError):
    """A ticket that cannot be turned into a job with this configuration."""


# ------------------------------------------------------------------------------ project lookup


def _repo_slug(repo: str) -> str:
    """``owner/name`` of a repository given as a slug, an https URL or an scp-style address."""
    text = repo.strip().rstrip("/").removesuffix(".git")
    if "://" in text:
        text = urlsplit(text).path
    elif re.match(r"^[^/@\s]+@[^/:\s]+:", text):
        text = text.split(":", 1)[1]
    return "/".join(text.strip("/").split("/")[-2:]).lower()


def project_for(item: WorkItem, cfg: TorcaConfig) -> str | None:
    """The name of the project that owns ``item``, or ``None``.

    An item that names a repository belongs to the project whose ``repo`` is that repository (a
    slug such as ``owner/name`` or a clone URL; the first match in name order wins). An item
    without a repository belongs to the project it names.
    """
    if item.repo:
        wanted = _repo_slug(item.repo)
        if not wanted:
            return None
        for name in sorted(cfg.projects):
            if _repo_slug(cfg.projects[name].repo) == wanted:
                return name
        return None
    return item.project if item.project in cfg.projects else None


def required_sections(cfg: TorcaConfig, project: str | None) -> list[str]:
    """The headings a ticket of repository profile ``project`` needs: the profile's own list when it
    sets one (``[]`` is none), else ``[tickets] required_sections``. A ``project`` that is no
    profile (a new address, or ``None``) gets the Bridge's list. Every check asks here."""
    profile = cfg.projects.get(project) if project is not None else None
    if profile is None or profile.required_sections is None:
        return list(cfg.tickets.required_sections)
    return list(profile.required_sections)


# ----------------------------------------------------------------------------------- the prompt


def _text(value: object) -> str:
    return "" if value is None else str(value)


def _truncate(body: str, max_bytes: int) -> str:
    raw = body.encode("utf-8")
    if len(raw) <= max_bytes:
        return body
    return raw[:max_bytes].decode("utf-8", errors="ignore") + TRUNCATION_MARKER


def render_prompt(
    template: str | None,
    item: JobItem,
    repo: RepoRef,
    branch: str,
    *,
    append: str = "",
    max_body_bytes: int | None = None,
) -> str:
    """Fill ``template`` (the built-in one for ``None``) with the item, repo and branch.

    Only ``{item.<field>}``, ``{repo.<field>}`` and ``{branch}`` are replaced, in one pass, so a
    value is never read as a template: braces in a ticket body stay as they are. Other braces
    (for example JSON) stay too, but a name-like placeholder that does not exist is an error.
    The body is cut to ``max_body_bytes`` (UTF-8) and ``append`` follows the result.
    """
    text = DEFAULT_TEMPLATE if template is None else template
    body = item.body if max_body_bytes is None else _truncate(item.body, max_body_bytes)
    values: dict[str, Mapping[str, object]] = {
        "item": {**{f: getattr(item, f) for f in _ITEM_FIELDS}, "body": body},
        "repo": {f: getattr(repo, f) for f in _REPO_FIELDS},
    }

    def fill(match: re.Match[str]) -> str:
        group, field, bare = match.groups()
        if bare:
            return branch
        if field not in values[group]:
            raise ResolveError(f"unknown prompt field {{{group}.{field}}}")
        return _text(values[group][field])

    unknown = [m for m in _NAMELIKE.findall(text) if not _PLACEHOLDER.fullmatch(m)]
    if unknown:
        raise ResolveError(f"unknown prompt field {unknown[0]}")
    rendered = _PLACEHOLDER.sub(fill, text)
    return f"{rendered.rstrip()}\n\n{append.strip()}\n" if append.strip() else rendered


_REVIEW_SENTENCE = (
    "Make its FIRST line exactly `VERDICT: PASS` or `VERDICT: BLOCK`, then the findings, most "
    "severe first, each with file:line. BLOCK means the change must not go ahead as it is."
)
_DECIDE_SENTENCE = (
    "Finish with lines that start with `DECIDE:` or `GAP:` for anything a person must judge; "
    "write none if there is nothing."
)


def render_report_prompt(
    item: JobItem,
    repo: RepoRef,
    review: bool,
    from_ref: str | None,
    *,
    append: str = "",
) -> str:
    """The built-in prompt of a report or review ticket (used instead of any project template).

    Built by joining text, never by filling a template, so ``from_ref`` and the ticket's text
    stay plain text."""
    head = repo.start_ref or f"the tip of {repo.base_branch}"
    asks = "a review" if review else "a report"
    parts = [
        f"You are working on ticket {item.id}: {item.title}\n\n{item.body}",
        f"This ticket asks for {asks}, not a change. The current directory is a clone of "
        f"{repo.slug}; HEAD is {head}.",
    ]
    if from_ref:
        parts.append(f"Read the changes `git log -p {from_ref}..HEAD`.")
    parts.append(
        "Do not edit, commit or push anything and do not open a pull request; torca publishes "
        "nothing from this run."
    )
    final = (
        "Your final message is the report: Markdown, complete on its own, under 8 KB "
        "(longer text is cut)."
    )
    parts.append(f"{final} {_REVIEW_SENTENCE}" if review else final)
    parts.append(_DECIDE_SENTENCE)
    text = "\n\n".join(parts) + "\n"
    return f"{text.rstrip()}\n\n{append.strip()}\n" if append.strip() else text


# ------------------------------------------------------------------------------------ the job


def effective_priority(item: WorkItem) -> int:
    """The priority intake sorts by: the item's own, 0 to 100, higher first."""
    return min(100, max(0, item.priority))


def runner_provider(runner_type: str) -> str:
    """The ``provider`` of the runner class for ``runner_type``; the type itself when the class
    declares none (``fake``) or cannot be imported here."""
    try:
        cls = plugins.load("runner", runner_type)
    except (plugins.UnknownPluginError, plugins.PluginLoadError):
        return runner_type
    provider = getattr(cls, "provider", None)
    return provider if isinstance(provider, str) and provider else runner_type


def account_key(cfg: TorcaConfig, runner_name: str) -> str:
    """``<provider>/<account>`` of ``[runners.<runner_name>]`` (see ``docs/accounts.md``)."""
    runner_cfg = cfg.runners[runner_name]
    return f"{runner_provider(runner_cfg.type)}/{runner_cfg.account}"


def _budget_allowed(runner: RunnerConfig) -> bool:
    """Whether a budget is passed: ``enforce_budget`` on, or ``"auto"`` with an API-key login."""
    if runner.enforce_budget == "auto":
        return runner.credentials != "host_login"
    return runner.enforce_budget is True


def _repo_ref(item: WorkItem, project: str, proj: ProjectConfig, cfg: TorcaConfig) -> RepoRef:
    """Where the worker clones from: the project's repository. ``slug`` is its ``owner/name``.

    ``local_path`` and ``http_path`` of the job spec stay optional and are not filled any more
    (they were the torca repos entry; workers of the previous version still read them)."""
    slug = _repo_slug(item.repo or proj.repo)
    try:  # a ticket that names its base needs no other
        fallback = "" if item.base else project_base(project, proj)
    except BaseUnknown as error:
        raise ResolveError(str(error)) from None
    base = item_base(item, fallback)
    # A fix ticket (``push_to``) without ``start_ref`` starts at the tip of the branch it pushes
    # onto, so its commits fast-forward it. A given ``start_ref`` is never changed.
    start_ref = item.start_ref or item.push_to
    return RepoRef(url=proj.repo, base_branch=base.name, start_ref=start_ref, slug=slug)


_CHOICE_KEYS = ("runner", "model", "timeout_s", "max_turns", "budget_usd")
_LIMIT_KEYS = ("timeout_s", "max_turns", "budget_usd")

#: Each chosen key to ``(value, layer that set it)``; ``(None, None)`` when nothing did.
_Choice = dict[str, tuple[Any, str | None]]


def _choose(item: WorkItem, project: str, cfg: TorcaConfig) -> tuple[ProjectConfig, _Choice]:
    """The project, and the runner, model and limits of ``item`` with the layer behind each:
    the ticket, else the project, else ``[defaults]``."""
    proj = cfg.projects.get(project)
    if proj is None:
        raise ResolveError(f"unknown project {project!r}")
    chosen: _Choice = dict.fromkeys(_CHOICE_KEYS, (None, None))
    keys = ("runner", "model", "timeout_s", "max_turns")
    # A layer that leaves a key unset lets the one below speak.
    for layer, source, own_keys in (
        ("defaults", cfg.defaults, (*keys, "budget_usd")),
        ("project", proj, (*keys, "budget_usd")),
        ("ticket", item.overrides, (*keys, "budget_usd")),
    ):
        chosen.update(
            {k: (v, layer) for k in own_keys if (v := getattr(source, k, None)) is not None}
        )
    runner_name = chosen["runner"][0]
    runner_cfg = cfg.runners.get(runner_name)
    if runner_cfg is None:
        raise ResolveError(f"unknown runner {runner_name!r}")
    if not _budget_allowed(runner_cfg):
        chosen["budget_usd"] = (None, None)
    budget, budget_layer = chosen["budget_usd"]
    chosen["budget_usd"] = (budget or None, budget_layer)
    return proj, chosen


def _runner_spec(proj: ProjectConfig, cfg: TorcaConfig, chosen: _Choice) -> RunnerSpec:
    runner_name = chosen["runner"][0]
    runner_cfg = cfg.runners[runner_name]
    return RunnerSpec(
        name=runner_name,
        type=runner_cfg.type,
        model=chosen["model"][0],
        limits=Limits(**{key: chosen[key][0] for key in _LIMIT_KEYS}),
        # The worker needs these to start the agent; the raw ``options`` table may override them.
        options={
            "permission_mode": runner_cfg.permission_mode,
            "repo_settings": proj.repo_settings or runner_cfg.repo_settings,
            **runner_cfg.options,
        },
        provider=runner_provider(runner_cfg.type),
        account=runner_cfg.account,
        credentials=runner_cfg.credentials,
    )


def resolve_git(project: str, cfg: TorcaConfig) -> GitSpec:
    """The commit identity of ``project``'s jobs: each key of ``[projects.<p>.git]`` beats the
    one of ``[defaults.git]``; with neither, torca's own identity, and ``allowed_emails`` is exactly
    ``email``."""
    proj = cfg.projects.get(project)
    if proj is None:
        raise ResolveError(f"unknown project {project!r}")
    base, own = cfg.defaults.git, proj.git
    default = GitSpec()
    email = own.email or base.email or default.email
    allowed = own.allowed_emails if own.allowed_emails is not None else base.allowed_emails
    return GitSpec(
        name=own.name or base.name or default.name,
        email=email,
        allowed_emails=list(allowed) if allowed is not None else [email],
    )


def resolved_choice(item: WorkItem, project: str, cfg: TorcaConfig) -> dict[str, Any]:
    """What ``item`` would run with in ``project``, and which layer set each value.

    The keys are ``runner``, ``model``, ``limits`` (``timeout_s``, ``max_turns``, ``budget_usd``)
    and ``layers``. ``layers`` maps each of those names, limits included, to ``"defaults"``,
    ``"project"`` or ``"ticket"``, or to ``None`` when nothing set it. Raises
    :class:`ResolveError` as :func:`resolve_job` does for the project and the runner.
    """
    _, chosen = _choose(item, project, cfg)
    values = {key: value for key, (value, _layer) in chosen.items()}
    return {
        **{key: value for key, value in values.items() if key not in _LIMIT_KEYS},
        "limits": {key: values[key] for key in _LIMIT_KEYS},
        "layers": {key: layer for key, (_value, layer) in chosen.items()},
    }


def resolve_job(
    item: WorkItem,
    project: str,
    cfg: TorcaConfig,
    run: int,
    installation: str,
) -> JobSpec:
    """Build the ``JobSpec`` of run number ``run`` of ``item`` in ``project``.

    ``route`` comes from the ticket's overrides, else the project, else ``[defaults]``. So do
    ``model``, ``runner``, ``timeout_s`` and ``max_turns``. ``budget_usd`` comes from the ticket,
    else the project, and only when the runner enforces budgets; a zero budget counts as none.
    """
    proj, chosen = _choose(item, project, cfg)
    route_name = next(
        name for name in (item.overrides.route, proj.route, cfg.defaults.route) if name is not None
    )
    route_cfg = cfg.routes.get(route_name)
    if route_cfg is None:
        raise ResolveError(f"unknown route {route_name!r}")

    runner = _runner_spec(proj, cfg, chosen)

    max_body = cfg.intake.max_body_bytes
    job_item = JobItem(
        tracker=item.ref.tracker,
        id=item.ref.id,
        external_ref=item.external_ref,
        title=item.title,
        body=_truncate(item.body, max_body),
        url=item.url,
    )
    repo = _repo_ref(item, project, proj, cfg)
    slug = ticket_title(proj.branch_slug, item.title, item.source)
    branch = branch_name(proj.branch_prefix, item.ref.id, slug, run)
    # ``job_item.body`` is already cut, so the renderer does not cut (or mark) it a second time.
    reads_only = item.delivers in (Delivers.REPORT, Delivers.REVIEW)
    if reads_only:
        prompt = render_report_prompt(
            job_item,
            repo,
            item.delivers is Delivers.REVIEW,
            item.from_ref,
            append=proj.prompt.append,
        )
    else:
        prompt = render_prompt(
            proj.prompt.template, job_item, repo, branch, append=proj.prompt.append
        )
    publisher_cfg = cfg.publishers.get(proj.publisher)
    publisher_type = publisher_cfg.type if publisher_cfg else None
    return JobSpec(
        installation=installation,
        job_key=job_key(installation, item.ref.tracker, item.ref.id, run),
        item=job_item,
        run=run,
        project=project,
        route=route_name,
        requires=list(route_cfg.requires),
        repo=repo,
        branch=branch,
        prompt=prompt,
        runner=runner,
        verify=VerifySpec(
            commands=[] if reads_only else list(proj.verify.commands),
            timeout_s=proj.verify.timeout_s,
            on_fail=proj.verify.on_fail,
        ),
        publish=PublishSpec(
            publisher=proj.publisher,
            type=PUBLISH_NONE if reads_only else publisher_type,
            clone_type=publisher_type if reads_only else None,
            # A push onto an existing branch opens no new pull request.
            open_pr=proj.open_pr and item.push_to is None and not reads_only,
            draft=proj.draft,
            pr_labels=list(proj.pr_labels),
            protected_branches=list(
                dict.fromkeys([*cfg.defaults.protected_branches, *proj.protected_branches])
            ),
            title=(
                None
                if proj.pr_title == "{title}"
                else ticket_title(proj.pr_title, item.title, item.source)
            ),
            push_to=None if reads_only else item.push_to,
            workflow_push=proj.workflow_push,
            credentials=(
                "bridge"
                if publisher_cfg is not None
                and publisher_cfg.type == "github"
                and publisher_cfg.auth == "app"
                else None
            ),
        ),
        cleanup=CleanupPolicy(
            rebuildable=list(proj.cleanup.rebuildable),
            delete_repo_on=[Outcome(o) for o in proj.cleanup.delete_repo_on],
            keep_failed_h=proj.cleanup.keep_failed_h,
        ),
        after_job=list(proj.after_job),
        context_repos=[ContextRepo(url=c.url, dest=c.dest) for c in proj.context_repos],
        mirror_path=proj.mirror_path,
        git=resolve_git(project, cfg),
    )
