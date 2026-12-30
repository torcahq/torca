"""Resolve one ticket and the configuration into one ``JobSpec`` (SPEC §6.1, §4.2, §8.4 step 2).

Settings come in four layers, each beating the one before: ``[defaults]``, the project, the
ticket's kind (a ``kind:<name>`` label, which names a tier), the ticket's overrides. In the
project and the ticket, the layer's own keys beat the tier and size it names; in ``[defaults]``
(whose keys always have values) its tier and size beat its keys. So a project that pins ``model``
keeps it even when ``[defaults]`` names a tier.
The result depends only on the arguments: no I/O, no clock, no randomness.
"""

import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit

from torca import paths, plugins
from torca.bases import FROM_PROJECT, item_base
from torca.config.schema import ProjectConfig, RunnerConfig, TierStep, TorcaConfig
from torca.contracts.jobspec import (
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
from torca.model import Outcome, WorkItem, branch_name, job_key, ticket_title

DEFAULT_TEMPLATE = """\
You are working on ticket {item.id}: {item.title}

{item.body}

Work in the current directory (a fresh clone of {repo.slug}, branch {branch}).
Commit your changes locally. Do not push. Do not open a pull request.
Finish with a short summary of what you changed and how you tested it.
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


# ------------------------------------------------------------------------------------ the job


def effective_priority(item: WorkItem) -> int:
    """The priority intake sorts by: the item's own, 0 to 100, higher first (SPEC §4.1)."""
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
    """Where the worker clones from: the project's repository, or for a project whose publisher
    has ``type = "repos"`` its torca repos entry on the Bridge (over SSH when ``[repos].ssh_host``
    is set, else a local path), with ``http_path`` for workers that reach it through the gateway.
    ``slug`` stays the repository's ``owner/name`` either way."""
    slug = _repo_slug(item.repo or proj.repo)
    base = item_base(item, proj.base_branch)
    publisher = cfg.publishers.get(proj.publisher)
    if publisher is None or publisher.type != "repos":
        return RepoRef(url=proj.repo, base_branch=base.name, start_ref=item.start_ref, slug=slug)
    if base.source != FROM_PROJECT and base.name != proj.base_branch:
        # The torca repos entry keeps the project's base branch only (LEAN-TICKET-BASE, GAP).
        raise ResolveError(
            f"base {base.name!r} (from the {base.source.replace(':', ' ')}) cannot be used: "
            f"project {project!r} publishes to torca repos, which keeps {proj.base_branch!r} only"
        )
    entry = paths.repos_entry(cfg.bridge.data_dir, cfg.repos.path, project).as_posix()
    host = cfg.repos.ssh_host
    return RepoRef(
        url=f"ssh://{host}{entry}" if host else f"file://{entry}",
        base_branch=proj.base_branch,
        start_ref=item.start_ref,
        slug=slug,
        local_path=entry,
        http_path=f"/git/{project}.git",
    )


_CHOICE_KEYS = ("tier", "size", "runner", "model", "timeout_s", "max_turns", "budget_usd")
_LIMIT_KEYS = ("timeout_s", "max_turns", "budget_usd")

#: Each chosen key to ``(value, layer that set it)``; ``(None, None)`` when nothing did.
_Choice = dict[str, tuple[Any, str | None]]

#: A tier name and the step of another (or the same) chain to use in its place.
_Pick = tuple[str, TierStep]


@dataclass(frozen=True)
class ResolvedStep:
    """One step a ticket may run with: the runner part of its ``JobSpec``, the tier whose chain
    the step comes from (``None`` when no tier chose the runner), and whether that is a lower
    tier reached through ``allow_downgrade``."""

    runner: RunnerSpec
    tier: str | None = None
    downgrade: bool = False


def _kind_tier(item: WorkItem, cfg: TorcaConfig) -> str | None:
    """The default tier of the kind that the first kind label of ``item`` names, if any."""
    prefix = cfg.tickets.label_prefix.kind
    name = next((x.removeprefix(prefix) for x in item.labels if x.startswith(prefix)), None)
    if name is None:
        return None
    kind = cfg.tickets.kinds.get(name)
    if kind is None:
        raise ResolveError(f"unknown kind {name!r}")
    return kind.tier


def _choose(
    item: WorkItem, project: str, cfg: TorcaConfig, pick: _Pick | None = None
) -> tuple[ProjectConfig, _Choice, str | None]:
    """The project, the runner, model and limits of ``item`` with the layer behind each, and the
    tier whose step chose the runner (``None`` when a layer's own key did).

    A tier gives its first step, or ``pick[1]`` for the tier named ``pick[0]``. A size's
    ``budget_usd`` is multiplied by the ``budget_factor`` of the step that chose the runner.
    """
    proj = cfg.projects.get(project)
    if proj is None:
        raise ResolveError(f"unknown project {project!r}")
    over, base = item.overrides, cfg.defaults
    chosen: _Choice = dict.fromkeys(_CHOICE_KEYS, (None, None))
    # The tier and step that each ``<layer>.tier`` applied.
    steps: dict[str, tuple[str, TierStep]] = {}

    def apply(layer: str, values: Mapping[str, object]) -> None:
        chosen.update({k: (v, layer) for k, v in values.items() if v is not None})

    def apply_tier(layer: str, name: str) -> None:
        tier = cfg.tiers.get(name)
        if tier is None:
            raise ResolveError(f"unknown tier {name!r}")
        step = pick[1] if pick is not None and pick[0] == name else tier.chain[0]
        apply(layer, {"tier": name})
        apply(f"{layer}.tier", {"runner": step.runner, "model": step.model})
        steps[f"{layer}.tier"] = (name, step)

    keys = ("runner", "model", "timeout_s", "max_turns")
    # [defaults] keys always have values, so its own tier and size beat them. In the project and
    # the ticket, the layer's own keys beat its tier and size; a higher layer beats a lower one
    # whole. So a project that pins a model keeps it under a [defaults] tier.
    apply("defaults", {k: getattr(base, k) for k in keys})
    layers = (("defaults", base, ()), ("project", proj, (*keys, "budget_usd")))
    for layer, source, own_keys in (*layers, ("ticket", over, (*keys, "budget_usd"))):
        # The kind sits between the project and the ticket.
        if layer == "ticket" and (kind_tier := _kind_tier(item, cfg)) is not None:
            apply_tier("kind", kind_tier)
        if source.tier is not None:
            apply_tier(layer, source.tier)
        if source.size is not None:
            size = cfg.sizes.get(source.size)
            if size is None:
                raise ResolveError(f"unknown size {source.size!r}")
            apply(layer, {"size": source.size})
            apply(f"{layer}.size", size.model_dump())
        apply(layer, {k: getattr(source, k) for k in own_keys})

    runner_name = chosen["runner"][0]
    runner_cfg = cfg.runners.get(runner_name)
    if runner_cfg is None:
        raise ResolveError(f"unknown runner {runner_name!r}")
    if not _budget_allowed(runner_cfg):
        chosen["budget_usd"] = (None, None)
    budget, budget_layer = chosen["budget_usd"]
    step_tier, step = steps.get(chosen["runner"][1] or "", (None, None))
    if budget and step is not None and budget_layer is not None and budget_layer.endswith(".size"):
        budget *= step.budget_factor
    chosen["budget_usd"] = (budget or None, budget_layer)
    return proj, chosen, step_tier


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
    )


def _steps(item: WorkItem, project: str, cfg: TorcaConfig) -> list[tuple[_Choice, ResolvedStep]]:
    proj, chosen, tier_name = _choose(item, project, cfg)
    first = ResolvedStep(_runner_spec(proj, cfg, chosen), tier=tier_name)
    explicit = item.overrides.runner is not None or item.overrides.model is not None
    # A model that a layer pinned above the tier fits only the runner it was pinned with.
    pinned = chosen["model"][1] != chosen["runner"][1]
    if explicit or pinned or tier_name is None:
        return [(chosen, first)]
    tier = cfg.tiers[tier_name]
    picks = [(step, tier_name, False) for step in tier.chain]
    if tier.allow_downgrade:
        names = list(cfg.tiers)
        lower = names[names.index(tier_name) + 1 :]
        picks += [(step, name, True) for name in lower for step in cfg.tiers[name].chain]
    found = [(chosen, first)]
    for step, name, downgrade in picks[1:]:
        _, step_chosen, _ = _choose(item, project, cfg, pick=(tier_name, step))
        runner = _runner_spec(proj, cfg, step_chosen)
        found.append((step_chosen, ResolvedStep(runner, tier=name, downgrade=downgrade)))
    return found


def resolve_steps(item: WorkItem, project: str, cfg: TorcaConfig) -> list[ResolvedStep]:
    """Every step ``item`` may run with in ``project``, in order (R29).

    When the runner comes from a tier, the steps are that tier's ``chain``; with the tier's
    ``allow_downgrade``, the chains of the tiers after it in ``[tiers]`` follow, marked
    ``downgrade``. Each step takes the tier's place in the layers, so a layer's own limits still
    beat it. A ticket that names ``runner`` or ``model``, a layer that pins ``model`` above the
    tier, or a runner that no tier chose, gives exactly one step. The first step is the runner of
    :func:`resolve_job`.
    """
    return [step for _, step in _steps(item, project, cfg)]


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

    The keys are ``tier``, ``size``, ``runner``, ``model``, ``limits`` (``timeout_s``,
    ``max_turns``, ``budget_usd``) and ``layers``. ``layers`` maps each of those names, limits
    included, to ``"defaults"``, ``"project"``, ``"kind"`` or ``"ticket"``, with ``.tier`` or
    ``.size`` added when a tier or size of that layer set the value, or to ``None`` when nothing
    set it. ``steps`` lists every step of :func:`resolve_steps` (``tier``, ``runner``, ``model``,
    ``limits``, ``downgrade``); the other keys describe the first. Raises :class:`ResolveError`
    as :func:`resolve_job` does for the project, kind, tier, size and runner.
    """
    found = _steps(item, project, cfg)
    chosen = found[0][0]
    values = {key: value for key, (value, _layer) in chosen.items()}
    return {
        **{key: value for key, value in values.items() if key not in _LIMIT_KEYS},
        "limits": {key: values[key] for key in _LIMIT_KEYS},
        "layers": {key: layer for key, (_value, layer) in chosen.items()},
        "steps": [
            {
                "tier": step.tier,
                "runner": step.runner.name,
                "model": step.runner.model,
                "limits": step.runner.limits.model_dump(),
                "downgrade": step.downgrade,
            }
            for _, step in found
        ],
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
    ``model``, ``runner``, ``timeout_s`` and ``max_turns``; the tier of the ticket's kind beats
    the project and gives way to the ticket. Within a layer a tier (``runner``, ``model``) or a
    size (the limits it names) gives way to that layer's own keys, see the module docstring.
    ``budget_usd`` comes from the ticket, else the project (its key, then its
    size), else a ``[defaults]`` size, and
    only when the runner enforces budgets; a zero budget counts as none.
    """
    proj, chosen, _ = _choose(item, project, cfg)
    route_name = next(
        name for name in (item.overrides.route, proj.route, cfg.defaults.route) if name is not None
    )
    route_cfg = cfg.routes.get(route_name)
    if route_cfg is None:
        raise ResolveError(f"unknown route {route_name!r}")

    # The first step of ``resolve_steps``; ``plan()`` does not choose among the others yet.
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
    prompt = render_prompt(proj.prompt.template, job_item, repo, branch, append=proj.prompt.append)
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
            commands=list(proj.verify.commands),
            timeout_s=proj.verify.timeout_s,
            on_fail=proj.verify.on_fail,
        ),
        publish=PublishSpec(
            publisher=proj.publisher,
            type=publisher.type if (publisher := cfg.publishers.get(proj.publisher)) else None,
            # A push onto an existing branch opens no new pull request (R31, F4).
            open_pr=proj.open_pr and item.push_to is None,
            draft=proj.draft,
            pr_labels=list(proj.pr_labels),
            title=(
                None
                if proj.pr_title == "{title}"
                else ticket_title(proj.pr_title, item.title, item.source)
            ),
            push_to=item.push_to,
            workflow_push=proj.workflow_push,
            credentials=(
                "bridge"
                if publisher is not None and publisher.type == "github" and publisher.auth == "app"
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
