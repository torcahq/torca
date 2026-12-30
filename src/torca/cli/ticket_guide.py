"""``torca ticket guide``: how to write a story file for this installation (SPEC §5.1b, R29)."""

from typing import Any

import typer
import yaml

from torca.cli.common import emit_json, options
from torca.cli.ticket import JsonFlag, app
from torca.config.load import load_config
from torca.config.schema import TierStep, TorcaConfig
from torca.control import ViewModel
from torca.redact import redact_model
from torca.storyfile import SCHEMA_NAME, TITLE_MAX_CHARS, StoryFile, StoryTicket


class TierGuide(ViewModel):
    describe: str
    chain: list[TierStep]


class SizeGuide(ViewModel):
    """The limits a size sets; ``None`` means the size leaves that limit alone."""

    timeout_s: int | None
    max_turns: int | None
    budget_usd: float | None


class KindGuide(ViewModel):
    tier: str
    describe: str


class ProjectGuide(ViewModel):
    repo: str
    base_branch: str


class GuideView(ViewModel):
    """What someone writing a story file for this installation needs to know."""

    schema_name: str
    required_sections: list[str]
    body_template: str
    title_max_chars: int
    max_body_bytes: int
    tiers: dict[str, TierGuide]
    sizes: dict[str, SizeGuide]
    projects: dict[str, ProjectGuide]
    #: A label ``<kind_label_prefix><kind>`` gives a ticket the kind's default tier.
    kind_label_prefix: str
    kinds: dict[str, KindGuide]
    #: A story file, with the key names the file uses.
    example: dict[str, Any]


def _skeleton(sections: list[str]) -> str:
    return "".join(f"## {name}\n\n...\n\n" for name in sections).rstrip("\n")


def _example(config: TorcaConfig) -> dict[str, Any]:
    body = _skeleton(config.tickets.required_sections) or "What to do."
    project = min(config.projects, default="my-project")
    tier = min(config.tiers, default=None)
    size = min(config.sizes, default=None)
    first = StoryTicket(
        ref="export", title="Add CSV export", body=body, project=project, tier=tier, size=size
    )
    second = StoryTicket(
        ref="export-docs",
        title="Document CSV export",
        body=body,
        project=project,
        after=["export"],
    )
    story = StoryFile.model_validate({"schema": SCHEMA_NAME, "tickets": [first, second]})
    return story.model_dump(mode="json", by_alias=True, exclude_defaults=True)


def guide(config: TorcaConfig) -> GuideView:
    """The guide of ``config``. Without a ``body_template`` the required sections make one."""
    template = config.tickets.body_template
    return GuideView(
        schema_name=SCHEMA_NAME,
        required_sections=list(config.tickets.required_sections),
        body_template=_skeleton(config.tickets.required_sections) if template is None else template,
        title_max_chars=TITLE_MAX_CHARS,
        max_body_bytes=config.intake.max_body_bytes,
        tiers={
            name: TierGuide(describe=tier.describe, chain=list(tier.chain))
            for name, tier in sorted(config.tiers.items())
        },
        sizes={name: SizeGuide(**size.model_dump()) for name, size in sorted(config.sizes.items())},
        projects={
            name: ProjectGuide(repo=project.repo, base_branch=project.base_branch)
            for name, project in sorted(config.projects.items())
        },
        kind_label_prefix=config.tickets.label_prefix.kind,
        kinds={
            name: KindGuide(**kind.model_dump())
            for name, kind in sorted(config.tickets.kinds.items())
        },
        example=_example(config),
    )


class _BlockDumper(yaml.SafeDumper):
    """Writes text of several lines as a ``|`` block, as a person would."""


def _block_str(dumper: yaml.SafeDumper, value: str) -> yaml.ScalarNode:
    style = "|" if "\n" in value else None
    return dumper.represent_scalar("tag:yaml.org,2002:str", value, style=style)


_BlockDumper.add_representer(str, _block_str)


def _indented(text: str) -> list[str]:
    return [f"  {line}".rstrip() for line in text.rstrip("\n").splitlines()]


def _text(view: GuideView) -> str:
    lines = [
        f"Story file format: {view.schema_name} (YAML or JSON)",
        "",
        f"A title is one line of at most {view.title_max_chars} characters. A body is at most "
        f"{view.max_body_bytes} bytes.",
        "Each ticket names one project (or its repo). tier, size, after, priority and labels are "
        "optional.",
        "after lists refs of tickets in the file, or ids of existing tickets.",
        "touches (optional) lists the files, folders/ or globs the ticket will change.",
        "source (optional) says where a ticket came from: system, id, key, type, parent, url, rev.",
        "queue (optional, on a ticket or once for the file) names the queue, or gives name, "
        "priority, weight and max_running; a missing queue is made. Without it the default rules "
        "choose.",
        "group and release (optional) name the sets a ticket belongs to, such as a story.",
        "",
        f"Required sections: {', '.join(f'## {s}' for s in view.required_sections) or 'none'}",
        "",
        "Body template:",
        *_indented(view.body_template),
        "",
        "Tiers (how hard):" if view.tiers else "Tiers: none configured; leave tier out.",
    ]
    for name, tier in view.tiers.items():
        chain = ", ".join(f"{step.runner} {step.model}" for step in tier.chain)
        lines.append(f"  {name} ({chain}): {tier.describe}")
    lines += ["", "Sizes (how big):" if view.sizes else "Sizes: none configured; leave size out."]
    for name, size in view.sizes.items():
        limits = ", ".join(f"{k}={v}" for k, v in size.model_dump(exclude_none=True).items())
        lines.append(f"  {name}: {limits}")
    if view.kinds:
        lines += ["", f"Kinds (label {view.kind_label_prefix}<name>, sets the default tier):"]
    else:
        lines += ["", f"Kinds: none configured; add no {view.kind_label_prefix} label."]
    for name, kind in view.kinds.items():
        about = f": {kind.describe}" if kind.describe else ""
        lines.append(f"  {name} (tier {kind.tier}){about}")
    lines += ["", "Projects:" if view.projects else "Projects: none configured."]
    for name, project in view.projects.items():
        lines.append(f"  {name}: {project.repo} (base branch {project.base_branch})")
    example = yaml.dump(view.example, Dumper=_BlockDumper, sort_keys=False, allow_unicode=True)
    return "\n".join([*lines, "", "Example:", *_indented(example)])


@app.command("guide")
def guide_command(
    ctx: typer.Context,
    json_output: JsonFlag = False,
) -> None:
    """Show how to write a story file for this installation."""
    chosen = options(ctx)
    view = redact_model(guide(load_config(chosen.config)))
    if json_output or chosen.json_output:
        emit_json(view)
    else:
        typer.echo(_text(view))
