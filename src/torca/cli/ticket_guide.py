"""``torca ticket guide``: how to write a story file for this installation."""

from typing import Any

import typer
import yaml

from torca.bases import known_base
from torca.cli.common import emit_json, options
from torca.cli.ticket import JsonFlag, app
from torca.config.load import load_config
from torca.config.resolve import required_sections
from torca.config.schema import TorcaConfig
from torca.control import ViewModel
from torca.redact import redact_model
from torca.storyfile import SCHEMA_NAME, TITLE_MAX_CHARS, StoryFile, StoryTicket


class ProjectGuide(ViewModel):
    repo: str
    base_branch: str | None
    #: The headings its tickets need: its own list, else the Bridge's.
    required_sections: list[str]


class GuideView(ViewModel):
    """What someone writing a story file for this installation needs to know."""

    schema_name: str
    required_sections: list[str]
    body_template: str
    title_max_chars: int
    max_body_bytes: int
    projects: dict[str, ProjectGuide]
    #: A story file, with the key names the file uses.
    example: dict[str, Any]


def _skeleton(sections: list[str]) -> str:
    return "".join(f"## {name}\n\n...\n\n" for name in sections).rstrip("\n")


def _example(config: TorcaConfig) -> dict[str, Any]:
    project = min(config.projects, default="my-project")
    body = _skeleton(required_sections(config, project)) or "What to do."
    first = StoryTicket(ref="export", title="Add CSV export", body=body, project=project)
    second = StoryTicket(
        ref="export-docs",
        title="Document CSV export",
        body=body,
        project=project,
        after=["export"],
    )
    fix = StoryTicket(
        ref="export-fix",
        title="Fix the CSV export header",
        body=body,
        project=project,
        external_ref="export-fix-1",
        push_to="add-csv-export",
    )
    story = StoryFile.model_validate({"schema": SCHEMA_NAME, "tickets": [first, second, fix]})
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
        projects={
            name: ProjectGuide(
                repo=project.repo,
                base_branch=known_base(project),
                required_sections=required_sections(config, name),
            )
            for name, project in sorted(config.projects.items())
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


def _names(sections: list[str]) -> str:
    return ", ".join(f"## {s}" for s in sections) or "none"


def _differing(view: GuideView) -> list[str]:
    """One line for each repository whose list is not the Bridge's."""
    return [
        f"  {name}: {_names(project.required_sections)}"
        for name, project in view.projects.items()
        if project.required_sections != view.required_sections
    ]


def _text(view: GuideView) -> str:
    lines = [
        f"Story file format: {view.schema_name} (YAML or JSON)",
        "",
        f"A title is one line of at most {view.title_max_chars} characters. A body is at most "
        f"{view.max_body_bytes} bytes.",
        "Each ticket names one project (or its repo). after, priority and labels are optional.",
        "after lists refs of tickets in the file, or ids of existing tickets.",
        "touches (optional) lists the files, folders/ or globs the ticket will change.",
        "source (optional) says where a ticket came from: system, id, key, type, parent, url, rev.",
        "queue (optional, on a ticket or once for the file) is new, or the name of a queue that "
        "exists; a name no queue has is refused, because torca names queues. queue: new (or an "
        "object with priority, weight and max_running, without name) makes a new queue with two "
        "drawn words, shared by all tickets of the call that say it. Without queue, "
        "every call gets one new queue for all its tickets (not for a repository a person gave a "
        "queue); a program that sends tickets in many calls names the queue of the first answer "
        "in the later calls, else it makes a queue per call.",
        "external_ref (optional) is your own id: a ticket whose external_ref exists is not added "
        "and not changed, so a file can be added again safely; after may name it as "
        "ref:<external_ref>.",
        "push_to (optional) is an open pull request's branch: the ticket is a fix that starts from "
        "it and pushes onto it (leave touches out); fixes of one branch run one after another, "
        "without after. start_ref, timeout_s, max_turns and publisher are optional too.",
        "delivers (optional) is change (default), report or review: a report or review changes "
        "nothing, so leave out push_to and touches; from_ref (only with them) is the base of the "
        "range it reads, from_ref..start_ref. repeats (only with review) names the older review a "
        "new one repeats: what waits for its PASS then waits for the new one.",
        "group and release (optional) name the sets a ticket belongs to, such as a story.",
        "",
        f"Required sections: {_names(view.required_sections)}",
        *_differing(view),
        "",
        "Body template:",
        *_indented(view.body_template),
        "",
    ]
    lines += [
        "",
        "Projects:"
        if view.projects
        else "Projects: none configured (a ticket may name any repository address).",
    ]
    for name, project in view.projects.items():
        base = project.base_branch or "its default branch"
        lines.append(f"  {name}: {project.repo} (base branch {base})")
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
