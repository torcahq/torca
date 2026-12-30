"""Pydantic models of ``torca.toml`` and ``host.toml``.

Only keys that Release 1 reads exist here; any other key is an error. Cross-references
between tables are checked by :mod:`torca.config.load`.
"""

import ipaddress
import os
import re
import socket
from typing import Annotated, Any, Literal, Self
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import (
    AfterValidator,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    PlainValidator,
    PrivateAttr,
    ValidationError,
    model_validator,
)
from pydantic_core import InitErrorDetails, PydanticCustomError

from torca.merger_model import NEVER_MERGE_INTO, normalize_branch, protected_branch
from torca.model import Outcome
from torca.paths import INSTALLATION_ID_PATTERN

_DURATION = re.compile(r"(\d+)([smhd])")
_UNIT_SECONDS = {"s": 1, "m": 60, "h": 3600, "d": 86400}
_SECRET_REF = re.compile(
    r"env:[A-Za-z_][A-Za-z0-9_]*|file:[^\x00\r\n]+|keyring:[^/\x00\r\n]+/[^\x00\r\n]+"
)


def parse_duration(value: object) -> int:
    """Return a duration in seconds from an int (seconds) or a string such as ``"30m"``."""
    if isinstance(value, int) and not isinstance(value, bool):
        if value >= 0:
            return value
    elif isinstance(value, str) and (match := _DURATION.fullmatch(value)):
        return int(match[1]) * _UNIT_SECONDS[match[2]]
    raise ValueError('expected seconds (an integer of 0 or more) or a string like "30m" or "6h"')


def _is_secret_ref(value: str) -> bool:
    return _SECRET_REF.fullmatch(value) is not None


def _secret_ref(value: str) -> str:
    # The message must not repeat the value: it may be a secret pasted by mistake.
    if value and not _is_secret_ref(value):
        raise ValueError(
            'expected a secret reference "env:NAME", "file:PATH" or "keyring:SERVICE/NAME", or ""'
        )
    return value


def _database_url(value: str) -> str:
    # Stricter than SecretRef: "" is refused, and the message shows both forms.
    if not _is_secret_ref(value):
        raise ValueError(
            'expected a secret reference, "env:NAME" (for example '
            '"env:TORCA_PREFECT_DATABASE_URL") or "file:PATH" (for example '
            '"file:~/.config/torca/database-url"), never the URL itself: it holds a password'
        )
    return value


def _credentials(value: str) -> str:
    if value != "host_login" and not _is_secret_ref(value):
        raise ValueError(
            'expected "host_login" or a secret reference '
            '"env:NAME", "file:PATH" or "keyring:SERVICE/NAME"'
        )
    return value


def _enforce_budget(value: object) -> bool | str:
    if isinstance(value, bool) or value == "auto":
        return value
    raise ValueError('expected true, false or "auto"')


def _host_routes(value: object) -> str | list[str]:
    if value == "auto":
        return "auto"
    if isinstance(value, list) and all(isinstance(name, str) for name in value):
        return value
    raise ValueError('expected "auto" or a list of route names')


def _repo_url(value: str) -> str:
    if not value:
        raise ValueError("must not be empty")
    # Repository URLs travel in job specs, which never carry secrets.
    parts = urlsplit(value)
    if parts.scheme in ("http", "https") and "@" in parts.netloc:
        raise ValueError("must not contain a user name or token; use a publisher token instead")
    return value


def _relative_dest(value: str) -> str:
    parts = value.split("/")
    if not value or os.path.isabs(value) or ".." in parts or ".git" in parts or value == ".":
        raise ValueError("expected a relative folder inside the workspace")
    return value


def _installation(value: str) -> str:
    if not INSTALLATION_ID_PATTERN.fullmatch(value):
        raise ValueError("expected 1 to 32 letters, digits, '_' or '-'")
    return value


def _default_host_name() -> str:
    return socket.gethostname().split(".")[0].lower()


def _default_limit() -> int:
    return max(1, (os.cpu_count() or 1) // 6)


#: A secret reference (``env:``, ``file:`` or ``keyring:``), or ``""``. Never the secret itself.
SecretRef = Annotated[str, AfterValidator(_secret_ref)]
#: Seconds; written as an integer or as ``"45s"``, ``"30m"``, ``"6h"`` or ``"2d"``.
Duration = Annotated[int, BeforeValidator(parse_duration)]
PositiveDuration = Annotated[Duration, Field(gt=0)]
RepoUrl = Annotated[str, AfterValidator(_repo_url)]
PositiveInt = Annotated[int, Field(gt=0)]
NonNegativeInt = Annotated[int, Field(ge=0)]
Name = Annotated[str, Field(min_length=1)]


def _hold_path(value: str) -> str:
    glob = value.strip().removeprefix("!").removeprefix("./").lstrip("/")
    if not glob:
        raise ValueError(f"hold_paths entry {value!r} names no path")
    if value != value.strip():
        raise ValueError(f"hold_paths entry {value!r} has spaces around it")
    return value


HoldPath = Annotated[str, Field(min_length=1), AfterValidator(_hold_path)]
"""A ``hold_paths`` glob (``torca.landing.glob_matches``); ``!`` in front takes files out."""


def _title_template(value: str) -> str:
    if not value.strip() or not value.isprintable():
        raise ValueError("must be one line of text")
    for name in re.findall(r"\{([^{}]*)\}", value):
        if name not in ("title", "source_key"):
            raise ValueError(f"unknown placeholder {{{name}}}; use {{title}} and {{source_key}}")
    return value


TitleTemplate = Annotated[str, AfterValidator(_title_template)]
"""A line with ``{title}`` and ``{source_key}`` (:func:`torca.model.ticket_title`)."""

RepoSettings = Literal["ignore", "instructions_only", "allow"]
JobOutcome = Annotated[Outcome, Field(strict=False)]
"""An outcome name (:class:`torca.model.Outcome`); TOML gives a string, so not strict."""


class _Table(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True)


# --------------------------------------------------------------------------- torca.toml


class BridgeConfig(_Table):
    """``[bridge]``. A set ``installation`` wins over the generated id."""

    installation: Annotated[str, AfterValidator(_installation)] | None = None
    data_dir: Name | None = None
    state_dir: Name | None = None


class PrefectConfig(_Table):
    """``[prefect]``: the Prefect server, and the database of the one ``torca up`` starts."""

    api_url: Name = "http://127.0.0.1:4210/api"
    ui_url: Name | None = None
    pool: Name = "torca"
    #: A secret reference to a PostgreSQL URL; unset means SQLite.
    database_url: Annotated[str, AfterValidator(_database_url)] | None = None
    #: Unset means TLS unless the database host is loopback.
    database_tls: bool | None = None
    #: How long ``torca up`` waits for the database to accept a connection.
    database_wait_s: Duration = 120


class TierStep(_Table):
    """One step of a tier's ``chain``."""

    runner: Name
    model: Name
    #: The step's budget is the size's ``budget_usd`` times this (R30).
    budget_factor: Annotated[float, Field(gt=0, allow_inf_nan=False)] = 1.0


MAX_CHAIN_STEPS = 5


def _chain(chain: list[TierStep]) -> list[TierStep]:
    if not 1 <= len(chain) <= MAX_CHAIN_STEPS:
        raise ValueError(f"a chain has 1 to {MAX_CHAIN_STEPS} steps")
    runners = [step.runner for step in chain]
    if twice := sorted({r for r in runners if runners.count(r) > 1}):
        raise ValueError(f'runner "{twice[0]}" is in the chain twice')
    return chain


class TierConfig(_Table):
    """``[tiers.<t>]``: how hard a ticket is, as the runners and models that take it, in order.

    The order of the ``[tiers]`` tables is the order of strength (first = strongest); with
    ``allow_downgrade`` the steps of the tiers below follow this tier's own.
    """

    describe: Name
    chain: Annotated[list[TierStep], AfterValidator(_chain)]
    allow_downgrade: bool = False
    retry_on_next: bool = False


class SizeConfig(_Table):
    """``[sizes.<s>]``: how big a ticket is, as the limits it sets. At least one is set."""

    timeout_s: PositiveDuration | None = None
    max_turns: PositiveInt | None = None
    budget_usd: Annotated[float, Field(gt=0, allow_inf_nan=False)] | None = None

    @model_validator(mode="after")
    def _sets_a_limit(self) -> Self:
        if self.timeout_s is None and self.max_turns is None and self.budget_usd is None:
            raise ValueError("set at least one of timeout_s, max_turns or budget_usd")
        return self


class GitConfig(_Table):
    """``[defaults.git]`` and ``[projects.<p>.git]``: the commit identity of the project's jobs.

    Each key unset in the project comes from ``[defaults.git]``; unset there too, ``name`` and
    ``email`` are torca's own identity and ``allowed_emails`` is exactly ``email``.
    """

    name: Name | None = None
    email: Name | None = None
    allowed_emails: list[Name] | None = None


class DefaultsConfig(_Table):
    """``[defaults]``: what a job gets when its project and ticket say nothing."""

    model: Name = "sonnet"
    timeout_s: PositiveDuration = 7200
    max_turns: PositiveInt = 200
    runner: Name = "claude"
    route: Name = "default"
    tier: Name | None = None
    size: Name | None = None
    git: GitConfig = Field(default_factory=GitConfig)


class VerifyConfig(_Table):
    """``[projects.<p>.verify]``."""

    commands: list[Name] = []
    timeout_s: PositiveDuration = 1800
    on_fail: Literal["draft_pr", "fail", "ignore"] = "draft_pr"


class PromptConfig(_Table):
    """``[projects.<p>.prompt]``. No ``template`` means the built-in one."""

    template: Name | None = None
    append: str = ""


class ContextRepo(_Table):
    """One ``context_repos`` entry, cloned into ``dest`` and never pushed."""

    url: RepoUrl
    dest: Annotated[str, AfterValidator(_relative_dest)]


class CleanupConfig(_Table):
    """``[projects.<p>.cleanup]``."""

    rebuildable: list[Name] = [
        "node_modules",
        ".venv",
        "venv",
        "target",
        "dist",
        "build",
        ".next",
        ".tox",
        "__pycache__",
        ".gradle",
        ".cache",
    ]
    delete_repo_on: list[JobOutcome] = [Outcome.SUCCESS, Outcome.NO_CHANGES]
    keep_failed_h: NonNegativeInt = 48


class GateConfig(_Table):
    """``[gate]``: how the merge gate waits for CI and merges (``docs/gate.md``)."""

    #: How long a pull request's checks may stay pending before its ticket is blocked.
    ci_timeout_s: PositiveDuration = 3600
    method: Literal["merge", "squash", "rebase"] = "squash"
    #: Checks whose failure blocks; unset means every check the forge reports.
    required_checks: list[Name] | None = None


class ProjectGateConfig(_Table):
    """``[projects.<p>.gate]``: turns the gate on for one project; the other keys override
    ``[gate]``."""

    enabled: bool = False
    ci_timeout_s: PositiveDuration | None = None
    method: Literal["merge", "squash", "rebase"] | None = None
    required_checks: list[Name] | None = None
    #: ``serial`` merges pull requests one at a time; ``batch`` lands approved results with the
    #: batch train (``docs/gate.md``; torca repos projects only).
    mode: Literal["serial", "batch"] = "serial"
    #: At most this many results in one batch candidate.
    max_batch: PositiveInt = 12
    #: The commands the batch train runs on a candidate; unset: the project's verify commands.
    test: list[Name] | None = None


_NOT_YET = ("promote_to", "may_promote")


def _refuse_not_yet(data: object) -> object:
    """Keys the merger will read later: refused by name, so nobody relies on them yet."""
    if isinstance(data, dict):
        for key in _NOT_YET:
            if key in data:
                raise ValueError(f"{key} is not available yet: take it out of the table")
    return data


def _merger_policy(value: str) -> str:
    if value == "test_first":
        raise ValueError(
            'policy = "test_first" is not available yet: use "merge_first" or leave policy out'
        )
    return value


def _merger_method(value: str) -> str:
    if value == "rebase":
        raise ValueError(
            'method = "rebase" is refused: with policy = "merge_first" one pull request must be '
            'one first-parent commit; use "merge" or "squash"'
        )
    return value


def _merger_on_red(value: str) -> str:
    if value == "revert":
        raise ValueError('on_red = "revert" is not available yet: use "fix" or leave on_red out')
    return value


MergerPolicy = Annotated[Literal["merge_first", "test_first"], AfterValidator(_merger_policy)]
MergerMethod = Annotated[Literal["merge", "squash", "rebase"], AfterValidator(_merger_method)]
MergerOnRed = Annotated[Literal["fix", "revert"], AfterValidator(_merger_on_red)]
MergerRequirement = Literal["proof", "checks", "approved", "ticket"]
BatchSize = Annotated[int, Field(ge=1, le=100)]
RetestRed = Annotated[int, Field(ge=0, le=2)]
MaxFixAttempts = Annotated[int, Field(ge=0, le=5)]


class ProjectMergerConfig(_Table):
    """``[projects.<p>.merger]``: the merger of one project (``docs/merger.md``). Unset keys
    take the value of ``[merger]``."""

    enabled: bool | None = None
    policy: MergerPolicy | None = None
    batch_size: BatchSize | None = None
    interval: Duration | None = None
    test_delay: Duration | None = None
    max_untested: PositiveInt | None = None
    method: MergerMethod | None = None
    #: Unset: the project's verify commands.
    test: list[Name] | None = None
    #: Unset: the project's ``timeout_s``.
    test_timeout: PositiveDuration | None = None
    require: list[MergerRequirement] | None = None
    while_red: Literal["hold", "merge"] | None = None
    on_red: MergerOnRed | None = None
    retest_red: RetestRed | None = None
    max_fix_attempts: MaxFixAttempts | None = None
    on_draft: Literal["leave", "rebuild"] | None = None
    retarget_from: list[Name] | None = None
    delete_branch: bool | None = None
    #: Write what would be merged as rows and events; call nothing that writes to the forge.
    dry_run: bool | None = None
    #: Globs of files whose change makes a pull request wait for a person; ``!`` takes out.
    hold_paths: list[HoldPath] | None = None
    #: The ``[publishers.<name>]`` the merger works through, before ``promote_via`` and the
    #: project's own publisher. Only here, not in ``[merger]``: it is no default of every project.
    publisher: Name | None = None

    @model_validator(mode="before")
    @classmethod
    def _not_yet(cls, data: Any) -> Any:  # noqa: ANN401 - raw input of any shape
        return _refuse_not_yet(data)


#: Keys of ``[projects.<p>.merger]`` that ``[merger]`` has no default for.
PROJECT_ONLY_MERGER_KEYS = frozenset({"publisher"})


class MergerConfig(_Table):
    """``[merger]``: the defaults of every ``[projects.<p>.merger]``, and the keys of the merger
    as a whole (``docs/merger.md``)."""

    enabled: bool = False
    policy: MergerPolicy = "merge_first"
    batch_size: BatchSize = 12
    interval: Duration = 0
    test_delay: Duration = 120
    max_untested: PositiveInt = 24
    method: MergerMethod = "merge"
    test: list[Name] | None = None
    test_timeout: PositiveDuration | None = None
    require: list[MergerRequirement] = ["proof", "ticket"]
    while_red: Literal["hold", "merge"] = "hold"
    on_red: MergerOnRed = "fix"
    retest_red: RetestRed = 1
    max_fix_attempts: MaxFixAttempts = 2
    on_draft: Literal["leave", "rebuild"] = "rebuild"
    retarget_from: list[Name] = []
    delete_branch: bool = True
    #: Globs of files whose change makes a pull request wait for a person (``!`` takes files
    #: out again, the last match wins).
    hold_paths: list[HoldPath] = []
    #: Write what would be merged as rows and events; call nothing that writes to the forge.
    dry_run: bool = False
    #: Calls per hour the merger leaves to the rest of torca.
    api_reserve: NonNegativeInt = 1000
    #: Branches the merger never merges into; the built-in ones cannot be taken out.
    never_merge_into: list[Name] = list(NEVER_MERGE_INTO)

    @model_validator(mode="before")
    @classmethod
    def _not_yet(cls, data: Any) -> Any:  # noqa: ANN401 - raw input of any shape
        if isinstance(data, dict):
            for key in PROJECT_ONLY_MERGER_KEYS & data.keys():
                raise ValueError(
                    f"{key} is a key of [projects.<p>.merger] only: move it to the project"
                )
        return _refuse_not_yet(data)

    @model_validator(mode="after")
    def _keeps_the_builtin_branches(self) -> Self:
        missing = [name for name in NEVER_MERGE_INTO if name not in self.never_merge_into]
        if missing:
            names = ", ".join(f'"{name}"' for name in missing)
            raise ValueError(
                f"never_merge_into must keep {names}: the merger never merges into them. "
                "Add branches to the list; do not take these out"
            )
        return self


class LandingConfig(_Table):
    """``[projects.<p>.landing]``: how results of the project's repository land (docs/landing.md).

    ``shared`` globs (append-only files such as changelogs) never count as overlap;
    ``max_rebuilds`` and ``keep_both`` are read by later landing steps; ``auto_resolve`` false
    leaves a detected conflict alone (no merge run, no rebuild).
    """

    hold_on_overlap: bool = True
    shared: list[Name] = []
    max_rebuilds: Annotated[int, Field(ge=0)] = 2
    keep_both: list[Name] = []
    auto_resolve: bool = True


def _time_zone(value: str) -> str:
    try:
        ZoneInfo(value)
    except (ZoneInfoNotFoundError, ValueError) as exc:
        raise ValueError(f"unknown time zone {value!r}") from exc
    return value


class BudgetLimitConfig(_Table):
    """``day = {...}`` or ``month = {...}`` of a ``[budget]`` table; unset keys mean no cap."""

    max_jobs: PositiveInt | None = None
    max_usd: Annotated[float, Field(gt=0, allow_inf_nan=False)] | None = None


class ProjectBudgetConfig(_Table):
    """``[projects.<p>.budget]``: the caps of one project (``docs/budgets.md``)."""

    day: BudgetLimitConfig | None = None
    month: BudgetLimitConfig | None = None


class BudgetConfig(ProjectBudgetConfig):
    """``[budget]``: the caps of all projects together, and how windows and costs are counted."""

    #: The time zone whose midnight starts a day or month window.
    window_tz: Annotated[str, AfterValidator(_time_zone)] = "UTC"
    #: What a run that reported no cost (a subscription login) counts as.
    assumed_cost_usd: Annotated[float, Field(ge=0, allow_inf_nan=False)] = 0.0


class ProjectConfig(_Table):
    """``[projects.<p>]``. Unset job keys are inherited from ``[defaults]``."""

    model: Name | None = None
    timeout_s: PositiveDuration | None = None
    max_turns: PositiveInt | None = None
    runner: Name | None = None
    route: Name | None = None
    tier: Name | None = None
    size: Name | None = None
    repo: RepoUrl
    base_branch: Name = "main"
    branch_prefix: Name = "torca"
    #: The readable part of the result branch, ``<prefix>/<id>-<slug>/r<run>``, before it is cut.
    branch_slug: TitleTemplate = "{title}"
    publisher: Name
    verify: VerifyConfig = Field(default_factory=VerifyConfig)
    on_no_changes: Literal["blocked", "done"] = "blocked"
    open_pr: bool = True
    draft: bool = False
    pr_title: TitleTemplate = "{title}"
    pr_labels: list[Name] = ["agent"]
    #: The worker's GitHub token may change ``.github/workflows/``; see docs/connect-github.md.
    workflow_push: bool = False
    prompt: PromptConfig = Field(default_factory=PromptConfig)
    after_job: list[Name] = []
    mirror_path: Name | None = None
    context_repos: list[ContextRepo] = []
    #: Unset means the runner's ``repo_settings``.
    repo_settings: RepoSettings | None = None
    cleanup: CleanupConfig = Field(default_factory=CleanupConfig)
    #: The tracker's priority word (such as ``P1``) -> torca's priority 0-100, for tickets that
    #: follow it (docs/ticket-queues.md). A word not here gives 50; no value reaches Urgent.
    tracker_priorities: dict[
        Annotated[str, Field(min_length=1, max_length=64)], Annotated[int, Field(ge=0, le=100)]
    ] = {}
    git: GitConfig = Field(default_factory=GitConfig)
    budget_usd: Annotated[float, Field(gt=0, allow_inf_nan=False)] | None = None
    budget: ProjectBudgetConfig = Field(default_factory=ProjectBudgetConfig)
    #: torca repos: ``"on_pass"`` promotes a passing job's branch to GitHub without a person.
    promote: Literal["manual", "on_pass"] = "manual"
    #: The ``type = "github"``, ``"gitea"`` or ``"gitlab"`` publisher that promotes from the
    #: Bridge's repos entry.
    promote_via: Name | None = None
    gate: ProjectGateConfig = Field(default_factory=ProjectGateConfig)
    merger: ProjectMergerConfig | None = None
    landing: LandingConfig = Field(default_factory=LandingConfig)
    #: Fair share (SPEC §6.2, §8.4): the project's share of the pool, relative to the others.
    weight: PositiveInt = 1
    #: Most jobs of the project running (or queued) at once; unset means no cap.
    max_running: PositiveInt | None = None


class RunnerConfig(_Table):
    """``[runners.<r>]``. The defaults follow ``docs/agent-sdk-notes.md`` (V12)."""

    type: Name
    credentials: Annotated[str, AfterValidator(_credentials)] = "host_login"
    permission_mode: Name = "bypassPermissions"
    repo_settings: RepoSettings = "ignore"
    #: V12 (e): the budget is enforced under a subscription login too. ``"auto"`` passes the
    #: budget only for API-key logins.
    enforce_budget: Annotated[bool | Literal["auto"], PlainValidator(_enforce_budget)] = True
    #: Passed to the runner as is.
    options: dict[str, Any] = {}
    #: The subscription or API account label; runners of one provider with the same label share
    #: quota pauses and windows (``account:<provider>/<label>``, ``docs/accounts.md``).
    account: Annotated[str, Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._@-]*$")] = "main"
    #: At most this many unfinished runs of all runners on the account; ``None`` means no cap.
    max_concurrent: PositiveInt | None = None

    @model_validator(mode="after")
    def _type_is_installed(self) -> Self:
        """A runner type that is a plug-in package (``plugins/``) must be installed."""
        from torca import plugins  # Here: torca.plugins imports parts of torca.config.

        if package := plugins.missing_package("runner", self.type):
            hint = plugins.how_to_install(package)
            raise ValueError(f'runner type "{self.type}" is not installed: {hint}')
        return self


def _github_repo(value: str) -> str:
    if not _GITHUB_REPO.fullmatch(value) or {".", ".."} & set(value.split("/")):
        raise ValueError('expected a GitHub repository as "owner/name"')
    return value


_GITHUB_REPO = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+")
GithubRepo = Annotated[str, AfterValidator(_github_repo)]
_GITHUB_ISSUES_KEYS = (
    "repos",
    "ready_label",
    "allowed_actors",
    "token",
    "api_url",
    "auth",
    "app_id",
    "private_key",
)
_APP_KEYS = ("app_id", "private_key")


def _auth_problem(auth: str, fields: dict[str, object], token_keys: tuple[str, ...]) -> str | None:
    """What is wrong with the GitHub credential keys of a table, or ``None``."""
    if auth == "app":
        missing = [key for key in _APP_KEYS if not fields[key]]
        if missing:
            return f'auth = "app" needs {" and ".join(missing)}'
        extra = [key for key in token_keys if fields[key]]
        if extra:
            return f'auth = "app" takes no {", ".join(extra)}'
        return None
    extra = [key for key in _APP_KEYS if fields[key]]
    if extra:
        return f'{", ".join(extra)} need auth = "app"'
    return None


class TrackerConfig(_Table):
    """``[trackers.<t>]``.

    ``"tickets"`` is the Bridge's own queue. ``"github_issues"`` is a feeder: it imports trusted,
    labelled issues of ``repos`` as torca tickets (:mod:`torca.core.github_feeder`).
    """

    type: Literal["tickets", "github_issues"]
    #: ``github_issues``: the repositories (``owner/name``) whose issues are imported.
    repos: list[GithubRepo] = []
    #: ``github_issues``: the label that asks for work.
    ready_label: Name = "agent"
    #: ``github_issues``: GitHub logins trusted to apply the ready label without write access.
    allowed_actors: list[Name] = []
    #: ``github_issues``: the GitHub token, as a secret reference.
    token: SecretRef = ""
    #: ``github_issues``: the REST API address, for GitHub Enterprise; unset means api.github.com.
    api_url: Name | None = None
    #: ``github_issues``: ``"token"`` uses ``token``; ``"app"`` the GitHub App ``app_id``.
    auth: Literal["token", "app"] = "token"
    #: ``github_issues`` with ``auth = "app"``: the GitHub App's id.
    app_id: PositiveInt | None = None
    #: ``github_issues`` with ``auth = "app"``: the app's private key, as a secret reference.
    private_key: SecretRef = ""

    @model_validator(mode="after")
    def _keys_of_type(self) -> Self:
        if self.type == "tickets":
            extra = [key for key in _GITHUB_ISSUES_KEYS if key in self.model_fields_set]
            if extra:
                raise ValueError(f'a "tickets" tracker takes no {", ".join(extra)}')
        else:
            needed = ("repos",) if self.auth == "app" else ("repos", "token")
            missing = [key for key in needed if not getattr(self, key)]
            if missing:
                raise ValueError(f'a "github_issues" tracker needs {" and ".join(missing)}')
            fields = {key: getattr(self, key) for key in (*_APP_KEYS, "token")}
            if problem := _auth_problem(self.auth, fields, ("token",)):
                raise ValueError(problem)
        return self


class PublisherConfig(_Table):
    """``[publishers.<p>]``.

    ``type`` is a publisher plug-in (:func:`torca.plugins.available`). ``"github"`` opens the pull
    request from the worker; ``"repos"`` pushes to the Bridge's torca repos entry, which needs no
    token on the worker. Keys other than the ones below go to the plug-in's ``Config`` model.
    """

    model_config = ConfigDict(extra="allow")

    type: Name
    token: SecretRef = ""
    #: Used on the Bridge to read the state of pull requests.
    read_token: SecretRef = ""
    #: API address of a GitHub Enterprise server (unset means github.com) or of a Gitea server,
    #: used by the Bridge.
    api_url: Name | None = None
    #: ``"token"`` uses ``token`` and ``read_token``; ``"app"`` mints installation tokens of the
    #: GitHub App ``app_id`` on the Bridge (``torca connect github --app``).
    auth: Literal["token", "app"] = "token"
    #: With ``auth = "app"``: the GitHub App's id.
    app_id: PositiveInt | None = None
    #: With ``auth = "app"``: the app's private key, as a secret reference (``file:``).
    private_key: SecretRef = ""

    _plugin_config: BaseModel | None = PrivateAttr(default=None)

    @model_validator(mode="after")
    def _repos_has_no_tokens(self) -> Self:
        if self.type == "repos":
            if self.token or self.read_token:
                raise ValueError('a "repos" publisher takes no token or read_token')
            app_keys = [k for k in ("auth", *_APP_KEYS) if k in self.model_fields_set]
            if app_keys:
                raise ValueError(f'a "repos" publisher takes no {", ".join(app_keys)}')
            return self
        fields = {key: getattr(self, key) for key in (*_APP_KEYS, "token", "read_token")}
        if problem := _auth_problem(self.auth, fields, ("token", "read_token")):
            raise ValueError(problem)
        return self

    @model_validator(mode="after")
    def _plugin_keys(self) -> Self:
        from torca import plugins  # Here: torca.plugins imports parts of torca.config.

        keys = dict(self.model_extra or {})
        # ``api_url`` is a key of this table that a plug-in's ``Config`` may also declare.
        try:
            model = plugins.config_model("publisher", self.type)
        except plugins.PluginLoadError:
            model = None  # validate_config reports it
        if self.api_url is not None and model is not None and "api_url" in model.model_fields:
            keys["api_url"] = self.api_url
        self._plugin_config = plugins.validate_config("publisher", self.type, keys)
        return self

    @property
    def plugin_config(self) -> BaseModel | None:
        """The validated keys for the plug-in's ``Config``, or ``None`` when it has none."""
        return self._plugin_config


class RouteConfig(_Table):
    """``[routes.<r>]``. A lower ``priority`` number is polled first."""

    requires: list[Name] = []
    #: Commands the route's jobs run; a worker that lacks one reports it (a warning).
    tools: list[Name] = []
    priority: PositiveInt = 10


class ChannelConfig(_Table):
    """``[notify.channels.<c>]``.

    ``type`` is a notifier plug-in (:func:`torca.plugins.available`); every other key goes to the
    plug-in's ``Config`` model (``argv`` for ``"command"``).
    """

    model_config = ConfigDict(extra="allow")

    type: Name

    _plugin_config: BaseModel | None = PrivateAttr(default=None)

    @model_validator(mode="after")
    def _plugin_keys(self) -> Self:
        from torca import plugins  # Here: torca.plugins imports parts of torca.config.

        extra = self.model_extra or {}
        if "argv" in extra and self.type != "command":
            # The message of Release 1, kept for the most common mistake.
            raise ValueError('argv is only for a "command" channel')
        self._plugin_config = plugins.validate_config("notifier", self.type, extra)
        return self

    @property
    def plugin_config(self) -> BaseModel | None:
        """The validated keys for the plug-in's ``Config``, or ``None`` when it has none."""
        return self._plugin_config


class NotifyConfig(_Table):
    """``[notify]``."""

    cooldown: Duration = 1800
    channels: dict[Name, ChannelConfig] = {}


def _webhook_url(value: str) -> str:
    # The message must not repeat the value: webhook addresses often hold a secret.
    parts = urlsplit(value)
    if parts.scheme not in ("http", "https") or not parts.hostname or "@" in parts.netloc:
        raise ValueError("expected an http or https URL without a user name or password")
    return value


class SinkConfig(_Table):
    """One ``[[events.sinks]]``: where lifecycle events are forwarded (:mod:`torca.sinks`)."""

    #: Names the cursor file, so it is limited to characters that are safe in a file name.
    name: Annotated[str, Field(pattern=r"^[A-Za-z0-9_-]{1,64}$")]
    type: Literal["webhook"]
    url: Annotated[str, AfterValidator(_webhook_url)]
    #: Sent as ``Authorization: Bearer <token>``; ``""`` sends no such header.
    token: SecretRef = ""
    #: Globs over event types, for example ``"job.*"``.
    kinds: Annotated[list[Name], Field(min_length=1)] = ["*"]
    batch_max: PositiveInt = 100
    #: A new sink starts with the oldest stored event instead of the current end.
    from_start: bool = False


def _unique_names(sinks: list[SinkConfig]) -> list[SinkConfig]:
    # Case-folded: two names that differ only in case share a cursor file on some file systems.
    if len({sink.name.casefold() for sink in sinks}) != len(sinks):
        raise ValueError("sink names must be unique")
    return sinks


class EventsConfig(_Table):
    """``[events]``."""

    sinks: Annotated[list[SinkConfig], AfterValidator(_unique_names)] = []


class QuotaConfig(_Table):
    """``[quota]``."""

    default_pause: PositiveDuration = 1800
    inline_wait_s: Duration = 120
    reserve: Annotated[float, Field(ge=0, le=1)] | None = None
    """Start no job on a runner account while one of its usage windows is used this much (0..1)."""


class RetryConfig(_Table):
    """``[retry]``."""

    task_attempts: PositiveInt = 1
    infra_backoff: list[Duration] = [60, 300, 900]
    max_declines: NonNegativeInt = 5
    decline_delay_s: Duration = 90


class IntakeConfig(_Table):
    """``[intake]``."""

    poll_interval_s: PositiveDuration = 30
    lookahead: PositiveInt = 2
    max_claims_per_pass: PositiveInt = 10
    max_body_bytes: PositiveInt = 48 * 1024
    #: Most jobs running (or queued) at once over all projects; unset means no cap.
    max_running_total: PositiveInt | None = None
    #: A ticket with ``priority >= urgent_priority`` skips the fair-share order.
    urgent_priority: Annotated[int, Field(ge=0, le=100)] = 100


class ReconcileConfig(_Table):
    """``[reconcile]``."""

    interval_s: PositiveDuration = 60
    lease_timeout_s: PositiveDuration = 300
    report_grace_s: Duration = 120
    claim_grace_s: Duration = 120
    pending_timeout_s: PositiveDuration = 600
    route_starved_after_s: PositiveDuration = 900
    api_grace_s: Duration = 600
    #: A host silent this long is forgotten (:mod:`torca.core.host_forget`).
    host_forget_after_s: PositiveDuration = 7 * 24 * 3600
    #: Every ready ticket waits this long for one that needs a person before ``work_stuck``
    #: tells someone (:mod:`torca.core.work_stuck`).
    work_stuck_after_s: PositiveDuration = 1800
    #: A queue with tickets that could start starts none this long before ``queue_idle`` tells
    #: someone (:mod:`torca.core.queue_idle`); 0 switches the notice off.
    queue_idle_after_s: Annotated[Duration, Field(ge=0)] = 6 * 3600


class ReposConfig(_Table):
    """``[repos]``: the Bridge's torca repos store.

    ``ssh_host`` is how workers reach the Bridge over SSH (``host`` or ``user@host``); unset
    means only a worker on the Bridge machine can use it. ``path`` unset means
    ``<data dir>/repos``. ``keep_days`` is how long the result branches of a ``done`` or
    ``cancelled`` ticket stay in the store after its last change; ``0`` never prunes them.
    """

    ssh_host: Name | None = None
    path: Name | None = None
    keep_days: NonNegativeInt = 30


class GatewayConfig(_Table):
    """``[gateway]``: ``torca gateway run``, the Bridge's one inbound service (``docs/gateway.md``).

    ``listen`` is ``HOST:PORT`` (plain HTTP: TLS ends in front of it). ``prefect_url`` is the
    Prefect API the gateway forwards to, ending in ``/api``; unset means ``[prefect] api_url``.
    With ``enabled``, ``torca up`` starts the gateway and keeps Prefect on loopback.
    """

    enabled: bool = False
    listen: Name = "127.0.0.1:4220"
    prefect_url: Name | None = None


class KindConfig(_Table):
    """``[tickets.kinds]``: what a ``kind:<name>`` label gives a ticket."""

    #: The default tier, a ``[tiers.<t>]``.
    tier: Name
    #: Shown by ``torca ticket guide``.
    describe: str = ""


class LabelPrefixConfig(_Table):
    """``[tickets.label_prefix]``: how the labels that torca reads begin."""

    kind: Name = "kind:"


class TicketsConfig(_Table):
    """``[tickets]``: the ticket kinds, and what a story file's tickets must hold."""

    #: Each must be a ``## <name>`` heading in a ticket's body.
    required_sections: list[Name] = ["Why", "What to build", "Tests"]
    #: Shown by the guide; unset means one made of the required sections.
    body_template: str | None = None
    kinds: dict[Name, KindConfig] = {}
    label_prefix: LabelPrefixConfig = Field(default_factory=LabelPrefixConfig)


#: Scopes a Bridge can accept in ``[cloud] accept`` (SPEC-R3-UI §4.2); ``share`` is always on.
CLOUD_SCOPES = ("tickets", "author", "config")
#: Sections a Bridge can share in ``[cloud] share`` (SPEC-R3-UI §4.3); ``state`` is always shared.
CLOUD_SHARES = ("tickets", "logs", "config", "prefect")


def is_loopback_host(host: str) -> bool:
    """True for ``localhost`` and loopback addresses (``127.0.0.0/8``, ``::1``)."""
    host = host.lower().strip("[]")
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return host == "localhost"


def _cloud_url(value: str) -> str:
    try:
        parts = urlsplit(value)
        port = parts.port
    except ValueError:
        port = -1
    if (
        port == -1
        or not parts.hostname
        or "@" in parts.netloc
        or parts.query
        or parts.fragment
        or parts.scheme not in ("https", "http")
        or (parts.scheme == "http" and not is_loopback_host(parts.hostname))
    ):
        raise ValueError(
            "expected an https:// URL without user name or query (http:// only for loopback)"
        )
    return value.rstrip("/")


def _required_secret_ref(value: str) -> str:
    if not _is_secret_ref(value):
        raise ValueError('expected a secret reference "env:NAME" or "file:PATH"')
    return value


def _unique(value: list[str]) -> list[str]:
    if len(set(value)) != len(value):
        raise ValueError("lists a value twice")
    return value


class CloudConfig(_Table):
    """``[cloud]``: the connection to torca Cloud (SPEC-R3-UI §4). No table, no connection."""

    url: Annotated[str, AfterValidator(_cloud_url)]
    #: A secret reference, never the token itself.
    token: Annotated[str, AfterValidator(_required_secret_ref)]
    #: Scopes this Bridge accepts; ``[]`` is read-only, whatever the token allows.
    accept: Annotated[list[Literal["tickets", "author", "config"]], AfterValidator(_unique)] = []
    #: Sections shared on top of ``state``.
    share: Annotated[
        list[Literal["tickets", "logs", "config", "prefect"]], AfterValidator(_unique)
    ] = []
    #: Run ``pause_host`` and ``resume_host`` requests from the service (needs ``tickets`` in
    #: ``accept``); off unless the owner turns it on.
    host_actions: bool = False
    #: Run ``ticket.approve``, ``ticket.hold``, ``ticket.set_priority`` and ``ticket.move``
    #: requests from the service (needs ``tickets`` in ``accept``): web accounts can then start
    #: work on the workers. Off unless the owner turns it on.
    ticket_actions: bool = False
    #: Run the ``queue.*`` requests from the service (needs ``tickets`` in ``accept``): web
    #: accounts can then make, change, delete and pause ticket queues, and set a project's queue,
    #: share and limit (``project.set``). Only administrators should;
    #: the Bridge cannot see a member's role and trusts the service to check it. Off unless the
    #: owner turns it on.
    queue_actions: bool = False


#: Entries that exist even when the file does not mention them.
_BUILTIN_TABLES: dict[str, dict[str, dict[str, Any]]] = {
    "trackers": {"tickets": {"type": "tickets"}},
    "runners": {"claude": {"type": "claude_agent"}},
    "routes": {"default": {}},
}


class TorcaConfig(_Table):
    """``torca.toml``. An empty file is a valid configuration."""

    #: Format version of the file (:mod:`torca.config.migrate`).
    version: int = 1
    bridge: BridgeConfig = Field(default_factory=BridgeConfig)
    prefect: PrefectConfig = Field(default_factory=PrefectConfig)
    defaults: DefaultsConfig = Field(default_factory=DefaultsConfig)
    projects: dict[Name, ProjectConfig] = {}
    runners: dict[Name, RunnerConfig]
    trackers: dict[Name, TrackerConfig]
    publishers: dict[Name, PublisherConfig] = {}
    routes: dict[Name, RouteConfig]
    notify: NotifyConfig = Field(default_factory=NotifyConfig)
    quota: QuotaConfig = Field(default_factory=QuotaConfig)
    retry: RetryConfig = Field(default_factory=RetryConfig)
    intake: IntakeConfig = Field(default_factory=IntakeConfig)
    reconcile: ReconcileConfig = Field(default_factory=ReconcileConfig)
    repos: ReposConfig = Field(default_factory=ReposConfig)
    budget: BudgetConfig = Field(default_factory=BudgetConfig)
    gate: GateConfig = Field(default_factory=GateConfig)
    merger: MergerConfig | None = None
    gateway: GatewayConfig = Field(default_factory=GatewayConfig)
    tiers: dict[Name, TierConfig] = {}
    sizes: dict[Name, SizeConfig] = {}
    tickets: TicketsConfig = Field(default_factory=TicketsConfig)
    events: EventsConfig = Field(default_factory=EventsConfig)
    cloud: CloudConfig | None = None

    @model_validator(mode="before")
    @classmethod
    def _add_builtin_tables(cls, data: Any) -> Any:  # noqa: ANN401 - raw input of any shape
        if not isinstance(data, dict):
            return data
        merged = dict(data)
        for section, builtins in _BUILTIN_TABLES.items():
            tables = merged.get(section, {})
            if not isinstance(tables, dict):
                continue  # Left for field validation to report.
            result = {**builtins, **tables}
            for name, builtin in builtins.items():
                # A table of a built-in name only needs the keys it changes.
                if isinstance(result[name], dict):
                    result[name] = {**builtin, **result[name]}
            merged[section] = result
        return merged

    @model_validator(mode="after")
    def _promote_settings(self) -> Self:
        problems = [
            InitErrorDetails(
                type=PydanticCustomError("value_error", "{message}", {"message": message}),
                loc=("projects", name, key),
                input=None,
            )
            for name, project in self.projects.items()
            for key, message in [
                *self._promote_problems(project),
            ]
        ]
        if problems:
            raise ValidationError.from_exception_data(type(self).__name__, problems)
        return self

    @model_validator(mode="after")
    def _tier_and_size_references(self) -> Self:
        references: list[tuple[tuple[str | int, ...], str, str, dict[str, Any]]] = [
            (("tiers", name, "chain", index, "runner"), "runner", step.runner, self.runners)
            for name, tier in self.tiers.items()
            for index, step in enumerate(tier.chain)
        ]
        owners: list[tuple[tuple[str, ...], DefaultsConfig | ProjectConfig]] = [
            (("defaults",), self.defaults),
            *((("projects", name), project) for name, project in self.projects.items()),
        ]
        for loc, owner in owners:
            if owner.tier is not None:
                references.append(((*loc, "tier"), "tier", owner.tier, self.tiers))
            if owner.size is not None:
                references.append(((*loc, "size"), "size", owner.size, self.sizes))
        references += [
            (("tickets", "kinds", name, "tier"), "tier", kind.tier, self.tiers)
            for name, kind in self.tickets.kinds.items()
        ]
        problems = [
            InitErrorDetails(
                type=PydanticCustomError(
                    "value_error",
                    "{message}",
                    {"message": f'unknown {kind} "{target}": there is no [{kind}s.{target}] table'},
                ),
                loc=loc,
                input=None,
            )
            for loc, kind, target, known in references
            if target not in known
        ]
        if problems:
            raise ValidationError.from_exception_data(type(self).__name__, problems)
        return self

    def merger_of(self, project: str) -> MergerConfig:
        """The merger settings in effect for ``project``: its ``[projects.<p>.merger]`` over
        ``[merger]``."""
        defaults = self.merger or MergerConfig()
        own = self.projects[project].merger
        if own is None:
            return defaults
        return defaults.model_copy(
            update={
                name: value
                for name, value in own
                if value is not None and name not in PROJECT_ONLY_MERGER_KEYS
            }
        )

    def merger_projects(self) -> list[str]:
        """The projects that have the merger on, by name."""
        return sorted(name for name in self.projects if self.merger_of(name).enabled)

    @model_validator(mode="after")
    def _merger_settings(self) -> Self:
        problems = [
            InitErrorDetails(
                type=PydanticCustomError("value_error", "{message}", {"message": message}),
                loc=("projects", name, *key),
                input=None,
            )
            for name in self.projects
            for key, message in self._merger_problems(name)
        ]
        if problems:
            raise ValidationError.from_exception_data(type(self).__name__, problems)
        return self

    def merger_publisher(self, project: ProjectConfig) -> str:
        """The publisher the merger of ``project`` works through: ``[projects.<p>.merger]``
        ``publisher``, else ``promote_via``, else the project's own. Only the merger uses it;
        publishing, promote, landing and test runs (:meth:`merger_test_publisher`) do not."""
        own = project.merger.publisher if project.merger is not None else None
        return own or project.promote_via or project.publisher

    def merger_test_publisher(self, project: ProjectConfig) -> str:
        """The publisher the merger's test runs clone with: the project's forge publisher
        (``promote_via``, else its own), which its workers can already read with. A project whose
        only publisher is torca repos has none, so it is the merger's (:meth:`merger_publisher`)."""
        name = project.promote_via or project.publisher
        found = self.publishers.get(name)
        return self.merger_publisher(project) if found is None or found.type == "repos" else name

    def _merger_problems(self, project_name: str) -> list[tuple[tuple[str, ...], str]]:
        """``(key, message)`` for each problem of one project with the merger on."""
        project = self.projects[project_name]
        chosen = project.merger.publisher if project.merger is not None else None
        if chosen is not None and chosen not in self.publishers:
            unknown = f'unknown publisher "{chosen}": there is no [publishers.{chosen}] table'
            return [(("merger", "publisher"), unknown)]
        settings = self.merger_of(project_name)
        if not settings.enabled:
            return []
        problems: list[tuple[tuple[str, ...], str]] = []
        pattern = protected_branch(project.base_branch, settings.never_merge_into)
        if pattern is not None:
            problems.append(
                (
                    ("base_branch",),
                    f'the merger never merges into "{project.base_branch}" (never_merge_into '
                    f'has "{pattern}"): set base_branch to an integration branch, or turn '
                    "the merger off",
                )
            )
        if project.gate.enabled:
            problems.append(
                (
                    ("gate", "enabled"),
                    "the merger and the merge gate cannot both merge this project: turn one off "
                    "([projects.<p>.gate] enabled = false, or [projects.<p>.merger] "
                    "enabled = false)",
                )
            )
        for branch in settings.retarget_from:
            if normalize_branch(branch) == normalize_branch(project.base_branch):
                problems.append(
                    (
                        ("merger", "retarget_from"),
                        f'"{branch}" is the base branch itself: take it out of retarget_from',
                    )
                )
        name = self.merger_publisher(project)
        target = self.publishers.get(name)
        if target is None:
            return problems  # an unknown publisher is reported by the loader or promote_via
        from torca import plugins  # Here: torca.plugins imports parts of torca.config.
        from torca.forges import merger_support

        try:
            cls = plugins.load("publisher", target.type)
        except (plugins.UnknownPluginError, plugins.PluginLoadError):
            return problems  # reported for the publisher's own table
        usual = self.publishers.get(project.promote_via or project.publisher)
        if chosen is not None and usual is not None and usual.type == target.type == "github":
            hosts = [(p.api_url or "https://api.github.com").rstrip("/") for p in (target, usual)]
            if hosts[0].casefold() != hosts[1].casefold():
                problems.append(
                    (
                        ("merger", "publisher"),
                        f'publisher "{name}" is on another GitHub ({hosts[0]}) than the '
                        f"project's ({hosts[1]}): both must reach the project's repo",
                    )
                )
        lacks = merger_support(cls)
        if lacks is not None:
            problems.append(
                (
                    ("merger", "publisher") if chosen is not None else ("merger",),
                    f'publisher "{name}" (type = "{target.type}") cannot merge: {lacks}',
                )
            )
        return problems

    def _promote_problems(self, project: ProjectConfig) -> list[tuple[str, str]]:
        """``(key, message)`` for each problem of one project's ``promote``/``promote_via``."""
        problems = []
        via = project.promote_via
        if via is not None:
            target = self.publishers.get(via)
            if target is None:
                problems.append(
                    (
                        "promote_via",
                        f'unknown publisher "{via}": there is no [publishers.{via}] table',
                    )
                )
            elif target.type not in ("github", "gitea", "gitlab"):
                message = f'publisher "{via}" must have type = "github", "gitea" or "gitlab"'
                problems.append(("promote_via", message))
        own = self.publishers.get(project.publisher)
        # A project's own publisher may have auth = "app": workers hold no key, the Bridge lends
        # them a short-lived token per job (docs/github-app.md).
        # An unknown publisher is reported by the loader; "fake" is never a repos publisher.
        known = own is not None or project.publisher == "fake"
        promotes = project.promote == "on_pass" or via is not None
        if promotes and known and (own is None or own.type != "repos"):
            key = "promote" if project.promote == "on_pass" else "promote_via"
            problems.append((key, 'needs the project\'s publisher to have type = "repos"'))
        if project.promote == "on_pass" and via is None:
            problems.append(("promote_via", 'required when promote = "on_pass"'))
        if project.gate.enabled and via is None:
            # The gate merges on the forge with the token of the promote_via publisher.
            problems.append(("gate", "the merge gate needs promote_via"))
        return problems


# --------------------------------------------------------------------------- host.toml


class HostBridge(_Table):
    """``[bridge]`` in ``host.toml``.

    ``token`` is this host's gateway token (``torca hosts token add``), a secret reference; the
    Prefect worker child and torca's own Prefect calls send it as ``PREFECT_API_KEY``.
    """

    api_url: Name = "http://127.0.0.1:4210/api"
    token: SecretRef = ""


def _off(value: object) -> object:
    return None if value == "off" else value  # TOML has no null


class GuardsConfig(_Table):
    """``[guards]``: when this host declines work."""

    min_free_disk_gb: Annotated[float, Field(ge=0, allow_inf_nan=False)] = 20
    extra_disk_paths: list[Name] = []
    min_free_ram_gb: Annotated[float, Field(ge=0, allow_inf_nan=False)] = 4
    probe_ttl_s: Duration = 600
    #: Highest 5-minute load average per CPU; ``"off"`` in TOML (``None``) turns the check off.
    max_load_per_cpu: Annotated[
        Annotated[float, Field(gt=0, allow_inf_nan=False)] | None, BeforeValidator(_off)
    ] = 2.0
    #: Largest difference between this host's clock and the Prefect server's.
    max_clock_skew_s: PositiveDuration = 120
    #: A job whose workspace grows past this is stopped as ``infra_failure``; unset means no limit.
    max_workspace_gb: Annotated[float, Field(gt=0, allow_inf_nan=False)] | None = None
    #: The host is "busy" when CPU or memory use (percent of the whole machine) is above this;
    #: ``"off"`` in TOML (``None``) means never busy. A busy host takes no new job
    #: (LOAD-GATE) and makes verify commands take turns (VERIFY-TURNS).
    busy_above_pct: Annotated[
        Annotated[float, Field(gt=0, le=100, allow_inf_nan=False)] | None, BeforeValidator(_off)
    ] = 70.0
    #: A busy host is not busy again until both CPU and memory use are below this.
    resume_below_pct: Annotated[float, Field(gt=0, le=100, allow_inf_nan=False)] = 60.0
    #: At most this many new jobs start at once on a host that is not busy (LOAD-GATE).
    start_step: Annotated[int, Field(ge=1)] = 2
    #: A started job counts against ``start_step`` for this long: it is not heavy yet.
    start_settle_s: PositiveDuration = 60
    #: The longest a job's verify commands wait for a turn on a busy host, all together; after it
    #: the command runs anyway (VERIFY-TURNS). ``0`` never waits.
    verify_wait_max_s: Duration = 1200

    @model_validator(mode="after")
    def _resume_below_busy(self) -> Self:
        if self.busy_above_pct is not None and self.resume_below_pct >= self.busy_above_pct:
            raise ValueError(
                f"resume_below_pct ({self.resume_below_pct:g}) must be below "
                f"busy_above_pct ({self.busy_above_pct:g})"
            )
        return self


class HostReposConfig(_Table):
    """``[repos]`` in ``host.toml``: how this worker reaches the Bridge's torca repos over SSH."""

    #: The private key file; unset means ssh's own choice.
    ssh_key: Name | None = None
    #: A full ssh command for git (as in ``GIT_SSH_COMMAND``); unset means plain ``ssh``.
    ssh_command: str | None = None


class HostJanitorConfig(_Table):
    """``[janitor]`` in ``host.toml``: when finished job folders are archived and deleted."""

    #: Days a finished job's folder is kept, counted from its last update.
    job_keep_days: NonNegativeInt = 14
    #: Days ``logs/console.log`` of a finished job is kept, counted from its last update. The
    #: file is also left out of the archive.
    console_keep_days: NonNegativeInt = 7
    #: How often the Watchkeeper looks for folders to delete.
    interval_s: PositiveDuration = 3600
    #: Archive ``meta.json``, ``logs/`` and ``out/`` of a job folder before it is deleted.
    archive: bool = True
    #: Where the archives go; unset means ``<state dir>/archive``.
    archive_dir: Name | None = None
    #: Days an archive is kept, counted from when it was written.
    archive_keep_days: NonNegativeInt = 30
    #: Git mirror folders under scratch that may be deleted when scratch is low on space.
    evict_mirrors: list[Name] = []


class HostSandboxConfig(_Table):
    """``[sandbox]`` in ``host.toml``: how agent and verify commands are sandboxed (SPEC §10.3).

    See ``docs/sandbox.md``. The limits apply to the ``systemd`` modes only.
    """

    mode: Literal["none", "bwrap", "systemd", "bwrap+systemd"] = "none"
    #: A systemd size such as ``4G`` or ``50%``; unset means no limit.
    memory_max: (
        Annotated[str, Field(pattern=r"^(?:\d+[KMGT]?|\d+(?:\.\d+)?%|infinity)$")] | None
    ) = None
    #: A percentage of one CPU such as ``200%``; unset means no limit.
    cpu_quota: Annotated[str, Field(pattern=r"^\d+(?:\.\d+)?%$")] | None = None
    #: Most processes and threads at once; unset means no limit.
    tasks_max: PositiveInt | None = None


class HostConfig(_Table):
    """``host.toml``: facts about one pool host."""

    #: Format version of the file (:mod:`torca.config.migrate`).
    version: int = 1
    bridge: HostBridge = Field(default_factory=HostBridge)
    name: Name = Field(default_factory=_default_host_name)
    #: Unset means ``<data>/work``.
    scratch: Name | None = None
    #: The most jobs at once. With ``slots = "auto"`` the host runs fewer when they would not fit.
    limit: PositiveInt = Field(default_factory=_default_limit)
    #: ``"auto"``: work out how many jobs fit from memory, CPUs and what jobs used (SLOTS-AUTO),
    #: at most ``limit``. ``"fixed"``: always ``limit``.
    slots: Literal["auto", "fixed"] = "auto"
    capabilities: list[Name] = []
    routes: Annotated[Literal["auto"] | list[str], PlainValidator(_host_routes)] = "auto"
    #: Empty means any repository.
    allowed_repos: list[Name] = []
    #: Names of environment variables that jobs may see.
    pass_env: list[Name] = []
    guards: GuardsConfig = Field(default_factory=GuardsConfig)
    secrets: dict[Name, SecretRef] = {}
    repos: HostReposConfig = Field(default_factory=HostReposConfig)
    janitor: HostJanitorConfig = Field(default_factory=HostJanitorConfig)
    sandbox: HostSandboxConfig = Field(default_factory=HostSandboxConfig)
