"""Option models of the ``claude_agent`` runner, shared by the runner and its child process.

:class:`ClaudeAgentConfig` is the runner's ``[runners.<name>]`` table.
:class:`ClaudeAgentJobOptions` validates ``JobSpec.runner.options`` (``permission_mode`` and
``repo_settings`` are filled in by job resolution, the rest comes from
``[runners.<name>].options``). :class:`ChildOptions` is what the runner hands to the child in
``RunnerRequest.options``: the job options plus what the runner decided (credential mode, the
budget to pass).
"""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

__all__ = [
    "BUDGET_ENFORCED_UNDER_SUBSCRIPTION",
    "DEFAULT_PERMISSION_MODE",
    "ChildOptions",
    "ClaudeAgentConfig",
    "ClaudeAgentJobOptions",
    "CredentialMode",
    "RepoSettings",
    "budget_to_pass",
]

RepoSettings = Literal["ignore", "instructions_only", "allow"]
CredentialMode = Literal["host_login", "api_key"]

DEFAULT_PERMISSION_MODE = "bypassPermissions"
"""M0 spike check 2: edits and test runs with no prompt, and no classifier call per tool."""

BUDGET_ENFORCED_UNDER_SUBSCRIPTION = True
"""M0 spike check 4, V12 (e): ``max_budget_usd`` is enforced under a subscription login too (a
client-side estimate at list prices, checked after each API call, so a run may overshoot by one
call). So the budget is passed for both login kinds unless ``enforce_budget`` says otherwise."""


class ClaudeAgentConfig(BaseModel):
    """``[runners.<name>]`` of type ``claude_agent`` (the keys this runner reads)."""

    model_config = ConfigDict(extra="ignore", frozen=True)

    credentials: str = "host_login"
    """``host_login`` (the service user's own Claude login) or a secret reference to an API key."""
    enforce_budget: bool | Literal["auto"] = True
    """``"auto"`` passes the budget only for API-key logins."""
    options: dict[str, object] = Field(default_factory=dict)


class ClaudeAgentJobOptions(BaseModel):
    """``JobSpec.runner.options`` for ``claude_agent`` (SPEC §5.2 options)."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    permission_mode: str = DEFAULT_PERMISSION_MODE
    repo_settings: RepoSettings = "ignore"
    setting_sources: list[Literal["user", "project", "local"]] | None = None
    """An explicit value wins over ``repo_settings`` (``config validate`` warns)."""
    tools: list[str] | None = None
    """The base tool set; ``None`` keeps the agent's default set."""
    allowed_tools: list[str] = Field(default_factory=list)
    disallowed_tools: list[str] = Field(default_factory=list)
    cli_path: str | None = None
    """A Claude Code binary to use instead of the one bundled with the SDK."""


class ChildOptions(ClaudeAgentJobOptions):
    """``RunnerRequest.options`` as the child reads them."""

    credentials: CredentialMode = "host_login"
    max_budget_usd: float | None = Field(default=None, gt=0)
    redact_values: list[str] = Field(default_factory=list, repr=False)
    """Every secret value the job process's redactor knows; the child registers them with its own
    redactor. Passed on the child's stdin only, never in a file or the environment."""


def budget_to_pass(
    budget_usd: float | None,
    *,
    credentials: CredentialMode,
    enforce_budget: bool | Literal["auto"],
) -> float | None:
    """The ``max_budget_usd`` to give the SDK for a job budget (F18), or ``None``.

    ``enforce_budget = true`` passes it for both login kinds (V12 (e): enforced under a subscription
    too), ``"auto"`` only for API-key logins, ``false`` never.
    """
    if budget_usd is None or enforce_budget is False:
        return None
    if credentials == "host_login" and (
        enforce_budget == "auto" or not BUDGET_ENFORCED_UNDER_SUBSCRIPTION
    ):
        return None
    return budget_usd
