"""The ``github_issues`` tracker type: the keys of ``[trackers.<t>]`` (docs/github-issues.md).

It is a feeder, not a queue: its work is the flow of :mod:`torca_tracker_github_issues.flow`, which
the Bridge serves for every tracker of this type (entry-point group ``torca.tracker_flows``).
"""

from __future__ import annotations

from typing import Literal, Self

from pydantic import BaseModel, ConfigDict, PositiveInt, model_validator

from torca.config.schema import _APP_KEYS, GithubRepo, Name, SecretRef, _auth_problem


class GithubIssuesTracker:
    """Marks the type; ``Config`` validates its keys."""

    PLUGIN_NAME = "github_issues"

    class Config(BaseModel):
        model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True)

        #: The repositories (``owner/name``) whose issues are imported.
        repos: list[GithubRepo] = []
        #: The label that asks for work.
        ready_label: Name = "agent"
        #: GitHub logins trusted to apply the ready label without write access.
        allowed_actors: list[Name] = []
        #: The GitHub token, as a secret reference.
        token: SecretRef = ""
        #: The REST API address, for GitHub Enterprise; unset means api.github.com.
        api_url: Name | None = None
        #: ``"token"`` uses ``token``; ``"app"`` the GitHub App ``app_id``.
        auth: Literal["token", "app"] = "token"
        #: With ``auth = "app"``: the GitHub App's id.
        app_id: PositiveInt | None = None
        #: With ``auth = "app"``: the app's private key, as a secret reference.
        private_key: SecretRef = ""

        @model_validator(mode="after")
        def _needed_keys(self) -> Self:
            needed = ("repos",) if self.auth == "app" else ("repos", "token")
            missing = [key for key in needed if not getattr(self, key)]
            if missing:
                raise ValueError(f'a "github_issues" tracker needs {" and ".join(missing)}')
            fields = {key: getattr(self, key) for key in (*_APP_KEYS, "token")}
            if problem := _auth_problem(self.auth, fields, ("token",)):
                raise ValueError(problem)
            return self
