"""The runner of this package passes the conformance suite of torca (`RunnerConformance`)."""

from __future__ import annotations

from torca_runner_shell.runner import ShellRunner

from torca.testing.conformance import RunnerConformance


class TestShellRunnerConformance(RunnerConformance):
    runner_type = "shell"

    def make_runner(self) -> ShellRunner:
        return ShellRunner("shell", {"command": ["no-such-agent-xyz"]})
