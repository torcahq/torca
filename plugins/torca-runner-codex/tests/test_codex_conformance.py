"""The runner of this package passes the conformance suite of torca (`RunnerConformance`)."""

from __future__ import annotations

from torca_runner_codex.runner import CodexCliRunner

from torca.testing.conformance import RunnerConformance


class TestCodexCliRunnerConformance(RunnerConformance):
    runner_type = "codex_cli"

    def make_runner(self) -> CodexCliRunner:
        return CodexCliRunner(environ={"HOME": "/nonexistent", "PATH": "/nonexistent"})
