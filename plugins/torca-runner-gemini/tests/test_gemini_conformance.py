"""The runner of this package passes the conformance suite of torca (`RunnerConformance`)."""

from __future__ import annotations

from torca_runner_gemini.runner import GeminiCliRunner

from torca.testing.conformance import RunnerConformance


class TestGeminiCliRunnerConformance(RunnerConformance):
    runner_type = "gemini_cli"

    def make_runner(self) -> GeminiCliRunner:
        return GeminiCliRunner(environ={"HOME": "/nonexistent", "PATH": "/nonexistent"})
