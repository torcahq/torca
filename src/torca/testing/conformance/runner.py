# ruff: noqa: S101 - a test suite: its checks are assert statements
"""What every runner keeps (SPEC §5.2) before it runs anything, as a pytest suite.

The runner is listed by type (:func:`torca.plugins.available`), loads without importing more than
its own package, implements :class:`~torca.plugins.Runner`, and ``probe`` and ``credentials`` answer
without raising or spending quota. To check your own runner, subclass :class:`RunnerConformance` in
a test module, name the class so that pytest collects it, and set the two hooks:

.. code-block:: python

    from torca.testing.conformance.runner import RunnerConformance


    class TestMyRunner(RunnerConformance):
        runner_type = "my_agent"  # the entry point's name

        def make_runner(self):
            return MyRunner(environ={"PATH": "/nonexistent"})

``make_runner`` builds the runner so that ``probe`` finds no agent (an empty ``PATH``, say): the
suite does not need the agent installed. A runner has more tests of its own for ``run``. ``pytest``
must be installed; torca does not depend on it.
"""

from __future__ import annotations

from torca import plugins
from torca.plugins import CredentialPlan, Runner, RunnerProbe

__all__ = ["RunnerConformance"]


class RunnerConformance:
    """Subclass it, set :attr:`runner_type` and implement :meth:`make_runner`."""

    runner_type: str = ""
    """The type name of ``[runners.<name>]`` that selects the runner."""

    def make_runner(self) -> Runner:
        raise NotImplementedError

    def test_the_type_is_listed(self) -> None:
        assert self.runner_type in plugins.available("runner")

    def test_the_type_loads_to_the_class_of_the_runner(self) -> None:
        assert isinstance(self.make_runner(), plugins.load("runner", self.runner_type))  # type: ignore[arg-type]

    def test_it_is_a_runner(self) -> None:
        assert isinstance(self.make_runner(), Runner)

    def test_probe_answers_without_raising(self) -> None:
        probe = self.make_runner().probe()
        assert isinstance(probe, RunnerProbe)
        assert probe.available in (True, False)

    def test_credentials_are_a_plan(self) -> None:
        plan = self.make_runner().credentials()
        assert isinstance(plan, CredentialPlan)
        assert all(bind.path for bind in plan.binds)

    def test_the_config_model_is_a_model_or_none(self) -> None:
        from pydantic import BaseModel

        model = plugins.config_model("runner", self.runner_type)
        assert model is None or issubclass(model, BaseModel)
