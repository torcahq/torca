"""``torca queue set`` budget windows (LEAN-QUEUE-CONTROLS)."""

import json
from pathlib import Path

import pytest


def test_the_queue_cli_sets_and_shows_the_windows(
    tmp_path: Path, config_folder: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from typer.testing import CliRunner

    from tests.support.queues import cli_queue
    from torca.cli.main import app

    (config_folder / "torca.toml").write_text(f'[bridge]\ndata_dir = "{tmp_path / "data"}"\n')
    runner = CliRunner()
    assert cli_queue("gold").exit_code == 0
    result = runner.invoke(
        app,
        ["queue", "set", "gold", "--budget-day-usd", "10", "--budget-month-jobs", "100", "--json"],
    )
    assert result.exit_code == 0, result.output
    view = json.loads(result.stdout)
    assert view["changed"] is True
    assert view["queue"]["budget_day_usd"] == 10.0
    assert view["queue"]["budget_month_jobs"] == 100
    assert view["queue"]["budget_day_jobs"] is None

    same = runner.invoke(app, ["queue", "set", "gold", "--budget-day-usd", "10", "--json"])
    assert json.loads(same.stdout)["changed"] is False
    shown = runner.invoke(app, ["queue", "show", "gold"])
    assert "budget day:" in shown.output
    assert "0.00/10.00 usd" in shown.output
    cleared = runner.invoke(app, ["queue", "set", "gold", "--budget-day-usd", "none", "--json"])
    assert json.loads(cleared.stdout)["queue"]["budget_day_usd"] is None
    bad = runner.invoke(app, ["queue", "set", "gold", "--budget-day-jobs", "0"])
    assert bad.exit_code == 2
