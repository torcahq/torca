"""``torca status --budgets``: what each budget used, from the store."""

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

from typer.testing import CliRunner

from torca import queue_store
from torca.cli.main import app
from torca.config.load import load_config
from torca.core.report import FINISHED_EVENT
from torca.store import Store


def _config(folder: Path, data: Path) -> None:
    (folder / "torca.toml").write_text(
        f"""
[bridge]
installation = "inst01"
data_dir = "{data}"

[budget]
day = {{ max_jobs = 10 }}
month = {{ max_usd = 100 }}

[publishers.github]
type = "github"

[projects.api]
repo = "https://example.org/example-org/app.git"
publisher = "github"
""",
        encoding="utf-8",
    )


def test_table(config_folder: Path, tmp_path: Path) -> None:
    data = tmp_path / "data"
    _config(config_folder, data)
    store = Store.in_data_dir(str(data))
    config = load_config(None)
    queue_store.ensure_route_queues(store, config)
    queue_store.add_queue(store, "gold", projects=["api"], config=config, actor="cli:test")
    queue_store.set_queue(
        store, "gold", budget={"budget_day_jobs": 2, "budget_day_usd": 5.5}, actor="cli:test"
    )
    tickets = {
        p: store.add_ticket(project=p, title="t", created_by="cli:o")[0].id for p in ("api", "web")
    }
    for project, cost in (("api", 1.25), ("api", 2.0), ("web", 0.5)):
        store.append_event(
            FINISHED_EVENT,
            ticket_id=tickets[project],
            data={"project": project, "outcome": "success", "cost_usd": cost},
        )
    # Last month's run counts in no window.
    old = Store.in_data_dir(str(data), clock=lambda: datetime.now(UTC) - timedelta(days=40))
    old.append_event(FINISHED_EVENT, data={"project": "api", "outcome": "success"})

    result = CliRunner().invoke(app, ["status", "--budgets"])

    assert result.exit_code == 0, result.output
    lines = result.output.splitlines()
    assert lines[0] == "Budgets:"
    assert lines[1].split() == ["SCOPE", "WINDOW", "JOBS", "USD", "RESUMES", "AT"]
    assert lines[2].split() == ["all", "day", "3/10", "3.75/-", "-"]
    assert lines[3].split() == ["all", "month", "3/-", "3.75/100.00", "-"]
    scope, window, jobs, usd, resumes = lines[4].split()
    assert (scope, window, jobs, usd) == ("queue:gold", "day", "2/2", "3.25/5.50")
    assert resumes.startswith(str(datetime.now(UTC).date() + timedelta(days=1)))

    result = CliRunner().invoke(app, ["status", "--budgets", "--json"])
    rows = json.loads(result.output)["budgets"]
    assert [(r["scope"], r["reached"]) for r in rows] == [
        ("all", False),
        ("all", False),
        ("queue:gold", True),
    ]


def test_none_configured(config_folder: Path, tmp_path: Path) -> None:
    (config_folder / "torca.toml").write_text(
        f'[bridge]\ndata_dir = "{tmp_path / "data"}"\n', encoding="utf-8"
    )
    result = CliRunner().invoke(app, ["status", "--budgets"])
    assert result.exit_code == 0, result.output
    assert "none configured" in result.output
