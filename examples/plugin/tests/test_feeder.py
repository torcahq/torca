"""The feeder, checked with torca's feeder test kit."""

import json
import subprocess
import sys
from pathlib import Path

from torca.testing.conformance import SUITE_VERSION
from torca.testing.feeder import assert_idempotent_import, temp_bridge

FEEDER = Path(__file__).resolve().parents[1] / "feeder.py"


def test_feeder_is_idempotent(tmp_path):
    assert SUITE_VERSION == "1"  # the version of torca's test kits this package was written for
    issues = tmp_path / "issues.json"
    issues.write_text(
        json.dumps(
            [
                {"key": "APP-1", "title": "Fix the login page", "body": "It returns 500."},
                {"key": "APP-2", "title": "Add a health check"},
            ]
        )
    )
    bridge = temp_bridge(tmp_path / "bridge", projects=["app"])

    def feed():
        subprocess.run(  # noqa: S603 - this Python and our own files
            [sys.executable, str(FEEDER), str(issues), "--repo", "app"],
            env=bridge.env,
            check=True,
        )

    added = assert_idempotent_import(feed, bridge.store)
    assert sorted(str(t.external_ref) for t in added) == [
        "example-tracker:APP-1",
        "example-tracker:APP-2",
    ]
