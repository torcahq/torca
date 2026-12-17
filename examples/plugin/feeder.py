"""Feed the open issues of another system into torca.

The issues come from a JSON file, ``[{"key": "APP-1", "title": "...", "body": "..."}]``; a real
feeder asks its system's API instead. Each issue becomes one line for ``torca ticket add --json -``.
``external_ref`` names the issue, so running the feeder again adds nothing.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path


def ticket_lines(issues: list[dict[str, str]], project: str) -> str:
    """One JSON line per issue."""
    return "".join(
        json.dumps(
            {
                "title": issue["title"],
                "body": issue.get("body", ""),
                "repo": project,
                "external_ref": f"example-tracker:{issue['key']}",
                # A person approves it with `torca ticket approve` before an agent runs it.
                "held": True,
            }
        )
        + "\n"
        for issue in issues
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="Add the issues of a JSON file to torca.")
    parser.add_argument("issues", type=Path, help="the JSON file")
    parser.add_argument("--repo", required=True, help="a project of torca.toml")
    args = parser.parse_args()
    issues = json.loads(args.issues.read_text(encoding="utf-8"))
    done = subprocess.run(  # the issues go to stdin, never into the arguments
        ["torca", "ticket", "add", "--json", "-"],  # noqa: S607 - the installed torca
        input=ticket_lines(issues, args.repo).encode(),
        check=False,
    )
    return done.returncode


if __name__ == "__main__":
    sys.exit(main())
