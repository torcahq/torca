"""``torca --on HOST mcp``: the MCP server over stdio, through ``torca``'s remote CLI.

A stub ``ssh`` (as in ``tests/unit/cli/test_remote.py``) runs the remote command here, with the
real ``torca`` as the Bridge's. The client is the MCP SDK's stdio client.
"""

import json
import os
import sys
from pathlib import Path
from typing import Any

import anyio
import pytest
from mcp import Client
from mcp.client.stdio import StdioServerParameters

from torca.model import ItemState
from torca.store import Store

pytestmark = pytest.mark.integration

BIN = Path(sys.executable).parent

SSH = """
import json, os, sys
with open(os.environ["STUB_SSH_LOG"], "a") as log:
    log.write(json.dumps(sys.argv[1:]) + "\\n")
env = dict(os.environ)
env.pop("TORCA_BRIDGE", None)
env["PATH"] = os.environ["STUB_REMOTE_PATH"] + os.pathsep + env["PATH"]
os.execve("/bin/sh", ["sh", "-c", " ".join(sys.argv[sys.argv.index("--") + 1 :])], env)
"""

CONFIG = """
[publishers.github]
type = "github"

[projects.api]
repo = "https://example.org/example-org/api.git"
publisher = "github"
"""

BODY = "## Why\n\nx\n\n## What to build\n\ny\n\n## Tests\n\nz\n"


def test_mcp_over_remote_cli(tmp_path: Path) -> None:
    ssh = tmp_path / "bin" / "ssh"
    ssh.parent.mkdir()
    ssh.write_text(f"#!{sys.executable}\n{SSH}")
    ssh.chmod(0o755)
    config = tmp_path / "config"
    config.mkdir()
    (config / "torca.toml").write_text(CONFIG)
    env = {
        key: value
        for key, value in os.environ.items()
        if key not in ("TORCA_BRIDGE", "TORCA_CONFIG", "TORCA_REMOTE_CMD")
    }
    env |= {
        "PATH": f"{ssh.parent}{os.pathsep}{env.get('PATH', '')}",
        "STUB_SSH_LOG": str(tmp_path / "ssh.log"),
        "STUB_REMOTE_PATH": str(BIN),
        "TORCA_CONFIG_DIR": str(config),
        "TORCA_DATA_DIR": str(tmp_path / "data"),
    }
    story = json.dumps(
        {
            "schema": "torca.tickets/1",
            "tickets": [{"ref": "one", "title": "Do one", "project": "api", "body": BODY}],
        }
    )
    params = StdioServerParameters(
        command=str(BIN / "torca"), args=["--on", "bridge-host", "mcp"], env=env
    )
    added: dict[str, Any] = {}

    async def main() -> None:
        with anyio.fail_after(60):
            await session()

    async def session() -> None:
        async with Client(params) as client:
            tools = {t.name for t in (await client.list_tools()).tools}
            assert "tickets_add" in tools
            guide = await client.call_tool("torca_guide", {})
            assert not guide.is_error
            result = await client.call_tool("tickets_add", {"story_file": story})
            assert not result.is_error, result.content
            assert result.structured_content is not None
            added.update(result.structured_content)

    anyio.run(main)

    [call] = [json.loads(line) for line in (tmp_path / "ssh.log").read_text().splitlines()]
    assert call[-3:] == ["--", "torca", "mcp"]
    tickets = Store.in_data_dir(str(tmp_path / "data")).list_tickets()
    assert [t.id for t in tickets] == list(added["tickets"].values())
    assert {t.state for t in tickets} == {ItemState.HELD}
    assert all(t.created_by.startswith("mcp:") for t in tickets)
