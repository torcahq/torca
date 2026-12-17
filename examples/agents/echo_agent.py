#!/usr/bin/env python3
"""A minimal agent for torca's `shell` runner: standard library only.

It reads the prompt, writes it into ECHO.md in the workspace and reports success in the result file
(torca.shellresult/1). Configure it with  options.command = ["python3", "/path/to/echo_agent.py"].
"""

import json
import os
from pathlib import Path

prompt = Path(os.environ["TORCA_PROMPT_FILE"]).read_text(encoding="utf-8")
workspace = Path(os.environ["TORCA_WORKSPACE"])
print("TORCA_PROGRESS writing ECHO.md", flush=True)

(workspace / "ECHO.md").write_text(f"# Echo\n\n{prompt}\n", encoding="utf-8")

result = {
    "schema": "torca.shellresult/1",
    "outcome": "success",
    "detail": "wrote ECHO.md",
    "summary_md": f"Echoed a prompt of {len(prompt)} characters into `ECHO.md`.",
    "usage": {"turns": 1},
}
Path(os.environ["TORCA_RESULT_FILE"]).write_text(json.dumps(result), encoding="utf-8")
