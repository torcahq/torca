#!/usr/bin/env bash
# Agent SDK spike, checks 6 and 7 on another worker (written for Worker 1: WSL2, started under tmux).
#
#   tmux new -s torca-sdk-spike 'bash spike/sdk/worker1.sh; exec bash'
#
# Needs: this repository checked out, `uv` on PATH, the service user logged in to Claude
# (`claude auth login`, credentials in ~/.claude/.credentials.json), Docker not needed.
# Spends about $0.02 of subscription quota (11 one-turn Haiku sessions).
# Writes everything to spike/sdk/out/worker1/ (git-ignored). Prints no credential.
set -euo pipefail

cd "$(dirname "$0")/../.."
OUT=spike/sdk/out/worker1
mkdir -p "$OUT"
LOG="$OUT/worker1-$(date +%Y%m%dT%H%M%S).log"
exec > >(tee -a "$LOG") 2>&1

# The subscription login is what is being tested: never an API key.
unset ANTHROPIC_API_KEY ANTHROPIC_AUTH_TOKEN

echo "== worker1.sh $(date -u +%FT%TZ)"
echo "kernel: $(uname -sr) arch: $(uname -m) wsl: $(grep -qi microsoft /proc/version && echo yes || echo no)"
echo "tmux: ${TMUX:+yes}${TMUX:-no}  stdin tty: $([ -t 0 ] && echo yes || echo no)"
if [ -z "${TMUX:-}" ]; then
  echo "WARNING: not inside tmux; check 6 asks for a job started under tmux on Worker 1"
fi
if [ -f "$HOME/.claude/.credentials.json" ]; then
  echo "credential file: present, mtime $(stat -c %y "$HOME/.claude/.credentials.json")"
else
  echo "credential file: absent (a login in the OS keychain or another location is not covered)"
fi

echo "== setup"
uv venv -q --python 3.12 spike/sdk/.venv 2>/dev/null || true
uv pip install -q --python spike/sdk/.venv/bin/python -r spike/sdk/requirements.txt
uv sync -q
spike/sdk/.venv/bin/python -c "import claude_agent_sdk as s; print('claude-agent-sdk', s.__version__)"

echo "== check 6: SDK child from inside a Prefect flow-run process"
.venv/bin/python spike/sdk/in_flow.py --out "$OUT/inflow" --label "Worker 1 tmux" \
  | grep -E '"(label|flow_state|server_ready_s|flow_run_seconds|stdin_isatty|ctty|in_tmux|HOME_matches_pw|child_exit|error)"|child_stdout' \
  || echo "check 6: in_flow.py exited non-zero (see $OUT/inflow)"

echo "== check 7: 10 concurrent sessions on one login"
spike/sdk/.venv/bin/python spike/sdk/concurrent.py --out "$OUT/concurrent" -n 10 --label "Worker 1" \
  | grep -v sha256 || echo "check 7: not all sessions succeeded (see $OUT/concurrent)"

echo "== done; reports are in $OUT. Copy the verdicts into docs/agent-sdk-notes.md (checks 6 and 7)."
