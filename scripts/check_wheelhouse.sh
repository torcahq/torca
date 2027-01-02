#!/usr/bin/env bash
# Check that a wheelhouse tarball installs torca-cli in a container without a network.
# Usage: scripts/check_wheelhouse.sh torca-<v>-wheelhouse-linux-<arch>-py<ver>.tar.gz
set -euo pipefail

UV_VERSION=0.13.15

if [[ $# -ne 1 || ! -f $1 ]]; then
  echo "usage: $0 TARBALL" >&2
  exit 2
fi
if [[ ! $(basename "$1") =~ -py([0-9]+\.[0-9]+)\.tar\.gz$ ]]; then
  echo "error: the file name must end in -py<version>.tar.gz: $1" >&2
  exit 2
fi
python_version=${BASH_REMATCH[1]}

if ! command -v docker >/dev/null 2>&1; then
  echo "skipped: docker is not installed, so the wheelhouse was not checked"
  exit 0
fi

dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT
tar -xzf "$1" -C "$dir"

# `torca-cli[claude]` as well: older instructions name it, and it must still install.
docker run --rm --network none \
  --volume "$dir:/wheelhouse:ro" \
  --env UV_PYTHON_DOWNLOADS=never \
  "ghcr.io/astral-sh/uv:${UV_VERSION}-python${python_version}-trixie-slim" \
  sh -euc '
    export PATH="$HOME/.local/bin:$PATH"
    uv tool install --offline --find-links /wheelhouse torca-cli
    torca --version
    uv tool install --offline --find-links /wheelhouse --force "torca-cli[claude]"
    torca --version
    uv tool install --offline --find-links /wheelhouse --force torca-cli \
      --with torca-runner-codex --with torca-runner-gemini --with torca-runner-shell \
      --with torca-forge-gitea --with torca-forge-gitlab --with torca-tracker-github-issues
    torca --version
  '
