#!/usr/bin/env bash
# Build torca-cli (the command is `torca`) and the runner packages of plugins/ into dist/, all with the same version.
# Usage: scripts/build_release.sh VERSION   (for example 1.6.0 or 1.6.0-rc1)
#
# In the repository the packages take torca-cli from the workspace. A built one names exactly this
# version: it imports parts of torca that may change between releases. The files are put back after.
set -euo pipefail

if [[ $# -ne 1 || ! $1 =~ ^[0-9]+\.[0-9]+\.[0-9]+(-?rc[0-9]*)?$ ]]; then
  echo "usage: $0 VERSION" >&2
  exit 2
fi
cd "$(dirname "$0")/.."
version=$1
files=(plugins/*/pyproject.toml)
backup=$(mktemp -d)
restore() {
  for f in "${files[@]}"; do cp "$backup/$(basename "$(dirname "$f")")" "$f"; done
  rm -rf "$backup"
}
for f in "${files[@]}"; do cp "$f" "$backup/$(basename "$(dirname "$f")")"; done
trap restore EXIT

for f in "${files[@]}"; do
  python3 - "$f" "$version" <<'PY'
import sys
from pathlib import Path

path, version = Path(sys.argv[1]), sys.argv[2]
text = path.read_text(encoding="utf-8")
line = 'dependencies = ["torca-cli"]\n'
if text.count(line) != 1:
    sys.exit(f"{path}: expected exactly one line {line.strip()!r}")
path.write_text(text.replace(line, f'dependencies = ["torca-cli=={version}"]\n'), encoding="utf-8")
PY
done
SETUPTOOLS_SCM_PRETEND_VERSION="$version" uv build --all-packages
