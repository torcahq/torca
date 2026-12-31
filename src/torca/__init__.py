"""torca: tickets in, pull requests out, by AI coding agents on your own machines."""

from importlib.metadata import PackageNotFoundError, version

try:
    __version__ = version("torca-cli")
except PackageNotFoundError:  # pragma: no cover - source tree without an installed distribution
    __version__ = "0.0.0"
