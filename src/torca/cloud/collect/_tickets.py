"""Ticket facts shared by the ``ticket`` and ``ticket_text`` collectors."""

from __future__ import annotations

import contextlib
import hashlib
import hmac
import os
import secrets
import tempfile
from pathlib import Path

from torca import paths
from torca.config.schema import TorcaConfig
from torca.store import Ticket

DIGEST_KEY_FILE = "cloud-digest.key"
"""A random key, created on first use in the data folder (0600). The service never holds it."""

DIGEST_KEY_PREFIX = "torca_dk_"
"""Marks the key as a torca secret, so redaction and secret scanners recognise it."""


def digest_key(config: TorcaConfig) -> bytes:
    """This installation's digest key, generated and stored on first use.

    Concurrent first calls all get the same key: a complete file is linked into place, which never
    overwrites. A damaged file raises ``ValueError``: a new key would change every digest.
    """
    folder = paths.data_dir(config.bridge.data_dir)
    path = folder / DIGEST_KEY_FILE
    if not path.exists():
        folder.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile("w", dir=folder, encoding="utf-8") as tmp:
            os.fchmod(tmp.fileno(), 0o600)
            tmp.write(DIGEST_KEY_PREFIX + secrets.token_hex(32) + "\n")
            tmp.flush()
            with contextlib.suppress(FileExistsError):
                os.link(tmp.name, path)
    value = Path(path).read_text(encoding="utf-8").strip()
    try:
        if not value.startswith(DIGEST_KEY_PREFIX):
            raise ValueError("no prefix")
        key = bytes.fromhex(value.removeprefix(DIGEST_KEY_PREFIX))
    except ValueError:
        key = b""
    if len(key) != 32:
        raise ValueError(f"{path} does not hold a valid digest key")
    return key


def digest(ticket: Ticket, key: bytes) -> str:
    """The digest of the ticket's title and body that an approval must name (SPEC-R3-UI §6.4).

    HMAC-SHA256 of the **raw** text, keyed with this installation's :func:`digest_key`. Raw, so any
    change to the text, a redacted part included, changes the digest; keyed, so the service, which
    sees the redacted text, cannot test guesses for a secret against it. The Bridge recomputes it
    with the same key when it checks an approval; the service only echoes it.
    """
    text = f"{ticket.title}\n\n{ticket.body}".encode()
    return hmac.new(key, text, hashlib.sha256).hexdigest()
