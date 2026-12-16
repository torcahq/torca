"""Scrub a recorded ``messages.jsonl`` into a committable fixture.

    python3 spike/sdk/scrub.py RAW_DIR/messages.jsonl \
        tests/fixtures/runner_output/claude_agent/NAME.jsonl

Replaces, consistently within one file:

* the real home directory (``/home/worker``), this checkout's path (``/work/torca``), the user
  name (``worker``) and the host name (``host-a``);
* temp paths made by the spike (``/tmp/torca-spike-...`` -> ``/tmp/torca-spike-repo``);
* every UUID (session, message, account, organisation) with ``00000000-0000-4000-8000-<n>``;
* request, message and tool-use ids with ``req_FAKE...``, ``msg_FAKE...``, ``toolu_FAKE...``;
* usage-scope keys (account-derived hashes) with ``scope-<n>``;
* e-mail addresses, ``sk-ant-`` tokens and JWT-shaped strings;
* ``credential_expires_at`` and the messaging socket path with fixed values.

It refuses to write the fixture if anything that still looks like a secret or a host name is left.
"""

from __future__ import annotations

import getpass
import json
import re
import socket
import sys
from pathlib import Path
from typing import Any

UUID = re.compile(r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b", re.I)
IDS = {
    "req_": re.compile(r"\breq_[A-Za-z0-9]{10,}"),
    "msg_": re.compile(r"\bmsg_[A-Za-z0-9]{10,}"),
    "toolu_": re.compile(r"\btoolu_[A-Za-z0-9]{10,}"),
}
EMAIL = re.compile(r"[\w.+-]+@[\w-]+(?:\.[\w-]+)+")
TOKEN = re.compile(r"sk-ant-[A-Za-z0-9_-]+")
JWT = re.compile(r"eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+")
SPIKE_TMP = re.compile(r"/tmp/torca-spike-[A-Za-z0-9_-]+")


class Scrubber:
    def __init__(self) -> None:
        self.maps: dict[str, dict[str, str]] = {}
        self.home = str(Path.home())
        self.repo = str(Path(__file__).resolve().parents[2])
        self.user = getpass.getuser()
        self.host = socket.gethostname().split(".")[0]

    def _sub(self, kind: str, value: str, fmt: str) -> str:
        m = self.maps.setdefault(kind, {})
        if value not in m:
            m[value] = fmt.format(len(m) + 1)
        return m[value]

    def text(self, s: str) -> str:
        s = s.replace(self.home, "/home/worker")
        s = s.replace(self.repo, "/work/torca")
        s = s.replace(self.repo.replace("/", "-"), "-work-torca")
        s = SPIKE_TMP.sub("/tmp/torca-spike-repo", s)
        # Claude Code's project slug for a cwd, e.g. "-tmp-torca-spike-abc".
        s = re.sub(r"-tmp-torca-spike-[A-Za-z0-9_-]+", "-tmp-torca-spike-repo", s)
        fake_uuid = "00000000-0000-4000-8000-{:012d}"
        s = UUID.sub(lambda m: self._sub("uuid", m.group(0).lower(), fake_uuid), s)
        for prefix, rx in IDS.items():
            s = rx.sub(lambda m, p=prefix: self._sub(p, m.group(0), p + "FAKE{:020d}"), s)
        s = EMAIL.sub(
            lambda m: m.group(0) if m.group(0).endswith("@example.org") else "user@example.org", s
        )
        s = TOKEN.sub(lambda m: m.group(0) if "FAKE" in m.group(0) else "sk-ant-FAKE-scrubbed", s)
        s = JWT.sub("eyFAKE.scrubbed.jwt", s)
        if len(self.user) > 2:
            s = re.sub(rf"\b{re.escape(self.user)}\b", "worker", s)
        if len(self.host) > 2:
            s = re.sub(rf"\b{re.escape(self.host)}\b", "host-a", s, flags=re.I)
        return s

    def value(self, v: Any, key: str = "") -> Any:
        if key == "credential_expires_at" and v is not None:
            return "2027-01-01T00:00:00.000Z"
        if key == "messaging_socket_path" and v is not None:
            return "/tmp/cc-socks/1000.sock"
        if key == "usageScopes" and isinstance(v, dict):
            return {
                group: (
                    {self._sub("scope", k, "scope-{}"): self.value(x) for k, x in inner.items()}
                    if isinstance(inner, dict)
                    else self.value(inner)
                )
                for group, inner in v.items()
            }
        if isinstance(v, dict):
            return {self.text(k): self.value(x, k) for k, x in v.items()}
        if isinstance(v, list):
            return [self.value(x) for x in v]
        if isinstance(v, str):
            return self.text(v)
        return v


def leftovers(text: str, scrubber: Scrubber) -> list[str]:
    bad = []
    for rx, name in ((EMAIL, "email"), (JWT, "jwt")):
        for m in rx.findall(text):
            if not str(m).endswith("@example.org") and "FAKE" not in str(m):
                bad.append(f"{name}: {m}")
    bad += [f"token: {t}" for t in TOKEN.findall(text) if "FAKE" not in t]
    for needle in (scrubber.home, scrubber.repo, f"/{scrubber.user}/", scrubber.host):
        if needle and len(needle) > 2 and needle.lower() in text.lower():
            bad.append(f"local name: {needle}")
    return bad


def main() -> int:
    src, dst = Path(sys.argv[1]), Path(sys.argv[2])
    sc = Scrubber()
    lines = []
    for raw in src.read_text().splitlines():
        if raw.strip():
            lines.append(json.dumps(sc.value(json.loads(raw)), ensure_ascii=False))
    out = "\n".join(lines) + "\n"
    bad = leftovers(out, sc)
    if bad:
        print("refusing to write, leftovers:", *bad[:10], sep="\n  ")
        return 1
    dst.parent.mkdir(parents=True, exist_ok=True)
    dst.write_text(out)
    print(f"{dst}: {len(lines)} lines")
    return 0


if __name__ == "__main__":
    sys.exit(main())
