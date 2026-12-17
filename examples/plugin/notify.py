"""Post a torca notice to a chat webhook; torca runs it through a ``command`` channel.

torca gives the title, severity and kind in ``TORCA_NOTIFY_*`` and the body on standard input.
The exit code is the answer: 0 is delivered, anything else is not. torca passes on almost none of
its own environment, so settings come as arguments.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.request


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """A redirect would turn the POST into a GET that drops the message but looks delivered."""

    def redirect_request(self, *args: object, **kwargs: object) -> None:
        return None


def main() -> int:
    parser = argparse.ArgumentParser(description="Post a torca notice to a chat webhook.")
    parser.add_argument("--url", required=True, help="an http or https webhook")
    # Shorter than torca's own limit for the command, so that this program reports the failure.
    parser.add_argument("--timeout", type=float, default=5.0, help="seconds")
    args = parser.parse_args()
    if not args.url.startswith(("http://", "https://")):
        parser.error("--url must be http or https")

    title = os.environ.get("TORCA_NOTIFY_TITLE", "")
    severity = os.environ.get("TORCA_NOTIFY_SEVERITY", "info")
    body = sys.stdin.buffer.read().decode("utf-8", errors="replace")
    request = urllib.request.Request(  # noqa: S310 - the scheme is checked above
        args.url,
        data=json.dumps({"text": f"[{severity}] {title}\n{body}"}).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.build_opener(_NoRedirect).open(request, timeout=args.timeout):
            return 0
    except OSError as error:  # refused, timed out, or an HTTP error status
        # The type only: the message can hold the URL, and a webhook URL is often a secret.
        print(f"not delivered: {type(error).__name__}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
