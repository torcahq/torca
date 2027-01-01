"""PERF-REDACT-URL: redaction is linear in long runs, also with a password in a URL in the text.

The result must be the one of the full pattern; the reference here is the same redactor made to
scan every text with :attr:`Redactor.pattern`, the pattern with every alternative.
"""

import time
from collections.abc import Iterator
from contextlib import contextmanager

import pytest
from hypothesis import HealthCheck, example, given, settings
from hypothesis import strategies as st

import torca.redact as redact_mod
from torca.redact import REDACTED, Redactor, StreamRedactor

# Fake tokens are built at run time so that secret scanners do not match the source.
VALUE = "FAKE" + "-registered-value-42"
GHP = "ghp_" + "FAKE" + "0" * 32
_PEM = "-----BEGIN RSA PRIVATE KEY-----\nMIIFAKE" + "A" * 40 + "\n-----END RSA PRIVATE KEY-----"

_PIECES = [
    # Planted secrets of every shape.
    VALUE,
    VALUE[:5] + "\n" + VALUE[5:],
    GHP,
    "42" + GHP,
    "sk-ant-" + "api03-" + "FAKE" + "x" * 20,
    "eyJ" + "FAKEhbGciOiJIUzI1" + ".eyJzdWIFAKE" + ".sigFAKE",
    "AKIA" + "FAKE" + "ABCDEFGHIJKL",
    "Bearer xyz12345",
    _PEM,
    _PEM[:40],
    # URLs with and without credentials, whole and in parts.
    "https://bob:hunter2xyz@host.example/r.git",
    "1.http://u:p@h",
    "a-b.c+d://user:pw@h",
    "x://u:" + VALUE + "@h",
    "ssh://git@host:22/r",
    "http://localhost:8080/a@b",
    "x://a:",
    "x://a",
    "://",
    ":pw@",
    "@",
    ":",
    "/",
    # Runs and filler.
    "a." * 300,
    "a-" * 300,
    "a+" * 50,
    "a.a",
    "abc ",
    " ",
    "\n",
    "_",
    "-",
    ".",
    "1",
]


@contextmanager
def _full_pattern_only() -> Iterator[None]:
    saved = Redactor._finditer
    Redactor._finditer = lambda self, text, pos=0: self.pattern.finditer(text, pos)  # type: ignore[method-assign]
    try:
        yield
    finally:
        Redactor._finditer = saved  # type: ignore[method-assign]


def _redactor() -> Redactor:
    r = Redactor()
    r.register(VALUE)
    return r


def _stream(r: Redactor, text: str, cuts: list[int], hold: int) -> str:
    stream = StreamRedactor(r, hold=hold)
    out, pos = [], 0
    for n in cuts:
        out.append(stream.feed(text[pos : pos + n]))
        pos += n
    out.append(stream.feed(text[pos:]))
    out.append(stream.flush())
    return "".join(out)


def _released(r: Redactor, text: str, cuts: list[int]) -> str:
    stream = StreamRedactor(r, hold=64)
    out, pos = [], 0
    for n in cuts:
        stream.feed("")
        stream._pending += text[pos : pos + n]
        out.append(stream.release_lines())
        pos += n
    stream._pending += text[pos:]
    out.append(stream.release_lines())
    out.append(stream.flush())
    return "".join(out)


_TEXT = st.lists(st.sampled_from(_PIECES), max_size=25).map("".join)
_CUTS = st.lists(st.integers(min_value=1, max_value=200), max_size=30)


@settings(max_examples=300, suppress_health_check=[HealthCheck.too_slow])
@given(text=_TEXT)
@example(text="a." * 300 + "1.http://u:p@h")
@example(text="x://a:" * 50 + "@")
def test_redact_equals_the_full_pattern(text: str) -> None:
    r = _redactor()
    out = r.redact(text)
    with _full_pattern_only():
        assert out == r.redact(text)


@settings(max_examples=300, suppress_health_check=[HealthCheck.too_slow])
@given(text=_TEXT, cuts=_CUTS, hold=st.sampled_from([8, 64, 128, 4096]))
@example(text="abc https://bob:hunter2xyz@host.example/r.git", cuts=[10, 3, 5, 1], hold=8)
@example(text="a." * 300 + "x://u:pw@h", cuts=[598, 4, 3], hold=8)
def test_stream_equals_the_full_pattern(text: str, cuts: list[int], hold: int) -> None:
    r = _redactor()
    out = _stream(r, text, cuts, hold)
    with _full_pattern_only():
        assert out == _stream(r, text, cuts, hold)
    # A secret longer than the hold may be cut, as documented. One can be longer than any piece: a
    # BEGIN line without its END matches up to the END of a later key. So hold more than the longest.
    longest = max((len(m.group(0)) for m in r.pattern.finditer(text)), default=0)
    assert _stream(r, text, cuts, max(hold, longest + 1)) == r.redact(text)


@settings(max_examples=200, suppress_health_check=[HealthCheck.too_slow])
@given(text=st.lists(st.sampled_from([*_PIECES, "\n", "\n"]), max_size=25).map("".join), cuts=_CUTS)
def test_released_lines_equal_the_full_pattern(text: str, cuts: list[int]) -> None:
    r = _redactor()
    out = _released(r, text, cuts)
    with _full_pattern_only():
        assert out == _released(r, text, cuts)


def test_url_split_over_two_pieces_is_redacted() -> None:
    r = Redactor()
    text = "clone https://bob:hunter2xyz@host.example/r.git now"
    want = f"clone https://bob:{REDACTED}@host.example/r.git now"
    for cut in range(1, len(text)):
        stream = StreamRedactor(r, hold=64)
        assert stream.feed(text[:cut]) + stream.feed(text[cut:]) + stream.flush() == want


def test_glued_scheme_after_a_run_is_redacted() -> None:
    r = Redactor()
    text = "a." * 2000 + "1.http://u:pw@h"
    assert r.redact(text).endswith(f"1.http://u:{REDACTED}@h")


def test_pattern_is_one_object_until_the_values_change() -> None:
    r = Redactor()
    p = r.pattern
    r.redact("a." * 10)
    r.redact("x://u:pw@h")
    assert r.pattern is p
    assert r.register(VALUE)
    p2 = r.pattern
    assert p2 is not p
    assert r.redact(f"x://u:{VALUE}@h a.a {VALUE}") == f"x://u:{REDACTED}@h a.a {REDACTED}"
    r.clear()
    assert r.pattern is not p2
    assert r.redact(VALUE) == VALUE


# Generous: 80 kB took 2.5 s before and takes some 0.02 s now; a slow CI machine stays far below.
_LIMIT = 0.5


@pytest.mark.parametrize("unit", ["a.", "a-"])
def test_long_run_is_fast(unit: str) -> None:
    r = _redactor()
    text = unit * 40_000
    t0 = time.perf_counter()
    assert r.redact(text) == text
    stream = StreamRedactor(r)
    out = "".join(stream.feed(text[i : i + 1000]) for i in range(0, len(text), 1000))
    assert out + stream.flush() == text
    assert time.perf_counter() - t0 < 2 * _LIMIT
    t0 = time.perf_counter()
    r.redact(text)
    assert time.perf_counter() - t0 < _LIMIT


@pytest.mark.parametrize("unit", ["a.", "a-"])
@pytest.mark.parametrize("url", ["x://u:pw@h ", "https://bob:hunter2xyz@host.example/r.git "])
@pytest.mark.parametrize("where", ["before", "after", "glued"])
def test_long_run_with_a_password_in_a_url_is_fast(unit: str, url: str, where: str) -> None:
    r = _redactor()
    run = unit * 40_000
    text = {"before": url + run, "after": run + url, "glued": run + url.lstrip("hx")}[where]
    t0 = time.perf_counter()
    out = r.redact(text)
    assert time.perf_counter() - t0 < _LIMIT
    assert out.count(REDACTED) == 1
    assert f":{REDACTED}@" in out
    assert out.replace(REDACTED, "pw" if "pw" in url else "hunter2xyz") == text


def test_merged_scans_keep_the_order_of_the_full_pattern() -> None:
    r = _redactor()
    texts = [
        # A token shape that begins inside the scheme run, before and after the URL's start.
        f"x.{GHP}.http://u:pw@h",
        f"{GHP}http://u:pw@h",
        # A registered value as the password, and one in the user part.
        f"a.b.http://u:{VALUE}@h {VALUE}",
        f"http://{VALUE}:pw@h",
        # Several URLs, a word char glued before the scheme, and a scheme after a non-ASCII letter.
        "a.http://u:p@h b+c://v:q@h _http://w:r@h éhttp://x:s@h 9http://y:t@h",
        "Bearer abcdefgh1234 http://u:pw@h",
    ]
    for text in texts:
        out = r.redact(text)
        with _full_pattern_only():
            assert out == r.redact(text), text


@pytest.mark.parametrize(
    "text",
    ["x://a:" * 40_000, "x://" + "a" * 200_000, "x://:" + ":" * 200_000, "x://aa:bb" * 20_000],
)
def test_url_test_is_linear(text: str) -> None:
    t0 = time.perf_counter()
    assert redact_mod._URL_CANDIDATE.search(text) is None
    assert time.perf_counter() - t0 < _LIMIT
