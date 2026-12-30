from pathlib import Path

import pytest
from hypothesis import example, given
from hypothesis import strategies as st
from pydantic import BaseModel

from torca.redact import (
    REDACTED,
    Redactor,
    StreamRedactor,
    get_redactor,
    redact_file,
    redact_model,
)

# Fake tokens are built at run time so that secret scanners do not match the source.
VALUE = "FAKE" + "-registered-value-42"
GHP = "ghp_" + "FAKE" + "0" * 32
TOKENS = {
    "ghp": GHP,
    "gho": "gho_" + "FAKE" + "1" * 32,
    "ghu": "ghu_" + "FAKE" + "2" * 32,
    "ghs": "ghs_" + "FAKE" + "3" * 32,
    "ghr": "ghr_" + "FAKE" + "4" * 32,
    "github_pat": "github_pat_" + "FAKE" + "0" * 18 + "_" + "a" * 40,
    "sk-ant": "sk-ant-" + "api03-" + "FAKE" + "x" * 40,
    "sk": "sk-" + "proj-" + "FAKE" + "y" * 30,
    "akia": "AKIA" + "FAKE" + "ABCDEFGHIJKL",
    "torca_a": "torca_a_" + "FAKE" + "z" * 39,
    "torca_h": "torca_h_" + "FAKE" + "w" * 39,
    "jwt": "eyJ" + "FAKEhbGciOiJIUzI1" + ".eyJzdWIFAKE" + ".sigFAKE",
}


@pytest.fixture
def redactor() -> Redactor:
    r = Redactor()
    r.register(VALUE)
    return r


@pytest.mark.parametrize(
    ("text", "secret"),
    [
        pytest.param(f"value={VALUE} end", VALUE, id="registered"),
        pytest.param(f"value={VALUE[:7]}\n{VALUE[7:]} end", VALUE, id="registered-split-lf"),
        pytest.param(f"value={VALUE[:3]}\r\n{VALUE[3:]}", VALUE, id="registered-split-crlf"),
        pytest.param(f"{VALUE[:2]}\n{VALUE[2:9]}\n{VALUE[9:]}", VALUE, id="registered-split-twice"),
        *[pytest.param(f"token: {tok}\n", tok, id=name) for name, tok in TOKENS.items()],
        pytest.param(f'"Authorization": "Bearer {GHP[4:]}"', GHP[4:], id="bearer"),
    ],
)
def test_redact_registered_values_and_shapes(redactor: Redactor, text: str, secret: str) -> None:
    out = redactor.redact(text)
    assert REDACTED in out
    assert secret not in out
    assert secret not in out.replace("\n", "").replace("\r", "")
    assert "FAKE" not in out


def test_bearer_keeps_the_word(redactor: Redactor) -> None:
    assert redactor.redact("Authorization: Bearer abcdefgh12345") == (
        f"Authorization: Bearer {REDACTED}"
    )


@pytest.mark.parametrize(
    "text",
    [
        "task-runner-for-the-long-running-jobs-here",
        "ask-me-anything-about-this-for-a-moment",
        "ghp_short",
        "Bearer token",
        "AKIAshort",
        "a plain log line with numbers 1234567890",
    ],
)
def test_ordinary_text_is_kept(redactor: Redactor, text: str) -> None:
    assert redactor.redact(text) == text


def test_short_values_are_not_registered() -> None:
    r = Redactor()
    assert r.register("abc12") is False
    assert r.register("  ab  ") is False
    assert r.redact("abc12 ab") == "abc12 ab"
    assert r.register("abc123") is True
    assert r.redact("x abc123 y") == f"x {REDACTED} y"


def test_longest_registered_value_wins() -> None:
    r = Redactor()
    r.register("FAKEab")
    r.register("FAKEabcdef")
    assert r.redact("FAKEabcdef") == REDACTED


def test_clear_forgets_values_but_keeps_shapes() -> None:
    r = Redactor()
    r.register(VALUE)
    r.clear()
    assert r.redact(VALUE) == VALUE
    assert r.redact(GHP) == REDACTED


def test_default_redactor_is_shared() -> None:
    assert get_redactor() is get_redactor()


def test_stream_redactor_finds_value_split_across_pieces(redactor: Redactor) -> None:
    text = ("x" * 5000 + VALUE + "\n" + GHP + "\n") * 4
    stream = StreamRedactor(redactor, hold=64)
    out = "".join(stream.feed(c) for c in text) + stream.flush()
    assert out == redactor.redact(text)
    assert VALUE not in out
    assert GHP not in out


@given(
    parts=st.lists(
        st.sampled_from(
            ["abc ", "\n", VALUE, VALUE[:5] + "\n" + VALUE[5:], GHP, "Bearer xyz12345", "_", "-"]
        ),
        max_size=30,
    ),
    cuts=st.lists(st.integers(min_value=1, max_value=50), max_size=40),
)
# Ticket 3226: the context kept after the first piece began at the `Bearer` glued to the value
# before it, so the stream took it for the start of a word and redacted a token from there.
@example(parts=[VALUE, "Bearer xyz12345", VALUE, GHP, GHP, "Bearer xyz12345", "\n", "\n"], cuts=[])
def test_stream_redactor_equals_whole_text(parts: list[str], cuts: list[int]) -> None:
    r = Redactor()
    r.register(VALUE)
    text = "".join(parts)
    stream = StreamRedactor(r, hold=64)
    out, pos = [], 0
    for n in cuts:
        out.append(stream.feed(text[pos : pos + n]))
        pos += n
    out.append(stream.feed(text[pos:]))
    out.append(stream.flush())
    assert "".join(out) == r.redact(text)


class Inner(BaseModel):
    note: str
    count: int = 1


class Outer(BaseModel):
    title: str
    inner: Inner
    lines: list[str]
    data: dict[str, str]
    pair: tuple[str, int]
    maybe: str | None = None


def test_redact_model(redactor: Redactor) -> None:
    m = Outer(
        title=f"t {VALUE}",
        inner=Inner(note=f"n {GHP}"),
        lines=["ok", f"l {VALUE}"],
        data={"k": f"v {VALUE}", "plain": "x"},
        pair=(f"p {VALUE}", 2),
    )
    out = redact_model(m, redactor)
    assert isinstance(out, Outer)
    dumped = out.model_dump_json()
    assert VALUE not in dumped
    assert GHP not in dumped
    assert out.title == f"t {REDACTED}"
    assert out.inner.note == f"n {REDACTED}"
    assert out.inner.count == 1
    assert out.lines == ["ok", f"l {REDACTED}"]
    assert out.data == {"k": f"v {REDACTED}", "plain": "x"}
    assert out.pair == (f"p {REDACTED}", 2)
    assert out.maybe is None
    # The original is unchanged.
    assert m.title == f"t {VALUE}"


NEW_SHAPES = {
    "pem": "-----BEGIN OPENSSH PRIVATE KEY-----\nb3BlbnNzaC1FAKE\nAAAA\n"
    "-----END OPENSSH PRIVATE KEY-----",
    "pem-cut": "-----BEGIN PRIVATE KEY-----\nMIIEvQFAKEFAKE\nabc+/=",
    "slack": "xoxb-" + "FAKE" + "1234567890-abcdef",
    "slack-app": "xapp-1-" + "FAKE" + "A1B2C3D4E5F6",
    "slack-hook": "https://hooks.slack.com/services/T0FAKE000/B0FAKE000/" + "x" * 24,
    "google-key": "AIza" + "FAKE" + "B" * 31,
    "google-oauth": "ya29." + "FAKE" + "c" * 30,
    "stripe-sk": "sk_live_" + "FAKE" + "abcdefghijkl",
    "stripe-rk": "rk_live_" + "FAKE" + "abcdefghijkl",
}


@pytest.mark.parametrize("secret", NEW_SHAPES.values(), ids=NEW_SHAPES.keys())
def test_more_token_shapes(redactor: Redactor, secret: str) -> None:
    out = redactor.redact(f"before {secret}\nafter")
    assert "FAKE" not in out
    assert "b3BlbnNz" not in out
    assert out.startswith("before ")


def test_password_in_url_keeps_the_rest(redactor: Redactor) -> None:
    out = redactor.redact("clone https://bob:hunter2xyz@host.example/r.git and ssh://git@host:22/r")
    assert out == f"clone https://bob:{REDACTED}@host.example/r.git and ssh://git@host:22/r"
    assert redactor.redact("http://localhost:8080/a@b") == "http://localhost:8080/a@b"


# ----------------------------------------------------------- redact_file and symlinks (PR 218)

_FILE_SECRET = "FAKE" + "-file-secret-2718"


def _file_redactor() -> Redactor:
    r = Redactor()
    r.register(_FILE_SECRET)
    return r


def test_redact_file_refuses_a_symlinked_source(tmp_path: Path) -> None:
    secrets = tmp_path / "secrets.env"
    secrets.write_text(f"DB_PASSWORD={_FILE_SECRET}\nOTHER=plain\n")
    log = tmp_path / "console.log"
    log.symlink_to(secrets)
    with pytest.raises(OSError, match=r"symbolic links|regular file"):
        redact_file(log, _file_redactor())
    assert log.is_symlink()
    assert secrets.read_text() == f"DB_PASSWORD={_FILE_SECRET}\nOTHER=plain\n"


def test_redact_file_does_not_write_through_a_planted_tmp_symlink(tmp_path: Path) -> None:
    victim = tmp_path / "victim"
    victim.write_text("precious\n")
    log = tmp_path / "console.log"
    log.write_text(f"[out 1] {_FILE_SECRET}\n")
    (tmp_path / "console.log.tmp").symlink_to(victim)
    assert redact_file(log, _file_redactor()) is True
    assert victim.read_text() == "precious\n"
    assert log.read_text() == f"[out 1] {REDACTED}\n"
    assert not log.is_symlink()
    assert not (tmp_path / "console.log.tmp").exists()
    assert oct(log.stat().st_mode & 0o777) == "0o600"


def test_redactor_values() -> None:
    r = _file_redactor()
    r.register("b" * 8)
    assert r.values() == sorted([_FILE_SECRET, "b" * 8])


def test_release_lines_sends_short_text_at_once() -> None:
    stream = StreamRedactor(Redactor(), hold=256)
    assert stream.feed("a\nb\n") == ""
    assert stream.release_lines() == "a\nb\n"
    assert stream.release_lines() == ""
    assert stream.flush() == ""


def test_release_lines_keeps_an_unfinished_line() -> None:
    stream = StreamRedactor(Redactor())
    stream.feed("one\ntwo")
    assert stream.release_lines() == "one\n"
    assert stream.flush() == "two"


def test_release_lines_holds_a_value_split_across_records() -> None:
    r = Redactor()
    r.register("abcdefghij-secret")
    stream = StreamRedactor(r)
    stream.feed("ok\nkey abcdef\n")
    assert stream.release_lines() == "ok\n"  # the last line may be the first half
    stream.feed("ghij-secret end\n")
    assert stream.release_lines() == f"key {REDACTED}\n end\n"  # the line break inside it stays


def test_release_lines_holds_a_private_key_split_across_reads() -> None:
    stream = StreamRedactor(Redactor())
    key = "-----BEGIN " + _PEM_TAIL + "\nMIIEvQIBADANBg\n"
    stream.feed("x\n" + key)
    assert stream.release_lines() == "x\n"
    stream.feed("kqhkiG9w0BAQEF\n-----END " + _PEM_TAIL + "\ny\n")
    assert stream.release_lines() == f"{REDACTED}\ny\n"


def test_release_lines_holds_a_bearer_token_on_the_next_line() -> None:
    stream = StreamRedactor(Redactor())
    stream.feed("Authorization: Bearer \n")
    assert stream.release_lines() == ""
    stream.feed("abcdefghijklmnop\n")
    assert stream.release_lines() == f"Authorization: Bearer \n{REDACTED}\n"


_WRAPPED = "AbCdEfGhIjKlMnOpQrStUvWxYz0123456789"
# The end of a PEM header, split so that no scanner sees a whole header in the source.
_PEM_TAIL = "PRIVATE " + "KEY-----"


def _wrapped_stream() -> StreamRedactor:
    r = Redactor()
    r.register(_WRAPPED)
    return StreamRedactor(r, hold=256)


def test_release_lines_holds_a_value_wrapped_over_three_records() -> None:
    stream = _wrapped_stream()
    stream.feed("ok\nkey: AbCdEfGhIjKl\nMnOpQrStUvWx\n")  # the last line is a middle piece
    assert stream.release_lines() == "ok\n"
    stream.feed("Yz0123456789 end\n")
    assert stream.release_lines() == f"key: {REDACTED}\n\n end\n"


@pytest.mark.parametrize("k", [1, 2])
def test_release_lines_holds_a_value_split_after_a_few_characters(k: int) -> None:
    stream = _wrapped_stream()
    stream.feed(f"ok\nx {_WRAPPED[:k]}\n")  # a short prefix after a token boundary
    assert stream.release_lines() == "ok\n"
    stream.feed(f"{_WRAPPED[k:]}\n")
    assert stream.release_lines() == f"x {REDACTED}\n\n"


def test_release_lines_does_not_hold_a_short_prefix_inside_a_word() -> None:
    stream = _wrapped_stream()
    stream.feed("xA\n")
    assert stream.release_lines() == "xA\n"  # one letter at the end of a word is not held


def test_rest_of_a_value_whose_start_was_emitted_is_redacted() -> None:
    stream = _wrapped_stream()
    stream.feed("xA\n")
    assert stream.release_lines() == "xA\n"
    stream.feed(f"{_WRAPPED[1:]} end\n")
    # matched from the emitted context; the line break that was inside the value is kept
    assert stream.release_lines() == f"{REDACTED} end\n"
    stream.feed("x Ab")
    assert stream.release_lines() == ""
    assert stream.flush() == "x Ab"


def test_release_lines_holds_a_bearer_token_after_many_blank_lines() -> None:
    stream = StreamRedactor(Redactor())
    stream.feed("Authorization: Bearer\n" + "\n" * 30)
    assert stream.release_lines() == ""  # the token may come after the blank lines
    stream.feed("FAKEBEARERTOKEN1234\ndone\n")
    out = stream.release_lines() + stream.flush()
    assert "FAKEBEARERTOKEN1234" not in out
    assert out.startswith("Authorization: Bearer\n")
    assert out.endswith(f"{REDACTED}\ndone\n")


def test_release_lines_holds_an_unclosed_private_key_until_its_end_line() -> None:
    stream = StreamRedactor(Redactor())
    stream.feed("x\n-----BEGIN " + _PEM_TAIL + "\n")
    assert stream.release_lines() == "x\n"
    body = [
        f"MIIEvQIBADANBg{i:06d}" * 2 + "\n" for i in range(300)
    ]  # more than 4096 characters, under the 16384 cap
    out = ""
    for line in body:
        out += stream.feed(line) + stream.release_lines()
    assert out == ""  # the body is held while the END line is not read
    out += stream.feed("-----END " + _PEM_TAIL + "\ny\n") + stream.release_lines()
    assert out == f"{REDACTED}\ny\n"


def test_stream_matches_a_one_shot_redaction_for_a_value_cut_at_its_first_letter() -> None:
    text = f"ok\nx A\n{_WRAPPED[1:]} end\nlast\n"
    r = Redactor()
    r.register(_WRAPPED)
    stream = StreamRedactor(r)
    out = ""
    for line in text.splitlines(keepends=True):
        out += stream.feed(line) + stream.release_lines()
    out += stream.flush()
    assert out == r.redact(text)


# Tokens of the real length (ticket 3626): a body of 36 characters, or 22 + `_` + 59.
_REAL = {
    "ghp": "ghp_" + "FAKE" + "a1B2" * 8,
    "gho": "gho_" + "FAKE" + "c3D4" * 8,
    "ghu": "ghu_" + "FAKE" + "e5F6" * 8,
    "ghs": "ghs_" + "FAKE" + "g7H8" * 8,
    "ghr": "ghr_" + "FAKE" + "i9J0" * 8,
    "github_pat": "github_pat_" + "FAKE" + "1A" * 9 + "_" + "FAKE" + "bC3" * 18 + "x",
}
_GLUE = {"letter": "id=abc", "digit": "count=42", "underscore": "name_"}


def test_real_length_fakes_have_the_real_length() -> None:
    for name, tok in _REAL.items():
        prefix = "github_pat_" if name == "github_pat" else name + "_"
        assert len(tok) - len(prefix) == (82 if name == "github_pat" else 36)


@pytest.mark.parametrize("glue", _GLUE.values(), ids=_GLUE.keys())
@pytest.mark.parametrize("token", _REAL.values(), ids=_REAL.keys())
def test_glued_github_token_is_redacted(token: str, glue: str) -> None:
    r = Redactor()
    text = f"{glue}{token} next\n"
    assert r.redact(text) == f"{glue}{REDACTED} next\n"


@pytest.mark.parametrize("glue", _GLUE.values(), ids=_GLUE.keys())
@pytest.mark.parametrize("token", _REAL.values(), ids=_REAL.keys())
def test_glued_github_token_cut_at_every_position_in_a_stream(token: str, glue: str) -> None:
    r = Redactor()
    text = f"line one\n{glue}{token}\n{glue}{token}, done\n"
    whole = r.redact(text)
    assert "FAKE" not in whole
    for cut in range(1, len(text)):
        for hold in (128, 4096):  # at least the longest token, as in use
            stream = StreamRedactor(r, hold=hold)
            out = stream.feed(text[:cut]) + stream.feed(text[cut:]) + stream.flush()
            assert out == whole, (cut, hold)
            stream = StreamRedactor(r, hold=hold)
            out = stream.feed(text[:cut]) + stream.release_lines()
            out += stream.feed(text[cut:]) + stream.release_lines() + stream.flush()
            assert out == whole, (cut, hold)


_BODY = "a1B2" * 9  # 36 characters, as a token body
_LOOK_ALIKES = {
    # Glued, but the body is shorter or longer than a real token's.
    "short": "id=abcghp_" + _BODY[:35],
    "long": "id=abcghp_" + _BODY + "x",
    "pat-short": "x1github_pat_" + "A" * 22 + "_" + "b" * 58,
    "pat-long": "x1github_pat_" + "A" * 22 + "_" + "b" * 60,
    "pat-no-underscore": "x1github_pat_" + "A" * 82,
    # Glued, and followed by more of a base64url run.
    "base64url": "Zm9vYmFyghp_" + _BODY + "-Zm9v_YmFy",
    # Ordinary words and identifiers.
    "words": "the ghost_ghp_ and highp_ were fine",
    "identifier": "set_ghs_timeout(ghr_retries=3)",
    "commit": "commit 3f2a9c1e5b7d4a6f8e0c2b4d6f8a0c2e4b6d8f0a ok",
    "base64": "dGhpcyBpcyBqdXN0IHNvbWUgYmFzZTY0IGRhdGEgZ2hwXyBoZXJlIGFuZCB0aGVyZQ==",
}


@pytest.mark.parametrize("text", _LOOK_ALIKES.values(), ids=_LOOK_ALIKES.keys())
def test_glued_look_alikes_stay_readable(text: str) -> None:
    r = Redactor()
    assert r.redact(text) == text
    stream = StreamRedactor(r, hold=8)
    assert "".join(stream.feed(c) for c in text) + stream.flush() == text


@given(
    parts=st.lists(
        st.sampled_from(["abc", "42", "_", "-", " ", "\n", *_REAL.values(), _BODY, "ghp_"]),
        max_size=20,
    ),
    cuts=st.lists(st.integers(min_value=1, max_value=60), max_size=20),
)
def test_stream_equals_whole_text_for_glued_tokens(parts: list[str], cuts: list[int]) -> None:
    r = Redactor()
    text = "".join(parts)
    stream = StreamRedactor(r, hold=128)
    out, pos = [], 0
    for n in cuts:
        out.append(stream.feed(text[pos : pos + n]))
        pos += n
    out.append(stream.feed(text[pos:]))
    out.append(stream.flush())
    assert "".join(out) == r.redact(text)
