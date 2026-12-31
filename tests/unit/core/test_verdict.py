"""``parse_verdict``: the verdict line of a review."""

import pytest

from torca.core.report import parse_verdict


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("VERDICT: PASS\nrest", "pass"),
        ("a\nVERDICT: BLOCK\nb", "block"),
        ("a\nb\n  verdict: pass  ", "pass"),
        ("```\nVERDICT: PASS\n```\nno verdict", None),
        ("```\nVERDICT: BLOCK\n```\nVERDICT: PASS", "pass"),
        ("VERDICT: PASS\n```\nVERDICT: BLOCK", None),
        # A fence in a list ends with the list: the run after it opens a new block.
        ("- a\n  ```\nb\n  ```\nVERDICT: BLOCK\n```\nVERDICT: PASS", "pass"),
        ("VERDICT: PASS\r\n```\r\nVERDICT: BLOCK\r\n```\r\n", "pass"),
        # A tab is four columns: this run opens no block, so both lines count.
        ("VERDICT: PASS\n\t```\nVERDICT: BLOCK\n\t```", None),
        # In a list the unindented line ends the block, which this parser cannot tell.
        ("VERDICT: PASS\n- note\n    ```\nVERDICT: BLOCK\n    ```", None),
        ("VERDICT: PASS\n- note\n  ```\nVERDICT: BLOCK\n  ```", None),
        ("~~~\nVERDICT: PASS\n~~~\nVERDICT: BLOCK", "block"),
        ("VERDICT: PASS\ntext\nVERDICT: pass", "pass"),
        ("VERDICT: PASS\nVERDICT: BLOCK", None),
        ("VERDICT: MAYBE", None),
        ("The VERDICT: PASS is near", None),
        ("", None),
    ],
)
def test_parse_verdict(text: str, expected: str | None) -> None:
    assert parse_verdict(text) == expected


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("```\n```python\nVERDICT: PASS\n```\nVERDICT: BLOCK", "block"),
        ("````\n```\nVERDICT: PASS\n```\n````\nVERDICT: BLOCK", "block"),
        ("```x``` inline\nVERDICT: PASS", "pass"),
        ("```\nVERDICT: PASS\n````\nVERDICT: BLOCK", "block"),
        ("~~~\n```\nVERDICT: PASS\n~~~\nVERDICT: BLOCK", "block"),
        ("```\nVERDICT: PASS\n```   \nVERDICT: BLOCK", "block"),
        # A block inside a list item: indented by four or more.
        ("- step\n    ```\n    VERDICT: PASS\n    ```\nVERDICT: BLOCK", "block"),
        # A deeply indented run inside a block does not close it.
        ("```\n    ```\nVERDICT: PASS\n```\nVERDICT: BLOCK", "block"),
        # What looks like an opener cannot turn a BLOCK review into a PASS.
        ("VERDICT: PASS\n    ```\nVERDICT: BLOCK", None),
        ("    ```\nVERDICT: BLOCK\n```\nVERDICT: PASS\n```", "block"),
    ],
)
def test_parse_verdict_commonmark_fences(text: str, expected: str | None) -> None:
    assert parse_verdict(text) == expected
