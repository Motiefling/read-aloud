"""Which pages or chapters of a file somebody asks for."""

import pytest

from readaloud.core.part import part_of
from readaloud.core.ports.document import DocumentError


@pytest.mark.parametrize("text, numbers, name", [
    ("3-5", (3, 4, 5), "pages 3–5"), ("12", (12,), "page 12"), ("18-", (18, 19, 20), "pages 18–20"), ("-2", (1, 2), "pages 1–2"),
    ("9; 1 to 3,", (1, 2, 3, 9), "pages 1–3 and 9"), ("5–3", (3, 4, 5), "pages 3–5"), ("1,3,5,3", (1, 3, 5), "pages 1, 3 and 5"),
    ("19-999", (19, 20), "pages 19–20")])
def test_what_is_understood(text, numbers, name):
    part = part_of("page", text, 20)
    assert (part.numbers, part.name) == (numbers, name)


@pytest.mark.parametrize("text", ["", " all ", "*", "1-20", "-99"])
def test_all_of_it(text):
    assert part_of("page", text, 20) is None


@pytest.mark.parametrize("text, words", [("five", "“five” isn’t clear"), ("21-", "this file has 20 pages"), ("0", "nothing in that range"), ("-", "isn’t clear")])
def test_what_is_not(text, words):
    with pytest.raises(DocumentError, match=words):
        part_of("page", text, 20)
