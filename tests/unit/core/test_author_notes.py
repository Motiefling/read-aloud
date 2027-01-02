"""Which posts are suggested as no chapters (D56). The titles are of the kinds found in real books."""

from readaloud.core.author_notes import Post, likely


def book(*extra, n=20, title="第{}章 燈火", chars=3000):
    return [Post(f"c{i}", title.format(i), chars) for i in range(1, n + 1)] + [Post(f"x{i}", *e) for i, e in enumerate(extra)]


def found(*extra, **how):
    return likely(book(*extra, **how))


def test_two_of_three_signs():
    assert found(("请假一天", 2900)) == ["x0"]                          # no number, and called like one
    assert found(("第21章 上架感言", 900)) == ["x0"]                    # called like one, and short
    assert found(("謝謝大家", 200)) == ["x0"]                           # no number, and short
    assert found(("Untitled", 200), (None, 200)) == ["x0", "x1"]        # sites give most of them no title at all


def test_one_sign_is_not_enough():
    assert found(("第21章 跪下道歉", 3000), ("第22章 短", 200), ("燈火之外", 3000), ("Untitled", 2900)) == []
    assert found(("Untitled", 1300)) == [] and found(("第21章 通知", 1300)) == ["x0"]      # half a chapter


def test_parts_of_the_story_without_a_number():
    assert found(("楔子", 500), ("番外 燈火", 400), ("Epilogue", 300), ("序章", 300)) == []


def test_a_book_whose_chapters_have_no_numbers():
    assert likely(book(("The Lake", 300), title="Lantern", chars=3000)) == []
    assert likely(book(("Author's note", 300), title="Lantern", chars=3000)) == ["x0"]


def test_unknown_lengths():
    assert found(("Untitled", None)) == [] and found(("请假条", None)) == ["x0"]
    assert likely([Post("a", "第1章", 3000), Post("b", "Untitled", 100), Post("c", "第2章", 3000)]) == []       # too few to say what is usual
    heard = [Post(f"c{i}", f"第{i}章", None, 600.0) for i in range(1, 21)]
    assert likely([*heard, Post("x", "Untitled", None, 40.0)]) == ["x"]
    assert likely([]) == []


def test_english_titles():
    assert found(("Update schedule", 2000), ("Chapter 22: An Update", 2900), title="Chapter {}: Lantern") == ["x0"]
