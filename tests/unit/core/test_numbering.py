"""The chapter numbers people see (D55). The odd cases are from real books."""

import pytest

from readaloud.core.numbering import numbering, said


def _shown(*titles):
    """A number stands for a title that says it. "~5": a chapter without a number, after number 5."""
    chapters = [f"第{x}章 灯" if isinstance(x, int) else x for x in titles]
    done = numbering(list(enumerate(chapters, 1)))
    return [x.number if x.own else f"~{x.number}" for x in done.by_number.values()]


def _to(a, b):
    return list(range(a, b + 1))


@pytest.mark.parametrize("titles, shown", [
    ([400, 401, 402], [400, 401, 402]),                                            # added from a later chapter
    ([1, 2, "请假一天", 3, 4], [1, 2, "~2", 3, 4]),
    ([1, 2, 2, 3], [1, 2, 2, 3]),                                                  # one chapter in two parts
    ([1, 2, "灯", 4], [1, 2, 3, 4]),                                                # a title without its number
    (["楔子", 1, 2, 3], ["~0", 1, 2, 3]),
    ([None, None, 3, 4, 5, 6], [1, 2, 3, 4, 5, 6]),
    (["楔子", 400, 401, 402], ["~0", 400, 401, 402]),
    ([1, 2, 3, None, "通知", 5, 6, 7], [1, 2, 3, 4, "~4", 5, 6, 7]),
    ([5, 6, 7, None, None, "大结局感言"], [5, 6, 7, 8, 9, "~9"]),                     # the newest ones, without titles yet
    ([2162, 1, 2, 3, 4, 5], ["~0", 1, 2, 3, 4, 5]),                                # the newest chapter was listed first
    ([1, 2, "通知", None, "Untitled"], [1, 2, "~2", "~2", "~2"][:3] + [3, 4]),
])
def test_what_is_shown(titles, shown):
    assert _shown(*titles) == shown


def test_slips_are_mended():
    assert _shown(112, 113, 1140, 115, 116) == _to(112, 116)
    assert _shown(*_to(2725, 2729), 27230, 27231, 27232, *_to(2733, 2740)) == _to(2725, 2740)
    assert _shown(*_to(1865, 1872), *_to(1843, 1869), *_to(1900, 1910)) == _to(1865, 1910)
    assert _shown(*_to(1100, 1109), *_to(10, 20), *_to(1121, 1130)) == _to(1100, 1130)


def test_an_authors_own_miscount_stays():
    titles = [105, 106, 103, 104, 105, 106, 107, 108]
    assert _shown(*titles) == titles
    titles = [*_to(240, 258), *_to(251, 345), *_to(356, 380)]            # a gap later that happens to make up for it
    assert _shown(*titles) == titles
    titles = [*_to(2930, 2940), *_to(2921, 2950)]
    assert _shown(*titles) == titles
    titles = [*_to(350, 359), *_to(400, 410)]
    assert _shown(*titles) == titles


def test_a_new_volume_counts_on():
    assert _shown(*_to(1, 30), *_to(1, 30), *_to(1, 12)) == _to(1, 72)


def test_without_numbers_the_place_counts():
    assert _shown("灯", "第三章", "船", "桥", "山") == [1, 2, 3, 4, 5]
    assert _shown(None, "Untitled", "") == [1, 2, 3]
    assert _shown() == []


def test_files_say_it_in_english():
    assert _shown("Preface", "Chapter 1", "Chapter 2: The Lamp", "Chapter 3 (Part 1)", "Chapter 3 (Part 2)", "Index") == ["~0", 1, 2, 3, 3, "~3"]
    assert said("Chapters of my life") is None


def test_finding_a_number():
    done = numbering([(1, "通知"), (2, "第400章"), (3, "第401章"), (5, "第403章")])
    assert [done.first_from(n) for n in (1, 400, 402, 403, 404)] == [2, 2, 5, 5, None]
    assert done.last == 403
    assert done.out(1) == {"shown_number": 0, "numbered": False}
    assert done.out(9) == {"shown_number": None, "numbered": False}
