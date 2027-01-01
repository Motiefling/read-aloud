import pytest

from readaloud.core.numbering import Numbering, later_start


def _titles(*titles, start=1):
    return list(enumerate(titles, start))


@pytest.mark.parametrize("first, offset", [
    (_titles("第400章 灯", "第401章", "第402章"), 399),
    (_titles("第四百二十六章 灯", "第四百二十七章"), 425),
    (_titles("通知", "第400章", "第401章"), 398),                   # the notice has a number too
    (_titles("第1章", "第2章"), 0),
    (_titles("楔子", "第1章", "第2章"), 0),                         # never back
    (_titles("第2162章", "第1章", "第2章"), 0),                     # a site's newest chapter came first
    (_titles("第400章", start=400), 0),                             # numbered like its titles already
    (_titles("Preface", None, "Untitled"), 0),
    ([(None, "第400章")], 0),
    ([], 0)])
def test_where_a_book_starts(first, offset):
    assert later_start(first) == offset


def test_what_is_shown():
    assert Numbering(399, 500).shown(31) == 430
    assert Numbering(399, 500).shown(None) is None
