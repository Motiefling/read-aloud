"""Genres from the sites as English tags."""

import pytest

from readaloud.core.genres import _MEANS, english, written_as
from readaloud.core.tags import clean_tags


@pytest.mark.parametrize("site, tags", [
    (["玄幻魔法"], ["fantasy"]), (["武侠修真"], ["xianxia", "wuxia"]), (["都市言情"], ["urban", "romance"]),
    (["歷史軍事"], ["historical", "military"]), (["网游竞技"], ["games"]), (["玄幻", "奇幻"], ["fantasy"]), (["其他类型"], []), ([], [])])
def test_what_sites_write(site, tags):
    assert english(site) == tags


def test_looking_up_by_tag():
    assert written_as("urban", ["都市言情", "都市", "玄幻"]) == ["都市言情", "都市"]
    assert written_as("nothing", ["都市"]) == []


def test_they_are_written_like_typed_tags():
    assert clean_tags(_MEANS) == list(_MEANS)[:20]
