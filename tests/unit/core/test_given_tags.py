"""The tags a book gets by itself (DESIGN_LOG D48)."""

from readaloud.base.vocab import WorkKind
from readaloud.core.given_tags import genre_tags, has_genre, kind_tags
from readaloud.core.tags import clean_tags


def test_kinds():
    assert [kind_tags(k) for k in (WorkKind.WEB_SERIAL, WorkKind.UPLOAD_PDF, WorkKind.AO3)] == [["light novel"], ["pdf"], ["fan fiction"]]


def test_a_shelf_that_holds_two_things_is_one_tag_that_says_so():
    assert genre_tags(["都市言情"]) == ["urban & romance"]
    assert genre_tags(["玄幻奇幻", "玄幻魔法", "其他类型"]) == ["fantasy"]
    assert has_genre(["epub", "fantasy"]) and not has_genre(["light novel"])


def test_they_are_written_like_typed_tags():
    given = genre_tags(["都市言情", "武俠仙俠", "科幻靈異", "軍事歷史", "網游競技", "二次元"])
    assert len(given) == 6 and clean_tags(given) == given
