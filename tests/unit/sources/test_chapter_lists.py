"""The sites' chapter lists (made-up pages), and where "start from chapter N" is in one (D49)."""

import asyncio

import pytest

from readaloud.adapters.sources.sites.dxmwx import Dxmwx
from readaloud.adapters.sources.sites.funs_me import FunsMe
from readaloud.adapters.sources.sites.piaotia import Piaotia
from readaloud.adapters.sources.sites.ttkan import Ttkan
from readaloud.base.config import ScraperSettings, SiteProfile
from readaloud.core.ports.source import TocEntry
from readaloud.core.sources.start_at import start_index

from .test_url_backfill import PagesFetcher


def _site(cls, pages):
    return cls(SiteProfile(content_selector="#x"), ScraperSettings(request_delay_seconds=0), fetcher=PagesFetcher(pages))


def _list(site, url):
    return asyncio.run(site.table_of_contents(url))


def _links(pattern, numbers):
    return "".join(f'<a href="{pattern.format(n)}"> 第{n}章 燈 </a>' for n in numbers)


def test_funs_me_does_not_start_at_the_newest_chapter():
    page = ("<td>最新收錄： <a href=/text/7/0700009.html>第9章</a></td><td>　‧ <a href=/text/7/0700001.html>第1章</a></td>"
            "<td>　‧ <a href=/text/7/0700002.html>第2章</a></td>")
    site = _site(FunsMe, {"https://funs.me/book/7.html": page})
    assert asyncio.run(site.first_chapter_url("https://funs.me/book/7.html")) == "https://funs.me/mtext/7/0700001.html"
    assert [e.title for e in _list(site, "https://funs.me/mtext/7/0700002.html")] == ["第1章", "第2章"]     # from a chapter too


@pytest.mark.parametrize("url", ["bookinfo/3/33.html", "html/3/33/", "html/3/33/12.html"])
def test_piaotia_reads_the_list_from_any_page_of_the_book(url):
    site = _site(Piaotia, {"https://www.piaotia.com/html/3/33/": _links("{}.html", (11, 12))})
    assert _list(site, f"https://www.piaotia.com/{url}") == [
        TocEntry("https://www.piaotia.com/html/3/33/11.html", "第11章 燈"), TocEntry("https://www.piaotia.com/html/3/33/12.html", "第12章 燈")]


def test_ttkan_gives_titles():
    site = _site(Ttkan, {"https://www.ttkan.co/novel/chapters/lamp": _links("/novel/pagea/lamp_{}.html", (1, 2))})
    assert _list(site, "https://www.ttkan.co/novel/pagea/lamp_2.html")[1] == TocEntry("https://www.ttkan.co/novel/pagea/lamp_2.html", "第2章 燈")


def test_dxmwx_reads_every_range_of_the_list():
    book = "https://www.dxmwx.org/book/7.html"
    ranges = [f"https://www.dxmwx.org/chapternum/0/7_{n}.html" for n in (1, 2)]
    pages = {book: "".join(f'<a href="{r}">range</a>' for r in ranges), ranges[0]: _links("/read/7_{}.html", (1, 2)), ranges[1]: _links("/read/7_{}.html", (3,))}
    site = _site(Dxmwx, pages)
    assert [(e.url, e.title) for e in _list(site, book)] == [(f"https://www.dxmwx.org/read/7_{n}.html", f"第{n}章 燈") for n in (1, 2, 3)]
    assert asyncio.run(site.first_chapter_url(book)) == "https://www.dxmwx.org/read/7_1.html"


def _titles(numbers):
    return [f"第{n}章 燈" if n else "序" for n in numbers]


@pytest.mark.parametrize("numbers, wanted, place", [
    (range(1, 11), 4, 3),
    (range(0, 11), 4, 4),                                # a prologue
    ([1, 2, 3, 5, 6, 7], 6, 4),                          # one is missing
    ([1, 2, 3, 1, 2, 3, 1, 2, 3], 3, 2),                 # each volume counts again
    ([1, 2, 3, 1, 2, 3, 1, 2, 3], 8, 7),                 # so the 8th
    (range(1, 11), 99, 9),
])
def test_where_a_chapter_number_is(numbers, wanted, place):
    assert start_index(_titles(numbers), wanted) == place


def test_titles_without_numbers_count_by_place():
    assert start_index(["", "", ""], 2) == 1
