"""What the site adapters read from a book page: the title and where the cover is (made-up pages)."""

import asyncio
from pathlib import Path

import pytest
import yaml

from readaloud.adapters.sources.registry import SITES
from readaloud.base.config import ScraperSettings

EXAMPLE = yaml.safe_load((Path(__file__).resolve().parents[3] / "config.yaml.example").read_text(encoding="utf-8"))["scraper"]
SCRAPER = ScraperSettings.model_validate(EXAMPLE)
OG = '<meta property="og:title" content="{}"><meta property="og:image" content="{}">'


class Pages:
    def __init__(self, html):
        self.html, self.asked = html, []

    async def get(self, url, referer=None):
        self.asked.append(url)
        return self.html


def info(site, url, html):
    pages = Pages(html)
    return asyncio.run(SITES[site](SCRAPER.sites[site], SCRAPER, fetcher=pages).work_info(url)), pages.asked


@pytest.mark.parametrize("url", ["https://funs.me/book/12.html", "https://funs.me/text/12/3.html", "https://funs.me/mtext/12/3.html"])
def test_funs_me_from_the_book_page_or_a_chapter(url):
    got, asked = info("funs.me", url, "<title>《燈》最新章節 - 某站</title>")
    assert (got.title, got.cover_url) == ("燈", "https://funs.me/bimg/12.jpg")
    assert asked == ["https://funs.me/book/12.html"]


@pytest.mark.parametrize("url", ["chapters/deng", "pagea/deng_3.html", "pagea/deng_3.html?x=1"])
def test_other_sites_say_it_in_the_page_head(url):
    got, asked = info("ttkan.co", f"https://www.ttkan.co/novel/{url}", OG.format("燈", "/cover/deng.jpg"))
    assert (got.title, got.cover_url) == ("燈", "https://www.ttkan.co/cover/deng.jpg")
    assert asked == ["https://www.ttkan.co/novel/chapters/deng"]
    empty, _ = info("ttkan.co", "https://www.ttkan.co/novel/chapters/deng", "<p>nothing</p>")
    assert (empty.title, empty.cover_url) == (None, None)


def test_ixdzs8_from_a_chapter():
    got, asked = info("ixdzs8.com", "https://ixdzs8.com/read/7/p3.html", OG.format("燈", "https://img.example/7.jpg"))
    assert got.cover_url == "https://img.example/7.jpg" and asked == ["https://ixdzs8.com/read/7/"]


@pytest.mark.parametrize("url", ["https://www.piaotia.com/bookinfo/9/12.html", "https://www.piaotia.com/html/9/12/",
                                 "https://www.piaotia.com/html/9/12/345.html", "https://www.piaotia.com/html/9/12",
                                 "https://www.piaotia.com/html/9/12/345.html?from=shelf#top"])
def test_piaotia_takes_the_picture_of_this_book(url):
    other, own = "/files/article/image/9/99/99s.jpg", "/files/article/image/9/12/12s.jpg"
    page = f'<title>燈最新章节</title><img src="/logo.gif"><img src="{other}"><table><td><img src="{own}"></td></table>'
    got, asked = info("piaotia.com", url, page)
    assert (got.title, got.cover_url) == ("燈", "https://www.piaotia.com" + own)
    assert asked == ["https://www.piaotia.com/bookinfo/9/12.html"]
    assert info("piaotia.com", url, "<title>燈</title>")[0].cover_url is None


def test_the_genre_in_the_sites_own_words():
    got, _ = info("funs.me", "https://funs.me/book/12.html", '<img src="/s.gif"> 小說分類：<a href=/romance/><font>都市言情</font></a>\n　<a href="#">分享</a>')
    assert got.genres == ("都市言情",)
    nested = "<li><a>其他类型</a></li><table><tr><td><table><tr><td>类&nbsp;&nbsp;&nbsp; 别：玄幻魔法</td><td>作 者：某</td></tr></table></td></tr></table>"
    got, _ = info("piaotia.com", "https://www.piaotia.com/bookinfo/9/12.html", nested)
    assert got.genres == ("玄幻魔法",)
    assert info("funs.me", "https://funs.me/book/12.html", "<p>nothing</p>")[0].genres == ()
