"""archiveofourown.org on made-up pages with the site's markup: links, chapters, and the stories it won't give."""

import asyncio
from pathlib import Path

import pytest
import yaml

from readaloud.adapters.sources.fetch import PageGone, TurnedAway
from readaloud.adapters.sources.registry import book_link, source_for
from readaloud.adapters.sources.sites import ao3
from readaloud.base.config import ScraperSettings
from readaloud.base.vocab import WorkKind
from readaloud.core.ports.source import SourceRefused

SCRAPER = ScraperSettings.model_validate(
    yaml.safe_load((Path(__file__).resolve().parents[3] / "config.yaml.example").read_text(encoding="utf-8"))["scraper"])
STORY = "https://archiveofourown.org/works/12"

META = """<dl class="work meta group"><dt class="language">Language:</dt><dd class="language" lang="{lang}">{language}</dd></dl>"""
HEAD = """<h2 class="title heading">
      The Lantern Keeper
    </h2><h3 class="byline heading"><a rel="author" href="/users/someone">someone</a></h3>"""
CHAPTER = f"""<div id="main" class="works-show region">{META.format(lang="en", language="English")}
<ul class="actions"><li class="chapter next"><a href="/works/12/chapters/102#workskin">Next Chapter →</a></li></ul>
<div id="workskin"><div class="preface group">{HEAD}
<div class="summary module"><blockquote class="userstuff"><p>What it is about.</p></blockquote></div></div>
<div id="chapters" role="article"><div class="chapter" id="chapter-1">
<div class="chapter preface group" role="complementary"><h3 class="title"><a href="/works/12/chapters/101">Chapter 1</a>: The Lamp
</h3><div id="notes" class="notes module"><blockquote class="userstuff"><p>A note before.</p></blockquote></div></div>
<div class="userstuff module" role="article"><h3 class="landmark heading" id="work">Chapter Text</h3>
<p>She lit <em>every</em> lamp,
and waited.<sup>1</sup></p><p>“Who’s there?”<br/>Nobody answered.</p><hr/><p align="center">* * *</p><p>&nbsp;</p>
<div><p>On the 2<sup>nd</sup> night it rained.</p></div>An end without a tag.</div>
<div class="end notes module"><blockquote class="userstuff"><p>Thanks for reading!</p></blockquote></div>
</div></div></div></div>"""
ONE_SHOT = f"""<div id="main" class="works-show region">{META.format(lang="en", language="English")}<div id="workskin"><div class="preface group">{HEAD}
<div class="summary module"><blockquote class="userstuff"><p>Short.</p></blockquote></div></div>
<div id="chapters" role="article"><h3 class="landmark heading" id="work">Work Text:</h3><div class="userstuff"><p>It was late.</p></div></div></div></div>"""
LIST = """<div id="main"><h2 class="heading">Chapter Index</h2><ol class="chapter index group" role="navigation">
<li><a href="/works/12/chapters/101">1. The Lamp</a> <span class="datetime">(2026-01-01)</span></li>
<li><a href="/works/12/chapters/102">2. Rain</a></li></ol></div>"""
LOGIN = '<div id="main" class="sessions-new region"><p>This work is only available to registered users of the Archive.</p></div>'
UNREVEALED = '<div id="main"><p class="notice">This work is part of an ongoing challenge and will be revealed soon!</p></div>'


class Pages:
    def __init__(self, pages):
        self.pages, self.asked = pages, []

    async def get(self, url, referer=None):
        self.asked.append(url)
        page = self.pages.get(url.removesuffix("?view_adult=true"))
        if page is None:
            raise PageGone(url)
        return page


def site(pages=None):
    return source_for(STORY, SCRAPER, fetcher=Pages({STORY: CHAPTER, f"{STORY}/navigate": LIST, f"{STORY}/chapters/101": CHAPTER} if pages is None else pages))


@pytest.mark.parametrize("url", [STORY, "http://www.archiveofourown.org/works/12/", "https://ao3.org/works/12/chapters/102?view_adult=true#comments",
                                 "https://archiveofourown.org/collections/Lamps/works/12", "https://archiveofourown.org/works/12/navigate"])
def test_any_link_into_a_story_is_the_story(url):
    link = book_link(url, SCRAPER)
    assert (link.address, link.kind, link.language) == (STORY, WorkKind.AO3, "en")


@pytest.mark.parametrize("path, words", [("series/5", ao3.A_SERIES), ("users/someone", ao3.NOT_A_STORY), ("works", ao3.NOT_A_STORY),
                                         ("tags/Fluff/works", ao3.NOT_A_STORY), ("works/new", ao3.NOT_A_STORY)])
def test_other_links_say_what_is_wrong(path, words):
    with pytest.raises(SourceRefused, match=words[:25]):
        book_link(f"https://archiveofourown.org/{path}", SCRAPER)


def test_links_to_other_sites_stay_as_they_are():
    assert book_link("https://funs.me/book/1.html?x=1", SCRAPER).address == "https://funs.me/book/1.html?x=1"
    assert book_link("https://unknown.example/works/1", SCRAPER).kind is WorkKind.WEB_SERIAL


def test_what_the_page_says_about_the_story():
    info = asyncio.run(site().work_info(f"{STORY}/chapters/102"))
    assert (info.title, info.author, info.language, info.cover_url) == ("The Lantern Keeper", "someone", "en", None)


def test_the_first_chapter_and_the_text():
    s = site()
    first = asyncio.run(s.first_chapter_url(STORY))
    page = asyncio.run(s.fetch_chapter(first + "?view_adult=true"))
    assert s.fetcher.asked == [f"{STORY}/navigate?view_adult=true", f"{STORY}/chapters/101?view_adult=true"]
    assert (page.url, page.title, page.next_url) == (f"{STORY}/chapters/101", "Chapter 1: The Lamp", f"{STORY}/chapters/102")
    assert page.text.split("\n") == ["She lit every lamp, and waited.", "“Who’s there?”", "Nobody answered.",
                                     "On the 2nd night it rained.", "An end without a tag."]


def test_a_story_of_one_chapter():
    page = site().parse_chapter(ONE_SHOT, f"{STORY}/chapters/101")
    assert (page.title, page.text, page.next_url) == ("The Lantern Keeper", "It was late.", None)
    drawn = site().parse_chapter(ONE_SHOT.replace("<p>It was late.</p>", '<img src="x.png">'), f"{STORY}/chapters/101")
    assert drawn.text == "This chapter has no text."


@pytest.mark.parametrize("page, words", [(LOGIN, ao3.LOCKED), (UNREVEALED, ao3.HIDDEN), (None, ao3.GONE)])
def test_stories_that_cant_be_had(page, words):
    with pytest.raises(SourceRefused) as e:
        asyncio.run(site({STORY: page} if page else {}).work_info(STORY))
    assert str(e.value) == words


def test_a_site_that_turns_the_app_away_isnt_asked_again():
    s = site()

    async def get(url, referer=None):
        raise TurnedAway(url)
    s.fetcher.get = get
    with pytest.raises(SourceRefused, match="EPUB"):
        asyncio.run(s.work_info(STORY))


def test_a_story_may_contain_those_words():
    text = "This book is only available to registered users, and the rest will be revealed soon."
    assert text in site().parse_chapter(ONE_SHOT.replace("It was late.", text), f"{STORY}/chapters/101").text


@pytest.mark.parametrize("lang, name, code", [(' lang="zh"', "中文-普通话 國語", "zh"), ("", "中文-普通话 國語", "zh"), ("", "English", "en"),
                                              (' lang="pt-BR"', "Português brasileiro", "pt"), ("", "Klingon", None)])
def test_the_language(lang, name, code):
    page = CHAPTER.replace(' lang="en">English', f"{lang}>{name}")
    assert asyncio.run(site({STORY: page}).work_info(STORY)).language == code
