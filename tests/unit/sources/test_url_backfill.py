"""Filling in missing chapter URLs from a site's chapter list: the matching rule (core), the
funs.me list parsing (synthetic pages, no novel text), and migration 0006 on a small database."""

import asyncio
import sqlite3

import pytest

from readaloud.adapters.persistence.sqlite.migrator import MigrationFailed, migrate
from readaloud.adapters.persistence.sqlite.url_backfill import backfill_source_urls
from readaloud.adapters.sources.sites.funs_me import FunsMe
from readaloud.base.config import ScraperSettings, SiteProfile
from readaloud.core.ports.source import TocEntry
from readaloud.core.sources.url_backfill import SectionRef, plan_backfill, titles_agree

BOOK = "https://funs.me/book/7.html"


def toc(n, start_title=0):
    """Entry 0 is a prologue; entry i is chapter i (as on funs.me)."""
    return [TocEntry(f"https://funs.me/mtext/7/{700000 + i:07d}.html", "Prologue" if i == 0 else f"Ch {i} t{i}")
            for i in range(n)]


def sec(n, url=True, title=None):
    return SectionRef(f"s{n}", n, title, f"https://funs.me/mtext/7/{700000 + n:07d}.html" if url else None)


def test_missing_run_is_filled_from_the_offset_of_known_neighbours():
    sections = [sec(n) for n in range(1, 11)] + [sec(n, url=False) for n in range(11, 21)]
    plan = plan_backfill(sections, toc(21))
    assert plan.anchors == 10 and plan.offsets == [0]
    assert [(n, url[-12:]) for _, n, url, _ in plan.filled][:2] == [(11, "0700011.html"), (12, "0700012.html")]
    assert len(plan.filled) == 10 and not plan.unmatched


def test_gap_between_known_chapters_uses_the_anchor_below_and_checks_the_one_above():
    # chapter 5 missing between known 4 and 6: both agree on the offset
    sections = [sec(n) for n in (1, 2, 3, 4, 6, 7)] + [sec(5, url=False)]
    plan = plan_backfill(sections, toc(8))
    assert [n for _, n, _, _ in plan.filled] == [5]


def test_alias_host_matches_by_path():
    sections = [SectionRef("s1", 1, None, "https://fun8.us/mtext/7/0700001.html"), sec(2, url=False)]
    assert [n for _, n, _, _ in plan_backfill(sections, toc(3)).filled] == [2]


def test_unmatched_reasons():
    # no anchors at all
    p = plan_backfill([sec(1, url=False)], toc(3))
    assert not p.filled and "no chapter" in p.unmatched[0][2]
    # neighbours disagree: an extra list entry sits between known 2 and known 4
    sections = [sec(1), sec(2), sec(3, url=False), SectionRef("s4", 4, None, toc(6)[4].url)]
    entries = toc(3) + [TocEntry("https://funs.me/mtext/7/extra.html", "Note")] + toc(6)[3:]
    p = plan_backfill(sections, entries)
    assert not p.filled and "disagree" in p.unmatched[0][2]
    # past the end of the list
    p = plan_backfill([sec(1), sec(5, url=False)], toc(3))
    assert "outside the list" in p.unmatched[0][2]
    # title contradicts the entry
    p = plan_backfill([sec(1), sec(2, url=False, title="Something else entirely")], toc(3))
    assert "differs" in p.unmatched[0][2]


def test_titles_agree_with_truncated_or_missing_titles():
    assert titles_agree("Untitled", "anything")
    assert titles_agree(None, "anything")
    assert titles_agree("第四十五章 誰滾（第三更求推薦", "第四十五章 誰滾（第三更求推薦票）")   # old scraper cut it short
    assert not titles_agree("第一章 甲", "第二章 乙")


BOOK_PAGE = """<html><body><table>
<tr><td><a href=/text/7/0700000.html>Prologue</a></td><td><a href=/text/7/0700001.html>Ch 1 t1</a></td></tr>
<tr><td colspan=3><input type=button value=顯示完整章節列表 onClick=location.href='/book/showall.html'></td></tr>
</table><a href="1106.html">another book</a></body></html>"""
FULL_PAGE = "<html><body>" + "".join(f"<a href=/text/7/{700000 + i:07d}.html>{'Prologue' if i == 0 else f'Ch {i} t{i}'}</a>"
                                     for i in range(5)) + "</body></html>"


class PagesFetcher:
    def __init__(self, pages):
        self.pages, self.got = pages, []

    async def get(self, url, referer=None):
        self.got.append((url, referer) if referer else url)
        return self.pages[url]

    async def close(self):
        pass


def funs(fetcher=None):
    return FunsMe(SiteProfile(content_selector="#ChSize"), ScraperSettings(request_delay_seconds=0), fetcher=fetcher)


def test_funs_me_follows_the_full_list_button_and_keeps_the_works_host():
    f = PagesFetcher({BOOK: BOOK_PAGE, "https://funs.me/book/showall.html": FULL_PAGE})
    entries = asyncio.run(funs(f).table_of_contents(BOOK))
    assert f.got == [BOOK, ("https://funs.me/book/showall.html", BOOK)]     # same session, book as referrer
    assert len(entries) == 5 and entries[0].title == "Prologue"
    assert entries[3] == TocEntry("https://funs.me/mtext/7/0700003.html", "Ch 3 t3")   # /text/ -> /mtext/


def test_funs_me_without_a_full_list_button_uses_the_book_page():
    f = PagesFetcher({BOOK: FULL_PAGE})
    assert len(asyncio.run(funs(f).table_of_contents(BOOK))) == 5 and f.got == [BOOK]


# ---------------- migration 0006 ----------------
def _db(tmp_path):
    db = tmp_path / "a.db"
    migrate(db, now="2026-01-01 00:00:00", target=5)
    con = sqlite3.connect(db)
    with con:
        con.execute("INSERT INTO works (id, title, source_lang, target_lang, kind, acquire_state, created_at, updated_at) "
                    "VALUES ('w1', 'Book', 'zh', 'en', 'web_serial', 'done', 'x', 'x')")
        con.execute("INSERT INTO work_sources (work_id, source, identity, added_url) VALUES ('w1', 'funs.me', ?, ?)",
                    (BOOK, BOOK))
        for n in range(1, 7):
            url = f"https://funs.me/mtext/7/{700000 + n:07d}.html" if n <= 3 else None
            con.execute("INSERT INTO sections (id, work_id, ordinal, number, source_ref, created_at) "
                        "VALUES (?, 'w1', ?, ?, ?, 'x')", (f"s{n}", n, n, url))
    con.close()
    return db


def _urls(db):
    con = sqlite3.connect(db)
    out = dict(con.execute("SELECT number, source_ref FROM sections ORDER BY number").fetchall())
    con.close()
    return out


def test_0006_refuses_without_a_lookup_and_fills_with_one(tmp_path):
    db = _db(tmp_path)
    with pytest.raises(MigrationFailed, match="toc_lookup"):
        migrate(db, now="2026-01-02 00:00:00")
    assert _urls(db)[4] is None                                  # rolled back, not recorded as applied
    calls = []
    report = migrate(db, now="2026-01-02 00:00:00", options={"toc_lookup": lambda u: calls.append(u) or toc(6)})
    assert calls == [BOOK]
    assert report["url_backfill"]["total_filled"] == 2 and report["url_backfill"]["total_unmatched"] == 1
    urls = _urls(db)
    assert urls[4].endswith("0700004.html") and urls[5].endswith("0700005.html") and urls[6] is None
    w = report["url_backfill"]["works"]["w1"]
    assert w["unmatched_list"][0]["number"] == 6 and "outside" in w["unmatched_list"][0]["reason"]


def test_0006_skip_option_and_unreachable_site(tmp_path):
    db = _db(tmp_path)
    r = migrate(db, now="2026-01-02 00:00:00", dry_run=True, options={"skip_url_backfill": True})
    assert "skipped" in r["url_backfill"]

    def down(url):
        raise ConnectionError("site down")

    r = migrate(db, now="2026-01-02 00:00:00", options={"toc_lookup": down})
    assert r["url_backfill"]["works"]["w1"]["error"].startswith("ConnectionError")
    assert _urls(db)[4] is None
    # the CLI step repeats it later
    con = sqlite3.connect(db, isolation_level=None)
    rep = backfill_source_urls(con, lambda u: toc(6))
    con.close()
    assert rep["total_filled"] == 2


def test_0006_does_nothing_on_a_database_with_every_url(tmp_path):
    db = tmp_path / "b.db"
    r = migrate(db, now="2026-01-01 00:00:00")
    assert "skipped" in r["url_backfill"]
