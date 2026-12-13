"""Site aliases from config (the production server's: funs.me <- fun8.us; ttkan.co <- tw.ttkan.co,
cn.ttkan.co, wa01.com): each one reaches the right site module, as the old scraper's lookup does,
and ttkan.co's ``use_browser`` becomes the ``needs_browser`` capability."""

import pytest
import yaml

from readaloud.adapters.sources.registry import site_key, source_for
from readaloud.adapters.sources.sites.funs_me import FunsMe
from readaloud.adapters.sources.sites.ttkan import Ttkan
from readaloud.base.config import ScraperSettings
from readaloud.base.config.loader import PROJECT_ROOT

SCRAPER = ScraperSettings(**yaml.safe_load((PROJECT_ROOT / "config.yaml.example").read_text(encoding="utf-8"))["scraper"])

CASES = [
    ("https://fun8.us/mtext/1286/23930002.html", "funs.me", FunsMe),
    ("https://www.fun8.us/book/1286.html", "funs.me", FunsMe),
    ("https://tw.ttkan.co/novel/pagea/some-novel_1.html", "ttkan.co", Ttkan),
    ("https://cn.ttkan.co/novel/chapters/some-novel", "ttkan.co", Ttkan),
    ("https://wa01.com/novel/pagea/some-novel_1.html", "ttkan.co", Ttkan),
    ("https://www.wa01.com/novel/chapters/some-novel", "ttkan.co", Ttkan),
]


def test_the_example_config_carries_the_production_aliases():
    assert SCRAPER.sites["funs.me"].aliases == ["fun8.us"]
    assert SCRAPER.sites["ttkan.co"].aliases == ["tw.ttkan.co", "cn.ttkan.co", "wa01.com"]
    assert SCRAPER.sites["ttkan.co"].use_browser is True


@pytest.mark.parametrize("url, key, cls", CASES)
def test_each_alias_reaches_its_site_module(url, key, cls):
    assert site_key(url, SCRAPER) == key
    src = source_for(url, SCRAPER, fetcher=object())
    assert type(src) is cls and src.matches(url)
    assert src.capabilities.needs_browser is (key == "ttkan.co")


@pytest.mark.parametrize("url, key, cls", CASES)
def test_the_old_scraper_agrees(url, key, cls):
    from app.config import SiteProfile as OldProfile
    from app.pipeline import scraper as old
    raw = yaml.safe_load((PROJECT_ROOT / "config.yaml.example").read_text(encoding="utf-8"))["scraper"]["sites"]
    sites = {k: OldProfile(**v) for k, v in raw.items()}
    old_settings = type("S", (), {"sites": sites})()
    import app.config
    real = app.config.settings.scraper
    try:
        app.config.settings.scraper = type(real)(**{**real.model_dump(exclude={"sites"}), "sites": sites})
        assert old.get_site_profile(url)[0] == key
    finally:
        app.config.settings.scraper = real
    assert old_settings.sites[key].aliases == SCRAPER.sites[key].aliases


def test_an_unknown_domain_is_still_unsupported():
    from readaloud.adapters.sources.registry import UnsupportedSite
    with pytest.raises(UnsupportedSite):
        site_key("https://ttkan.example.org/x", SCRAPER)
