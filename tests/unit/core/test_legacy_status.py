import pytest

from readaloud.core.legacy.status import SectionFacts, WorkFacts, chapter_status, novel_status, queue_status
from readaloud.core.sources.identity import canonical_url, source_of


def F(**kw):
    base = dict(active_stage=None, has_failed_job=False, has_render=False, translate_state=None, acquired=True)
    return SectionFacts(**{**base, **kw})


@pytest.mark.parametrize("facts, expected", [
    (F(), "scraped"),
    (F(acquired=False), "pending"),
    (F(translate_state="done"), "translated"),
    (F(translate_state="skipped"), "translated"),       # already English: waiting for audio
    (F(translate_state="done", has_render=True), "audio_ready"),
    (F(has_failed_job=True, translate_state="failed"), "error"),
    (F(has_failed_job=True, has_render=True), "error"),                  # re-TTS failed: old kept audio, said error
    (F(active_stage="translate", has_render=True), "scraped"),           # retried audio_ready chapter
    (F(active_stage="render", translate_state="done", has_render=True), "translated"),  # reprocess-tts
    (F(active_stage="render", has_failed_job=True), "translated"),
])
def test_chapter_status(facts, expected):
    assert chapter_status(facts) == expected


def W(**kw):
    base = dict(queued=False, paused=False, activity=None, acquire_failed=False, has_audio=False)
    return WorkFacts(**{**base, **kw})


@pytest.mark.parametrize("facts, status, qstatus", [
    (W(queued=True, has_audio=True), "pending", "queued"),               # never 'completed' while queued
    (W(queued=True, activity="active"), "processing", "active"),
    (W(queued=True, paused=True, has_audio=True), "pending", "paused"),
    (W(queued=True, activity="scraping"), "pending", "scraping"),
    (W(has_audio=True), "completed", None),
    (W(), "pending", None),
    (W(acquire_failed=True, has_audio=True), "failed", None),
])
def test_novel_and_queue_status(facts, status, qstatus):
    assert novel_status(facts) == status
    assert queue_status(facts) == qstatus


def test_canonical_url():
    assert canonical_url("https://www.funs.me/book/1978.html?from=x#top") == "https://funs.me/book/1978.html"
    assert canonical_url("http://FUNS.me/book/1978.html") == "https://funs.me/book/1978.html"
    assert canonical_url("https://www.ttkan.co/novel/chapters/abc/") == "https://ttkan.co/novel/chapters/abc"
    assert source_of("https://www.dxmwx.org/book/1.html") == "dxmwx.org"
