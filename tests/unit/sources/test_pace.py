"""Asking a site slowly, and leaving it alone when it says so."""

import asyncio

import httpx
import pytest

from readaloud.adapters.sources.fetch import HttpFetcher, PageGone, TurnedAway
from readaloud.adapters.sources.pace import Pace, asked_to_wait, pace_of
from readaloud.core.ports.source import SiteBusy


class Time:
    def __init__(self):
        self.now, self.slept = 0.0, []

    def __call__(self):
        return self.now

    async def sleep(self, s):
        self.slept.append(s)
        self.now += s


def test_requests_keep_their_distance():
    t = Time()
    pace = Pace(5, clock=t, sleep=t.sleep)

    async def go():
        await pace.turn()
        t.now += 2                       # the page took two seconds
        await pace.turn()
        t.now += 60
        await pace.turn()
    asyncio.run(go())
    assert t.slept == [3]


def test_one_pace_per_site():
    assert pace_of("a.example", 5) is pace_of("a.example", 5) is not pace_of("b.example", None)


@pytest.mark.parametrize("header, seconds", [("300", 300), ("5", 60), (None, 60), ("Fri, 01 Jan 2027 10:00:00 GMT", 60), ("999999", 3600)])
def test_how_long_a_site_wants_to_be_left_alone(header, seconds):
    assert asked_to_wait(header) == seconds


def test_a_busy_site_isnt_asked_again_until_then():
    t, asked = Time(), []

    def answer(request):
        asked.append(str(request.url))
        return httpx.Response(429, headers={"Retry-After": "120"}) if len(asked) == 1 else httpx.Response(200, text="fine")

    async def go():
        f = HttpFetcher("test", pace=Pace(clock=t, sleep=t.sleep))
        f.client = httpx.AsyncClient(transport=httpx.MockTransport(answer))
        for first in (True, False):
            with pytest.raises(SiteBusy) as e:
                await f.get("https://a.example/1")
            assert e.value.retry_after_s == 120 and e.value.asked is first
        assert len(asked) == 1
        t.now += 120
        assert await f.get("https://a.example/1") == "fine"
        for status, error in ((404, PageGone), (403, TurnedAway)):
            f.client = httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(status)))
            with pytest.raises(error):
                await f.get("https://a.example/2")
    asyncio.run(go())


def test_a_site_that_doesnt_answer_is_busy():
    def answer(request):
        raise httpx.ReadTimeout("")

    async def go():
        f = HttpFetcher("test", pace=Pace())
        f.client = httpx.AsyncClient(transport=httpx.MockTransport(answer))
        with pytest.raises(SiteBusy, match="no answer"):
            await f.get("https://a.example/1")
    asyncio.run(go())
