"""A made-up long novel for the browser tests: 2,384 chapters whose numbers skip a few, as real
sites do, answered page by page. Its audio is silence of a real length, so playback really runs.
The audio comes from the test server (conftest) as a file, in parts, like
the real one, so seeking behaves as it does there."""

import io
import json
import re
import wave
from urllib.parse import parse_qs, urlparse

WORK, TOTAL, READY = "say", 2384, 1310
GAPS = (500, 1200, 2000)      # numbers the site skipped
STATUS = {1130: "error", 1131: "scraped"}
CHAPTER_S = 1696


def number(ordinal):
    n = ordinal
    for gap in GAPS:
        n += n >= gap
    return n


def section(ordinal, audio_s=CHAPTER_S):
    status = STATUS.get(ordinal, "audio_ready" if ordinal <= READY else "scraped")
    render = {"duration_s": CHAPTER_S, "audio_url": f"/silence/{audio_s}.wav?{ordinal}", "alignment": "none"}
    return {"id": f"s{ordinal}", "work_id": WORK, "ordinal": ordinal, "number": number(ordinal), "title": "第一章",
            "title_translated": f"Chapter {number(ordinal)}: Lantern {ordinal}", "status": status,
            "render": render if status == "audio_ready" else None, "stages": {}}


VOICES = {"current_voice": "af_bella", "voices": [
    {"id": "af_bella", "name": "Bella", "full_name": "Bella", "language": "American English", "accent": "American", "gender": "Female", "grade": "A"},
    {"id": "bm_george", "name": "George", "full_name": "George", "language": "British English", "accent": "British", "gender": "Male", "grade": "C"},
    {"id": "pm_santa", "name": "Santa", "full_name": "Santa (Brazilian Portuguese)", "language": "Brazilian Portuguese", "accent": "Brazilian Portuguese", "gender": "Male", "grade": "-"},
    {"id": "ef_dora", "name": "Dora", "full_name": "Dora (Spanish)", "language": "Spanish", "accent": "Spanish", "gender": "Female", "grade": "-"},
    {"id": "em_santa", "name": "Santa", "full_name": "Santa (Spanish)", "language": "Spanish", "accent": "Spanish", "gender": "Male", "grade": "-"}]}
SENTENCE_S = 8


def text(timed=True):
    """A chapter of three-sentence paragraphs, eight seconds a sentence."""
    def one(i):
        words = f"Sentence {i} is about the lantern, which was lit again and carried a little further along the lane."
        return {"text": words, "start_s": i * SENTENCE_S if timed else None, "end_s": (i + 1) * SENTENCE_S if timed else None}
    return {"section_id": "x", "lang": "en", "timed": timed, "paragraphs": [
        {"block_id": f"b{p}", "sentences": [one(p * 3 + k) for k in range(3)]} for p in range(CHAPTER_S // SENTENCE_S // 3)]}


def until(page, script, tries=100):
    """Waits for an async script to answer true. Playwright's wait_for_function doesn't wait for a
    promise: it takes the promise itself for a yes."""
    for _ in range(tries):
        if page.evaluate(script):
            return
        page.wait_for_timeout(50)
    raise AssertionError(f"never true: {script}")


def silence(seconds):
    out = io.BytesIO()
    with wave.open(out, "wb") as w:
        w.setnchannels(1), w.setsampwidth(1), w.setframerate(8000)
        w.writeframes(b"\x80" * int(8000 * seconds))
    return out.getvalue()


class Server:
    """Answers /api for one book and remembers what was sent."""

    def __init__(self, page, at=1126, position=848, audio_s=CHAPTER_S, speed=2.0, offset=0):
        self.offset = offset    # the book was added from a later chapter
        self.sent, self.read, self.audio_s, self.tags = [], [1, 2], audio_s, ["urban"]
        self.catalog_tags = ["chinese"]
        self.timed, self.left_out = True, None
        self.hidden = 0    # how many chapters at the start a list without the skipped ones leaves out
        self.removed, self.suggested = set(), set()          # ordinals
        self.work = {}      # what is different about the book in this test
        self.ready, self.held, self.hold = {}, [], None      # ordinal -> status; answers held back, and for which paths
        self.progress = at and {"section_id": f"s{at}", "number": number(at), "shown_number": number(at) + self.offset, "numbered": True, "position_s": position, "speed": speed,
                                "block_id": None, "updated_at": "2026-12-30"}
        page.route(re.compile(r"/api/"), self.answer)

    def writes(self, part):
        return [body for method, path, body in self.sent if part in path and method != "GET"]

    def answer(self, route):
        req = route.request
        self.sent.append((req.method, urlparse(req.url).path, json.loads(req.post_data) if req.post_data else None))
        if self.hold and re.search(self.hold, req.url):
            self.held.append(route)
            return None
        return self.reply(route)

    def release(self):
        """Answer what was held back, in order."""
        self.hold = None
        while self.held:
            self.reply(self.held.pop(0))

    def section(self, ordinal):
        s = section(ordinal, self.audio_s)
        s |= {"shown_number": s["number"] + self.offset, "numbered": True, "removed": ordinal in self.removed, "title_translated": s["title_translated"].replace(str(s["number"]), str(s["number"] + self.offset), 1)}
        return s if ordinal not in self.ready else {**section(1, self.audio_s), **{
            k: s[k] for k in ("id", "ordinal", "number", "shown_number", "numbered", "title_translated")}, "status": "audio_ready"}

    def reply(self, route):
        req, url = route.request, urlparse(route.request.url)
        path = url.path
        body = json.loads(req.post_data) if req.post_data else None
        counts = {"audio_ready": READY - len(STATUS) + len(self.ready), "scraped": TOTAL - READY + len(STATUS) - len(self.ready)}
        work = {"id": WORK, "title": "Strongest Abandoned Young Master", "original_title": "最強棄少", "source_lang": "zh",
                "target_lang": "en", "kind": "web_serial", "added_by_me": True,
                "sources": [{"source": "books.example", "url": "https://books.example/say", "page_url": "https://www.books.example/say/?from=list"}],
                "sections": TOTAL - len(self.removed), "last_number": number(TOTAL) + self.offset, "status_counts": counts, "visibility": "catalog", "acquire_state": "done"}
        work |= self.work
        entry = {"work_id": WORK, **{k: work[k] for k in ("title", "original_title", "source_lang", "acquire_state", "visibility")}, "added_at": "2026-11-01", "tags": self.tags, "catalog_tags": self.catalog_tags, "preset_hash": None,
                 "progress": self.progress, "sections": work["sections"], "last_number": work["last_number"], "status_counts": work["status_counts"]}
        if path.endswith("/place"):
            n = int(parse_qs(url.query)["number"][0]) - self.offset
            return route.fulfill(json={"offset": next((o - 1 for o in range(1, TOTAL + 1) if number(o) >= n), TOTAL - 1)})
        if path.endswith("/names"):
            asked = map(int, parse_qs(url.query).get("number", []))
            return route.fulfill(json=[{"number": n, "shown_number": n + self.offset, "numbered": True, "ordinal": n, "title": None, "title_translated": None} for n in asked])
        if path.endswith("/sections"):
            q = parse_qs(url.query)
            offset, limit = int(q["offset"][0]), int(q["limit"][0])
            out = self.hidden if q.get("skipped") == ["false"] else 0
            there = [o for o in range(out + 1, TOTAL + 1) if o not in self.removed]
            found = [self.section(o) for o in there[offset:offset + limit]]
            return route.fulfill(json={"work_id": WORK, "total": len(there), "offset": offset, "limit": limit, "sections": found})
        if m := re.search(r"/sections/s(\d+)$", path):
            return route.fulfill(json=self.section(int(m[1])))
        if path.endswith("/removed"):
            if req.method == "PATCH":
                gone, kept = ({int(x[1:]) for x in body.get(k, [])} for k in ("remove", "keep"))
                self.removed, self.suggested = (self.removed | gone) - kept, self.suggested - gone - kept
            return route.fulfill(json={k: [{**self.section(o), "section_id": f"s{o}", "duration_s": 40} for o in sorted(which)]
                                       for k, which in (("removed", self.removed), ("suggested", self.suggested))})
        if path.endswith("/catalog/tags"):
            return route.fulfill(json=[{"tag": "urban", "works": 1, "shared": False}])
        if path.endswith("/tags") and req.method == "PATCH":
            self.catalog_tags = [t for t in self.catalog_tags if t not in body.get("remove", [])] + body.get("add", [])
            return route.fulfill(json={"catalog_tags": self.catalog_tags})
        if path.endswith("/tags"):
            self.tags = body["tags"]
            return route.fulfill(json={**entry, "tags": self.tags})
        if path == "/api/v2/library":
            return route.fulfill(json=[entry])
        if path == "/api/v2/catalog":
            return route.fulfill(json={"total": 1, "offset": 0, "limit": 500, "works": [work]})
        if path == f"/api/v2/works/{WORK}":
            return route.fulfill(json={**work, "entry": entry})
        if path.endswith("/text"):
            return route.fulfill(json={**text(self.timed), "left_out": self.left_out})
        if path == "/api/v2/queue":
            item = {**work, "work_id": WORK, "position": 1, "paused": False, "to_do": 0, "soon": 0, "for_others": False, "ahead": None}
            return route.fulfill(json=[{**item, "status_counts": {"scraped": TOTAL}, "to_do": TOTAL}, item, {**item, "paused": True}])
        if path == "/api/worker":
            return route.fulfill(json={"contract": "v1", "gaming": "auto", "workers": []})
        if path == "/api/settings/voices":
            return route.fulfill(json=VOICES)
        if path.endswith("/guesses"):
            return route.fulfill(json={"work_id": WORK, "total": 60, "guesses": [
                {"source": "裂天之痕", "times": 13, "chapters": 4, "context": "只見裂天之痕的虛影浮現在劍身之上", "english": "the shadow of the Crack Heaven Trace appeared"}]})
        if path.endswith("/notes") or "/replacements/" in path:
            return route.fulfill(json=[])
        if path == "/api/me":
            return route.fulfill(json={"settings": {"playback_speed": 2.0}, "listened": {WORK: self.read}})
        return route.fulfill(json={})
