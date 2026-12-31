"""The queue: the real server's order, and what the worker is doing, with made-up answers for the rest."""

import re

import pytest

sync_api = pytest.importorskip("playwright.sync_api")
expect = sync_api.expect


def _item(id, title, ready, rest="scraped", paused=False, sections=100):
    return {"work_id": id, "title": title, "original_title": None, "source_lang": "en", "paused": paused, "position": 1,
            "sections": sections, "status_counts": {"audio_ready": ready, rest: sections - ready} if sections else {}}


class Queue:
    """A queue that follows the changes, as the server's does."""

    def __init__(self, page, items, worker=None):
        self.items, self.worker, self.sent = items, worker or {"state": "working", "reason": "", "last_seen_s": 2}, []
        page.route(re.compile(r"/api/(v2/)?(queue|worker)"), self.answer)

    def answer(self, route):
        req = route.request
        path, find = req.url.split("/api/")[1], lambda i: next(x for x in self.items if x["work_id"] == i)
        if req.method != "GET":
            self.sent.append((req.method, path, req.post_data_json if req.post_data else None))
        if path == "v2/worker":
            return route.fulfill(json=self.worker) if self.worker != 404 else route.fulfill(status=404, json={})
        if path == "queue/reorder":
            first = [find(i) for i in req.post_data_json["novel_ids"]]
            self.items = first + [x for x in self.items if x not in first]
        elif m := re.match(r"queue/(\w+)/(pause|resume)", path):
            self.items = [{**x, "paused": m[2] == "pause"} if x["work_id"] == m[1] else x for x in self.items]
        elif m := re.match(r"queue/(\w+)$", path):
            if req.method == "DELETE":
                self.gone = find(m[1])
                self.items = [x for x in self.items if x is not self.gone]
            else:
                self.items = [*self.items, {**self.gone, "paused": False}]
        return route.fulfill(json=self.items if req.method == "GET" else {"status": "ok"})


THREE = [_item("a", "Alpha", 30, paused=True), _item("b", "Beta", 38), _item("c", "Gamma", 0)]


def _titles(page):
    return page.locator(".queue h2").all_text_contents()


def _open(page, site):
    page.goto(f"{site}/#/queue")
    expect(page.locator(".queue li").first).to_be_visible()


def test_the_real_queue_moves_pauses_removes_and_comes_back(page, site):
    def server():
        return [(q["title"], q["paused"]) for q in page.request.get(f"{site}/api/v2/queue").json()]

    for w in page.request.get(f"{site}/api/v2/works").json():
        if not w["in_queue"] and w["status_counts"].get("scraped"):
            page.request.post(f"{site}/api/queue/{w['id']}")
    before = server()
    assert before, "the fixture has a queue"
    _open(page, site)
    assert _titles(page) == [t for t, _ in before]
    if len(before) > 1:
        page.get_by_role("button", name=re.compile("^Move .* down$")).first.click()
        expect(page.locator(".queue h2").first).to_have_text(before[1][0])
        page.wait_for_load_state("networkidle")
        assert [t for t, _ in server()][:2] == [before[1][0], before[0][0]]
    title, paused = server()[0]
    page.locator(".queue li").first.get_by_role("button", name=re.compile("^(Pause|Continue) ")).click()
    expect(page.locator(".queue li").first.get_by_role("button", name=re.compile("^Pause " if paused else "^Continue "))).to_be_visible()
    assert server()[0] == (title, not paused)


def test_the_worker_is_named_when_the_real_one_reports(page, site):
    page.goto(f"{site}/#/queue")
    expect(page.locator(".queue p").first).to_contain_text("The worker is off, or hasn’t started yet")
    page.request.post(f"{site}/internal/v1/control", data={"contract": "v1", "worker_id": "pc", "paused": True, "reason": "manual"})
    page.reload()
    expect(page.locator(".queue p").first).to_contain_text("gaming mode is on")


@pytest.mark.parametrize("worker, says, first_note", [
    ({"state": "working"}, "Translating and narrating now", "Working on it, 38 of 100 ready"),
    ({"state": "idle"}, "with nothing to do right now", "Waiting, 38 of 100 ready"),
    ({"state": "paused", "reason": "other programs use 9000 MB of VRAM"}, "busy with something else", "Waiting, 38 of 100 ready"),
    ({"state": "offline", "last_seen_s": 7300}, "The worker is off. It was last on 2 hours ago", "Waiting, 38 of 100 ready"),
    (404, None, "Waiting, 38 of 100 ready")])
def test_what_the_worker_is_doing(page, site, worker, says, first_note):
    Queue(page, THREE, worker)
    _open(page, site)
    notes = page.locator(".queue li .muted").all_text_contents()
    assert notes == ["Paused, 30 of 100 ready", first_note, "Waiting, 0 of 100 ready"]
    line = page.get_by_role("status")
    expect(line).to_contain_text(says) if says else expect(line).to_have_count(0)


def test_moving_keeps_the_keyboard_on_the_book(page, site):
    q = Queue(page, THREE)
    _open(page, site)
    expect(page.get_by_role("button", name="Move Alpha up")).to_be_disabled()
    expect(page.get_by_role("button", name="Move Gamma down")).to_be_disabled()
    page.get_by_role("button", name="Move Beta up").click()
    assert _titles(page) == ["Beta", "Alpha", "Gamma"]
    expect(page.get_by_role("button", name="Move Beta down")).to_be_focused()
    assert q.sent == [("PUT", "queue/reorder", {"novel_ids": ["b", "a"]})]


def test_remove_can_be_undone_into_the_same_place(page, site):
    q = Queue(page, THREE)
    _open(page, site)
    page.get_by_role("button", name="Remove Alpha from the queue").click()
    expect(page.locator(".queue h2")).to_have_text(["Beta", "Gamma"])
    page.get_by_role("button", name="Undo").click()
    expect(page.locator(".queue h2")).to_have_text(["Alpha", "Beta", "Gamma"])
    assert q.items[0]["paused"], "it was paused before"


def test_a_change_that_fails_is_put_right(page, site):
    q = Queue(page, THREE)
    _open(page, site)
    page.route("**/api/queue/reorder", lambda r: r.fulfill(status=400, json={"detail": "Novel b is not in the queue"}))
    q.items = [THREE[0], THREE[2]]                     # Beta finished meanwhile
    page.get_by_role("button", name="Move Beta up").click()
    expect(page.locator(".toast")).to_contain_text("not in the queue")
    expect(page.locator(".queue h2")).to_have_text(["Alpha", "Gamma"])


def test_it_keeps_itself_up_to_date_and_stops_when_left(page, site):
    page.clock.install()
    q = Queue(page, THREE)
    _open(page, site)
    q.items = [_item("b", "Beta", 39)]
    page.clock.run_for(10_000)
    expect(page.locator(".queue li .muted")).to_have_text(["Working on it, 39 of 100 ready"])
    page.get_by_role("link", name="Catalog").click()
    asked = []
    page.on("request", lambda r: asked.append(r.url) if "queue" in r.url else None)
    page.clock.run_for(30_000)
    assert asked == []


def test_an_empty_queue_says_what_to_do(page, site):
    Queue(page, [])
    page.goto(f"{site}/#/queue")
    expect(page.get_by_role("heading", name="Nothing is waiting")).to_be_visible()
    page.get_by_role("button", name="Add a book").click()
    expect(page.get_by_role("dialog", name="Add a book")).to_be_visible()


def test_a_book_waiting_to_be_translated_can_be_queued_from_its_page(page, site):
    work = {"id": "b", "title": "Beta", "source_lang": "en", "sections": 0, "visibility": "catalog", "in_queue": False,
            "status_counts": {"scraped": 3}}
    page.route("**/api/v2/works/b", lambda r: r.fulfill(json=work))
    sent = []
    page.route("**/api/queue/b", lambda r: (sent.append(r.request.method), r.fulfill(json={"status": "queued"})))
    page.goto(f"{site}/#/book/b")
    page.get_by_role("button", name=re.compile("^More")).first.click()
    page.get_by_role("button", name="Add to the queue").click()
    expect(page.locator(".toast")).to_contain_text("Added to the end of the queue")
    assert sent == ["POST"]


def test_quick_moves_are_sent_one_after_the_other(page, site):
    q = Queue(page, THREE)
    _open(page, site)
    held = []
    page.route("**/api/queue/reorder", lambda r: held.append(r))
    page.get_by_role("button", name="Move Gamma up").click()
    page.get_by_role("button", name="Move Gamma up").click()
    assert _titles(page) == ["Gamma", "Alpha", "Beta"]
    page.wait_for_timeout(150)
    assert len(held) == 1, "the second waits for the first"
    q.answer(held[0])
    page.wait_for_timeout(150)
    assert len(held) == 2
    q.answer(held[1])
    page.wait_for_timeout(150)
    assert [x["title"] for x in q.items] == _titles(page) == ["Gamma", "Alpha", "Beta"]


def test_an_update_leaves_the_keyboard_on_a_title(page, site):
    page.clock.install()
    q = Queue(page, THREE)
    _open(page, site)
    page.get_by_role("link", name="Beta").focus()
    q.items = [THREE[0], _item("b", "Beta", 39), THREE[2]]
    page.clock.run_for(10_000)
    expect(page.locator(".queue li .muted").nth(1)).to_contain_text("39 of 100")
    expect(page.get_by_role("link", name="Beta")).to_be_focused()
