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
    assert _titles(page) == sorted((t for t, _ in before), key=dict(before).get), "the paused ones are last"
    if page.locator("summary").count():
        page.locator("summary").first.click()
        page.get_by_role("button", name=re.compile("^Continue ")).first.click()
        expect(page.locator("summary")).to_have_count(0)
    todo = _titles(page)
    assert len(todo) > 1, "the fixture has two books to do"
    page.get_by_role("button", name=re.compile("^Move .* down$")).first.click()
    expect(page.locator(".queue h2").first).to_have_text(todo[1])
    page.wait_for_load_state("networkidle")
    assert [t for t, _ in server()][:2] == [todo[1], todo[0]]
    page.get_by_role("button", name=f"Pause {todo[1]}").click()
    expect(page.locator("summary", has_text="Paused")).to_be_visible()
    assert (todo[1], True) in server()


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
    assert notes == [first_note, "Waiting, 0 of 100 ready", "Paused, 30 of 100 ready"]
    line = page.get_by_role("status")
    expect(line).to_contain_text(says) if says else expect(line).to_have_count(0)


def test_files_are_finished_and_novels_wait_for_new_chapters(page, site):
    scan = {**_item("c", "Paper", 0, sections=0), "kind": "upload_pdf", "acquire_state": "pending"}
    Queue(page, [{**_item("a", "Book", 5, sections=5), "kind": "upload_epub"}, {**_item("b", "Novel", 5, sections=5), "kind": "web_serial"},
                 {**_item("f", "Odd", 4, rest="failed", sections=5), "kind": "upload_pdf"},
                 {**scan, "reading": {"done": 2, "of": 12}}, {**scan, "title": "Smudge", "work_id": "d", "acquire_state": "failed"}])
    _open(page, site)
    expect(page.locator(".queue li .muted")).to_have_text([
        "Reading the scan: page 3 of 12", "Finished, 5 of 5 ready", "Waiting for new chapters, 5 of 5 ready",
        "Some chapters failed, 4 of 5 ready", "Couldn’t read this scan"])


def test_moving_keeps_the_keyboard_on_the_book(page, site):
    q = Queue(page, THREE)
    _open(page, site)
    expect(page.get_by_role("button", name="Move Beta up")).to_be_disabled()
    expect(page.get_by_role("button", name="Move Gamma down")).to_be_disabled()
    page.get_by_role("button", name="Move Gamma up").click()
    assert _titles(page) == ["Gamma", "Beta", "Alpha"]
    expect(page.get_by_role("button", name="Move Gamma down")).to_be_focused()
    assert q.sent == [("PUT", "queue/reorder", {"novel_ids": ["c", "b"]})]


def test_remove_can_be_undone_into_the_same_place(page, site):
    q = Queue(page, THREE)
    _open(page, site)
    page.locator("summary").click()
    page.get_by_role("button", name="Remove Alpha from the queue").click()
    expect(page.locator(".queue h2")).to_have_text(["Beta", "Gamma"])
    page.get_by_role("button", name="Undo").click()
    expect(page.locator(".queue h2")).to_have_text(["Beta", "Gamma", "Alpha"])
    page.wait_for_load_state("networkidle")
    assert q.items[0] == THREE[0], "first in the queue and paused, as before"


def test_a_change_that_fails_is_put_right(page, site):
    q = Queue(page, THREE)
    _open(page, site)
    page.route("**/api/queue/reorder", lambda r: r.fulfill(status=400, json={"detail": "Novel b is not in the queue"}))
    q.items = [THREE[0], THREE[2]]                     # Beta finished meanwhile
    page.get_by_role("button", name="Move Gamma up").click()
    expect(page.locator(".toast")).to_contain_text("not in the queue")
    expect(page.locator(".queue h2")).to_have_text(["Gamma", "Alpha"])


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
    work = {"id": "b", "title": "Beta", "source_lang": "zh", "target_lang": "en", "kind": "web_serial", "sections": 0, "visibility": "catalog", "in_queue": False,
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
    q = Queue(page, MANY[:3])
    _open(page, site)
    held = []
    page.route("**/api/queue/reorder", lambda r: held.append(r))
    page.get_by_role("button", name="Move Book 3 up").click()
    page.get_by_role("button", name="Move Book 3 up").click()
    assert _titles(page) == _names(3, 1, 2)
    page.wait_for_timeout(150)
    assert len(held) == 1, "the second waits for the first"
    q.answer(held[0])
    page.wait_for_timeout(150)
    assert len(held) == 2
    q.answer(held[1])
    page.wait_for_timeout(150)
    assert [x["title"] for x in q.items] == _titles(page) == _names(3, 1, 2)


def test_an_update_leaves_the_keyboard_on_a_title(page, site):
    page.clock.install()
    q = Queue(page, THREE)
    _open(page, site)
    page.get_by_role("link", name="Beta").focus()
    q.items = [THREE[0], _item("b", "Beta", 39), THREE[2]]
    page.clock.run_for(10_000)
    expect(page.locator(".queue li .muted").first).to_contain_text("39 of 100")
    expect(page.get_by_role("link", name="Beta")).to_be_focused()


MANY = [_item(f"b{n}", f"Book {n}", n) for n in range(1, 31)]


def _names(*numbers):
    return [f"Book {n}" for n in numbers]


class Finger:
    """Real touch events, so the browser may take them for scrolling, as on a phone."""

    def __init__(self, page):
        self.cdp, self.page = page.context.new_cdp_session(page), page

    def _send(self, kind, *at):
        self.cdp.send("Input.dispatchTouchEvent", {"type": kind, "touchPoints": [{"x": at[0], "y": at[1]}] if at else []})

    def down(self, x, y):
        self.x, self.y = x, y
        self._send("touchStart", x, y)

    def to(self, y, steps=8):
        for i in range(1, steps + 1):
            self._send("touchMove", self.x, self.y + (y - self.y) * i / steps)
            self.page.wait_for_timeout(16)
        self.y = y

    def up(self):
        self._send("touchEnd")


@pytest.fixture
def phone(browser):
    context = browser.new_context(viewport={"width": 390, "height": 844}, has_touch=True, is_mobile=True)
    p = context.new_page()
    p.set_default_timeout(5000)
    errors = []
    p.on("pageerror", lambda e: errors.append(str(e)))
    yield p
    context.close()
    assert not errors


def _handle(page, title):
    box = page.locator(".queue li", has=page.get_by_role("heading", name=title, exact=True)).locator(".drag-handle").bounding_box()
    return box["x"] + box["width"] / 2, box["y"] + box["height"] / 2


def _scrolled(page):
    return page.evaluate("document.querySelector('main.queue').scrollTop")


def test_a_finger_drags_a_book_to_another_place(phone, site):
    q = Queue(phone, MANY[:5])
    _open(phone, site)
    finger = Finger(phone)
    (x, y), (_, third) = _handle(phone, "Book 1"), _handle(phone, "Book 3")
    finger.down(x, y)
    finger.to(third)
    assert _titles(phone) == _names(1, 2, 3, 4, 5) and not q.sent, "nothing changes until it is let go"
    finger.up()
    expect(phone.locator(".queue h2")).to_have_text(_names(2, 3, 1, 4, 5))
    phone.wait_for_timeout(200)
    assert q.sent == [("PUT", "queue/reorder", {"novel_ids": ["b2", "b3", "b1"]})]
    assert phone.locator("li[style*=translate]").count() == 0


def test_dragging_to_the_edge_scrolls_a_long_queue_both_ways(phone, site):
    q = Queue(phone, MANY)
    _open(phone, site)
    finger = Finger(phone)
    x, y = _handle(phone, "Book 2")
    finger.down(x, y)
    finger.to(765)
    end = "(() => { const m = document.querySelector('main.queue'); return m.scrollTop + m.clientHeight >= m.scrollHeight - 1; })()"
    phone.wait_for_function(end, timeout=15000)
    finger.up()
    expect(phone.locator(".queue h2").last).to_have_text("Book 2")
    x, y = _handle(phone, "Book 2")
    finger.down(x, y)
    finger.to(5)
    phone.wait_for_function("document.querySelector('main.queue').scrollTop === 0", timeout=15000)
    finger.up()
    expect(phone.locator(".queue h2").first).to_have_text("Book 2")
    phone.wait_for_timeout(200)
    assert [i["title"] for i in q.items] == _names(2, 1, *range(3, 31))


def test_a_finger_beside_the_handle_scrolls_the_page(phone, site):
    q = Queue(phone, MANY)
    _open(phone, site)
    finger = Finger(phone)
    finger.down(150, 600)
    finger.to(200)
    finger.up()
    phone.wait_for_timeout(300)
    assert _scrolled(phone) > 100 and not q.sent and _titles(phone) == _names(*range(1, 31))


def test_a_mouse_drags_escape_cancels_and_updates_wait(page, site):
    page.clock.install()
    q = Queue(page, MANY[:4])
    _open(page, site)
    (x, y), (_, first) = _handle(page, "Book 3"), _handle(page, "Book 1")
    page.mouse.move(x, y)
    page.mouse.down()
    page.mouse.move(x, first - 20, steps=5)
    q.items = [_item("b1", "Book 1", 77), *MANY[1:4]]
    page.clock.run_for(10_100)
    expect(page.locator(".queue .dragged h2")).to_have_text("Book 3")            # an update would have drawn new rows
    page.keyboard.press("Escape")
    expect(page.locator(".queue li .muted").first).to_contain_text("77 of 100")
    page.mouse.up()
    assert _titles(page) == _names(1, 2, 3, 4) and not q.sent
    page.mouse.move(x, y)
    page.mouse.down()
    page.mouse.move(x, first - 20, steps=5)
    page.clock.run_for(100)
    page.mouse.up()
    expect(page.locator(".queue h2")).to_have_text(_names(3, 1, 2, 4))


def test_a_book_goes_to_the_top_with_one_button(page, site):
    q = Queue(page, MANY)
    _open(page, site)
    expect(page.get_by_role("button", name="Move Book 1 to the top")).to_be_disabled()
    page.get_by_role("button", name="Move Book 30 to the top").click()
    expect(page.locator(".queue h2").first).to_have_text("Book 30")
    page.wait_for_timeout(100)
    assert [i["title"] for i in q.items] == _names(30, *range(1, 30))


def test_books_with_nothing_to_do_are_folded_away(page, site):
    page.clock.install()
    q = Queue(page, [_item("p1", "Paused one", 5, paused=True), _item("n", "Up to date", 100), _item("a", "Alpha", 5),
                     *[_item(f"p{n}", f"Paused {n}", 5, paused=True) for n in range(2, 40)]])
    _open(page, site)
    assert [r.locator("h2").text_content() for r in page.locator(".queue li").all() if r.is_visible()] == ["Alpha"]
    expect(page.locator("summary")).to_have_text(["Nothing to do right now1 book", "Paused39 books"])
    page.locator("summary").last.click()
    expect(page.get_by_role("link", name="Paused 39")).to_be_visible()
    q.items[2] = _item("a", "Alpha", 6)
    page.clock.run_for(10_000)
    expect(page.locator(".queue li .muted").first).to_contain_text("6 of 100")
    expect(page.get_by_role("link", name="Paused 39")).to_be_visible()                     # an update leaves it open
    page.get_by_role("button", name="Continue Paused 39").click()
    expect(page.get_by_role("button", name="Move Paused 39 up")).to_be_visible()
    expect(page.locator("summary").last).to_have_text("Paused38 books")


def test_pausing_from_the_keyboard_ends_on_the_fold(page, site):
    Queue(page, MANY[:2])
    _open(page, site)
    page.get_by_role("button", name="Pause Book 1").press("Enter")
    expect(page.locator(".toast")).to_contain_text("at the bottom")
    expect(page.locator("summary")).to_be_focused()


def test_a_book_whose_chapters_are_on_their_way_is_not_folded(page, site):
    Queue(page, [{**_item("s", "Scan", 0, sections=0), "kind": "upload_pdf", "acquire_state": "pending"},
                 {**_item("f", "Failed", 0, sections=0), "kind": "web_serial", "acquire_state": "failed"}])
    _open(page, site)
    expect(page.get_by_role("link", name="Scan")).to_be_visible()
    expect(page.get_by_role("link", name="Failed")).to_be_hidden()
