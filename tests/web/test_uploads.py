"""Adding a book from a file, and what the menus offer for one, against the real server."""

import re

import pytest

from tests.unit.documents.made_up_books import epub, novel

sync_api = pytest.importorskip("playwright.sync_api")
expect = sync_api.expect


def _file(data, name="lantern.epub"):
    return {"name": name, "mimeType": "application/octet-stream", "buffer": data}


def _file_sheet(page, site):
    page.goto(f"{site}/#/catalog")
    page.get_by_role("button", name="Add a new book").click()
    sheet = page.get_by_role("dialog", name="Add a book")
    sheet.get_by_role("button", name="File", exact=True).click()
    expect(sheet).to_contain_text(re.compile(r"EPUB, .*MOBI, AZW, or PRC, up to 200 MB\."))
    return sheet


def _add(page, site, data):
    sheet = _file_sheet(page, site)
    sheet.get_by_label("Book file").set_input_files(_file(data))
    sheet.get_by_role("button", name="Add to shelf").click()
    expect(sheet).to_have_count(0)
    page.locator(".toast").get_by_role("button", name="Open").click()
    expect(page.locator(".chapter .number").last).to_be_visible()


def _menu(page, name):
    page.get_by_role("button", name=name, exact=True).click(timeout=15_000)       # a message may still cover it
    return page.locator(".menu-item")


def test_a_file_is_added_private_and_can_be_shared_from_its_page(page, site):
    sheet = _file_sheet(page, site)
    go = sheet.get_by_role("button", name="Add to shelf")
    expect(go).to_be_disabled()
    sheet.get_by_label("Book file").set_input_files(_file(novel()))
    expect(sheet).to_contain_text("lantern.epub")
    go.click()
    expect(page.locator(".toast")).to_contain_text("Added to your shelf and the queue")
    page.locator(".toast").get_by_role("button", name="Open").click()
    expect(page.get_by_role("heading", name="The Lantern")).to_be_visible()
    expect(page.locator(".chapter .title").first).to_have_text("Chapter 1")
    work = page.url.split("/")[-1]
    seen = lambda: page.request.get(f"{site}/api/v2/works/{work}").json()["visibility"]      # noqa: E731
    assert seen() == "private"
    items = _menu(page, "More for this book")
    names = items.all_text_contents()
    assert "Get more chapters" not in names and "Check for new chapters" not in names
    page.get_by_role("button", name="Share to the catalog").click()
    expect(page.locator(".toast")).to_contain_text("Everyone can see it now")
    assert seen() == "catalog"
    expect(page.locator(".chapter .number").last).to_be_visible()
    _menu(page, "More for this book")
    page.get_by_role("button", name="Make it private").click()
    expect(page.locator(".toast")).to_contain_text("Only you can see it now")
    assert seen() == "private"


def test_sharing_from_the_start_and_the_same_file_again(page, site):
    data = novel(2, "A shared book.")
    for words in ("Added to your shelf", "This file was added before"):
        sheet = _file_sheet(page, site)
        sheet.get_by_label("Book file").set_input_files(_file(data))
        sheet.get_by_label(re.compile("Share to the catalog")).check()
        sheet.get_by_role("button", name="Add to shelf").click()
        expect(page.locator(".toast")).to_contain_text(words)
        page.reload()
    assert any(w["visibility"] == "catalog" and w["kind"] == "upload_epub" for w in page.request.get(f"{site}/api/v2/works").json())


def test_a_file_that_cant_be_read_says_why_and_a_link_typed_before_is_kept(page, site):
    page.goto(f"{site}/#/catalog")
    page.get_by_role("button", name="Add a new book").click()
    sheet = page.get_by_role("dialog", name="Add a book")
    sheet.get_by_label("Link to the book").fill("https://funs.me/book/1.html")
    sheet.get_by_role("button", name="File", exact=True).click()
    expect(sheet.get_by_role("button", name="File", exact=True)).to_be_focused()
    sheet.get_by_label("Book file").set_input_files(_file(b"hello", "notes.txt"))
    sheet.get_by_role("button", name="Add to shelf").click()
    expect(sheet.get_by_role("alert")).to_contain_text("This kind of file can’t be read. These can: ")
    expect(sheet.get_by_role("button", name="Add to shelf")).to_be_enabled()
    sheet.get_by_role("button", name="Link").click()
    expect(sheet.get_by_role("alert")).to_have_text("")
    expect(sheet.get_by_label("Link to the book")).to_have_value("https://funs.me/book/1.html")


def test_a_file_too_big_is_not_sent(page, site):
    page.route("**/api/v2/uploads", lambda r: r.fulfill(json={"extensions": [".epub", ".mobi", ".azw", ".prc"], "max_mb": 200}))
    sheet = _file_sheet(page, site)
    page.evaluate("Object.defineProperty(File.prototype, 'size', { get: () => 200e6 + 1 })")
    sheet.get_by_label("Book file").set_input_files(_file(b"x"))
    expect(sheet.get_by_role("alert")).to_have_text("This file is bigger than 200 MB.")
    expect(sheet.get_by_role("button", name="Add to shelf")).to_be_disabled()


def test_an_english_book_is_never_offered_a_translation(page, site):
    _add(page, site, epub({"p.xhtml": "<p>Preface</p><p>Words.</p>", "a.xhtml": "<h1>Chapter 1: Dawn</h1><p>Words.</p>"}, title="Menus"))
    assert page.locator(".chapter .title").all_text_contents() == ["Preface", "Dawn"]
    assert page.locator(".chapter .number").all_text_contents() == ["", "1"]
    work = page.url.split("/")[-1]
    page.request.delete(f"{site}/api/queue/{work}")
    page.reload()
    expect(page.locator(".chapter .number").last).to_be_visible()
    _menu(page, "More for this book")
    page.get_by_role("button", name="Chapters ready ahead").click()
    page.get_by_role("radio", name="The whole book").check()
    expect(page.get_by_role("dialog").get_by_role("status")).to_contain_text("made to the end")
    assert work in [q["work_id"] for q in page.request.get(f"{site}/api/v2/queue").json()]
    page.get_by_role("button", name="Close").click()
    page.route(f"**/api/v2/works/{work}/sections?*", lambda r: r.fulfill(json=_ready(r.fetch().json())))
    page.reload()
    expect(page.locator(".chapter .number").last).to_be_visible()
    names = _menu(page, "More for chapter 1").all_text_contents()
    assert "Narrate again" in names and "Translate and narrate again" not in names
    page.goto(f"{site}/#/words/{work}")
    expect(page.get_by_text("choose “Narrate again” in its menu")).to_be_visible()
    expect(page.get_by_role("button", name="Pronunciation")).to_be_visible()
    expect(page.get_by_role("button", name="Translation")).to_have_count(0)


def _ready(answer):
    for s in answer["sections"]:
        s.update(status="audio_ready", render={"duration_s": 60, "audio_url": "/silence/60.wav", "alignment": "none"})
    return answer


def test_only_some_chapters_of_a_file(page, site):
    sheet = _file_sheet(page, site)
    go = sheet.get_by_role("button", name="Add to shelf")
    expect(sheet.get_by_role("button", name="Only a part")).to_be_hidden()
    sheet.get_by_label("Book file").set_input_files(_file(novel(6, "A book of which only some is wanted.")))
    expect(go).to_be_enabled()
    sheet.get_by_role("button", name="Only a part").click()
    box = sheet.get_by_role("textbox", name="Chapters")
    expect(go).to_be_disabled()
    sheet.get_by_label("Chapter 2").check()
    sheet.get_by_label("Chapter 3").check()
    expect(box).to_have_value("2-3")
    expect(sheet).to_contain_text("2 of 6 chapters, about")
    box.fill("2-3, 6")
    expect(sheet.get_by_label("Chapter 6")).to_be_checked()
    box.fill("two")
    expect(go).to_be_disabled()
    box.fill("5-, 2")
    go.click()
    page.locator(".toast").get_by_role("button", name="Open").click()
    expect(page.get_by_role("heading", name="The Lantern, chapters 2 and 5–6")).to_be_visible()
    expect(page.locator(".chapter .number")).to_have_text(["2", "5", "6"])


def test_pages_of_a_pdf(page, site):
    pytest.importorskip("pymupdf")
    from tests.unit.documents.made_up_pdfs import paper
    sheet = _file_sheet(page, site)
    sheet.get_by_label("Book file").set_input_files(_file(paper(pages=60, cols=1, outline=[
        [1, f"Column 1 of page {n}", n] for n in range(1, 60, 4)]), "paper.pdf"))
    sheet.get_by_role("button", name="Only a part").click()
    sheet.get_by_role("button", name="By page").click()
    sheet.get_by_role("textbox", name="Pages").fill("10-13")
    expect(sheet).to_contain_text("4 of 60 pages. Counted from the first page of the file")
    sheet.get_by_role("button", name="Add to shelf").click()
    page.locator(".toast").get_by_role("button", name="Open").click()
    expect(page.get_by_role("heading", name="On Keeping Lanterns, pages 10–13")).to_be_visible()


def test_a_file_that_cant_be_read_says_so_when_choosing(page, site):
    sheet = _file_sheet(page, site)
    sheet.get_by_label("Book file").set_input_files(_file(b"hello", "notes.txt"))
    sheet.get_by_role("button", name="Only a part").click()
    expect(sheet.get_by_role("alert")).to_contain_text("This kind of file can’t be read.")
    expect(sheet.get_by_role("button", name="All of it")).to_have_attribute("aria-pressed", "true")


def test_a_scan_says_how_far_it_is(page, site, site_app):
    pytest.importorskip("pymupdf")
    from readaloud.adapters.documents.pdf.reader import PdfReader
    from tests.compat.test_scans import SlowReader
    from tests.unit.documents.made_up_pdfs import paper, scan
    d, reader = site_app.state.deps, SlowReader()
    before = d.document_readers
    d.document_readers = tuple(reader if isinstance(r, PdfReader) else r for r in before)
    try:
        sheet = _file_sheet(page, site)
        sheet.get_by_label("Book file").set_input_files(_file(scan(paper(pages=3)), "Week 9.pdf"))
        sheet.get_by_role("button", name="Only a part").click()
        sheet.get_by_role("textbox", name="Pages").fill("2-3")
        expect(sheet).to_contain_text("This is a scan. Reading it first takes about 1 min.")
        sheet.get_by_role("button", name="Add to shelf").click()
        expect(page.locator(".toast")).to_contain_text("It’s a scan, so its pages are read first.")
        page.locator(".toast").get_by_role("button", name="Open").click()
        expect(page.locator(".book-page .about")).to_contain_text("Reading the scan: page 1 of 2")
        reader.go.release()
        expect(page.locator(".book-page .about")).to_contain_text("page 2 of 2", timeout=15_000)
        reader.go.release()
        expect(page.locator(".chapter .number")).to_have_text(["1"], timeout=15_000)
    finally:
        d.document_readers = before
        d.scans.stop()
