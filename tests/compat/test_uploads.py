"""Adding a book from a file, through the real server with a made-up worker: private to whoever added it, straight
to narration when it is English, through translation when it is Chinese."""

import pytest
from fastapi.testclient import TestClient

from readaloud.apps.server.compat_app import create_app
from readaloud.base.config import UploadSettings
from tests.unit.documents.made_up_books import epub, mobi, novel

from .test_worker_end_to_end import _server, _worker

PORT = {"Tailscale-User-Login": "port@example.com"}
ALAN = {"Tailscale-User-Login": "alan@example.com"}


@pytest.fixture
def api(tmp_path):
    deps, data = _server(tmp_path)
    with TestClient(create_app(deps, run_startup_hook=False, pwa_dir=tmp_path / "none", run_acquire_pool=False)) as c:
        c.deps, c.data = deps, data
        yield c


def _add(api, data=None, who=PORT, name="lantern.epub", share=False, code=200):
    r = api.post("/api/v2/uploads", params={"name": name, "share": share}, content=data or novel(), headers=who)
    assert r.status_code == code, r.text
    return r.json()


def _work(api, id, who=PORT):
    return api.get(f"/api/v2/works/{id}", headers=who).json()


def _sections(api, id, who=PORT):
    return api.get(f"/api/v2/works/{id}/sections", headers=who).json()["sections"]


def _narrate(api, tmp_path, id, chapters):
    w, _ = _worker(api, api.data, {"used": 0})
    for _ in range(40):
        w.render_once()
        if _work(api, id)["status_counts"].get("audio_ready") == chapters:
            return
    raise AssertionError(_work(api, id)["status_counts"])


def test_an_english_book_goes_from_file_to_audio_without_translation(api, tmp_path):
    added = _add(api)
    id = added["work_id"]
    assert added["known"] is False
    work = _work(api, id)
    assert {k: work[k] for k in ("title", "author", "kind", "source_lang", "visibility", "acquire_state", "sections", "in_queue")} == {
        "title": "The Lantern", "author": "A. Writer", "kind": "upload_epub", "source_lang": "en", "visibility": "private",
        "acquire_state": "done", "sections": 3, "in_queue": True}
    assert work["catalog_tags"] == ["epub"] and work["status_counts"] == {"translated": 3} and work["entry"]
    assert work["sources"][0]["page_url"] is None           # a file has no page to open
    assert api.get(work["cover_url"], headers=PORT).headers["content-type"] == "image/png"
    _narrate(api, tmp_path, id, 3)
    first = _sections(api, id)[0]
    assert first["title"] == "Chapter 1" and first["stages"]["translate"]["state"] == "skipped"
    text = api.get(f"/api/v2/sections/{first['id']}/text", headers=PORT).json()
    assert text["timed"] and text["lang"] == "en"
    render = first["render"]
    assert api.get(render["audio_url"], headers=PORT).headers["content-type"] == "audio/mpeg"
    exact = api.get(render["seekable_url"], headers=PORT)
    assert exact.status_code == 200 and (exact.headers["content-type"], exact.content[4:8]) == ("audio/mp4", b"ftyp")
    assert api.get(render["seekable_url"], headers=ALAN).status_code == 404                 # a private book
    assert text["paragraphs"][1]["sentences"][0]["text"] == "It was a quiet evening, and the lantern burned low."


def test_the_first_chapter_goes_before_everything_else_in_the_queue(api):
    id = _add(api)["work_id"]
    with api.deps.store.reading() as s:
        jobs = [s.queue.active_jobs(x.id)[0] for x in s.works.sections(id)]
    assert [(j.stage.value, j.priority_hint) for j in jobs] == [("render", 1), ("render", 0), ("render", 0)]


def test_a_chinese_book_is_translated(api):
    id = _add(api, epub({"a.xhtml": "<h1>第一章</h1><p>他走进了房间，看见了那盏灯。</p>"}, language="zh"))["work_id"]
    assert _work(api, id)["source_lang"] == "zh" and _work(api, id)["status_counts"] == {"scraped": 1}
    with api.deps.store.reading() as s:
        assert s.queue.active_jobs(s.works.sections(id)[0].id)[0].stage.value == "translate"


def test_a_mobi_works_the_same_way(api):
    id = _add(api, mobi(b"<p>One lamp was lit.</p><mbp:pagebreak/><p>The other was not.</p>"), name="x.mobi")["work_id"]
    assert _work(api, id)["kind"] == "upload_mobi" and _work(api, id)["sections"] == 2 and _work(api, id)["catalog_tags"] == ["mobi"]


def test_a_paper_as_a_pdf(api, tmp_path):
    pytest.importorskip("pymupdf")
    from tests.unit.documents.made_up_pdfs import paper
    id = _add(api, paper(title=""), name="Week 4 - Writer2010.pdf")["work_id"]
    assert (_work(api, id)["kind"], _work(api, id)["title"], _work(api, id)["sections"]) == ("upload_pdf", "Week 4 - Writer2010", 1) and _work(api, id)["catalog_tags"] == ["pdf"]
    _narrate(api, tmp_path, id, 1)
    text = api.get(f"/api/v2/sections/{_sections(api, id)[0]['id']}/text", headers=PORT).json()
    assert text["timed"] and "The keeper of the lantern" in str(text["paragraphs"]) and "footnote nobody" not in str(text)


def test_nobody_else_can_tell_that_a_private_book_is_there(api):
    id = _add(api)["work_id"]
    api.post(f"/api/novels/{id}/notes", json={"title": "secret", "body": "", "shared": True}, headers=PORT)
    note = api.get(f"/api/novels/{id}/notes", headers=PORT).json()[0]["id"]
    rule = api.post(f"/api/novels/{id}/replacements/post", json={"find_text": "a", "replace_text": "b", "is_global": False}, headers=PORT).json()["id"]
    section = _sections(api, id)[0]["id"]
    for method, path, body in [
            ("GET", f"/api/v2/works/{id}", None), ("GET", f"/api/v2/works/{id}/cover", None), ("GET", f"/api/v2/sections/{section}/text", None),
            ("GET", f"/api/novels/{id}", None), ("GET", f"/api/novels/{id}/chapters", None), ("GET", f"/api/novels/{id}/chapters/1", None),
            ("GET", f"/api/novels/{id}/chapters/1/audio", None), ("GET", f"/api/novels/{id}/cover", None), ("GET", f"/api/novels/{id}/notes", None),
            ("GET", f"/api/novels/{id}/playback", None), ("GET", f"/api/novels/{id}/replacements/post", None),
            ("PATCH", f"/api/novels/{id}", {"title": "Mine now"}), ("PUT", f"/api/novels/{id}/tags", {"tags": ["x"]}),
            ("POST", f"/api/novels/{id}/chapters/1/retry", None), ("DELETE", f"/api/novels/{id}/chapters/1", None), ("DELETE", f"/api/novels/{id}", None),
            ("PUT", f"/api/queue/{id}/pause", None), ("DELETE", f"/api/queue/{id}", None), ("POST", f"/api/queue/{id}", None),
            ("PUT", f"/api/me/listened/{id}/1", None), ("PUT", f"/api/notes/{note}", {"title": "x", "body": ""}), ("DELETE", f"/api/notes/{note}", None),
            ("PATCH", f"/api/replacements/post/{rule}", {"replace_text": "c"}), ("DELETE", f"/api/replacements/post/{rule}", None)]:
        r = api.request(method, path, json=body, headers=ALAN)
        assert r.status_code == 404, (method, path, r.status_code)
    for path in ("/api/novels", "/api/queue", "/api/jobs", "/api/v2/works", "/api/v2/queue", "/api/v2/catalog?limit=500", "/api/notes/search?q=secret"):
        assert id not in api.get(path, headers=ALAN).text, path
    assert id in api.get("/api/novels", headers=PORT).text and id in api.get("/api/queue", headers=PORT).text
    assert _work(api, id)["title"] == "The Lantern"


def test_the_same_file_twice(api):
    mine = _add(api)["work_id"]
    assert _add(api) == {"work_id": mine, "known": True}
    alans = _add(api, who=ALAN)                                 # Port's is private: he gets his own and isn't told
    assert alans["known"] is False and alans["work_id"] != mine
    assert _add(api, who=ALAN) == {"work_id": alans["work_id"], "known": True}


def test_a_shared_book_is_found_by_the_other_one(api):
    id = _add(api, share=True)["work_id"]
    assert _work(api, id, ALAN)["visibility"] == "catalog"
    assert _add(api, who=ALAN) == {"work_id": id, "known": True}
    assert id in [e["work_id"] for e in api.get("/api/v2/library", headers=ALAN).json()]
    assert "example.com" not in str(_work(api, id, ALAN)["sources"])


def test_moving_books_leaves_an_unseen_one_in_its_place(api):
    id = _add(api)["work_id"]
    order = lambda: [q["novel_id"] for q in api.get("/api/queue", headers=PORT).json()]    # noqa: E731
    api.put("/api/queue/reorder", json={"novel_ids": [id]}, headers=PORT)
    before = order()
    assert before[0] == id and len(before) > 2
    assert api.put("/api/queue/reorder", json={"novel_ids": [before[2]]}, headers=ALAN).status_code == 200
    assert order() == [id, before[2], before[1], *before[3:]]
    assert api.put("/api/queue/reorder", json={"novel_ids": [id]}, headers=ALAN).status_code == 400


def test_narrating_again_uses_todays_word_fixes(api, tmp_path):
    id = _add(api)["work_id"]
    _narrate(api, tmp_path, id, 3)
    api.post(f"/api/novels/{id}/replacements/post", json={"find_text": "lantern", "replace_text": "lan turn", "is_global": False}, headers=PORT)
    for how in ("reprocess-tts", "retry"):
        assert api.post(f"/api/novels/{id}/chapters/1/{how}", headers=PORT).status_code == 200
        assert _work(api, id)["status_counts"] == {"translated": 1, "audio_ready": 2}
    with api.deps.store.reading() as s:
        section = s.works.sections(id)[0]
        job = s.queue.active_jobs(section.id)
    assert [j.stage.value for j in job] == ["render"]
    assert "lan turn" in api.deps.files.read_doc(id, section.id).speech.blocks[1].text
    _narrate(api, tmp_path, id, 3)
    text = api.get(f"/api/v2/sections/{section.id}/text", headers=PORT).json()
    assert text["timed"] and "the lantern burned" in str(text["paragraphs"])


def test_out_of_the_queue_and_back(api):
    id = _add(api)["work_id"]
    assert api.delete(f"/api/queue/{id}", headers=PORT).status_code == 200
    assert _work(api, id)["status_counts"] == {"translated": 3} and not _work(api, id)["in_queue"]
    assert api.post(f"/api/queue/{id}", headers=PORT).status_code == 200
    with api.deps.store.reading() as s:
        assert all(s.queue.active_jobs(x.id)[0].stage.value == "render" for x in s.works.sections(id))


def test_a_file_has_no_site_to_ask(api):
    id = _add(api)["work_id"]
    assert api.post(f"/api/novels/{id}/add-chapters", json={}, headers=PORT).status_code == 400
    assert api.post(f"/api/novels/{id}/check-updates", headers=PORT).status_code == 400


def test_what_cant_be_added_leaves_nothing_behind(api, monkeypatch):
    files = lambda: sorted(p for p in api.data.rglob("*") if p.is_file())      # noqa: E731
    before, works = files(), len(api.get("/api/v2/works", headers=PORT).json())
    assert "can’t be read. These can: " in _add(api, b"hello", code=422)["detail"]
    assert "French" in _add(api, epub({"a.xhtml": "<p>Il pleut.</p>"}, language="fr"), code=422)["detail"]
    api.deps.uploads = UploadSettings(max_mb=1)
    assert "1 MB" in _add(api, b"x" * 1_000_001, code=413)["detail"]
    monkeypatch.setattr("readaloud.apps.server.uploads._record", lambda *a: 1 / 0)
    with pytest.raises(ZeroDivisionError):
        _add(api)
    assert files() == before and len(api.get("/api/v2/works", headers=PORT).json()) == works
    assert api.get("/api/v2/uploads", headers=PORT).json() == {"extensions": [e for r in api.deps.document_readers for e in r.extensions], "max_mb": 1}
