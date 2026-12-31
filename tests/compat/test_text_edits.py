"""Correcting the text of a chapter in the app, through the real server with a made-up worker."""


from tests.unit.documents.made_up_books import epub

from .test_uploads import ALAN, PORT, _add, _narrate, _sections, _work, api  # noqa: F401
from .test_worker_end_to_end import _worker


def _paragraphs(api, section, who=PORT):
    r = api.get(f"/api/v2/sections/{section}/paragraphs", headers=who)
    assert r.status_code == 200, r.text
    return r.json()["paragraphs"]


def _save(api, section, *changes, who=PORT, code=200):
    r = api.put(f"/api/v2/sections/{section}/paragraphs", headers=who,
                json={"changes": [dict(zip(("block_id", "was", "text"), c)) for c in changes]})
    assert r.status_code == code, r.text
    return r.json()


def _text(api, section):
    return api.get(f"/api/v2/sections/{section}/text", headers=PORT).json()


def _said(api, section):
    with api.deps.store.reading() as s:
        work = s.works.section(section).work_id
    return " ".join(b.text for b in api.deps.files.read_doc(work, section).speech.blocks)


def test_a_corrected_paragraph_is_narrated_again_and_the_old_audio_plays_until_then(api, tmp_path):
    book = _add(api)["work_id"]
    _narrate(api, tmp_path, book, 3)
    before = _sections(api, book)[0]
    section = before["id"]
    p = _paragraphs(api, section)[1]
    assert _save(api, section, (p["block_id"], p["text"], "It was a loud evening.")) == {"changed": 1}

    now = _text(api, section)
    assert now["narrating"] and not now["timed"] and "a loud evening" in str(now["paragraphs"])
    waiting = _sections(api, book)[0]
    assert waiting["render"] == before["render"] and api.get(waiting["render"]["seekable_url"], headers=PORT).status_code == 200
    assert "loud evening" in _said(api, section)

    api.deps.clock = type("Later", (), {"now": lambda self, c=api.deps.clock: c.now().replace(year=2031)})()
    _narrate(api, tmp_path, book, 3)
    done = _text(api, section)
    after = _sections(api, book)[0]["render"]
    assert done["timed"] and not done["narrating"] and done["narrated_at"] == after["created_at"] != before["render"]["created_at"]
    assert after["seekable_url"] != before["render"]["seekable_url"]          # or a browser would mix the two files
    changed = _paragraphs(api, section)[1]
    assert (changed["text"], changed["original"]) == ("It was a loud evening.", p["text"])
    _save(api, section, (p["block_id"], changed["text"], p["text"]))
    assert _paragraphs(api, section)[1] == p


def test_narrating_again_keeps_the_corrections(api, tmp_path):
    book = _add(api)["work_id"]
    _narrate(api, tmp_path, book, 3)
    section = _sections(api, book)[0]
    p = _paragraphs(api, section["id"])[1]
    _save(api, section["id"], (p["block_id"], p["text"], ""))
    assert api.post(f"/api/novels/{book}/chapters/{section['number']}/reprocess-tts", headers=PORT).status_code == 200
    assert p["text"] not in str(_text(api, section["id"])) and p["text"] not in _said(api, section["id"])
    assert _paragraphs(api, section["id"])[1] == {"block_id": p["block_id"], "text": "", "original": p["text"]}


def test_who_may_and_what_cant(api):
    book = _add(api)["work_id"]
    section = _sections(api, book)[0]["id"]
    p = _paragraphs(api, section)[1]
    _save(api, section, (p["block_id"], p["text"], "x"), who=ALAN, code=404)
    assert api.get(f"/api/v2/sections/{section}/paragraphs", headers=ALAN).status_code == 404
    assert "Somebody else" in _save(api, section, (p["block_id"], "what it never was", "x"), code=409)["detail"]
    assert _save(api, section, (p["block_id"], p["text"], f" {p['text']}\n")) == {"changed": 0}
    assert _paragraphs(api, section)[1] == p


def test_a_translation_is_corrected_and_stays_so_when_translated_again(api):
    book = _add(api, epub({"a.xhtml": "<h1>第一章</h1><p>他走进了房间，看见了那盏灯。</p>"}, language="zh"))["work_id"]
    section = _sections(api, book)[0]
    assert api.get(f"/api/v2/sections/{section['id']}/paragraphs", headers=PORT).status_code == 404
    _work_off(api, book)
    p = _paragraphs(api, section["id"])[-1]
    assert "Chinese characters" in _save(api, section["id"], (p["block_id"], p["text"], "He saw the 灯."), code=422)["detail"]
    assert "left empty" in _save(api, section["id"], (p["block_id"], p["text"], ""), code=422)["detail"]
    assert _paragraphs(api, section["id"])[-1] == p
    _save(api, section["id"], (p["block_id"], p["text"], "He saw the lamp."))
    assert "He saw the lamp." in _said(api, section["id"])
    _work_off(api, book)
    assert api.post(f"/api/novels/{book}/chapters/{section['number']}/retry", headers=PORT).status_code == 200
    assert "being translated" in _save(api, section["id"], (p["block_id"], "He saw the lamp.", "x"), code=409)["detail"]
    _work_off(api, book)
    assert _paragraphs(api, section["id"])[-1] == {**p, "text": "He saw the lamp.", "original": p["text"]}
    assert _text(api, section["id"])["timed"]


def _work_off(api, book):
    w, _ = _worker(api, api.data, {"used": 0})
    for _ in range(40):
        w.translate_once()
        w.render_once()
        if set(_work(api, book)["status_counts"]) == {"audio_ready"}:
            return
    raise AssertionError(_sections(api, book))


def test_a_chapter_from_the_old_app(api):
    """Its translation is one text without blocks."""
    with api.deps.store.reading() as s:
        found = [x for w in s.works.list_works() for x in s.works.sections(w.id)
                 if (r := s.works.latest_render(x.id)) and api.deps.files.read_doc(w.id, x.id) is None and api.get(
                     f"/api/v2/sections/{x.id}/paragraphs", headers=PORT).status_code == 200]
    section = found[0]
    p = _paragraphs(api, section.id)
    assert p[1]["block_id"] == "line.2"
    _save(api, section.id, ("line.2", p[1]["text"], "A corrected paragraph."))
    assert [x["text"] for x in _paragraphs(api, section.id)] == [p[0]["text"], "A corrected paragraph."]
    now = _text(api, section.id)
    assert now["narrating"] and "A corrected paragraph." in str(now["paragraphs"])
    with api.deps.store.reading() as s:
        assert [j.stage.value for j in s.queue.active_jobs(section.id)] == ["render"]
