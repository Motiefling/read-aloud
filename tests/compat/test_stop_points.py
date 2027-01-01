"""Stop points (D50) through the real server with a made-up worker: nothing after one is translated or narrated, and it can
still be read."""

from tests.unit.documents.made_up_books import epub

from .test_uploads import ALAN, PORT, _add, _narrate, _sections, _work, api  # noqa: F401 (api is a fixture)

STORY = [f"他走进了第{n}个房间，看见了那盏灯。" for n in "一二三四五六"]
NOTE = ["PS：谢谢大家的支持。", "明天还有一更。"]


def _book(api, who=PORT, share=True):
    return _add(api, epub({"a.xhtml": "".join(f"<p>{p}</p>" for p in [*STORY, *NOTE])}, language="zh"), share=share, who=who)["work_id"]


def _post(api, text, work_id=None, who=PORT, code=200):
    r = api.post("/api/v2/stop-points", json={"text": text, "work_id": work_id}, headers=who)
    assert r.status_code == code, r.text
    return r.json()


def _list(api, work_id=None, who=PORT):
    return [(x["text"], x["work_id"]) for x in api.get("/api/v2/stop-points", params={"work_id": work_id} if work_id else {}, headers=who).json()]


def _make(api, tmp_path, id):
    from .test_worker_end_to_end import _worker
    w, _ = _worker(api, api.data, {"used": 0})
    w.prepare()
    for _ in range(40):
        w.translate_once()
        w.render_once()
        if _work(api, id)["status_counts"].get("audio_ready"):
            return api.get(f"/api/v2/sections/{_sections(api, id)[0]['id']}/text", headers=PORT).json()
    raise AssertionError(_work(api, id))


def test_nothing_after_it_is_translated_and_it_can_still_be_read(api, tmp_path):
    id = _book(api)
    _post(api, "ps:", id)
    text = _make(api, tmp_path, id)
    assert text["timed"] and len(text["paragraphs"]) == len(STORY)
    assert text["left_out"] == {"stop": "ps:", "lang": "zh", "paragraphs": NOTE}
    with api.deps.store.reading() as s:
        doc = api.deps.files.read_doc(id, s.works.sections(id)[0].id)
    assert [b.text for b in doc.source.blocks][-2:] == NOTE       # the original is whole


def test_without_one_all_of_it_is_made(api, tmp_path):
    text = _make(api, tmp_path, _book(api))
    assert len(text["paragraphs"]) > len(STORY) and text["left_out"] is None


def test_translating_again_without_it_brings_the_rest_back(api, tmp_path):
    id = _book(api)
    point = _post(api, "ps:")["id"]
    assert _make(api, tmp_path, id)["left_out"]
    assert api.delete(f"/api/v2/stop-points/{point}", headers=ALAN).status_code == 204
    assert api.post(f"/api/novels/{id}/chapters/1/retry", headers=PORT).status_code == 200
    text = _make(api, tmp_path, id)
    assert text["left_out"] is None and len(text["paragraphs"]) > len(STORY)


def test_for_one_book_or_every_book(api):
    id, other = _book(api), _add(api)["work_id"]
    mine = _post(api, " PS: ", id)
    _post(api, "-----")
    assert _list(api, id) == [("PS:", id), ("-----", None)] and _list(api, other) == _list(api) == [("-----", None)]
    url = f"/api/v2/stop-points/{mine['id']}"
    assert api.patch(url, json={"text": "P.S."}, headers=ALAN).json()["text"] == "P.S."        # shared, like word fixes
    assert api.patch(url, json={"every_work": True}, headers=PORT).json()["work_id"] is None
    assert _list(api) == [("P.S.", None), ("-----", None)]
    assert api.patch(url, json={"text": " a "}, headers=PORT).status_code == 400


def test_what_is_refused(api):
    assert "at least 2" in _post(api, "他", code=400)["detail"]
    _post(api, "-----", "nope", code=404)
    private = _book(api, share=False)
    point = _post(api, "-----", private)["id"]
    _post(api, "-----", private, who=ALAN, code=404)
    for r in (api.get("/api/v2/stop-points", params={"work_id": private}, headers=ALAN),
              api.patch(f"/api/v2/stop-points/{point}", json={"text": "xx"}, headers=ALAN),
              api.delete(f"/api/v2/stop-points/{point}", headers=ALAN)):
        assert r.status_code == 404


ENGLISH = ["Dust lay on every shelf here.", "He found an old brass lamp.", "Someone had been cooking soup.", "The window stood wide open.",
           "A cat slept on the chair.", "Nobody answered his knock.", "Thank you all for reading.", "Another chapter comes tomorrow."]


def _translated(api, lease):
    return api.post("/internal/v1/results", json={
        "contract": "v1", "type": "translate_result", "lease_id": lease["lease_id"], "engine": {"id": "test"},
        "blocks": [{"id": b["id"], "text": words if b["text"] else ""} for words, b in zip(ENGLISH, lease["input"]["blocks"])]}).json()


def _lease(api):
    leases = api.post("/internal/v1/leases", json={"contract": "v1", "worker_id": "w", "pool": "translate", "limit": 1}).json()["leases"]
    return next(x for x in leases if x["input"]["type"] == "translate")


def _doc(api, id):
    with api.deps.store.reading() as s:
        return api.deps.files.read_doc(id, s.works.sections(id)[0].id)


def test_a_change_during_a_translation_is_for_the_next_one(api):
    id = _book(api)
    lease = _lease(api)
    point = _post(api, "ps:", id)["id"]                                # the model has all of it already
    assert _translated(api, lease)["reason"] is None
    assert "left_out" not in _doc(api, id).meta
    api.post(f"/api/novels/{id}/chapters/1/retry", headers=PORT)
    lease = _lease(api)
    assert [b["text"] for b in lease["input"]["blocks"]][-2:] == ["", ""]
    api.delete(f"/api/v2/stop-points/{point}", headers=PORT)           # nothing is missing from what it got
    assert _translated(api, lease)["reason"] is None
    assert _doc(api, id).meta["left_out"]["stop"] == "ps:"
