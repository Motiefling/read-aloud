"""Titles travel beside the chapters: a worker that knows them gets them, an older one never does."""

import pytest

from readaloud.core.queue import QueueService

from .test_internal_v1 import V1, lease, server  # noqa: F401  (fixture)

CAN = {"capabilities": {"supports_titles": True}}


@pytest.fixture
def book(server):
    """A book with a Chinese title, one translated chapter without an English title and one with half of one."""
    client, deps, *_ = server
    with deps.store.session() as s:
        s.con.execute("UPDATE sections SET title_translated = 'Done'")
        s.con.execute("UPDATE works SET title = 'Named'")
        a, b = s.con.execute("SELECT section_id, work_id FROM stage_records r JOIN sections s ON s.id = r.section_id "
                             "WHERE stage = 'translate' AND state = 'done' AND s.removed_at IS NULL LIMIT 2").fetchall()
        s.con.execute("UPDATE sections SET title = '第五百九十六章 北斗七星', title_translated = 'Chapter 596:北斗七星' WHERE id = ?", (a[0],))
        s.con.execute("UPDATE sections SET title = '第七章', title_translated = NULL WHERE id = ?", (b[0],))
        s.con.execute("UPDATE works SET title = '燈', original_title = NULL WHERE id = ?", (a[1],))
        for e in s.queue.entries():
            s.queue.set_paused(e.work_id, True, "2026-01-01 00:00:00")
    return client, deps, a[0], b[0], a[1]


def titles(client):
    return [x for x in lease(client, "translate", **CAN) if x["input"]["type"] == "titles"]


def answer(client, got, english):
    return client.post(f"{V1}/results", json={"contract": "v1", "type": "titles_result", "lease_id": got["lease_id"],
                                              "engine": {"id": "test"}, "titles": [{"id": i, "text": t} for i, t in english.items()]}).json()


def stored(deps, section):
    with deps.store.reading() as s:
        return s.works.section(section).title_translated


def test_missing_and_half_translated_titles_are_filled_in(book):
    client, deps, dipper, bare, work = book
    assert lease(client, "translate") == []                               # a worker that doesn't know titles
    got, = titles(client)
    assert {t["id"]: t["text"] for t in got["input"]["titles"]} == {work: "燈", dipper: "北斗七星", bare: ""}
    assert answer(client, got, {work: "Lamp", dipper: "The Big Dipper"})["accepted"]
    assert (stored(deps, dipper), stored(deps, bare)) == ("Chapter 596: The Big Dipper", "Chapter 7")
    with deps.store.reading() as s:
        named = s.works.get_work(work)
    assert (named.title, named.original_title) == ("Lamp", "燈")
    assert titles(client) == []


def test_a_bad_answer_is_not_stored_and_not_asked_for_again(book):
    client, deps, dipper, *_ = book
    got, = titles(client)
    answer(client, got, {dipper: "北斗"})
    assert stored(deps, dipper) == "Chapter 596:北斗七星"
    deps.titles.searched = None
    assert titles(client) == []


def test_titles_lost_with_a_worker_are_found_again(book):
    client, deps, dipper, *_ = book
    got, = titles(client)
    r = client.post(f"{V1}/results", json={"contract": "v1", "type": "failure", "lease_id": got["lease_id"], "kind": "retryable",
                                           "message": "x"})
    assert r.json()["accepted"] and titles(client) == []
    deps.titles.searched = None                                           # an hour later
    assert dipper in [t["id"] for t in titles(client)[0]["input"]["titles"]]


def test_a_title_changed_meanwhile_stays(book):
    client, deps, _, _, work = book
    got, = titles(client)
    with deps.store.session() as s:
        s.con.execute("UPDATE works SET title = 'My own name' WHERE id = ?", (work,))
    answer(client, got, {work: "Lamp"})
    with deps.store.reading() as s:
        assert s.works.get_work(work).title == "My own name"


def test_a_chapter_title_someone_typed_meanwhile_stays(book):
    client, deps, dipper, *_ = book
    got, = titles(client)
    with deps.store.session() as s:
        s.works.set_translated_title(dipper, "My own title")
    answer(client, got, {dipper: "The Big Dipper"})
    assert stored(deps, dipper) == "My own title"


def test_trouble_with_titles_does_not_lose_the_chapters(server, monkeypatch):
    client, deps, *_ = server

    def trouble(d):
        raise RuntimeError("the database is locked")

    monkeypatch.setattr(deps.titles, "lease", trouble)
    assert [x["input"]["type"] for x in lease(client, "translate", **CAN)] == ["translate"]


def test_titles_that_cannot_be_stored_are_only_refused(book, monkeypatch):
    client, deps, dipper, *_ = book
    got, = titles(client)

    def trouble(*_):
        raise RuntimeError("the database is locked")

    monkeypatch.setattr(deps.titles, "record", trouble)
    assert answer(client, got, {dipper: "The Big Dipper"})["accepted"] is False


def test_the_worker_answers_titles_and_chapters_together(server):
    from pathlib import Path

    from readaloud.apps.worker.source_http import HttpWorkSource
    from readaloud.core.ports.translation import GenerationResult
    from tests.unit.core.test_translate_stage import FakeEngine
    from .test_worker_end_to_end import _worker
    client, deps, _, data = server

    class Engine(FakeEngine):
        def generate(self, requests):
            if "title" in requests[0].messages[0]["content"]:
                return [GenerationResult(text="The Lamp", finish_reason="stop") for _ in requests]
            return super().generate(requests)

    deps.translate_config = {"model": {"prompt_template": "numbered_v1", "chunk_chars": 800}}
    with deps.store.session() as s:
        s.con.execute("UPDATE sections SET title = '第七章 燈', title_translated = NULL")
    w, _ = _worker(client, Path(data), {"used": 1000.0}, engine=Engine())
    w.long_poll_s = 0
    w.engines.ensure_awake = lambda: True
    assert w.translate_once() == "worked"
    assert w.stats["titles"] == 1 and w.stats["translated"] >= 1 and not w.stats["failures"]
    with deps.store.reading() as s:
        assert s.con.execute("SELECT COUNT(*) FROM sections WHERE title_translated = 'Chapter 7: The Lamp'").fetchone()[0]


def test_a_chapter_is_narrated_with_its_number_and_title(server):
    """Its title is handed out before the chapter itself, so the English one is there when the narration starts."""
    client, deps, *_ = server
    with deps.store.session() as s:
        s.con.execute("UPDATE sections SET title = '第三十章 燈', title_translated = 'Done' WHERE id != 'ch-novel-long-0029'")
        s.con.execute("UPDATE sections SET title = '第二十九章 燈', title_translated = NULL WHERE id = 'ch-novel-long-0029'")
    deps.titles.searched = deps.titles.clock()                            # the hourly search isn't what finds it
    deps.titles.waiting = {("section", "ch-novel-long-0001"): None}
    got, chapter = lease(client, "translate", **CAN)
    assert (got["input"]["type"], chapter["section_id"]) == ("titles", "ch-novel-long-0029")
    assert [t["id"] for t in got["input"]["titles"]] == ["ch-novel-long-0029"]
    assert answer(client, got, {"ch-novel-long-0029": "The Lamp of Ye Mo"})["accepted"]
    r = client.post(f"{V1}/results", json={"contract": "v1", "type": "translate_result", "lease_id": chapter["lease_id"],
                                           "blocks": [{"id": "s0029.b0001", "text": "He lit it."}, {"id": "s0029.b0002", "text": "It rained."}],
                                           "engine": {"id": "test"}})
    assert r.json()["accepted"]

    def narrated():
        return next(x for x in lease(client, "render", 20) if x["section_id"] == "ch-novel-long-0029")

    said = narrated()
    assert [(x["block_id"], x["text"]) for x in said["input"]["sentences"]] == [
        ("title", "Chapter 29: The Lamp of Yeh Mo."), ("s0029.b0001", "He lit it."), ("s0029.b0002", "It rained.")]
    with deps.store.session() as s:
        QueueService(s.queue, deps.clock, lease_seconds=deps.lease_seconds).give_back([said["lease_id"]])
    deps.say_titles = False
    plain = narrated()
    assert plain["input"]["sentences"][0]["text"] == "He lit it." and plain["config_hash"] != said["config_hash"]
