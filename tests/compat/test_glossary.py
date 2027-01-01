"""Pinned terms on their way to the worker, and the words it had to guess on their way back."""

import sqlite3

import pytest

from readaloud.adapters.persistence.sqlite.migrator import migrate
from readaloud.base.models import ReplacementRule
from readaloud.base.vocab import Stage
from readaloud.core.ports.rules import Guess
from tests.characterization import fixture_data
from tests.characterization.fixture_data import USER_A, USER_B

from .conftest import IMPORT_OPTIONS, _old_schema_db
from .test_internal_v1 import V1, lease, server  # noqa: F401  (fixture)

KNOWS = {"capabilities": {"supports_glossary": True}}
LOGIN = {"Tailscale-User-Login": USER_A}
OF_ALL_BOOKS = [{"source": "元婴", "target": "Nascent Soul"}, {"source": "梼杌", "target": "Taowu"}]
BOOK = "novel-long"


def add(deps, find, use, work=BOOK):
    with deps.store.session() as s:
        s.rules.save_rule(ReplacementRule(id=find, stage=Stage.TRANSLATE, work_id=work, find_text=find, replace_text=use,
                                          created_at="2026-01-01 00:00:00", updated_at="2026-01-01 00:00:00"))


def test_terms_travel_beside_the_text_and_other_rules_change_it(server):
    client, deps, *_ = server
    add(deps, "第二段", "Part Two")
    add(deps, "内容", "")
    got = lease(client, "translate", **KNOWS)[0]["input"]
    assert [b["text"] for b in got["blocks"]] == ["第29章 。", "第二段。"]
    assert got["glossary"][0] == {"source": "第二段", "target": "Part Two"}          # the book's own come first
    assert all(t in got["glossary"] for t in OF_ALL_BOOKS)


def test_a_fix_for_part_of_a_term_leaves_the_term_alone(server):
    client, deps, *_ = server
    add(deps, "第", "")
    add(deps, "第二段", "Part Two")
    assert [b["text"] for b in lease(client, "translate", **KNOWS)[0]["input"]["blocks"]] == ["29章 内容。", "第二段。"]


def test_the_same_for_a_worker_from_before(server):
    client, deps, *_ = server
    add(deps, "第", "")
    add(deps, "第二段", "Part Two")
    assert [b["text"] for b in lease(client, "translate")[0]["input"]["blocks"]] == ["29章 内容。", "Part Two。"]


def test_a_worker_from_before_gets_them_in_the_text(server):
    client, deps, *_ = server
    add(deps, "第二段", "Part Two")
    got = lease(client, "translate")[0]["input"]
    assert got["glossary"] == [] and [b["text"] for b in got["blocks"]] == ["第29章 内容。", "Part Two。"]


@pytest.fixture
def guessed(server):
    client, deps, *_ = server
    for guesses in ([("沈师傅", 2, "沈师傅来了", "Shen Shifu came"), ("修", 9, "他修", "he fixed")],
                    [("沈师傅", 5, "是沈师傅", "it was Master Chen"), ("元婴期", 3, "", "")]):
        got = lease(client, "translate", **KNOWS)[0]
        answer = {"contract": "v1", "type": "translate_result", "lease_id": got["lease_id"], "engine": {"id": "test"},
                  "blocks": [{"id": b["id"], "text": "Chapter 29: Ye Mo arrives."} for b in got["input"]["blocks"]],
                  "guesses": [dict(zip(("source", "times", "context", "english"), g)) for g in guesses]}
        assert client.post(f"{V1}/results", json=answer).json()["accepted"]
    return client, deps


def ask(client, login=LOGIN):
    return client.get(f"/api/v2/works/{BOOK}/guesses", headers=login)


def test_guesses_are_counted_over_the_book_without_what_is_pinned(guessed):
    client, deps = guessed
    assert ask(client).json() == {"work_id": BOOK, "total": 2, "guesses": [
        {"source": "沈师傅", "times": 7, "chapters": 2, "context": "是沈师傅", "english": "it was Master Chen"},
        {"source": "修", "times": 9, "chapters": 1, "context": "他修", "english": "he fixed"}]}
    add(deps, "沈师傅", "Master Shen")
    assert [g["source"] for g in ask(client).json()["guesses"]] == ["修"]


@pytest.mark.parametrize("find", ["沈师傅", "沈師傅", "沈師"])
def test_a_fix_in_either_script_takes_the_guess_off_the_list(guessed, find):
    client, deps = guessed
    with deps.store.session() as s:
        section = s.con.execute("SELECT section_id FROM term_guesses WHERE source = '沈师傅'").fetchone()[0]
        s.rules.save_guesses(section, [Guess("沈师傅", 9, "", "", original="沈師傅")], "2026-01-02 00:00:00")
    add(deps, find, "Master Shen")
    assert "沈师傅" not in [g["source"] for g in ask(client).json()["guesses"]]


def test_a_word_can_be_taken_off_the_list_and_put_back(guessed):
    client, _ = guessed
    for hidden, left in ((True, ["修"]), (True, ["修"]), (False, ["沈师傅", "修"])):
        r = client.patch(f"/api/v2/works/{BOOK}/guesses", json={"source": "沈师傅", "hidden": hidden}, headers=LOGIN)
        assert [g["source"] for g in r.json()["guesses"]] == left
    assert [g["source"] for g in ask(client).json()["guesses"]] == ["沈师傅", "修"]


def test_the_guesses_of_a_private_work_are_private(guessed):
    client, deps = guessed
    with deps.store.session() as s:
        s.con.execute("UPDATE works SET visibility = 'private', added_by = ? WHERE id = ?", (USER_A, BOOK))
    other = {"Tailscale-User-Login": USER_B}
    assert ask(client).status_code == 200 and ask(client, other).status_code == 404
    assert client.patch(f"/api/v2/works/{BOOK}/guesses", json={"source": "修", "hidden": True}, headers=other).status_code == 404


def test_a_chapter_translated_again_has_only_its_new_guesses(guessed):
    _, deps = guessed
    with deps.store.session() as s:
        section = s.con.execute("SELECT section_id FROM term_guesses WHERE source = '修'").fetchone()[0]
        s.rules.save_guesses(section, [], "2026-01-02 00:00:00")
        assert [(g.source, g.times) for g in s.rules.guesses(BOOK)] == [("元婴期", 3), ("沈师傅", 5)][::-1]


def test_deleting_a_work_takes_its_guesses_along(guessed):
    client, deps = guessed
    client.patch(f"/api/v2/works/{BOOK}/guesses", json={"source": "修", "hidden": True}, headers=LOGIN)
    with deps.store.session() as s:
        s.works.remove_work(BOOK, "2026-01-02 00:00:00")
        assert s.con.execute("SELECT (SELECT COUNT(*) FROM term_guesses) + (SELECT COUNT(*) FROM hidden_guesses)").fetchone()[0] == 0


def test_0014_adds_the_first_terms_but_not_over_somebodys_own(tmp_path):
    db, data = tmp_path / "a.db", tmp_path / "data"
    _old_schema_db(db)
    data.mkdir()
    fixture_data.seed(db, data)
    migrate(db, now="2026-01-01 00:00:00", options=IMPORT_OPTIONS, target=11)
    the_book = "34b448b7-61a8-4641-a5e5-d9f35cbaa351"
    con = sqlite3.connect(db)
    con.execute("UPDATE works SET removed_at = NULL WHERE id = 'novel-long'")
    con.execute("INSERT INTO works (id, title, source_lang, kind, created_at, updated_at) VALUES (?, 'x', 'zh', 'web_serial', '', '')", (the_book,))
    con.execute("INSERT INTO replacement_rules (id, stage, work_id, find_text, replace_text, created_at, updated_at) "
                "VALUES ('mine', 'translate', NULL, '元嬰', 'Infant Soul', '', ''), ('too', 'translate', NULL, '張大師', 'Grandmaster Zhang', '', '')")
    con.commit()
    report = migrate(db, now="2026-01-01 00:00:00")
    assert report["glossary"] == {"first_terms": 3}
    rules = con.execute("SELECT find_text, replace_text, work_id FROM replacement_rules WHERE stage = 'translate' "
                        "AND (created_by IS NULL AND created_at = '2026-01-01 00:00:00' OR id = 'mine')").fetchall()
    assert {r[:2] for r in rules if r[2] is None} >= {("元嬰", "Infant Soul"), ("梼杌", "Taowu")}
    assert ("元婴", "Nascent Soul", None) not in rules
    assert {r[0] for r in rules if r[2] == the_book} == {"张逸风", "风大师"}
