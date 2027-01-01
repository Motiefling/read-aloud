"""The SQL status (legacy_view.STATUS_SQL) must equal core.legacy.status.chapter_status for
every combination of facts. Builds one section per combination on an empty migrated DB."""

import itertools
from collections import Counter

from readaloud.adapters.persistence.sqlite import SqliteStore
from readaloud.adapters.persistence.sqlite.migrator import migrate
from readaloud.core.legacy.status import chapter_status

NOW = "2026-12-10 22:00:00"

ACTIVE = [None, "translate", "render", "translate+render", "acquire", "acquire+render"]   # pending/leased jobs
FAILED = [False, True]                                       # a failed (render) job
RENDER = [False, True]
TRANSLATE = [None, "done", "failed", "skipped"]
ACQUIRED = [False, True]


def _build(con):
    con.execute("INSERT INTO works (id, title, source_lang, kind, created_at, updated_at) "
                "VALUES ('w', 't', 'zh', 'web_serial', ?, ?)", (NOW, NOW))
    con.execute("INSERT INTO voice_presets (hash, name, body, created_at) VALUES ('p', 'p', '{}', ?)", (NOW,))
    combos = list(itertools.product(ACTIVE, FAILED, RENDER, TRANSLATE, ACQUIRED))
    for i, (active, failed, render, translate, acquired) in enumerate(combos, 1):
        sid = f"s{i:03d}"
        con.execute("INSERT INTO sections (id, work_id, ordinal, number, created_at) VALUES (?, 'w', ?, ?, ?)",
                    (sid, i, i, NOW))
        jobs = []
        if active:
            for k, st in enumerate(active.split("+")):
                jobs.append((st, "leased" if k else "pending"))
        if failed:
            jobs.append(("normalize", "failed"))   # a stage no active job above uses (UNIQUE per stage)
        for stage, state in jobs:
            pool = {"translate": "translate", "render": "render"}.get(stage, "acquire")
            con.execute("INSERT INTO jobs (id, section_id, stage, pool, state, input_hash, config_hash, created_at, "
                        "updated_at) VALUES (?, ?, ?, ?, ?, 'h', 'c', ?, ?)",
                        (f"{sid}-{stage}", sid, stage, pool, state, NOW, NOW))
        if render:
            con.execute("INSERT INTO renders (section_id, preset_hash, input_hash, alignment, created_at) "
                        "VALUES (?, 'p', 'h', 'none', ?)", (sid, NOW))
        if translate:
            con.execute("INSERT INTO stage_records (section_id, stage, state, input_hash, config_hash, updated_at) "
                        "VALUES (?, 'translate', ?, 'h', 'c', ?)", (sid, translate, NOW))
        if acquired:
            con.execute("INSERT INTO stage_records (section_id, stage, state, input_hash, config_hash, updated_at) "
                        "VALUES (?, 'acquire', 'done', 'h', 'c', ?)", (sid, NOW))
    return len(combos)


def test_sql_status_matches_python_rules_for_every_combination(tmp_path):
    db = tmp_path / "s.db"
    migrate(db, now=NOW)
    store = SqliteStore(db)
    with store.session() as s:
        n = _build(s.con)
        facts = s.works.section_facts(work_id="w")
        sql = s.works.statuses(work_id="w")
        listing = {c.id: c.status for c in s.works.chapter_listing("w")}
        counts = s.works.status_counts(["w"])["w"]
    assert len(facts) == len(sql) == len(listing) == n
    expected = {sid: chapter_status(f) for sid, f in facts.items()}
    assert sql == expected
    assert listing == expected
    assert counts == Counter(expected.values())
    assert set(expected.values()) == {"scraped", "translated", "error", "audio_ready", "pending"}


def test_removed_sections_are_left_out_of_lists_and_counts(tmp_path):
    db = tmp_path / "s.db"
    migrate(db, now=NOW)
    with SqliteStore(db).session() as s:
        _build(s.con)
        s.con.execute("UPDATE sections SET removed_at = ? WHERE ordinal <= 10", (NOW,))
        assert len(s.works.statuses(work_id="w")) == len(s.works.chapter_listing("w"))
        assert sum(s.works.status_counts(["w"])["w"].values()) == len(s.works.chapter_listing("w"))
        assert "s001" in s.works.statuses(section_id="s001")   # one section by id: removed or not


def test_one_narration_counts_only_its_own_audio_and_jobs(tmp_path):
    """Another voice's render, job or failure doesn't change what somebody who hears this one sees."""
    db = tmp_path / "s.db"
    migrate(db, now=NOW)
    with SqliteStore(db).session() as s:
        n = _build(s.con)                              # all audio is of preset 'p', the jobs of none in particular
        s.con.execute("INSERT INTO voice_presets (hash, name, body, created_at) VALUES ('q', 'q', '{}', ?)", (NOW,))
        for state in ("pending", "failed", "done"):    # preset 'q' on top, in turn
            s.con.execute("DELETE FROM jobs WHERE render_key = 'q'")
            s.con.execute("INSERT INTO jobs (id, section_id, stage, render_key, pool, state, input_hash, config_hash, created_at, updated_at) "
                          "SELECT 'q' || id, id, 'render', 'q', 'render', ?, 'h', 'c', ?, ? FROM sections", (state, NOW, NOW))
            for preset in ("p", "q"):
                facts = s.works.section_facts(work_id="w", preset=preset)
                sql = s.works.statuses(work_id="w", preset=preset)
                assert sql == {k: chapter_status(f) for k, f in facts.items()} and len(sql) == n
                assert {c.id: c.status for c in s.works.chapter_listing("w", preset=preset)} == sql
                assert s.works.status_counts(["w"], {"w": preset})["w"] == Counter(sql.values())
                assert any(f.has_render for f in facts.values()) is (preset == "p")
            s.con.execute("DELETE FROM jobs WHERE render_key = 'q'")
            assert s.works.statuses(work_id="w", preset="p") == s.works.statuses(work_id="w")
