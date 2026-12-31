"""Which narration of a work somebody new hears (library_repo._SHARED_NARRATION)."""

import pytest

from readaloud.adapters.persistence.sqlite import SqliteStore
from readaloud.adapters.persistence.sqlite.migrator import migrate

NOW = "2026-12-10 22:00:00"


@pytest.fixture
def work(tmp_path):
    """Added by "adder"; `narrated(preset, n)` gives its first n chapters a render."""
    db = tmp_path / "s.db"
    migrate(db, now=NOW)
    with SqliteStore(db).session() as s:
        for user in ("other", "adder", "new"):
            s.library.ensure_user(user, NOW)
        s.con.execute("INSERT INTO works (id, title, source_lang, kind, added_by, created_at, updated_at) "
                      "VALUES ('w', 't', 'zh', 'web_serial', 'adder', ?, ?)", (NOW, NOW))
        for preset in ("bella", "michael"):
            s.con.execute("INSERT INTO voice_presets (hash, name, body, created_at) VALUES (?, ?, '{}', ?)", (preset, preset, NOW))
        for n in (1, 2, 3):
            s.con.execute("INSERT INTO sections (id, work_id, ordinal, number, created_at) VALUES (?, 'w', ?, ?, ?)", (f"s{n}", n, n, NOW))

        def narrated(preset, chapters):
            for n in range(1, chapters + 1):
                s.con.execute("INSERT INTO renders (section_id, preset_hash, input_hash, alignment, created_at) "
                              "VALUES (?, ?, 'h', 'none', ?)", (f"s{n}", preset, NOW))
        s.narrated = narrated
        yield s


def _heard_by_somebody_new(s):
    before = s.library.narration("new", "w")
    assert s.library.ensure_entry("new", "w", NOW).preset_hash == before    # the same once it is on their shelf
    return before


def test_nobody_has_chosen(work):
    work.narrated("bella", 2)
    assert _heard_by_somebody_new(work) is None


@pytest.mark.parametrize("adders, others", [("bella", "michael"), ("michael", "bella")])
def test_among_equals_the_adders(work, adders, others):
    work.narrated("bella", 2)
    work.narrated("michael", 2)
    for user, preset in (("other", others), ("adder", adders)):
        work.library.ensure_entry(user, "w", NOW)
        work.library.choose_narration(user, "w", preset)
    assert _heard_by_somebody_new(work) == adders


def test_the_one_with_the_most_chapters_even_if_the_adder_has_another(work):
    work.narrated("bella", 3)
    work.narrated("michael", 1)
    work.library.ensure_entry("adder", "w", NOW)
    work.library.choose_narration("adder", "w", "michael")
    assert _heard_by_somebody_new(work) == "bella"


def test_nothing_narrated_yet(work):
    work.library.ensure_entry("adder", "w", NOW)
    work.library.choose_narration("adder", "w", "michael")
    assert _heard_by_somebody_new(work) == "michael"
