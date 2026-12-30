"""The data-dir storage adapter and its legacy reader (step 7)."""

import pytest

from readaloud.adapters.persistence.sqlite.migrator import migrate
from readaloud.adapters.storage.datadir import DataDirStore, UnsafeKey, legacy_doc, split_paragraphs
from readaloud.apps.cli.verify_legacy_text import verify
from readaloud.base.models import Block, SectionDoc, TextLayer

from ..persistence.legacy_fixture import OPTIONS, characterization_db


def test_keys_cannot_escape_the_data_dir(tmp_path):
    s = DataDirStore(tmp_path)
    for bad in ("../x", "legacy/../../x", "/etc/passwd", "C:/x", "legacy/C:/x", ""):
        with pytest.raises(UnsafeKey):
            s.path(bad)
    assert s.path("legacy/novels/n/chapter_0001.zh.txt") == tmp_path / "novels" / "n" / "chapter_0001.zh.txt"
    assert s.path(r"legacy/novels\n\a.mp3") == tmp_path / "novels" / "n" / "a.mp3"


def test_read_text_is_exact(tmp_path):
    s = DataDirStore(tmp_path)
    raw = "第一段。\r\n\r\n第二段。\n".encode("utf-8")
    s.write_bytes("legacy/novels/n/chapter_0001.zh.txt", raw)
    assert s.read_text("legacy/novels/n/chapter_0001.zh.txt").encode("utf-8") == raw
    assert s.read_text("legacy/novels/n/missing.txt") is None
    assert s.exists("legacy/novels/n/chapter_0001.zh.txt")
    assert s.delete("legacy/novels/n/chapter_0001.zh.txt") and not s.delete("legacy/novels/n/chapter_0001.zh.txt")


def test_section_doc_round_trip(tmp_path):
    s = DataDirStore(tmp_path)
    doc = SectionDoc("w", "s", TextLayer("zh", blocks=(Block("s0001.b0001", "一"),)),
                     translation=TextLayer("en", alignment="none", text="One.\n"), meta={"k": 1})
    h = s.write_doc(doc)
    assert s.read_doc("w", "s") == doc and h.startswith("sha256:")
    assert s.read_doc("w", "other") is None
    assert s.audio_key("w", "s", "sha256:ab") == "audio/w/s/sha256-ab.mp3"


def test_legacy_doc_splits_source_into_blocks_and_keeps_translation_whole():
    doc = legacy_doc("w", "s", 12, "第一段。\r\n\r\n  \n第二段。\n", "One.\nTwo.\n")
    assert [b.id for b in doc.source.blocks] == ["s0012.b0001", "s0012.b0002"]
    assert doc.translation.alignment == "none" and doc.translation.full_text() == "One.\nTwo.\n"
    assert split_paragraphs("a\n\nb") == ["a", "b"]


def test_every_fixture_section_reads_back_identically(tmp_path):
    db = characterization_db(tmp_path / "f.db", tmp_path / "data")
    migrate(db, now="2026-12-10 22:00:00", options=OPTIONS)
    result = verify(db, tmp_path / "data")
    assert result["different"] == [] and result["missing_files"] == 0
    assert result["identical"] == 53 + 33     # every .zh.txt + every .en.txt the fixture wrote
    assert result["docs_round_tripped"] == 53
