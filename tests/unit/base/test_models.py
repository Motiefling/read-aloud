from dataclasses import FrozenInstanceError, replace

import pytest

from readaloud.base.models import Section, VoicePreset, Work
from readaloud.base.vocab import WorkKind


def _work(**kw):
    base = dict(id="w", title="T", source_lang="zh", kind=WorkKind.WEB_SERIAL,
                created_at="2025-01-01 00:00:00", updated_at="2025-01-01 00:00:00")
    return Work(**{**base, **kw})


def test_models_are_frozen():
    w = _work()
    with pytest.raises(FrozenInstanceError):
        w.title = "x"
    assert replace(w, title="x").title == "x"


def test_translation_needed_only_when_languages_differ():
    assert _work().needs_translation
    assert not _work(source_lang="en").needs_translation


def test_upload_kinds():
    assert WorkKind.UPLOAD_PDF.is_upload
    assert not WorkKind.WEB_SERIAL.is_upload


def test_voice_preset_round_trips_and_hash_is_stable():
    p = VoicePreset.single("af_bella", "kokoro", 1.0, legacy=True)
    assert p.name == "legacy-af_bella"
    again = VoicePreset.from_dict(p.to_dict())
    assert again == p and again.hash == p.hash
    # the legacy preset never collides with a fresh preset for the same voice
    assert VoicePreset.single("af_bella", "kokoro", 1.0).hash != p.hash
    assert VoicePreset.single("af_bella", "kokoro", 1.1).hash != VoicePreset.single("af_bella", "kokoro").hash


def test_section_defaults():
    s = Section(id="s", work_id="w", ordinal=1, created_at="2025-01-01 00:00:00")
    assert s.number is None and s.removed_at is None
