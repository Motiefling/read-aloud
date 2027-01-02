"""Voices somebody made (D57): the recipe, reading the workbench's files, pauses and effects."""

import json

import numpy as np
import pytest

from readaloud.adapters.audio.assemble import join_phrases, trim_silence
from readaloud.adapters.tts.kokoro_voices import VOICES, name_of, pronunciation_of
from readaloud.adapters.voice_effects import WorkbenchEffects, read_workbench
from readaloud.adapters.voice_effects.settings import EFFECTS
from readaloud.apps.worker.performer import Performer
from readaloud.base.models import Pauses, PostOp, VoicePreset, VoiceWeight
from readaloud.contracts.v1 import VoicePresetV1
from readaloud.core.ports.tts import SentenceAudio, TTSCapabilities
from readaloud.core.stages.phrases import phrases
from readaloud.core.stages.render import Gaps, check_alignment, layout
from readaloud.core.voices import about, id_problem, listed_preset

SR = 24000
LISTED = {v.id: v for v in VOICES}
FULL = VoicePreset(name="mine", engine="kokoro", voices=(VoiceWeight("bm_george", 0.7), VoiceWeight("ff_siwis", 0.3)), speed=0.95,
                   post=(PostOp("tone", {"tilt_db": 2.0}),), pronunciation="en-gb", delivery="af_heart", pauses=Pauses(200.0, 300.0, 0.0, 0.0))


def workbench(**stages):
    off = {op: {"enabled": False} for op in EFFECTS}
    return {"version": 1, "name": "x", "notes": "", "created": "", "source": {"voice_a": "am_michael"}, **off, **stages}


def read(d):
    return read_workbench(d, "mine", "kokoro", pronunciation_of)


def tone(seconds=1.0, hz=150.0):
    t = np.arange(int(SR * seconds)) / SR
    return sum(np.sin(2 * np.pi * hz * k * (t + 0.002 * np.sin(6 * t))) / k for k in range(1, 20)).astype(np.float32) * 0.2


# ---------------- the recipe
def test_voices_from_before_keep_their_hashes():
    """Otherwise every finished chapter would count as narrated by somebody else."""
    assert VoicePreset.single("af_bella", "kokoro", 1.0, legacy=True).hash == "sha256:12b545c2897a1b89ef07365cc05bc540a740188aab2358cb645f06d18a4d4164"
    assert VoicePreset.single("af_bella", "kokoro").hash == "sha256:0ce473e02ba69d8104d9f0aad1b48129e817704748f818e32b8096cd7f224962"
    assert listed_preset(LISTED["af_bella"], "kokoro", 1.0, legacy=True) == VoicePreset.single("af_bella", "kokoro", 1.0, legacy=True)


def test_a_recipe_survives_the_database_and_the_way_to_the_worker():
    assert VoicePreset.from_dict(json.loads(json.dumps(FULL.to_dict()))) == FULL
    sent = VoicePresetV1.model_validate_json(VoicePresetV1.from_model(FULL).model_dump_json()).to_model()
    assert sent == FULL and sent.hash == FULL.hash
    assert FULL.needs == {"pronunciation:en-gb", "delivery", "pauses", "effect:tone"}
    assert not VoicePreset.single("af_bella", "kokoro", legacy=True).needs


def test_british_voices_read_british_english():
    george = listed_preset(LISTED["bm_george"], "kokoro", 1.0, legacy=True)
    assert george.pronunciation == "en-gb" and george.hash != VoicePreset.single("bm_george", "kokoro", legacy=True).hash
    assert {v.id for v in VOICES if v.pronunciation} == {v.id for v in VOICES if v.accent == "British"}
    assert [pronunciation_of(v) for v in ("bf_emma", "af_sky", "ff_siwis", "jm_kumo")] == ["en-gb", "en-us", "en-us", "en-us"]


def test_other_languages_read_english_in_an_english_rhythm():
    others = [v for v in VOICES if not v.language.endswith("English")]
    assert len(others) == 26 and len(VOICES) == 54 == len({v.full_name for v in VOICES}), "no two are called the same"
    siwis, kumo = (listed_preset(LISTED[v], "kokoro", 1.0, legacy=True) for v in ("ff_siwis", "jm_kumo"))
    assert (siwis.delivery, kumo.delivery) == ("af_heart", "am_michael") and siwis.needs == {"delivery"}
    assert LISTED["em_santa"].full_name == "Santa (Spanish)" and LISTED["am_santa"].full_name == "Santa"


def test_what_it_is_made_of():
    assert about(FULL, name_of) == "Mix of George and Siwis, with Heart’s rhythm, with effects"
    assert about(VoicePreset.single("ff_siwis", "kokoro"), name_of) == "Made from Siwis"


@pytest.mark.parametrize("id", ["af_bella", "legacy-x", "Mine", "../x", "", "a" * 65])
def test_ids_that_cannot_be_used(id):
    assert id_problem(id, LISTED) and id_problem("mine", LISTED) is None


# ---------------- the workbench's files
def test_a_mix_with_borrowed_rhythm():
    v = read(workbench(source={"voice_a": "bm_lewis", "voice_b": "af_sky", "blend": 0.28, "prosody_from": "af_heart", "speed": 1.25,
                               "pronounce": {"CALVIN": "Calvin"}}))
    assert v.preset == VoicePreset(name="mine", engine="kokoro", voices=(VoiceWeight("bm_lewis", 0.72), VoiceWeight("af_sky", 0.28)),
                                   speed=1.25, pronunciation="en-gb", delivery="af_heart") and not v.left_out


@pytest.mark.parametrize("source", [{"voice_b": "af_sky", "blend": 0.0}, {"voice_b": "", "blend": 0.5}])
def test_a_second_voice_that_is_not_in_use(source):
    assert read(workbench(source={"voice_a": "am_michael", **source})).preset.voices == (VoiceWeight("am_michael"),)


def test_effects_keep_the_workbenchs_order_and_say_everything():
    post = read(workbench(tone={"enabled": True, "tilt_db": 2}, pitch={"enabled": True, "flatten": 0.5})).preset.post
    assert [p.op for p in post] == ["pitch", "tone"]
    assert post[1].params["tilt_db"] == 2.0 and post[1].params["highpass_hz"] == 120.0


def test_what_is_left_out_is_said():
    v = read(workbench(source={"voice_a": "am_michael", "pronounce": {"Qi": "chee"}}, tone={"enabled": True, "sparkle": 3}, reverb={"mix": 1},
                       pitch={"enabled": True, "flatten": 0.0}))
    assert [p.op for p in v.preset.post] == ["tone"]
    said = " ".join(v.left_out)
    assert all(x in said for x in ("Qi", "tone.sparkle", "reverb", "pitch effect")) and len(v.left_out) == 4


def test_even_and_separate_pauses():
    assert read(workbench(cadence={"enabled": True, "gap_ms": 180})).preset.pauses == Pauses(180, 180)
    assert read(workbench(cadence={"enabled": True, "separate": True, "sentence_ms": 400})).preset.pauses == Pauses(0, 400, 700, 1500)
    none = read(workbench(cadence={"enabled": True, "separate": True, "sentence_ms": 0, "paragraph_ms": 0, "scene_ms": 0})).preset.pauses
    gaps = Gaps(0.15, 0.7).for_voice(none)
    assert gaps.sentence_s == gaps.block_s == gaps.scene_s == 0.001, "a pause set to 0 isn't the app's own"
    assert read(workbench(cadence={"enabled": False, "gap_ms": 180})).preset.pauses is None


@pytest.mark.parametrize("d", [{"version": 2, "source": {}}, {"version": 1}, {"colors": []}])
def test_another_kind_of_file_is_refused(d):
    with pytest.raises(ValueError):
        read(d)


# ---------------- pauses
def test_phrases():
    assert phrases("At 4:30, Mr. Hale—or so he said—left; \"Well,\" she said, 1,284 steps.") == [
        "At 4:30,", "Mr. Hale—or so he said—left;", "\"Well,\"", "she said,", "1,284 steps."]
    assert phrases("Nothing to cut") == ["Nothing to cut"]


def test_phrases_are_joined_with_exactly_the_gap():
    quiet = np.zeros(SR // 2, dtype=np.float32)
    clip = np.concatenate([quiet, np.full(SR, 0.5, dtype=np.float32), quiet])
    pad = int(SR * 0.015)
    assert trim_silence(clip, SR).size == SR + 2 * pad
    joined = join_phrases([clip, quiet, clip], 0.2, SR)           # the silent one adds no second gap
    assert joined.size == 2 * (SR + 2 * pad) + int(0.2 * SR)


def test_a_voices_own_pauses_between_sentences_paragraphs_and_scenes():
    sentences = [("a", 0, 1.0), ("a", 1, 1.0), ("b", 2, 0.0), ("c", 3, 1.0)]      # b is ***
    usual = Gaps(0.15, 0.7)
    assert usual.for_voice(None) == usual.for_voice(Pauses(phrase_ms=100)) == usual
    g = usual.for_voice(Pauses(0, 400, 900, 2000))
    gaps, spans, total = layout(sentences, sentence_gap_s=g.sentence_s, block_gap_s=g.block_s, scene_gap_s=g.scene_s)
    assert gaps == [0.4, 1.0, 1.0, 0.0] and not check_alignment(spans, total)
    assert layout(sentences, sentence_gap_s=0.15, block_gap_s=0.7)[0] == [0.15, 0.7, 0.7, 0.0]


# ---------------- a voice being performed
class Engine:
    id = "kokoro"
    capabilities = TTSCapabilities(sample_rate=SR, voice_features=frozenset({"delivery", "pronunciation:en-gb"}))
    loaded = False

    def __init__(self):
        self.said = []

    def synthesize(self, text, preset):
        self.said.append(text)
        return SentenceAudio(tone(), SR)


class NoEffects:
    supported = frozenset()


def test_the_performer_cuts_speaks_and_applies_effects():
    pytest.importorskip("pedalboard")
    engine = Engine()
    p = Performer(engine, WorkbenchEffects())
    out = p.synthesize("First, second.", FULL)
    assert engine.said == ["First,", "second."] and abs(out.samples.size / SR - 2.2) < 0.01
    plain = Performer(engine, NoEffects()).synthesize("First, second.", VoicePreset(name="m", engine="kokoro", voices=FULL.voices))
    assert engine.said[-1] == "First, second." and np.array_equal(plain.samples, tone())


def test_a_voice_it_cannot_do_is_refused_not_narrated_differently():
    with pytest.raises(ValueError, match="effect:tone"):
        Performer(Engine(), NoEffects()).synthesize("Hello.", FULL)


# ---------------- effects
def test_every_effect_changes_the_sound_and_keeps_its_length():
    pytest.importorskip("pedalboard"), pytest.importorskip("pyworld")
    fx, x = WorkbenchEffects(), tone()
    assert fx.supported == set(EFFECTS)
    for op in EFFECTS:
        y = fx.apply(x, SR, (PostOp(op),))
        assert y.dtype == np.float32 and abs(y.size - x.size) <= SR * 0.005 and np.isfinite(y).all(), op
        assert not np.allclose(y[: x.size // 2], x[: x.size // 2], atol=1e-3), op


@pytest.mark.parametrize("samples", [1, 10, 100, 1000])
def test_a_tiny_or_silent_clip_does_not_cost_the_chapter(samples):
    pytest.importorskip("pedalboard"), pytest.importorskip("pyworld")
    everything = tuple(PostOp(op, {"deess_db": 6.0} if op == "tone" else {}) for op in EFFECTS)
    for clip in (np.zeros(samples, dtype=np.float32), tone()[:samples]):
        assert np.isfinite(WorkbenchEffects().apply(clip, SR, everything)).all()


def test_unknown_effects_and_settings_are_errors():
    for post in (PostOp("reverb"), PostOp("tone", {"sparkle": 1})):
        with pytest.raises(ValueError, match="unknown"):
            WorkbenchEffects().apply(tone(), SR, (post,))
