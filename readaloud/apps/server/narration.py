"""The voice chapters are narrated with, queueing a chapter for narration, and starting over with one that
needs no translation."""

from __future__ import annotations

from ...base.ids import content_hash
from ...base.models import Section, VoicePreset, Work
from ...base.vocab import JobState, Stage
from ...core.queue.rules import boost_for
from ...core.stages.validate import gate_source
from .deps import ServerDeps
from .section_docs import section_doc


VOICE = "voice"      # the voice chosen in Settings; until someone chooses, the config's tts.voice counts


def narration_preset(s, d: ServerDeps) -> VoicePreset:
    """What new renders are made with: engine and speed from config, the voice from Settings."""
    default = d.render_preset()
    voice = s.compat.setting(VOICE)
    return VoicePreset.single(voice, default.engine, default.speed, legacy=default.legacy) if voice else default


def choose_voice(s, d: ServerDeps, voice: str, now: str) -> int:
    """Chapters already waiting for narration get the new voice too: every chapter of an English book is
    queued for narration when it is added, so otherwise the choice would never reach that book.
    Returns how many changed."""
    s.compat.set_setting(VOICE, voice)
    preset = narration_preset(s, d)
    s.works.ensure_preset(preset, now)
    return s.queue.change_render_key(preset.hash, content_hash(preset.to_dict()), now)


def speech_rules(s, work_id: str) -> list[tuple[str, str]]:
    return [(r.find_text, r.replace_text) for r in s.rules.rules_for(Stage.SPEECH_PREP, work_id)]


def queue_render(s, d: ServerDeps, work: Work, section: Section, speech_hash: str, now: str) -> None:
    preset = narration_preset(s, d)
    s.works.ensure_preset(preset, now)
    s.queue.enqueue(section.id, Stage.RENDER, now, render_key=preset.hash, input_hash=speech_hash,
                    config_hash=content_hash(preset.to_dict()), priority_hint=boost_for(work.kind, section.ordinal))


def narrate_source_again(s, d: ServerDeps, work: Work, section: Section, now: str) -> bool:
    """For a chapter that needs no translation, "again" always starts from its own text, so today's word fixes
    reach it. False if the text is gone or can't be narrated."""
    doc = section_doc(s, d, section, work)
    if doc is None:
        return False
    outcome, records = gate_source(d.files, doc, speech_rules(s, work.id), now, cfg=d.validation)
    if not outcome.passed:
        return False
    for r in records:
        s.works.record_stage(r)
    s.queue.finish_active(section.id, JobState.CANCELLED, now)
    queue_render(s, d, work, section, outcome.speech_hash, now)
    return True
