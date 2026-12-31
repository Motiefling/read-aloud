"""The voices a book is narrated with (one per person, so a book can have several narrations), queueing a chapter for narration, and starting over with one that
needs no translation."""

from __future__ import annotations

import json

from ...base.ids import content_hash
from ...base.models import Section, VoicePreset, Work
from ...base.vocab import JobState, Stage
from ...core.queue.rules import boost_for
from ...core.stages.validate import gate_source
from .deps import ServerDeps
from .section_docs import section_doc


VOICE = "voice"      # a user's setting; the shared one of before there was one per person counts until they choose


def voice_preset(s, d: ServerDeps, uid: str | None) -> VoicePreset:
    """What a book this user adds is narrated with: engine and speed from config, the voice they chose."""
    default = d.render_preset()
    own = s.library.settings(uid).get(VOICE) if uid else None
    voice = json.loads(own) if own else s.compat.setting(VOICE)
    return VoicePreset.single(voice, default.engine, default.speed, legacy=default.legacy) if voice else default


def main_narration(s, d: ServerDeps, work: Work, now: str) -> str:
    """The narration (a voice preset's hash) of a book for which nobody has chosen one: what it has, else what it
    is waiting for, else the voice of whoever added it."""
    known = [*s.works.narrations(work.id), *s.queue.narrations_waiting(work.id)]
    return known[0] if known else s.works.ensure_preset(voice_preset(s, d, work.added_by), now)


def narrations_wanted(s, d: ServerDeps, work: Work, now: str) -> list[VoicePreset]:
    """What new chapters are narrated with: every version somebody with the book on their shelf hears."""
    heard = s.library.narrations_heard(work.id)
    wanted = {h for h in heard if h}
    wanted |= s.queue.narrations_waiting(work.id).keys()       # asked for, and not finished yet
    if not wanted or None in heard:
        wanted.add(main_narration(s, d, work, now))
    return [p for h in sorted(wanted) if (p := s.works.preset(h)) is not None]


def start_narration(s, d: ServerDeps, uid: str, work_id: str, now: str) -> None:
    """A book somebody adds is narrated in their voice."""
    s.library.choose_narration(uid, work_id, s.works.ensure_preset(voice_preset(s, d, uid), now))


def choose_voice(s, d: ServerDeps, uid: str, voice: str, now: str) -> None:
    """For the books they add from now on, and those they added of which nothing has been narrated."""
    works = s.works.not_narrated_yet(uid)
    before = {w.id: s.library.narration(uid, w.id) or main_narration(s, d, w, now) for w in works}
    s.library.set_setting(uid, VOICE, json.dumps(voice), now)
    preset = voice_preset(s, d, uid)
    s.works.ensure_preset(preset, now)
    for w in works:
        if before[w.id] != preset.hash:
            s.library.change_narration(w.id, before[w.id], preset.hash)
            s.library.change_narration(w.id, None, preset.hash)
            s.queue.change_narration(w.id, before[w.id], preset.hash, content_hash(preset.to_dict()), now)


def speech_rules(s, work_id: str) -> list[tuple[str, str]]:
    return [(r.find_text, r.replace_text) for r in s.rules.rules_for(Stage.SPEECH_PREP, work_id)]


def queue_render(s, d: ServerDeps, work: Work, section: Section, speech_hash: str, now: str, *, asked: bool = False) -> None:
    for preset in narrations_wanted(s, d, work, now):
        queue_preset(s, work, section.id, section.ordinal, preset, speech_hash, now, asked=asked)


def queue_preset(s, work: Work, section_id: str, ordinal: int, preset: VoicePreset, speech_hash: str, now: str, *, asked: bool = False) -> None:
    s.queue.enqueue(section_id, Stage.RENDER, now, render_key=preset.hash, input_hash=speech_hash,
                    config_hash=content_hash(preset.to_dict()), priority_hint=boost_for(work.kind, ordinal, asked=asked))


def narrate_source_again(s, d: ServerDeps, work: Work, section: Section, now: str, *, asked: bool = False) -> bool:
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
    queue_render(s, d, work, section, outcome.speech_hash, now, asked=asked)
    return True
