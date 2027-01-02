"""Has the worker record the samples of voices people imported (DESIGN_LOG D59).

To the worker a sample is a narration like any other: a few sentences and a voice, so workers need nothing new for it.
Samples aren't jobs: no work or section owns them, and one that gets lost is found again, because a voice without its
clip is a voice that still waits for it. The voices are searched for those once after a start."""

from __future__ import annotations

import threading
from datetime import timedelta

from ...base.ids import content_hash, new_id
from ...base.models import VoicePreset
from ...contracts.v1 import Lease, RenderInput, RenderResult, SentenceRef, VoicePresetV1
from ...core.voice_previews import PREVIEW_SENTENCES, added_preview_key

PLACE = "samples"            # the worker writes to audio/samples/<voice>/, from where the clip moves to its own place
GIVE_UP_AFTER = 3
WAIT_FOR_WORKER = timedelta(minutes=10)


class SampleDesk:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.searched = False
        self.waiting: dict[str, VoicePreset] = {}          # by the preset's hash, in order
        self.out: dict[str, tuple[VoicePreset, object]] = {}     # lease id -> voice, until when
        self.tries: dict[str, int] = {}
        self.problems: dict[str, str] = {}                 # why a voice has no sample and won't get one by itself

    def add(self, preset: VoicePreset) -> None:
        with self.lock:
            self.tries.pop(preset.hash, None)
            self.problems.pop(preset.hash, None)
            self.waiting[preset.hash] = preset

    def lease(self, d, features: list[str]) -> Lease | None:
        if not self.searched:
            self._search(d)
        now = d.clock.now()
        with self.lock:
            for id, (preset, until) in list(self.out.items()):
                if until < now:                            # the worker was switched off meanwhile
                    del self.out[id]
                    self.waiting[preset.hash] = preset
            preset = next((p for p in self.waiting.values() if p.needs <= set(features)), None)
            if preset is None:
                return None
            del self.waiting[preset.hash]
            lease_id, until = f"sample-{new_id()}", now + WAIT_FOR_WORKER
            self.out[lease_id] = (preset, until)
        config = {"preset": preset.to_dict()}
        sentences = [SentenceRef(block_id=PLACE, index=i, text=t) for i, t in enumerate(PREVIEW_SENTENCES)]
        return Lease(lease_id=lease_id, job_id=lease_id, stage="render", work_id=PLACE, section_id=preset.name, expires_at=until,
                     input=RenderInput(sentences=sentences, preset=VoicePresetV1.from_model(preset), render_key=preset.hash),
                     config=config, config_hash=content_hash(config))

    def _search(self, d) -> None:
        with d.store.reading() as s:
            presets = [s.works.preset(v.preset_hash) for v in s.voices.voices()]
        for p in presets:
            if p is not None and not d.files.exists(added_preview_key(p.engine, p.hash)):
                with self.lock:
                    self.waiting.setdefault(p.hash, p)
        self.searched = True

    def owns(self, lease_id: str) -> bool:
        return lease_id.startswith("sample-")

    def record(self, d, msg) -> str | None:
        """Returns what was wrong with it, or None. It is tried a few times before the voice is called a failure."""
        with self.lock:
            preset, _ = self.out.pop(msg.lease_id, (None, None))
        if preset is None:
            return "nobody waits for this sample any more"
        try:
            why = self._keep(d, preset, msg)
        except OSError as e:
            why = f"the shared drive can't be reached: {e}"
        if why:
            with self.lock:
                self.tries[preset.hash] = self.tries.get(preset.hash, 0) + 1
                if self.tries[preset.hash] < GIVE_UP_AFTER:
                    self.waiting[preset.hash] = preset
                else:
                    self.problems[preset.hash] = why
        return why

    @staticmethod
    def _keep(d, preset: VoicePreset, msg) -> str | None:
        if not isinstance(msg, RenderResult):
            return msg.message if msg.type == "failure" else f"a {msg.type} is no sample"
        written = d.files.audio_key(PLACE, preset.name, preset.hash)
        if msg.duration_s < 1:
            return "the voice said nothing"
        clip = d.files.read_bytes(written)
        if clip is None or len(clip) != msg.bytes:
            return "the recording isn't on the shared drive"
        d.files.write_bytes(added_preview_key(preset.engine, preset.hash), clip)
        d.files.delete_prefix(f"audio/{PLACE}/{preset.name}/")
        return None
