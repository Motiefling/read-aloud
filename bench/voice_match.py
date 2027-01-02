"""Does a voice sound the same here as in CALVIN's voice workbench? The effects are a copy, so this finds the copies
drifting apart. Run it on the worker's machine, after changing either side:

    python -m bench.voice_match --workbench "C:/path/to/CALVIN" [--device cpu] [--out report.json]

It says a few sentences in several workbench voices with both programs and compares the samples, each effect alone on
the same recording first. The workbench's loudness stage is left out on both sides (here a chapter is levelled as a whole).
Kokoro adds random noise to everything it says, so no two recordings are equal, in either program. Here both get the
same noise. Use the CPU: a GPU adds small differences of its own.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from pathlib import Path

import numpy as np

from readaloud.adapters.tts.kokoro import KokoroEngine
from readaloud.adapters.tts.kokoro_voices import pronunciation_of
from readaloud.adapters.voice_effects import WorkbenchEffects, read_workbench
from readaloud.apps.worker.performer import Performer
from readaloud.base.models import PostOp

SENTENCES = ("I read the whole file, checked every number, and found only one small difference.",
             "Would you like me to keep going, or should we stop here for tonight?", "Yes.")
ONLY = {op: {"enabled": False} for op in ("pitch", "metallic", "lofi", "tone", "speaker")}
VOICES = {
    "plain": {"source": {"voice_a": "am_michael"}},
    "british": {"source": {"voice_a": "bm_george", "speed": 0.9}},
    "mix": {"source": {"voice_a": "am_michael", "voice_b": "ff_siwis", "blend": 0.28}},
    "mix with borrowed rhythm": {"source": {"voice_a": "bm_lewis", "voice_b": "af_sky", "blend": 0.4, "prosody_from": "af_heart"}},
    "even phrasing": {"source": {"voice_a": "af_heart"}, "cadence": {"enabled": True, "gap_ms": 180}},
    "every effect": {"source": {"voice_a": "am_michael", "speed": 0.95}, "pitch": {"enabled": True, "flatten": 0.5, "quantize": True, "formant_shift": 0.8},
                     "metallic": {"enabled": True, "chorus_mix": 0.2}, "lofi": {"enabled": True}, "speaker": {"enabled": True},
                     "tone": {"enabled": True, "tilt_db": 2, "warmth_db": 3, "deess_db": 6}},
}


def difference_db(a: np.ndarray, b: np.ndarray) -> float | None:
    """How loud the difference is beside the sound itself. None: not the same length. -120: none at all."""
    if a.size != b.size:
        return None
    return round(max(-120.0, float(10 * np.log10((np.mean((a - b) ** 2.0) + 1e-20) / (np.mean(b ** 2.0) + 1e-20)))), 1)


def same_noise() -> None:
    """Kokoro draws the same noise for the same text, whichever program asks."""
    import torch
    from kokoro import KModel
    speak = KModel.forward_with_tokens

    def seeded(*args, **kwargs):
        torch.manual_seed(0)
        return speak(*args, **kwargs)

    KModel.forward_with_tokens = seeded


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--workbench", type=Path, required=True)
    ap.add_argument("--device", default="cpu")
    ap.add_argument("--out", type=Path)
    a = ap.parse_args(argv)
    sys.path.append(str(a.workbench))
    from calvin.voice.chain import Renderer, run_chain
    from calvin.voice.settings import STAGES, VoiceChainSettings
    from calvin.voice.synth import KokoroSynth
    import calvin.voice.effects as theirs_effects
    theirs_effects.output = lambda audio, sr, s: audio               # its loudness stage

    same_noise()
    ours, synth = Performer(KokoroEngine(device=a.device), WorkbenchEffects()), KokoroSynth(a.device)
    ours.synthesize("Warming up.", read_workbench({"version": 1, "source": {}, **ONLY}, "x", "kokoro", pronunciation_of).preset)
    their = Renderer(synth)
    worst, report = -120.0, {"effects": {}, "voices": {}}

    def note(where: str, name: str, db: float | None, extra: str = "") -> None:
        nonlocal worst
        report[where][name] = db
        worst = max(worst, 0.0 if db is None else db)
        print(f"{name:28} {'another length' if db is None else f'{db} dB'}{extra}", flush=True)

    speech = synth.synthesize(SENTENCES[0], VoiceChainSettings().source)
    for op in ONLY:
        d = {"version": 1, **ONLY, op: {"enabled": True}}
        s = VoiceChainSettings.from_dict(d)
        t = time.perf_counter()
        mine = ours.effects.apply(speech, 24000, (PostOp(op, {k: v for k, v in asdict(getattr(s, op)).items() if k != "enabled"}),))
        took = time.perf_counter() - t
        note("effects", op, difference_db(mine, run_chain(speech, 24000, s).audio), f"   {speech.size / 24000 / took:.0f} times as fast as it is spoken")
    pitch, n = (PostOp("pitch", {"flatten": 0.5}),), 8
    for loops in (1, 2):                                             # the worker narrates in two threads
        t = time.perf_counter()
        with ThreadPoolExecutor(loops) as pool:
            list(pool.map(lambda _: ours.effects.apply(speech, 24000, pitch), range(n)))
        speed = report[f"pitch_x_{loops}_threads"] = round(n * speech.size / 24000 / (time.perf_counter() - t), 1)
        print(f"pitch effect in {loops} thread(s): {speed} times as fast as it is spoken")
    unknown = set(STAGES) - {"source", "cadence", "output", *ONLY}
    if unknown:
        print("stages this app doesn't know:", ", ".join(sorted(unknown)))
    for name, d in VOICES.items():
        d = {"version": 1, **ONLY, **d}
        voice, s = read_workbench(d, "x", "kokoro", pronunciation_of), VoiceChainSettings.from_dict(d)
        for i, text in enumerate(SENTENCES):
            b = their.render(text, s).audio
            note("voices", f"{name}, {i + 1}", difference_db(ours.synthesize(text, voice.preset).samples, b))
        if voice.left_out:
            print("   left out:", "; ".join(voice.left_out))
    if a.out:
        a.out.write_text(json.dumps(report, indent=1), encoding="utf-8")
    print("the same" if worst < -60 and not unknown else "NOT the same")
    return 0 if worst < -60 and not unknown else 1


if __name__ == "__main__":
    raise SystemExit(main())
