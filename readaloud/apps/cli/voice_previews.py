"""Make the voice preview clips that Settings plays. Run on the machine that has Kokoro:

    python -m readaloud.apps.cli.voice_previews [--config FILE] [--out DIR] [--voices af_heart,bm_george]
                                                [--force] [--device cpu]

(For a voice made in the workbench, ``readaloud.apps.cli.voices`` makes the clip when it adds the voice.)
Writes ``previews/<engine>/<voice>.mp3`` under ``server.data_dir`` (the shared drive), or under
``--out``. Existing clips are kept unless ``--force``: use it after changing the speed or the
preview text. Runs on the CPU by default, so it doesn't compete with a running worker's GPU.
"""

from __future__ import annotations

import argparse
from pathlib import Path

from ...adapters.audio.assemble import concat, encode_mp3
from ...adapters.tts.kokoro_voices import VOICES
from ...base.config import load_settings
from ...base.models import VoicePreset
from ...core.ports.tts import TTSEngine
from ...core.stages.render import Gaps
from ...core.voice_previews import PREVIEW_SENTENCES, preview_key
from ...core.voices import listed_preset

SENTENCE_GAP_S = 0.15   # same pause between sentences as the worker's renders


def make_clip(engine: TTSEngine, preset: VoicePreset, path: Path) -> float:
    """The preview sentences in one voice. Returns how many seconds they last."""
    sr = engine.capabilities.sample_rate
    gap = Gaps(SENTENCE_GAP_S, SENTENCE_GAP_S).for_voice(preset.pauses).sentence_s
    clips = [engine.synthesize(s, preset).samples for s in PREVIEW_SENTENCES]
    if any(c.size == 0 for c in clips):
        raise RuntimeError("the engine returned no audio for a sentence")
    audio = concat(clips, [gap] * (len(clips) - 1) + [0.0], sr)
    encode_mp3(audio, sr, path)
    return audio.size / sr


def make_previews(engine: TTSEngine, voices: list[str], root: Path, *, speed: float = 1.0,
                  force: bool = False) -> dict[str, str]:
    """voice id -> 'made', 'kept' or 'failed: ...'. One bad voice doesn't stop the others."""
    listed = {v.id: v for v in VOICES}
    out: dict[str, str] = {}
    for voice in voices:
        path = root / preview_key(engine.id, voice)
        if path.is_file() and not force:
            out[voice] = "kept"
        else:
            try:
                make_clip(engine, listed_preset(listed[voice], engine.id, speed), path)
                out[voice] = "made"
            except Exception as e:
                out[voice] = f"failed: {e}"
        print(f"{voice}: {out[voice]}", flush=True)
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="python -m readaloud.apps.cli.voice_previews")
    ap.add_argument("--config", type=Path)
    ap.add_argument("--out", type=Path, help="write here instead of server.data_dir")
    ap.add_argument("--voices", help="comma-separated voice ids (default: every voice in Settings)")
    ap.add_argument("--force", action="store_true", help="remake clips that exist")
    ap.add_argument("--device", default="cpu")
    a = ap.parse_args(argv)
    known = [v.id for v in VOICES]
    voices = [v.strip() for v in a.voices.split(",") if v.strip()] if a.voices else known
    unknown = [v for v in voices if v not in known]
    if unknown:
        ap.error(f"unknown voices: {', '.join(unknown)}")
    settings = load_settings(a.config)
    t = settings.tts
    root = a.out or settings.data_dir()
    if not root.is_dir():
        ap.error(f"{root} doesn't exist (is the shared drive connected?)")
    from ...adapters.tts.kokoro import KokoroEngine
    engine = KokoroEngine(lang_code=t.lang_code, device=a.device, sample_rate=t.sample_rate)
    result = make_previews(engine, voices, root, speed=t.speed, force=a.force)
    failed = [v for v, r in result.items() if r.startswith("failed")]
    print(f"{len(result) - len(failed)} of {len(result)} clips in {root / 'previews'}")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
