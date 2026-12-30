"""Make the voice preview clips that Settings plays. Run on the machine that has Kokoro:

    python -m readaloud.apps.cli.voice_previews [--config FILE] [--out DIR] [--voices af_heart,bm_george]
                                                [--force] [--device cpu]

Writes ``previews/<engine>/<voice>.mp3`` under ``server.data_dir`` (the shared drive), or under
``--out``. Existing clips are kept unless ``--force``: use it after changing the speed or the
preview text. Runs on the CPU by default, so it doesn't compete with a running worker's GPU.
"""

from __future__ import annotations

import argparse
import os
from pathlib import Path

from ...adapters.audio.assemble import concat, encode_mp3
from ...base.config import load_settings
from ...base.models import VoicePreset
from ...core.ports.tts import TTSEngine
from ...core.voice_previews import PREVIEW_SENTENCES, preview_key

SENTENCE_GAP_S = 0.15   # same pause between sentences as the worker's renders


def make_previews(engine: TTSEngine, voices: list[str], root: Path, *, speed: float = 1.0,
                  force: bool = False) -> dict[str, str]:
    """voice id -> 'made', 'kept' or 'failed: ...'. One bad voice doesn't stop the others."""
    sr = engine.capabilities.sample_rate
    gaps = [SENTENCE_GAP_S] * (len(PREVIEW_SENTENCES) - 1) + [0.0]
    out: dict[str, str] = {}
    for voice in voices:
        path = root / preview_key(engine.id, voice)
        if path.is_file() and not force:
            out[voice] = "kept"
        else:
            try:
                preset = VoicePreset.single(voice, engine.id, speed)
                clips = [engine.synthesize(s, preset).samples for s in PREVIEW_SENTENCES]
                if any(c.size == 0 for c in clips):
                    raise RuntimeError("the engine returned no audio for a sentence")
                encode_mp3(concat(clips, gaps, sr), sr, path)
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
    if a.config:                             # the old app reads its config when imported
        os.environ["READ_ALOUD_CONFIG"] = str(a.config.resolve())
    from app.api.settings import VOICES      # the voice list moves out of app/ with voice settings
    known = [v["id"] for v in VOICES]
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
    # The configured lang_code for every voice, as the worker does: a preview sounds like a chapter.
    engine = KokoroEngine(lang_code=t.lang_code, device=a.device, sample_rate=t.sample_rate)
    result = make_previews(engine, voices, root, speed=t.speed, force=a.force)
    failed = [v for v, r in result.items() if r.startswith("failed")]
    print(f"{len(result) - len(failed)} of {len(result)} clips in {root / 'previews'}")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
