"""Your own narrator voices, made in CALVIN's voice workbench. Run on the worker's machine:

    python -m readaloud.apps.cli.voices add my_voice [--name "My voice"]    offer it in the app, or a new version of it
    python -m readaloud.apps.cli.voices list                                the voices added so far
    python -m readaloud.apps.cli.voices remove my_voice                     no longer offer it

``scripts/voices.bat add my_voice`` does the same. ``my_voice`` is the name it was saved under in the workbench
(``tts.workbench_voices`` in the config says where that is), or the path of its file.

Adding records the sample that Settings plays, which also shows that this machine can make the voice, and then
tells the server. It runs on the CPU, so the worker can keep running. ``--try FILE.mp3`` only records the sample.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import httpx

from ...adapters.tts.kokoro_voices import VOICES, pronunciation_of
from ...adapters.voice_effects import WorkbenchVoice, read_workbench
from ...base.config import load_settings
from ...contracts.v1 import Ack, AddVoice, VoiceList, VoicePresetV1, auth_headers
from ...core.ports.tts import TTSEngine
from ...core.voice_previews import added_preview_key
from ...core.voices import id_problem
from .voice_previews import make_clip


def find(voice: str, folder: str) -> Path:
    path = Path(voice)
    if path.suffix == ".json":
        found = path
    elif folder:
        found = Path(folder).expanduser() / f"{voice}.json"
    else:
        raise ValueError("say where the workbench saves voices (tts.workbench_voices in the config), or give the path of the voice's file")
    if not found.is_file():
        raise ValueError(f"there is no {found}")
    return found


def notes(voice: WorkbenchVoice) -> list[str]:
    out = [f"not taken over: {x}" for x in voice.left_out]
    if any(p.op == "pitch" for p in voice.preset.post):
        out.append("this voice uses the pitch effect, which makes narration take several times as long")
    return out


def add(engine: TTSEngine, voice: WorkbenchVoice, name: str, root: Path, client: httpx.Client) -> str | None:
    """Returns why the server didn't take it, or None."""
    make_clip(engine, voice.preset, root / added_preview_key(voice.preset.engine, voice.preset.hash))
    body = AddVoice(id=voice.preset.name, name=name, preset=VoicePresetV1.from_model(voice.preset))
    r = client.post("/internal/v1/voices", json=body.model_dump(mode="json"))
    r.raise_for_status()
    ack = Ack.model_validate(r.json())
    return None if ack.accepted else ack.reason or "no reason given"


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="voices", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--config", type=Path)
    todo = ap.add_subparsers(dest="todo", required=True)
    a_add = todo.add_parser("add")
    a_add.add_argument("voice")
    a_add.add_argument("--name", help="what the app calls it (default: from the file's name)")
    a_add.add_argument("--id", help="to keep it apart from another voice, or to replace one (default: the file's name)")
    a_add.add_argument("--try", dest="try_", type=Path, metavar="FILE.mp3", help="only record the sample, here")
    a_add.add_argument("--device", default="cpu")
    todo.add_parser("list")
    todo.add_parser("remove").add_argument("id")
    a = ap.parse_args(argv)
    settings = load_settings(a.config)
    api, t = settings.internal_api, settings.tts
    try:
        with httpx.Client(base_url=api.base_url.rstrip("/"), headers=auth_headers(api.token), timeout=api.request_timeout_seconds) as client:
            if a.todo == "list":
                r = client.get("/internal/v1/voices")
                r.raise_for_status()
                for v in VoiceList.model_validate(r.json()).voices:
                    print(f"{v.id}: {v.name} ({v.about})")
                return 0
            if a.todo == "remove":
                r = client.delete(f"/internal/v1/voices/{a.id}")
                r.raise_for_status()
                ack = Ack.model_validate(r.json())
                print(f"{a.id} is no longer offered; books narrated in it keep it" if ack.accepted else ack.reason)
                return 0 if ack.accepted else 1
            path = find(a.voice, t.workbench_voices)
            voice = read_workbench(json.loads(path.read_text(encoding="utf-8")), a.id or path.stem, t.engine, pronunciation_of)
            if problem := id_problem(voice.preset.name, {v.id: v for v in VOICES}):
                raise ValueError(problem + "; give another one with --id")
            for line in notes(voice):
                print(line)
            from ...adapters.tts.kokoro import KokoroEngine
            from ...adapters.voice_effects import WorkbenchEffects
            from ..worker.performer import Performer
            engine = Performer(KokoroEngine(lang_code=t.lang_code, device=a.device, sample_rate=t.sample_rate), WorkbenchEffects())
            if a.try_:
                print(f"{make_clip(engine, voice.preset, a.try_):.1f} s in {a.try_}")
                return 0
            if not settings.data_dir().is_dir():
                raise ValueError(f"{settings.data_dir()} doesn't exist (is the shared drive connected?)")
            name = a.name or path.stem.replace("_", " ").replace("-", " ").capitalize()
            if why_not := add(engine, voice, name, settings.data_dir(), client):
                raise ValueError(f"the server didn't take it: {why_not}")
            print(f"{name} is in the app now, under You")
            return 0
    except httpx.HTTPError as e:
        print(f"the server at {api.base_url} didn't answer as expected: {e}", file=sys.stderr)
    except ValueError as e:
        print(e, file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
