"""Read every translation in the blind review pack aloud with Kokoro.

Temporary review tool. Reads ``blind_review/chapter_*.md`` and writes one MP3
per translation, using the
same Kokoro voice, speed, paragraph pauses and normalisation as production
(``app.pipeline.tts.generate_chapter_audio``). Translations whose text is
identical are synthesised once and copied.

Output, one folder per chapter file, named after it:
``blind_review/audio/chapter_<id>/chapter_<id> - Translation <letter>.mp3``.
Each MP3 is also tagged (title, album, track number) so players show which
chapter and translation it is.

Only the chapter files are read. Run with ``python -m bench.make_blind_audio``;
pass chapter ids to limit it (e.g. ``e03116b8_0299``). Existing MP3s are
skipped unless ``--force`` is given.
"""

from __future__ import annotations

import hashlib
import re
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from app.pipeline.tts import generate_chapter_audio, get_tts_engine

ROOT = Path(__file__).resolve().parent.parent
PACK = ROOT / "blind_review"
OUT = PACK / "audio"

_HEADING = re.compile(r"^## Translation ([A-Z])\s*$")


def translations(path: Path) -> dict[str, str]:
    """Return {letter: text} for each '## Translation X' section."""
    out: dict[str, list[str]] = {}
    current = None
    for line in path.read_text(encoding="utf-8").splitlines():
        m = _HEADING.match(line)
        if m:
            current = m.group(1)
            out[current] = []
        elif line.startswith("## ") or line.startswith("# "):
            current = None
        elif current:
            out[current].append(line)
    return {k: "\n".join(v).strip() for k, v in out.items()}


def tag_copy(src: Path, dest: Path, cid: str, letter: str) -> None:
    """Copy src to dest without re-encoding, setting the ID3 labels."""
    subprocess.run(
        ["ffmpeg", "-y", "-loglevel", "error", "-i", str(src), "-c", "copy",
         "-map_metadata", "-1", "-id3v2_version", "3",
         "-metadata", f"title=Chapter {cid} - Translation {letter}",
         "-metadata", f"album=Blind review - chapter {cid}",
         "-metadata", "artist=Blind review",
         "-metadata", f"track={ord(letter) - ord('A') + 1}",
         str(dest)],
        check=True,
    )


def main(argv: list[str]) -> None:
    force = "--force" in argv
    wanted = {a for a in argv if not a.startswith("--")}
    files = sorted(PACK.glob("chapter_*.md"))
    if wanted:
        files = [f for f in files if f.stem.removeprefix("chapter_") in wanted]
    OUT.mkdir(exist_ok=True)
    engine = get_tts_engine()

    t0 = time.time()
    for path in files:
        cid = path.stem.removeprefix("chapter_")
        done: dict[str, Path] = {}  # text hash -> mp3 already written
        folder = OUT / f"chapter_{cid}"
        folder.mkdir(exist_ok=True)
        for letter, text in translations(path).items():
            dest = folder / f"chapter_{cid} - Translation {letter}.mp3"
            digest = hashlib.sha1(text.encode("utf-8")).hexdigest()
            if dest.exists() and not force:
                done.setdefault(digest, dest)
                print(f"{dest.name}: exists, skipped", flush=True)
                continue
            if digest in done:
                tag_copy(done[digest], dest, cid, letter)
                print(f"{dest.name}: same text as {done[digest].name}, copied", flush=True)
                continue
            start = time.time()
            with tempfile.TemporaryDirectory() as tmp:
                mp3 = generate_chapter_audio(text, engine, Path(tmp), "x", 1)
                tag_copy(mp3, dest, cid, letter)
            done[digest] = dest
            print(f"{dest.name}: {len(text):,} chars in {time.time() - start:.0f}s", flush=True)
    print(f"Finished in {(time.time() - t0) / 60:.1f} min", flush=True)


if __name__ == "__main__":
    main(sys.argv[1:])
