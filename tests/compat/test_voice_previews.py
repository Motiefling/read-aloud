"""Voice previews (D20): clips are made by the CLI and served from the data dir, so the server
needs no audio packages."""

import shutil
import sys

import numpy as np
import pytest

from readaloud.apps.cli.voice_previews import make_previews
from readaloud.core.ports.tts import SentenceAudio, TTSCapabilities
from readaloud.core.voice_previews import PREVIEW_SENTENCES, preview_key

URL = "/api/settings/voices/{}/preview"


class FakeTTS:
    id = "kokoro"
    capabilities = TTSCapabilities(sample_rate=24000)

    def __init__(self, broken=()):
        self.broken, self.calls = broken, []

    def synthesize(self, text, preset):
        voice = preset.voices[0].id
        self.calls.append((voice, text, preset.speed))
        size = 0 if voice in self.broken else 2400
        return SentenceAudio(np.full(size, 0.1, dtype=np.float32), 24000)


@pytest.fixture
def fake_encode(monkeypatch):
    def encode(audio, sample_rate, path, quality=2):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"mp3:%d" % audio.size)
        return path.stat().st_size
    monkeypatch.setattr("readaloud.apps.cli.voice_previews.encode_mp3", encode)


def test_server_plays_a_clip_the_cli_made_without_audio_packages(env, fake_encode, monkeypatch):
    make_previews(FakeTTS(), ["bm_george"], env.data_dir)
    for name in ("torch", "soundfile", "kokoro"):
        monkeypatch.setitem(sys.modules, name, None)      # importing any of them now fails, as on the server
    r = env.client.get(URL.format("bm_george"))
    assert r.status_code == 200 and r.headers["content-type"] == "audio/mpeg"
    assert r.content == (env.data_dir / preview_key("kokoro", "bm_george")).read_bytes()


def test_missing_clip_and_unknown_voice(env):
    r = env.client.get(URL.format("bm_george"))
    assert r.status_code == 404 and "readaloud.apps.cli.voice_previews" in r.json()["detail"]
    r = env.client.get(URL.format("xx_nobody"))
    assert r.status_code == 404 and "Unknown voice" in r.json()["detail"]


def test_cli_keeps_existing_clips_and_survives_a_bad_voice(tmp_path, fake_encode):
    tts = FakeTTS(broken=("af_sky",))
    first = make_previews(tts, ["af_sky", "af_heart"], tmp_path, speed=1.2)
    assert first["af_sky"].startswith("failed") and first["af_heart"] == "made"
    assert not (tmp_path / preview_key("kokoro", "af_sky")).exists()
    assert [c for c in tts.calls if c[0] == "af_heart"] == [("af_heart", s, 1.2) for s in PREVIEW_SENTENCES]
    n = len(tts.calls)
    assert make_previews(tts, ["af_heart"], tmp_path) == {"af_heart": "kept"} and len(tts.calls) == n
    assert make_previews(tts, ["af_heart"], tmp_path, force=True) == {"af_heart": "made"}


@pytest.mark.skipif(shutil.which("ffmpeg") is None, reason="needs ffmpeg")
def test_real_encoding(tmp_path):
    pytest.importorskip("soundfile")
    assert make_previews(FakeTTS(), ["af_heart"], tmp_path) == {"af_heart": "made"}
    data = (tmp_path / preview_key("kokoro", "af_heart")).read_bytes()
    assert data[:3] == b"ID3" or data[0] == 0xFF
