"""Characterization: voice preview and voice selection.

Describes CURRENT behavior, including quirks. Kokoro is replaced by a fake
pipeline (fixed samples), so the preview's WAV bytes are deterministic. Voice
selection writes ``config.yaml`` under BASE_DIR, which is redirected to a temp dir.
"""

from app.config import settings


def test_voice_preview(env):
    api = env.api
    api.call("GET", "/api/settings/voices/{voice_id}/preview", voice_id="bm_george")
    api.call("GET", "/api/settings/voices/{voice_id}/preview", voice_id="xx_nobody")
    env.snapshot()


def test_select_voice(env):
    api = env.api
    api.call("PUT", "/api/settings/voices/select", "user_b", note="global, not per user",
             json={"voice": "am_adam"})
    api.call("GET", "/api/settings/voices", "user_a")
    api.call("PUT", "/api/settings/voices/select", json={"voice": "xx_nobody"})
    env.extra["in_memory_voice"] = settings.tts.voice
    env.extra["config_yaml_after"] = (env.base_dir / "config.yaml").read_text(encoding="utf-8")
    env.snapshot()
