"""The new settings must read every section the old app reads exactly as it does
(step 1: config split, no behavior change)."""

from pathlib import Path

import pytest

from readaloud.base.config import load_settings
from readaloud.base.config.loader import PROJECT_ROOT

EXAMPLE = PROJECT_ROOT / "config.yaml.example"
SHARED = ["scraper", "tts", "server", "celery", "internal_api"]


def _old_config(path: Path):
    from app.config import AppConfig
    return AppConfig.from_yaml(path)


NEW_ONLY = {"server": {"require_login", "frontend", "stop_after_s"}, "tts": {"cpu_threads", "say_titles", "workbench_voices"}, "internal_api": {"token"}}


@pytest.mark.parametrize("path", [EXAMPLE, PROJECT_ROOT / "config.dev.yaml"])
def test_shared_sections_match_the_old_app(path):
    if not path.exists():
        pytest.skip(f"{path.name} not present")
    new, old = load_settings(path), _old_config(path)
    for section in SHARED:
        old_d, new_d = getattr(old, section).model_dump(), getattr(new, section).model_dump()
        for site in new_d.get("sites", {}).values():
            site.pop("request_delay_seconds", None)                 # so are settings only the new server's sites have
        assert {k: new_d[k] for k in old_d} == old_d, section       # keys only the new server has are ignored
        assert set(new_d) - set(old_d) <= NEW_ONLY.get(section, set()), section
    old_t, new_t = old.translation.model_dump(), new.translation.model_dump()
    for key in ("model_path", "max_new_tokens", "temperature", "device"):
        assert new_t[key] == old_t[key]


def test_example_declares_the_decision_10_profile():
    s = load_settings(EXAMPLE)
    profile = s.active_model()
    assert profile is not None
    assert profile.sampling.repetition_penalty == 1.15
    assert profile.token_block.cjk is True
    assert s.translate_stage.numbered_chunks is True
    assert profile.chunk_chars == 800


def test_unknown_profile_is_none_not_a_crash(tmp_path):
    p = tmp_path / "c.yaml"
    p.write_text("translate_stage:\n  model_profile: nope\n", encoding="utf-8")
    assert load_settings(p).active_model() is None


def test_paths_resolve_against_project_root(tmp_path):
    p = tmp_path / "c.yaml"
    p.write_text("server:\n  data_dir: dev-data\n  database_path: C:/abs/x.db\n", encoding="utf-8")
    s = load_settings(p)
    assert s.data_dir() == PROJECT_ROOT / "dev-data"
    assert s.database_path() == Path("C:/abs/x.db")
