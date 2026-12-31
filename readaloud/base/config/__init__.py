"""Settings, split by area (one file each). ``load_settings()`` reads the same YAML the old
app reads; sections the old app doesn't know (``translate_stage``, ``translation_models``,
``queue``) are optional and fall back to their defaults."""

from __future__ import annotations

from pathlib import Path

from pydantic import BaseModel

from .loader import config_path, read_yaml, resolve_path
from .queue import QueueSettings
from .scraper import ScraperSettings, SiteProfile
from .server import DatabaseSettings, ServerSettings
from .translation import ModelProfile, Sampling, TokenBlock, TranslateStageSettings, TranslationSettings
from .tts import TTSSettings
from .uploads import PdfSettings, UploadSettings
from .validation import ValidationSettings
from .worker import CelerySettings, GamingSettings, InternalApiSettings, VllmSettings, WorkerSettings


class Settings(BaseModel):
    scraper: ScraperSettings = ScraperSettings()
    translation: TranslationSettings = TranslationSettings()
    translate_stage: TranslateStageSettings = TranslateStageSettings()
    translation_models: dict[str, ModelProfile] = {}
    tts: TTSSettings = TTSSettings()
    server: ServerSettings = ServerSettings()
    database: DatabaseSettings = DatabaseSettings()
    celery: CelerySettings = CelerySettings()
    internal_api: InternalApiSettings = InternalApiSettings()
    queue: QueueSettings = QueueSettings()
    validation: ValidationSettings = ValidationSettings()
    worker: WorkerSettings = WorkerSettings()
    uploads: UploadSettings = UploadSettings()

    def data_dir(self) -> Path:
        return resolve_path(self.server.data_dir)

    def database_path(self) -> Path:
        return resolve_path(self.server.database_path)

    def active_model(self) -> ModelProfile | None:
        return self.translation_models.get(self.translate_stage.model_profile)


def load_settings(path: Path | str | None = None) -> Settings:
    return Settings.model_validate(read_yaml(config_path(path)))


__all__ = [
    "Settings", "load_settings", "config_path",
    "ServerSettings", "DatabaseSettings", "ScraperSettings", "SiteProfile", "TranslationSettings",
    "TranslateStageSettings", "ModelProfile", "Sampling", "TokenBlock", "TTSSettings",
    "InternalApiSettings", "CelerySettings", "QueueSettings", "ValidationSettings",
    "WorkerSettings", "VllmSettings", "GamingSettings", "PdfSettings", "UploadSettings",
]
