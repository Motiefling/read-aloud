"""Find and read the YAML config. Same resolution order as the old app:
explicit path > ``READ_ALOUD_CONFIG`` (relative paths resolve against the project root)
> ``config.yaml`` in the project root."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[3]
CONFIG_ENV = "READ_ALOUD_CONFIG"


def config_path(explicit: Path | str | None = None) -> Path:
    if explicit is not None:
        return Path(explicit)
    env = os.environ.get(CONFIG_ENV)
    if env:
        p = Path(env)
        return p if p.is_absolute() else PROJECT_ROOT / p
    return PROJECT_ROOT / "config.yaml"


def read_yaml(path: Path) -> dict[str, Any]:
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f) or {}


def resolve_path(value: str, root: Path = PROJECT_ROOT) -> Path:
    """Absolute paths are used as-is; relative ones resolve against the project root."""
    p = Path(value)
    return p if p.is_absolute() else root / p
