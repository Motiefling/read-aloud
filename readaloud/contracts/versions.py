from __future__ import annotations

from typing import Any, Mapping

SUPPORTED_VERSIONS = ("v1",)


class UnsupportedContract(ValueError):
    """Raised for a message whose ``contract`` this side doesn't speak (the server answers 409)."""

    def __init__(self, got: Any) -> None:
        self.got = got
        self.supported = SUPPORTED_VERSIONS
        super().__init__(
            f"contract {got!r} is not supported; this server accepts {', '.join(SUPPORTED_VERSIONS)}")


def check_version(payload: Mapping[str, Any]) -> str:
    version = payload.get("contract")
    if version not in SUPPORTED_VERSIONS:
        raise UnsupportedContract(version)
    return version
