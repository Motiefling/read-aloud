"""Messages between the server and the GPU worker, defined once and versioned.

Rules: every message carries ``contract``. Within a version, only optional fields may be
added (receivers ignore fields they don't know). Renaming, removing or changing a meaning
makes a new version package beside the old one (``v2/``); ``v1`` is never edited in place
once a worker runs it.
"""

from .versions import SUPPORTED_VERSIONS, UnsupportedContract, check_version

__all__ = ["SUPPORTED_VERSIONS", "UnsupportedContract", "check_version"]
