"""The validate stage: no CJK, no tone-marked pinyin, every block covered, plus the checks from
proposal section 9.1. Pure functions; the worker's translate stage uses them to decide what to
re-send, the server uses them as the gate before rendering."""

from .checks import Finding, Report, ValidationConfig, check_block, validate_speech, validate_translation

__all__ = ["Finding", "Report", "ValidationConfig", "check_block", "validate_speech", "validate_translation"]
