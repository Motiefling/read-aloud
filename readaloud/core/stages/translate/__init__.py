"""The translate stage (Alan's numbered chunks + the validate-driven retries of proposal 9.1)."""

from .stage import Outcome, TranslateParams, translate_section
from .titles import translate_titles

__all__ = ["Outcome", "TranslateParams", "translate_section", "translate_titles"]
