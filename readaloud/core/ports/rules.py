"""Find/replace rules and stop points (shared by all users; ``created_by`` is for the record), and the words the model had
to guess, which are candidates for rules (``core/glossary.py``)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol

from ...base.models import ReplacementRule, StopPoint
from ...base.vocab import Stage


@dataclass(frozen=True, slots=True)
class Guess:
    source: str
    times: int
    context: str             # the Chinese around it, at one place
    english: str             # what the model wrote there
    chapters: int = 1
    original: str = ""       # the word in the site's characters, if those are others


class RuleRepository(Protocol):
    def rules_for(self, stage: Stage, work_id: str) -> list[ReplacementRule]: ...
    def rules_in_creation_order(self, stage: Stage, work_id: str) -> list[ReplacementRule]: ...
    def rule(self, stage: Stage, rule_id: str) -> ReplacementRule | None: ...
    def save_rule(self, rule: ReplacementRule) -> None: ...
    def delete_rule(self, stage: Stage, rule_id: str) -> bool: ...
    def save_guesses(self, section_id: str, guesses: list[Guess], now: str) -> None: ...     # in place of the chapter's old ones
    def guesses(self, work_id: str) -> list[Guess]: ...                                     # of all its chapters, without the hidden ones
    def hide_guess(self, work_id: str, source: str, user_id: str, now: str) -> None: ...
    def show_guess(self, work_id: str, source: str) -> None: ...
    # where translation stops (D50)
    def stop_points(self, work_id: str | None) -> list[StopPoint]: ...     # the work's, then those for every work
    def stop_point(self, point_id: str) -> StopPoint | None: ...
    def save_stop_point(self, point: StopPoint) -> None: ...
    def delete_stop_point(self, point_id: str) -> None: ...
