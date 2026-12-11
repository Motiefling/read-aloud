"""Find/replace rules (shared by all users; ``created_by`` is for the record)."""

from __future__ import annotations

from typing import Protocol

from ...base.models import ReplacementRule
from ...base.vocab import Stage


class RuleRepository(Protocol):
    def rules_for(self, stage: Stage, work_id: str) -> list[ReplacementRule]: ...
    def rule(self, stage: Stage, rule_id: str) -> ReplacementRule | None: ...
    def save_rule(self, rule: ReplacementRule) -> None: ...
    def delete_rule(self, stage: Stage, rule_id: str) -> bool: ...
