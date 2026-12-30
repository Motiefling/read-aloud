"""RuleRepository on SQLite."""

from __future__ import annotations

import sqlite3

from ....base.models import ReplacementRule
from ....base.vocab import Stage
from . import rows


class SqliteRuleRepository:
    def __init__(self, con: sqlite3.Connection) -> None:
        self.con = con

    def rules_for(self, stage: Stage, work_id: str) -> list[ReplacementRule]:
        """The work's rules, then global ones; longest find text first within each."""
        return [rows.rule(r) for r in self.con.execute(
            "SELECT * FROM replacement_rules WHERE stage = ? AND (work_id = ? OR work_id IS NULL) "
            "ORDER BY (work_id IS NULL), LENGTH(find_text) DESC, find_text", (Stage(stage).value, work_id))]

    def rules_in_creation_order(self, stage: Stage, work_id: str) -> list[ReplacementRule]:
        """The work's rules, then global ones, each in the order they were added (the order
        the old worker endpoint returned them in)."""
        return [rows.rule(r) for r in self.con.execute(
            "SELECT * FROM replacement_rules WHERE stage = ? AND (work_id = ? OR work_id IS NULL) "
            "ORDER BY work_id IS NULL, rowid",
            (Stage(stage).value, work_id))]

    def rule(self, stage: Stage, rule_id: str) -> ReplacementRule | None:
        r = self.con.execute("SELECT * FROM replacement_rules WHERE stage = ? AND id = ?",
                             (Stage(stage).value, rule_id)).fetchone()
        return rows.rule(r) if r else None

    def save_rule(self, r: ReplacementRule) -> None:
        self.con.execute(
            "INSERT INTO replacement_rules (id, stage, work_id, find_text, replace_text, created_by, created_at, "
            "updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(id) DO UPDATE SET work_id = excluded.work_id, "
            "find_text = excluded.find_text, replace_text = excluded.replace_text, updated_at = excluded.updated_at",
            (r.id, r.stage.value, r.work_id, r.find_text, r.replace_text, r.created_by, r.created_at, r.updated_at))

    def delete_rule(self, stage: Stage, rule_id: str) -> bool:
        return self.con.execute("DELETE FROM replacement_rules WHERE stage = ? AND id = ?",
                                (Stage(stage).value, rule_id)).rowcount > 0
