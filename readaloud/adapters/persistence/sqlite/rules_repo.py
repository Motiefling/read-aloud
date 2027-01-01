"""RuleRepository on SQLite."""

from __future__ import annotations

import sqlite3

from ....base.models import ReplacementRule, StopPoint
from ....base.vocab import Stage
from . import rows


def _stop_point(r: sqlite3.Row) -> StopPoint:
    return StopPoint(id=r["id"], text=r["text"], work_id=r["work_id"], created_by=r["created_by"], created_at=r["created_at"], updated_at=r["updated_at"])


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

    # ---------------- where translation stops (D50) ----------------
    def stop_points(self, work_id: str | None) -> list[StopPoint]:
        """The work's, then those for every work, in the order they were added."""
        return [_stop_point(r) for r in self.con.execute(
            "SELECT * FROM stop_points WHERE work_id = ? OR work_id IS NULL ORDER BY work_id IS NULL, rowid", (work_id,))]

    def stop_point(self, point_id: str) -> StopPoint | None:
        r = self.con.execute("SELECT * FROM stop_points WHERE id = ?", (point_id,)).fetchone()
        return _stop_point(r) if r else None

    def save_stop_point(self, p: StopPoint) -> None:
        self.con.execute("INSERT INTO stop_points (id, work_id, text, created_by, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?) "
                         "ON CONFLICT(id) DO UPDATE SET work_id = excluded.work_id, text = excluded.text, updated_at = excluded.updated_at",
                         (p.id, p.work_id, p.text, p.created_by, p.created_at, p.updated_at))

    def delete_stop_point(self, point_id: str) -> None:
        self.con.execute("DELETE FROM stop_points WHERE id = ?", (point_id,))
