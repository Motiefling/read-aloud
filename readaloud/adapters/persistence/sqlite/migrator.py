"""Numbered migrations, recorded in ``schema_version``.

A migration is ``migrations/NNNN_name.sql`` (statements) or ``migrations/NNNN_name.py``
(a module with ``apply(ctx: MigrationContext) -> None``). Pending migrations run in order,
all inside one transaction: a dry run rolls everything back, a real run commits only if
every migration (and its invariant checks) succeeded.
"""

from __future__ import annotations

import importlib
import re
import sqlite3
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .connection import connect, split_statements

MIGRATIONS_DIR = Path(__file__).parent / "migrations"
_NAME = re.compile(r"^(\d{4})_(\w+)\.(sql|py)$")


class MigrationFailed(RuntimeError):
    """A migration or its invariant checks failed; everything was rolled back. ``report``
    holds what the migrations recorded before failing (invariant results included)."""

    def __init__(self, message: str, report: dict[str, Any]) -> None:
        super().__init__(message)
        self.report = report


@dataclass
class MigrationContext:
    con: sqlite3.Connection
    now: str
    options: dict[str, Any] = field(default_factory=dict)
    report: dict[str, Any] = field(default_factory=dict)   # filled by migrations, returned to the caller


@dataclass(frozen=True)
class Migration:
    version: int
    name: str
    path: Path


def available() -> list[Migration]:
    out = []
    for p in sorted(MIGRATIONS_DIR.iterdir()):
        m = _NAME.match(p.name)
        if m:
            out.append(Migration(int(m.group(1)), m.group(2), p))
    versions = [m.version for m in out]
    if len(versions) != len(set(versions)):
        raise RuntimeError(f"duplicate migration numbers in {MIGRATIONS_DIR}")
    return out


def applied_versions(con: sqlite3.Connection) -> set[int]:
    exists = con.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'schema_version'").fetchone()
    if not exists:
        return set()
    return {r[0] for r in con.execute("SELECT version FROM schema_version")}


def pending(con: sqlite3.Connection) -> list[Migration]:
    done = applied_versions(con)
    return [m for m in available() if m.version not in done]


def _apply_one(ctx: MigrationContext, m: Migration) -> None:
    if m.path.suffix == ".sql":
        for stmt in split_statements(m.path.read_text(encoding="utf-8")):
            ctx.con.execute(stmt)
    else:
        module = importlib.import_module(f"{__package__}.migrations.{m.path.stem}")
        module.apply(ctx)
    ctx.con.execute("INSERT INTO schema_version (version, name, applied_at) VALUES (?, ?, ?)",
                    (m.version, m.name, ctx.now))


def migrate(db_path: Path | str, *, now: str, dry_run: bool = False, target: int | None = None,
            options: dict[str, Any] | None = None) -> dict[str, Any]:
    """Apply pending migrations up to ``target``. Returns the report the migrations filled."""
    con = connect(db_path)
    try:
        con.execute("PRAGMA foreign_keys = OFF")   # renames and bulk copies; checked explicitly below
        ctx = MigrationContext(con=con, now=now, options=dict(options or {}))
        ctx.report["dry_run"] = dry_run
        con.execute("BEGIN IMMEDIATE")
        try:
            con.execute("CREATE TABLE IF NOT EXISTS schema_version ("
                        "version INTEGER PRIMARY KEY, name TEXT NOT NULL, applied_at TEXT NOT NULL)")
            todo = [m for m in pending(con) if target is None or m.version <= target]
            for m in todo:
                _apply_one(ctx, m)
            problems = con.execute("PRAGMA foreign_key_check").fetchall()
            legacy = [p for p in problems if not str(p[0]).startswith("legacy_")]
            if legacy:
                raise RuntimeError(f"foreign key check failed after migrating: {[tuple(p) for p in legacy[:10]]}")
            ctx.report["applied"] = [f"{m.version:04d}_{m.name}" for m in todo]
            ctx.report["schema_version"] = sorted(applied_versions(con))
        except Exception as e:
            con.execute("ROLLBACK")
            ctx.report["failed"] = str(e)
            raise MigrationFailed(str(e), ctx.report) from e
        except BaseException:
            con.execute("ROLLBACK")
            raise
        con.execute("ROLLBACK" if dry_run else "COMMIT")
        return ctx.report
    finally:
        con.close()
