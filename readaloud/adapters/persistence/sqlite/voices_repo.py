"""VoiceRepository on SQLite."""

from __future__ import annotations

import sqlite3

from ....base.models import AddedVoice


def _voice(r: sqlite3.Row) -> AddedVoice:
    return AddedVoice(id=r["id"], name=r["name"], preset_hash=r["preset_hash"], created_at=r["created_at"],
                      updated_at=r["updated_at"], removed_at=r["removed_at"])


class SqliteVoiceRepository:
    def __init__(self, con: sqlite3.Connection) -> None:
        self.con = con

    def voice(self, voice_id: str) -> AddedVoice | None:
        r = self.con.execute("SELECT * FROM voices WHERE id = ?", (voice_id,)).fetchone()
        return _voice(r) if r else None

    def voices(self) -> list[AddedVoice]:
        return [_voice(r) for r in self.con.execute("SELECT * FROM voices WHERE removed_at IS NULL ORDER BY name COLLATE NOCASE, id")]

    def save(self, voice_id: str, name: str, preset_hash: str, now: str) -> None:
        self.con.execute("INSERT INTO voices (id, name, preset_hash, created_at, updated_at) VALUES (?, ?, ?, ?, ?) "
                         "ON CONFLICT(id) DO UPDATE SET name = excluded.name, preset_hash = excluded.preset_hash, "
                         "updated_at = excluded.updated_at, removed_at = NULL", (voice_id, name, preset_hash, now, now))

    def remove(self, voice_id: str, now: str) -> bool:
        return self.con.execute("UPDATE voices SET removed_at = ? WHERE id = ? AND removed_at IS NULL", (now, voice_id)).rowcount > 0
