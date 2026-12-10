"""Characterization: creating, editing and deleting notes as different users.

Describes CURRENT behavior, including quirks.
"""

from .fixture_data import LONG, SHORT

NOTES = "/api/novels/{novel_id}/notes"
NOTE = "/api/notes/{note_id}"


def test_create_notes(env):
    api = env.api
    api.call("POST", NOTES, "user_a", novel_id=SHORT,
             json={"title": "  Trimmed  ", "body": " text ", "shared": True})
    api.call("POST", NOTES, "user_b", novel_id=SHORT, json={"chapter_number": 2, "body": "B ch2"})
    api.call("POST", NOTES, novel_id=SHORT, json={"title": "anon"})
    api.call("POST", NOTES, note="blank title and body", novel_id=SHORT,
             json={"title": "  ", "body": ""})
    api.call("POST", NOTES, note="chapter 0", novel_id=SHORT, json={"chapter_number": 0, "body": "x"})
    api.call("POST", NOTES, note="title too long", novel_id=SHORT, json={"title": "x" * 101})
    api.call("POST", NOTES, note="chapter beyond the novel is accepted", novel_id=SHORT,
             json={"chapter_number": 500, "body": "far"})
    api.call("POST", NOTES, novel_id="missing-novel", json={"title": "x"})
    api.each_identity("GET", NOTES, novel_id=SHORT)
    env.snapshot()


def test_update_notes(env):
    api = env.api
    api.call("PUT", NOTE, "user_a", note="own note, make shared", note_id="note-a-book-private",
             json={"title": "Names", "body": "Updated", "shared": True})
    api.call("PUT", NOTE, "user_b", note="someone else's shared note",
             note_id="note-a-ch3-shared", json={"title": "hijack"})
    api.call("PUT", NOTE, "user_b", note="someone else's private note",
             note_id="note-local-private", json={"title": "hijack"})
    api.call("PUT", NOTE, "user_a", note="omitted fields reset to defaults",
             note_id="note-a-ch3-shared", json={"body": "only body"})
    api.call("PUT", NOTE, note_id="missing-note", json={"title": "x"})
    api.each_identity("GET", NOTES, novel_id=LONG)
    env.snapshot()


def test_delete_notes(env):
    api = env.api
    api.call("DELETE", NOTE, "user_b", note="someone else's shared note",
             note_id="note-a-ch3-shared")
    api.call("DELETE", NOTE, "user_a", note="someone else's private note",
             note_id="note-b-ch3-private")
    api.call("DELETE", NOTE, "user_b", note_id="note-b-ch3-private")
    api.call("DELETE", NOTE, "user_b", note="already deleted", note_id="note-b-ch3-private")
    env.snapshot()
