"""Bug 17 on the new app: the same restart -> worker lease -> Dismiss steps that lose chapters
in the old app (tests/characterization/test_restart_dismiss.py) keep every chapter here.

Why the new design can't lose rows this way:
- cancel / dismiss / remove-from-queue only cancel jobs (fix (a), phase 1); no route
  deletes a section row, deleting a chapter is a soft delete (``removed_at``);
- startup (``run_startup``) only releases leases and resets old-API activity flags;
- tests/unit/persistence/test_no_destructive_sql.py checks that no code in ``readaloud/``
  deletes from ``sections`` or ``works`` at all.
"""

from tests.characterization.test_restart_dismiss import run_scenario


def test_restart_then_dismiss_keeps_every_chapter(env):
    out = run_scenario(env)
    assert len(out["before"]) == 45
    assert out["lost"] == []
    assert out["after"] == out["before"]
