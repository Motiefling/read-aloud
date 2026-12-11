"""Bug 17 guard: in the new code, section rows disappear only when a user deletes a whole
work (``remove_work``, the "delete novel" route), and a single chapter delete is a soft
delete. No startup, cancel, dismiss, queue or worker path can delete a section.

If this fails because you added a new delete, ask first: losing section rows is how
"Strongest Abandoned Young Master" lost 1,249 chapters in the old app.
"""

import ast
import re
from pathlib import Path

PKG = Path(__file__).resolve().parents[3] / "readaloud"
HARD_DELETE = re.compile(r"DELETE\s+FROM\s+(sections|works)\b", re.I)


def _sources():
    for p in PKG.rglob("*.py"):
        yield p, p.read_text(encoding="utf-8")
    for p in PKG.rglob("*.sql"):
        yield p, p.read_text(encoding="utf-8")


def test_sections_and_works_are_hard_deleted_only_by_remove_work():
    hits = []
    for p, text in _sources():
        for m in HARD_DELETE.finditer(text):
            hits.append((p.relative_to(PKG).as_posix(), m.group(1).lower()))
    assert hits == [("adapters/persistence/sqlite/works_repo.py", "sections")]
    tree = ast.parse((PKG / "adapters/persistence/sqlite/works_repo.py").read_text(encoding="utf-8"))
    owners = [f.name for f in ast.walk(tree) if isinstance(f, ast.FunctionDef)
              and HARD_DELETE.search(ast.get_source_segment(
                  (PKG / "adapters/persistence/sqlite/works_repo.py").read_text(encoding="utf-8"), f) or "")]
    assert owners == ["remove_work"]


def test_remove_calls_come_only_from_the_explicit_delete_routes():
    callers: dict[str, list[str]] = {"remove_work": [], "remove_section": []}
    for p in PKG.rglob("*.py"):
        tree = ast.parse(p.read_text(encoding="utf-8"))
        for fn in ast.walk(tree):
            if not isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            for node in ast.walk(fn):
                if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) \
                        and node.func.attr in callers and fn.name not in callers:
                    callers[node.func.attr].append(f"{p.relative_to(PKG).as_posix()}:{fn.name}")
    assert callers == {
        "remove_work": ["apps/server/routes/compat/novels.py:delete_novel"],
        "remove_section": ["apps/server/routes/compat/chapters.py:delete_chapter"],
    }
