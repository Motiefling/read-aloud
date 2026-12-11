"""Imports only point down (CLAUDE.md): base -> nothing; contracts -> base;
core -> base, contracts; adapters -> core, base, contracts, and never another adapter;
apps -> anything. Nothing in readaloud/ below apps imports the old ``app`` package."""

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2] / "readaloud"
ALLOWED = {
    "base": {"base"},
    "contracts": {"base", "contracts"},
    "core": {"base", "contracts", "core"},
    "adapters": {"base", "contracts", "core", "adapters"},
    "apps": {"base", "contracts", "core", "adapters", "apps"},
}


def _imports(path: Path) -> list[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    pkg = path.relative_to(ROOT.parent).with_suffix("").parts
    out = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            out += [a.name for a in node.names]
        elif isinstance(node, ast.ImportFrom):
            if node.level:
                base = pkg[: len(pkg) - node.level]
                out.append(".".join(base + ((node.module,) if node.module else ())))
            elif node.module:
                out.append(node.module)
    return out


def _violations():
    bad = []
    for path in ROOT.rglob("*.py"):
        parts = path.relative_to(ROOT).parts
        if len(parts) < 2:
            continue
        layer = parts[0]
        for name in _imports(path):
            top = name.split(".")
            if top[0] == "app" and layer != "apps":
                bad.append(f"{path}: imports old app package ({name})")
            if top[0] != "readaloud" or len(top) < 2:
                continue
            target = top[1]
            if target not in ALLOWED[layer]:
                bad.append(f"{path}: {layer} imports {name}")
            if layer == "adapters" and target == "adapters" and len(top) > 2 and len(parts) > 2:
                if top[2] != parts[1]:
                    bad.append(f"{path}: adapter imports another adapter ({name})")
    return bad


def test_imports_point_down():
    assert _violations() == []
