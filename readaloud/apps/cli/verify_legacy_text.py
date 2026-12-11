"""Read every section's text through the storage adapter and compare it byte for byte with
the original files (step 7). Only works with a folder under ``<data-dir>/novels`` are checked.

    python -m readaloud.apps.cli.verify_legacy_text --db dev-data/work/run_a.db --data-dir dev-data
"""

from __future__ import annotations

import argparse
import json
import sqlite3
import tempfile
from pathlib import Path

from ...adapters.storage.datadir import DataDirStore, legacy_doc


def verify(db: Path, data_dir: Path) -> dict:
    store = DataDirStore(data_dir)
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    con.row_factory = sqlite3.Row
    local = {p.name for p in (data_dir / "novels").iterdir() if p.is_dir()}
    out = {"works": {}, "identical": 0, "different": [], "missing_files": 0, "docs_round_tripped": 0}
    scratch = DataDirStore(tempfile.mkdtemp(prefix="verify-docs-"))
    for (work_id,) in con.execute("SELECT id FROM works ORDER BY id"):
        if work_id not in local:
            continue
        w = {"sections": 0, "zh": 0, "en": 0, "missing": 0}
        for s in con.execute("SELECT id, ordinal FROM sections WHERE work_id = ? AND removed_at IS NULL "
                             "ORDER BY ordinal", (work_id,)):
            w["sections"] += 1
            keys = dict(con.execute("SELECT stage, output_key FROM stage_records WHERE section_id = ? "
                                    "AND stage IN ('normalize', 'translate') AND output_key IS NOT NULL", (s["id"],)).fetchall())
            texts = {}
            for stage, lang in (("normalize", "zh"), ("translate", "en")):
                key = keys.get(stage)
                if not key:
                    continue
                path = store.path(key)
                if not path.is_file():
                    w["missing"] += 1
                    continue
                got = store.read_text(key)
                if got.encode("utf-8") == path.read_bytes():
                    out["identical"] += 1
                    w[lang] += 1
                    texts[lang] = got
                else:
                    out["different"].append(key)
            if "zh" in texts:
                doc = legacy_doc(work_id, s["id"], s["ordinal"], texts["zh"], texts.get("en"))
                scratch.write_doc(doc)
                assert scratch.read_doc(work_id, s["id"]) == doc
                out["docs_round_tripped"] += 1
        out["missing_files"] += w["missing"]
        out["works"][work_id[:8]] = w
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", type=Path, required=True)
    ap.add_argument("--data-dir", type=Path, required=True)
    args = ap.parse_args(argv)
    result = verify(args.db, args.data_dir)
    print(json.dumps(result, indent=2))
    return 0 if not result["different"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
