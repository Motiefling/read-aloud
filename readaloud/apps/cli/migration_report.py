"""Render the import migration's JSON report as Markdown (summary counts only: short ids,
no titles, no user logins, no novel text).

    python -m readaloud.apps.cli.migration_report run_a.json [--second run_b.json]
           [--digest-match yes|no] [--source "copy of …"] --out docs/restructure/migration_dry_run.md
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path


def _table(headers: list[str], rows: list[list]) -> list[str]:
    numeric = [all(isinstance(r[i], int) or str(r[i]).replace(",", "").isdigit() for r in rows) for i in range(len(headers))]
    out = ["| " + " | ".join(headers) + " |", "|" + "|".join("---:" if numeric[i] and i else "---" for i in range(len(headers))) + "|"]
    out += ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]
    return out


def _n(v) -> str:
    return f"{v:,}" if isinstance(v, int) else str(v)


def render(rep: dict, *, second: dict | None, digest_match: str | None, source: str) -> str:
    imp = rep["import"]
    inv = imp["invariants"]
    L: list[str] = ["# Migration dry run: importing the old data into the new schema", ""]
    L += [f"**Source:** {source}. **Migrations:** {', '.join(rep['applied'])}. "
          f"**Run at (recorded `now`):** fixed per run for reproducibility.", ""]
    ok = all(v["ok"] for v in inv.values())
    L += ["## Headline", ""]
    L += [f"- **Invariants:** {sum(v['ok'] for v in inv.values())} of {len(inv)} pass" + ("." if ok else " (FAILED)."),
          f"- **Merges:** {len(imp['merges'])} duplicate pairs merged into one work each.",
          f"- **Orphans dropped:** {sum(imp['orphans']['chapters_of_missing_novels'].values()):,} chapter rows of "
          f"{len(imp['orphans']['chapters_of_missing_novels'])} deleted novels; "
          f"{len(imp['orphans']['listened_dropped'])} listened marks pointing at missing chapters.",
          f"- **Novel status is derived now:** {sum(imp['novel_status_now_derived'].values())} novels read differently "
          "(all queued or paused novels that were stored as `completed` or `failed`)."]
    if second is not None:
        same = second == rep
        L.append(f"- **Run twice on fresh copies:** reports {'identical' if same else 'DIFFER'}"
                 + (f"; database digests {'identical' if digest_match == 'yes' else 'DIFFER'} (every table, row by row)." if digest_match else "."))
    L.append("")

    L += ["## Counts before and after", ""]
    b, a = imp["counts_before"], imp["counts_after"]
    L += _table(["Old table", "Rows"], [[k, _n(v)] for k, v in b.items()]) + [""]
    L += _table(["New table", "Rows"], [[k, _n(v)] for k, v in a.items()]) + [""]

    sm = imp["status_mapping"]
    L += ["## Status mapping applied", "", "Chapter statuses of the sections created (after merges; orphans excluded):", ""]
    desc = {"scraped": "acquire + normalize done; translate job pending if the work is queued",
            "translated": "+ translate done (unaligned); render job pending if queued",
            "audio_ready": "+ translate, speech_prep done; validate skipped (legacy); render with alignment none",
            "error": "acquire + normalize done; translate failed; translate job failed (attempts 1)"}
    L += _table(["Old status", "Sections", "New state"], [[k, _n(v), desc.get(k, "unknown: no stage records")]
                                                         for k, v in sm["chapters_by_status"].items()]) + [""]
    L += _table(["Jobs created", "Count"], [[k, _n(v)] for k, v in sm["jobs_created"].items()]) + [""]
    if sm["unknown_statuses"]:
        L += [f"Unknown statuses: {sm['unknown_statuses']}", ""]
    L += ["Novel status (`completed` / `pending` / ...) is no longer stored; it is derived "
          "(`core/legacy/status.py`). Where the derived value differs from the stored one:", ""]
    L += _table(["Stored -> derived", "Novels"], [[k, v] for k, v in imp["novel_status_now_derived"].items()]) + [""]

    L += ["## Merges (decision 3)", "",
          "Rule: the copy with more audio_ready chapters becomes the work; loser chapters map to the winner's "
          "by chapter URL, else chapter number, else become new sections; listened marks are combined; the "
          "latest progress wins; loser audio fills sections the winner lacks.", ""]
    rows = []
    for m in imp["merges"]:
        rec = m.get("counters_recomputed")
        rows.append([m["identity"].replace("https://", ""), m["winner"], m["loser"],
                     f"{m['winner_audio_ready']} / {m['loser_audio_ready']}", m["mapped_by_url"], m["mapped_by_number"],
                     m["added_sections"], m["audio_filled"],
                     f"{rec['total_chapters'][0]}→{rec['total_chapters'][1]}, {rec['processed_chapters'][0]}→{rec['processed_chapters'][1]}" if rec else "-"])
    L += _table(["Source", "Winner", "Loser", "Audio ready (W / L)", "By URL", "By number", "Added", "Audio filled",
                 "Counters (total, processed)"], rows) + [""]
    unref = sum(m.get("loser_mp3s_left_unreferenced", 0) for m in imp["merges"])
    used = sum(m.get("loser_mp3s_used", 0) for m in imp["merges"])
    L += [f"Loser MP3s now used by the merged work: {used}. Loser MP3s duplicating audio the winner already has, "
          f"left on disk untouched and unreferenced: {unref}.", ""]
    q = imp["queue"]
    L += [f"Queue entries of merged-away copies dropped: {len(q['dropped_entries_of_merged_copies'])} "
          f"({', '.join(d['novel'] + ' → ' + d['merged_into'] + ' (' + str(d['queue_status']) + ')' for d in q['dropped_entries_of_merged_copies'])}). "
          f"Progress conflicts resolved (latest wins): {imp['progress_conflicts_resolved_latest_wins']}. "
          f"Listened marks present in both copies (combined): {imp['listened_marks_unioned_duplicates']}. "
          f"Old whole-novel jobs moved to the merged work: {imp['compat_jobs_moved_to_merged_work']}. "
          f"Queue positions renumbered: {'yes' if q['renumbered_duplicate_positions'] else 'no (already unique)'}.", ""]

    u = imp["users"]
    L += ["## Users and libraries (decision 7)", "",
          f"- Users after import: {u['count']}. The owner is {u['owner']} ({u['owner_rows']:,} rows); "
          f"rows from {', '.join(u['merge_into_owner'])} would merge into the owner: "
          f"{u['rows_merged_into_owner'] or 'none in this data'}.",
          f"- Library entries: owner {inv['library_entries_only_for_users_with_state']['owner_entries']} "
          f"(one per work), everyone else {inv['library_entries_only_for_users_with_state']['non_owner_entries']}.", ""]

    o = imp["orphans"]
    L += ["## Orphans (dropped or detached, listed)", ""]
    L += _table(["What", "Count", "Detail"], [
        ["Chapter rows whose novel no longer exists", _n(sum(o["chapters_of_missing_novels"].values())),
         ", ".join(f"{k}: {v:,}" for k, v in o["chapters_of_missing_novels"].items())],
        ["Listened marks pointing at a missing chapter", len(o["listened_dropped"]),
         ", ".join(f"{d['novel']} ch {d['chapter']}" for d in o["listened_dropped"])],
        ["Playback rows pointing at a missing chapter or novel", len(o["playback_dropped"]), ""],
        ["Tags of missing novels", o["tags_dropped"], ""],
        ["Notes on a missing novel (dropped)", len(o["notes_dropped_missing_novel"]), ""],
        ["Notes on a missing chapter (kept as book notes)", len(o["notes_detached_to_book_notes"]), ""],
        ["Rules scoped to a missing novel", len(o["rules_dropped_missing_novel"]), ""],
    ]) + [""]

    e = imp["edge_cases"]
    L += ["## Edge cases (proposal section 6.5), measured", ""]
    L += _table(["Case", "Count", "Handling"], [
        ["Same source URL added twice", f"{e['same_source_url_added_twice']['urls']} URLs → {e['same_source_url_added_twice']['novels']} novels", "merged (above)"],
        ["Chapter rows whose URL also appears in another novel", _n(e["chapter_urls_shared_between_novels"]), "all in the merged pairs"],
        ["Novels with no chapters", e["novels_with_no_chapters"], "work with no sections"],
        ["Gaps in chapter numbers", f"{e['chapter_number_gaps']['missing_numbers']} missing numbers in {e['chapter_number_gaps']['novels']} novels", "ordinal is 1..n; number keeps the original"],
        ["First chapter number isn't 1", e["first_chapter_not_1"], "same"],
        ["total_chapters ≠ chapter rows", e["total_chapters_differs_from_rows"], "kept as stored (compat counters)"],
        ["processed_chapters ≠ audio_ready rows", e["processed_chapters_differs_from_audio_ready"], "kept as stored (compat counters)"],
        ["audio_ready with no rule hash (pre / post)", f"{e['audio_ready_without_rule_hash']['pre']:,} / {e['audio_ready_without_rule_hash']['post']:,}", "input hash `legacy:none`: not stale"],
        ["audio_ready with no audio path", e["audio_ready_without_audio_path"], "render with no key"],
        ["Paused novels (with unprocessed chapters)", f"{e['paused_novels']} ({e['paused_with_unprocessed_chapters']})", "queue entry paused; jobs exist but aren't leased"],
        ["`completed` novels still queued (not paused)", e["completed_but_still_queued"], "status derived now: `pending`"],
        ["Audio on the shared drive", f"{e['audio']['mp3s']:,} MP3s, {e['audio']['hours']:,} h, {e['audio']['gigabytes']} GB", "not copied: renders point at existing files"],
        ["term_dictionaries rows", e["term_dictionaries_rows"], "not imported (table left as legacy_term_dictionaries)"],
    ]) + [""]

    L += ["## Invariant checks", "", "All automated; the migration rolls back if any fails.", ""]
    names = {
        "every_chapter_maps_to_one_section": "Every old chapter of a live novel maps to exactly one section",
        "chapters_read_back_identically": "Every section, read back in the old shape, equals its chapter row (all 13 columns)",
        "listened_marks_preserved": "No listened mark lost except listed orphans (merge duplicates combined)",
        "progress_preserved": "Every playback row survives (merged pairs: latest wins)",
        "audio_ready_sections_have_renders": "Every audio_ready section has a render whose MP3 exists",
        "library_entries_only_for_users_with_state": "Library entries only for users who had state; owner has one per work",
        "novels_read_back_identically": "Every work, read back in the old shape, equals its novel row (status derived)",
        "settings_preserved": "User settings preserved",
        "notes_preserved": "Notes preserved",
        "rules_preserved": "Replacement rules preserved",
        "compat_jobs_preserved": "Old whole-novel jobs preserved (for /api/jobs)",
    }
    rows = []
    for k, v in inv.items():
        detail = {kk: vv for kk, vv in v.items() if kk != "ok" and not isinstance(vv, list) and kk != "columns"}
        rows.append([names.get(k, k), "pass" if v["ok"] else "**FAIL**",
                     ", ".join(f"{kk} {_n(vv)}" for kk, vv in detail.items())])
    L += _table(["Check", "Result", "Numbers"], rows) + [""]
    return "\n".join(L) + "\n"


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("report", type=Path)
    ap.add_argument("--second", type=Path)
    ap.add_argument("--digest-match", choices=["yes", "no"])
    ap.add_argument("--source", default="a copy of the production backup")
    ap.add_argument("--out", type=Path, required=True)
    args = ap.parse_args(argv)
    rep = json.loads(args.report.read_text(encoding="utf-8"))
    second = json.loads(args.second.read_text(encoding="utf-8")) if args.second else None
    args.out.write_text(render(rep, second=second, digest_match=args.digest_match, source=args.source),
                        encoding="utf-8", newline="\r\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
