"""Write docs/restructure/final_dry_run.md from the saved results of ``bench.final.dry_run run``:
dev-data/final/run_a.json, run_b.json, result.json, run_a.db (counts after every migration), and
the Dec 7 dev dry run's report (dev-data/work/run_a.json) for the comparison. Summary numbers
only: short work ids, no titles, no logins, no novel text."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

from readaloud.apps.cli.migration_report import _n, _table, render

ROOT = Path(__file__).resolve().parents[2]
FINAL = ROOT / "dev-data" / "final"
DEC7 = ROOT / "dev-data" / "work" / "run_a.json"
OUT = ROOT / "docs" / "restructure" / "final_dry_run.md"
TABLES = ["works", "work_sources", "sections", "stage_records", "renders", "users", "library_entries",
          "listened_sections", "progress", "notes", "queue_order", "jobs", "acquire_requests"]


def _load(p: Path) -> dict:
    return json.loads(p.read_text(encoding="utf-8"))


def _final_counts(db: Path) -> dict[str, int]:
    con = sqlite3.connect(f"file:{db.as_posix()}?mode=ro", uri=True)
    try:
        return {t: con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] for t in TABLES}
    finally:
        con.close()


def _diff(a, b) -> str:
    if a == b:
        return "="
    return f"{(b or 0) - (a or 0):+,}"


def write_doc() -> int:
    ra, rb, res = _load(FINAL / "run_a.json"), _load(FINAL / "run_b.json"), _load(FINAL / "result.json")
    dec7 = _load(DEC7) if DEC7.exists() else None
    ni = ra["import"]
    ident = res["identical"]
    base = render(ra, second=rb, digest_match="yes" if ident["digests"] else "no",
                  source=f"two fresh copies of the production backup of 2026-12-12 (`{res['backup']}`, copied from the "
                         "shared drive, never opened in place); MP3s and chapter files checked by listing "
                         "`N:\\Read-Aloud\\novels` (list only)")
    base = base.replace("# Migration dry run: importing the old data into the new schema",
                        "# Final migration dry run on the production backup (2026-12-12)")
    L: list[str] = []
    runs = res["runs"]
    ck = res["checks"]
    rec, ub, vis = ra["recovered"], ra["url_backfill"], ra["visibility"]
    al = ni.get("alias_domains", {})
    reads = res["reads"]
    L += ["# Final migration dry run on the production backup (2026-12-12)", "",
          "Phase 2b part 2: every numbered migration (0000-0008) on two fresh copies of the production backup made on "
          "2026-12-12, run with `python -m bench.final.dry_run run` and written by `python -m bench.final.dry_run doc` "
          "from the saved results. Nothing in production was touched: the backup was copied, and the production "
          "`novels` folder was only listed.", ""]
    L += ["## Summary", ""]
    L += [f"- **Duration of the full migration (0000–0008):** {runs['a']['seconds']:.0f} s with the chapter lists "
          f"fetched live (as on cutover evening), {runs['b']['seconds']:.0f} s from the list cache. Plan for about "
          "a minute, plus a minute for the dry run before it.",
          f"- **Two runs on fresh copies:** reports {'identical' if ident['reports'] else 'DIFFER'}; database digests "
          f"{'identical' if ident['digests'] else 'DIFFER'} ({ident['tables']} tables, row by row).",
          f"- **Invariants:** {sum(v['ok'] for v in ni['invariants'].values())} of {len(ni['invariants'])} pass "
          f"(details at the end), including all {_n(ni['invariants']['audio_ready_sections_have_renders']['mp3_checked'])} "
          "MP3s found on the share.",
          f"- **Chapter recovery (0004):** {_n(rec['total_recovered'])} chapters re-attached; "
          f"**URL backfill (0006):** {_n(ub['total_filled'])} of {_n(ub['total_missing'])} filled, "
          f"{ub['total_unmatched']} unmatched.",
          f"- **Alias domains (D16):** {al.get('merged_into_canonical', 0)} works merged into a canonical twin; "
          f"{len(al.get('no_canonical_twin', []))} alias-domain works without one.",
          f"- **Catalog owner (0008):** the given login (the catalog owner, Alan), applied to "
          f"{vis['applied_to']} of {vis['works']} works.",
          f"- **Read requests on the migrated copy:** {_n(reads['requests'])} requests over {reads['works']} works, "
          f"**{reads['server_errors']} server errors**.", ""]

    L += ["## Checks after migrating", ""]
    co, us, rc, cu = ck["catalog_owner"], ck["users"], ck["recovered_e03116b8"], ck["check_for_updates"]
    L += _table(["Check", "Result", "Numbers"], [
        ["Catalog owner printed by the migration is the given login", "pass" if co["is_given_login"] else "FAIL",
         f"{co['chosen_by']}; applied to {co['applied_to']} of {co['works']}"],
        ["Every work added by the catalog owner", "pass" if co["all_works_added_by_owner"] else "FAIL", f"{co['works']} works"],
        ["Users: only the catalog owner; nobody else has a library (Port's is empty)",
         "pass" if us["only_the_catalog_owner"] and not us["other_users_with_entries"] else "FAIL",
         f"users {us['count']}; entries: catalog owner {us['entries_per_user'].get('catalog owner', 0)}, others "
         f"{us['other_users_with_entries']}"],
        ["The 1,249 recovered chapters of e03116b8 present, with web addresses",
         "pass" if rc["sections_1144_2392"] == 1249 and rc["without_url"] == 0 else "FAIL",
         f"sections {rc['min']}–{rc['max']}: {_n(rc['sections_1144_2392'])}, without URL {rc['without_url']}"],
        ["No section anywhere without a web address", "pass" if ck["sections_without_url"] == 0 else "FAIL",
         str(ck["sections_without_url"])],
        ["\"Check for updates\" for e03116b8: no new chapters",
         "pass" if cu["request_state"] == "done" and cu["new_chapters"] == 0 else "FAIL",
         f"last chapter {cu['last_chapter']} (has URL: {cu['last_has_url']}); {cu['pages_fetched']} page fetched; "
         f"state {cu['request_state']}, new chapters {cu['new_chapters']}"],
        ["Compat and /api/v2 reads on the migrated copy: no server errors", "pass" if reads["server_errors"] == 0 else "FAIL",
         f"{_n(reads['requests'])} requests in {reads['seconds']:.0f} s"],
    ]) + [""]

    L += ["## Counts after every migration", "",
          "The import's own tables are in the next section; these are the final row counts once 0004–0008 have "
          "run too (0004 adds the recovered sections).", ""]
    L += _table(["Table", "Rows"], [[t, _n(n)] for t, n in _final_counts(FINAL / "run_a.db").items()]) + [""]

    if dec7:
        oi = dec7["import"]
        L += ["## Differences from the Dec 7 dev dry run", "",
              "Dec 7 ran 0000–0002 on the Dec 7 backup (`migration_dry_run.md`); this run adds 0003–0008 and uses the "
              "Dec 12 backup. Old tables:", ""]
        rows = [[t, _n(oi["counts_before"].get(t)), _n(ni["counts_before"].get(t)),
                 _diff(oi["counts_before"].get(t), ni["counts_before"].get(t))]
                for t in dict.fromkeys(list(oi["counts_before"]) + list(ni["counts_before"]))]
        L += _table(["Old table", "Dec 7", "Dec 12", "Change"], rows) + ["", "New tables after the import (0002):", ""]
        rows = [[t, _n(oi["counts_after"].get(t)), _n(ni["counts_after"].get(t)),
                 _diff(oi["counts_after"].get(t), ni["counts_after"].get(t))]
                for t in dict.fromkeys(list(oi["counts_after"]) + list(ni["counts_after"]))]
        L += _table(["New table", "Dec 7", "Dec 12", "Change"], rows) + [""]
        so, sn = oi["status_mapping"]["chapters_by_status"], ni["status_mapping"]["chapters_by_status"]
        L += _table(["Chapter status", "Dec 7", "Dec 12", "Change"],
                    [[k, _n(so.get(k)), _n(sn.get(k)), _diff(so.get(k), sn.get(k))] for k in dict.fromkeys(list(so) + list(sn))])
        narrated = sn.get("audio_ready", 0) - so.get("audio_ready", 0)
        L += ["", "What explains them:", "",
              f"- **{narrated} chapters narrated since Dec 7** (audio_ready {_n(so.get('audio_ready'))} → "
              f"{_n(sn.get('audio_ready'))}; renders +{narrated}; pending translate jobs −{narrated}). Stage records "
              f"+{ni['counts_after']['stage_records'] - oi['counts_after']['stage_records']:,}: three per newly narrated "
              "chapter (translate, speech prep, validate) plus one for a chapter that went to error.",
              f"- **Errors:** {so.get('error')} → {sn.get('error')} (one more chapter failed translation in the old app).",
              f"- **Listening since:** listened marks +{ni['counts_before']['listened_chapters'] - oi['counts_before']['listened_chapters']} "
              f"(old) and +{ni['counts_after']['listened_sections'] - oi['counts_after']['listened_sections']} (new); the "
              "same 2 orphan marks and 25 merged duplicates as on Dec 7. Playback rows unchanged (118 → 116 after merges).",
              f"- **Notes:** +{ni['counts_before']['notes'] - oi['counts_before']['notes']}; old whole-novel jobs: "
              f"+{ni['counts_before']['jobs'] - oi['counts_before']['jobs']}.",
              f"- **Novel status now derived:** {sum(oi['novel_status_now_derived'].values())} → "
              f"{sum(ni['novel_status_now_derived'].values())} novels read differently (one fewer `completed` novel "
              "still queued).",
              "- **No new chapters scraped** (chapter rows unchanged), **same merges** (3 pairs) and **same orphans** "
              "(3,203 chapter rows of 3 deleted novels; 2 listened marks).",
              f"- **New since Dec 7's run:** chapter recovery ({_n(rec['total_recovered'])}), URL backfill "
              f"({_n(ub['total_filled'])}), alias dedup ({al.get('merged_into_canonical', 0)} merges), library entry "
              "removal (0007, no data change) and visibility (0008).", ""]

    L += ["## Chapter recovery (0004)", "",
          f"Folder listed: the production `novels` folder (list only). {_n(rec['total_recovered'])} chapters re-attached; "
          f"{rec['skipped_empty_files']} empty chapter files skipped; folders skipped: "
          + ", ".join(f"{k.replace('_', ' ')} {v}" for k, v in rec["skipped_folders"].items()) + ".", ""]
    L += _table(["Work", "Recovered", "Numbers", "Queued"],
                [[w[:8], _n(v["recovered"]), v["numbers"], "yes" if v["queued"] else "no"] for w, v in rec["works"].items()]) + [""]
    L += ["## Chapter web addresses (0006)", ""]
    L += _table(["Work", "Missing", "Filled", "Unmatched", "List entries", "Known chapters lined up", "Offset"],
                [[w[:8], _n(v["missing"]), _n(v.get("filled")), v.get("unmatched"), _n(v.get("list_entries")),
                  _n(v.get("anchors")), ", ".join(str(o) for o in v.get("offsets", []))] for w, v in ub["works"].items()]) + [""]
    L += ["## Alias domains (D16)", "",
          "Aliases from config: " + ", ".join(f"`{a}` → `{c}`" for a, c in al.get("aliases", {}).items()) + ".", "",
          f"Works merged into their canonical twin: {al.get('merged_into_canonical', 0)}. Alias-domain works with no "
          f"canonical twin: {len(al.get('no_canonical_twin', []))}. (No existing work was added through an alias "
          "domain; the three merges below are the same-domain pairs of Dec 7.)", ""]
    L += ["## Read requests on the migrated copy", "",
          "Every compat read route for every work (as three identities: anonymous, the catalog owner, another user) "
          "and the /api/v2 reads, through the new server in-process. Audio and covers are served from the local dev "
          "data, so files that exist only on the share answer 404 here; only 5xx answers count as errors.", ""]
    L += _table(["Route", "Answers"], [[k, ", ".join(f"{c}: {n}" for c, n in v.items())] for k, v in reads["by_route"].items()])
    L += ["", "The 404s are expected: audio and covers that exist only on the share (not in the local dev data), "
          "the one work with no chapters (its chapter 1), and sections whose latest render doesn't exist yet."]
    L += ["", f"Server errors: **{reads['server_errors']}**. Slowest single request: {reads['slowest'][0][0]} ms "
              f"({reads['slowest'][0][1]}).", ""]
    L += ["---", "", "## The import (0002) in detail", ""]
    body = base.split("\n", 2)[2]     # drop the renderer's title line
    L.append(body)
    OUT.write_text("\n".join(L).replace("\n\n\n", "\n\n"), encoding="utf-8")
    print(f"wrote {OUT.relative_to(ROOT)}")
    return 0
