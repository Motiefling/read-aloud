"""Invariant checks (the migration aborts if any fails) and edge-case counts for the report."""

from __future__ import annotations

import os
import sqlite3
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

from .....core.sources.identity import canonical_url
from ..legacy_view import OLD_COLUMNS, export_rows
from .plan import Plan
from .read import OldData

SAMPLE = 10


def _result(ok: bool, **detail) -> dict[str, Any]:
    return {"ok": ok, **detail}


def run_invariants(con: sqlite3.Connection, old: OldData, plan: Plan, options: dict) -> dict[str, dict]:
    out: dict[str, dict] = {}
    exp = export_rows(con)
    live = plan.live_novels

    # 1. every chapter of a live novel maps to exactly one live section
    sections = {r[0] for r in con.execute("SELECT id FROM sections WHERE removed_at IS NULL")}
    unmapped = [c["id"] for c in old.chapters if c["novel_id"] in live and c["id"] not in plan.chapter_map]
    dangling = [s for s in plan.chapter_map.values() if s not in sections]
    out["every_chapter_maps_to_one_section"] = _result(
        not unmapped and not dangling, chapters=sum(c["novel_id"] in live for c in old.chapters),
        sections=len(sections), unmapped=unmapped[:SAMPLE], dangling=dangling[:SAMPLE])

    # 2. every section reads back through the old shape exactly as its chapter was
    got = {r["id"]: r for r in exp["chapters"]}
    diffs = []
    for sid, want in plan.expected_chapters.items():
        have = got.get(sid)
        if have is None:
            diffs.append({"section": sid[:8], "missing": True})
            continue
        bad = {c: [want[c], have[c]] for c in OLD_COLUMNS["chapters"] if want[c] != have[c]}
        if bad:
            diffs.append({"section": sid[:8], **bad})
    out["chapters_read_back_identically"] = _result(
        not diffs and len(got) == len(plan.expected_chapters), compared=len(plan.expected_chapters),
        columns=OLD_COLUMNS["chapters"], differences=len(diffs), sample=diffs[:SAMPLE])

    # 3. listened marks: nothing lost except listed orphans (duplicates from merges are unioned)
    numbers = {r[0]: r[1] for r in con.execute("SELECT id, number FROM sections")}
    want_marks = set()
    for l in old.listened:
        sec = plan.number_map.get((l["novel_id"], l["chapter_number"]))
        if sec is not None and l["novel_id"] in plan.alias:
            want_marks.add((plan.user_map[l["user_id"]], plan.alias[l["novel_id"]], numbers[sec]))
    have_marks = {(r["user_id"], r["novel_id"], r["chapter_number"]) for r in exp["listened_chapters"]}
    orphans = len(plan.report["orphans"]["listened_dropped"])
    out["listened_marks_preserved"] = _result(
        want_marks == have_marks, old=len(old.listened), new=len(have_marks), orphans_dropped=orphans,
        merged_duplicates=plan.report["listened_marks_unioned_duplicates"],
        missing=sorted(map(str, want_marks - have_marks))[:SAMPLE], extra=sorted(map(str, have_marks - want_marks))[:SAMPLE])

    # 4. progress: one row per (user, work) that had a usable playback row; latest wins
    want_pb: dict[tuple[str, str], dict] = {}
    for p in old.playback:
        sec = plan.number_map.get((p["novel_id"], p["chapter_number"]))
        if sec is None or p["novel_id"] not in plan.alias:
            continue
        key = (plan.user_map[p["user_id"]], plan.alias[p["novel_id"]])
        if key not in want_pb or (p["updated_at"] or "") > (want_pb[key]["updated_at"] or ""):
            want_pb[key] = {**p, "_number": numbers[sec]}
    have_pb = {(r["user_id"], r["novel_id"]): r for r in exp["playback_state"]}
    bad_pb = [k for k, p in want_pb.items() if k not in have_pb or
              (have_pb[k]["chapter_number"], have_pb[k]["position_seconds"], have_pb[k]["updated_at"]) !=
              (p["_number"], p["position_seconds"], p["updated_at"])]
    out["progress_preserved"] = _result(
        not bad_pb and len(have_pb) == len(want_pb), old=len(old.playback), new=len(have_pb),
        orphans_dropped=len(plan.report["orphans"]["playback_dropped"]), mismatched=[str(k) for k in bad_pb][:SAMPLE])

    # 5. every audio_ready section has a render; its MP3 exists (checked by listing, read only)
    out["audio_ready_sections_have_renders"] = _check_renders(con, plan, options)

    # 6. library entries only for users who had state; the owner has one per work
    entry_users = {r[0] for r in con.execute("SELECT DISTINCT user_id FROM library_entries")}
    state_users = set(plan.user_map.values())
    works = con.execute("SELECT COUNT(*) FROM works").fetchone()[0]
    owner_entries = con.execute("SELECT COUNT(*) FROM library_entries WHERE user_id = ?", (plan.owner,)).fetchone()[0]
    out["library_entries_only_for_users_with_state"] = _result(
        entry_users <= state_users and (plan.owner is None or owner_entries == works),
        users_with_entries=len(entry_users), users_with_old_state=len(state_users),
        owner_entries=owner_entries, works=works,
        non_owner_entries=con.execute("SELECT COUNT(*) FROM library_entries WHERE user_id != ?",
                                      (plan.owner or "",)).fetchone()[0])

    # 7. novels, settings, notes, rules read back (status is derived now: differences reported)
    old_n = {n["id"]: n for n in old.novels}
    nd, status_changes = [], Counter()
    renumbered = plan.report["queue"]["renumbered_duplicate_positions"]
    for n in exp["novels"]:
        o = old_n[n["id"]]
        skip = {"status"} | ({"queue_position"} if renumbered else set())
        if n["id"] in plan.recomputed_counters:
            skip |= {"total_chapters", "processed_chapters"}   # reported under merges
        cols = [c for c in OLD_COLUMNS["novels"] if c not in skip]
        bad = {c: [o[c], n[c]] for c in cols if c != "queue_status" and o[c] != n[c]}
        if o["queue_status"] != n["queue_status"]:
            bad["queue_status"] = [o["queue_status"], n["queue_status"]]
        if bad:
            nd.append({"novel": n["id"][:8], **bad})
        if o["status"] != n["status"]:
            status_changes[f"{o['status']} -> {n['status']} (queue: {o['queue_status']})"] += 1
    merged_away = sum(1 for k, v in plan.alias.items() if k != v)
    out["novels_read_back_identically"] = _result(
        not nd and len(exp["novels"]) == len(old.novels) - merged_away, compared=len(exp["novels"]),
        merged_away=merged_away, differences=nd[:SAMPLE])
    plan.report["novel_status_now_derived"] = dict(status_changes)

    want_set = {(plan.user_map[s["user_id"]], s["key"]) for s in old.settings}
    out["settings_preserved"] = _result(want_set == {(r["user_id"], r["key"]) for r in exp["user_settings"]},
                                        old=len(old.settings), new=len(exp["user_settings"]))
    notes_new = {r["id"] for r in exp["notes"]}
    lost_notes = [n["id"][:8] for n in old.notes if n["id"] not in notes_new and n["novel_id"] in plan.alias]
    out["notes_preserved"] = _result(not lost_notes, old=len(old.notes), new=len(notes_new), lost=lost_notes)
    rules_old = {r["id"] for r in old.pre_rules + old.post_rules}
    rules_new = {r["id"] for r in exp["pre_translation_replacements"] + exp["post_translation_replacements"]}
    dropped = {d["rule"] for d in plan.report["orphans"]["rules_dropped_missing_novel"]}
    lost_rules = [r[:8] for r in rules_old - rules_new if r[:8] not in dropped]
    out["rules_preserved"] = _result(not lost_rules, old=len(rules_old), new=len(rules_new), lost=lost_rules)
    out["compat_jobs_preserved"] = _result(len(exp["jobs"]) == len(old.jobs), old=len(old.jobs), new=len(exp["jobs"]))
    return out


def _check_renders(con: sqlite3.Connection, plan: Plan, options: dict) -> dict:
    want = {sid for sid, row in plan.expected_chapters.items() if row["status"] == "audio_ready"}
    renders = {r["section_id"]: r["audio_key"] for r in con.execute("SELECT section_id, audio_key FROM renders")}
    missing_render = sorted(want - set(renders))
    no_key = sorted(s for s in want if s in renders and renders[s] is None)
    root = options.get("legacy_novels")
    files_checked = files_missing = 0
    missing_files: list[str] = []
    listing: dict[str, set[str]] = {}
    if root:
        root = Path(root)
        for sid in sorted(want):
            key = renders.get(sid)
            if not key:
                continue
            parts = key.split("/")   # legacy/novels/<novel>/<file>
            if len(parts) != 4 or parts[:2] != ["legacy", "novels"]:
                missing_files.append(key)
                continue
            nid, name = parts[2], parts[3]
            if nid not in listing:
                d = root / nid
                listing[nid] = set(os.listdir(d)) if d.is_dir() else set()
            files_checked += 1
            if name not in listing[nid]:
                files_missing += 1
                if len(missing_files) < SAMPLE:
                    missing_files.append(key)
    ok = not missing_render and (not root or files_missing == 0)
    return _result(ok, audio_ready_sections=len(want), missing_render=missing_render[:SAMPLE],
                   render_without_file_key=len(no_key),
                   mp3_check=("listed " + str(root)) if root else "skipped (no --legacy-novels given)",
                   mp3_checked=files_checked, mp3_missing=files_missing, mp3_missing_sample=missing_files)


def edge_cases(old: OldData, plan: Plan) -> dict[str, Any]:
    """Proposal section 6.5, counted on this database."""
    novels = {n["id"]: n for n in old.novels}
    by_novel = defaultdict(list)
    for c in old.chapters:
        if c["novel_id"] in novels:
            by_novel[c["novel_id"]].append(c)
    gaps = first_not_one = total_mismatch = processed_mismatch = 0
    gap_novels = 0
    for nid, n in novels.items():
        nums = sorted(c["chapter_number"] for c in by_novel[nid])
        if nums:
            missing = (nums[-1] - nums[0] + 1) - len(set(nums))
            gaps += missing
            gap_novels += missing > 0
            first_not_one += nums[0] != 1
        total_mismatch += (n["total_chapters"] or 0) != len(nums)
        processed_mismatch += (n["processed_chapters"] or 0) != sum(c["status"] == "audio_ready" for c in by_novel[nid])
    urls = Counter(canonical_url(n["source_url"], plan.site_aliases) for n in old.novels)
    ch_urls = Counter(c["source_url"] for c in old.chapters if c["source_url"] and c["novel_id"] in novels)
    shared = sum(v for v in ch_urls.values() if v > 1)
    audio = [c for c in old.chapters if c["status"] == "audio_ready" and c["novel_id"] in novels]
    unprocessed = Counter(c["novel_id"] for c in old.chapters if c["status"] in ("scraped", "translated"))
    return {
        "same_source_url_added_twice": {"urls": sum(v > 1 for v in urls.values()),
                                        "novels": sum(v for v in urls.values() if v > 1)},
        "chapter_urls_shared_between_novels": shared,
        "novels_with_no_chapters": sum(1 for nid in novels if not by_novel[nid]),
        "chapter_number_gaps": {"missing_numbers": gaps, "novels": gap_novels},
        "first_chapter_not_1": first_not_one,
        "total_chapters_differs_from_rows": total_mismatch,
        "processed_chapters_differs_from_audio_ready": processed_mismatch,
        "audio_ready_without_rule_hash": {"pre": sum(c["pre_replacements_hash"] is None for c in audio),
                                          "post": sum(c["post_replacements_hash"] is None for c in audio)},
        "audio_ready_without_audio_path": sum(c["audio_path"] is None for c in audio),
        "paused_novels": sum(n["queue_status"] == "paused" for n in old.novels),
        "paused_with_unprocessed_chapters": sum(n["queue_status"] == "paused" and unprocessed[n["id"]] > 0
                                                for n in old.novels),
        "completed_but_still_queued": sum(n["status"] == "completed" and n["queue_status"] not in (None, "paused")
                                          for n in old.novels),
        "audio": {"mp3s": len(audio),
                  "hours": round(sum(c["audio_duration_seconds"] or 0 for c in audio) / 3600, 1),
                  "gigabytes": round(sum(c["audio_file_size_bytes"] or 0 for c in audio) / 1e9, 1)},
        "term_dictionaries_rows": old.extra_tables.get("term_dictionaries", 0),
    }
