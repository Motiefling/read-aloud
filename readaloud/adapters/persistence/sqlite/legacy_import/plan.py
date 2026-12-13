"""Decide every new row from the old data. Pure: no database access.

Mapping rules (proposal section 6, decisions 3, 5, 7, 8):
- novel -> work (id kept); duplicates by canonical source URL merge into the copy with more
  audio_ready chapters (tie: older, then smaller id). A loser chapter maps to the winner
  section with the same canonical chapter URL, else the same chapter number, else becomes a
  new section at the end. Loser audio fills winner sections that have none.
- chapter -> section (id kept); ordinal = rank by chapter number; number kept.
- status -> stage records + jobs (table 6.3). Text stays in the old files (legacy keys).
- users '' and 'local' -> the main listener (decision 7; configurable). The owner gets a
  library entry for every work and carries the old shared tags.
"""

from __future__ import annotations

import json
import re
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from typing import Any

from .....base.ids import legacy_hash, stable_id
from .....base.models.voice import VoicePreset
from .....core.sources.identity import canonical_url, is_alias, source_of
from .read import OldData

CJK = re.compile(r"[\u3400-\u9fff]")
LEGACY = "legacy:none"
KNOWN_STATUSES = ("scraped", "translated", "audio_ready", "error")


def legacy_key(path: str) -> str:
    return "legacy/" + path


def text_key(novel_id: str, number: int, lang: str) -> str:
    return legacy_key(f"novels/{novel_id}/chapter_{number:04d}.{lang}.txt")


@dataclass
class Plan:
    rows: dict[str, list[dict[str, Any]]] = field(default_factory=lambda: defaultdict(list))
    alias: dict[str, str] = field(default_factory=dict)            # old novel id -> work id
    chapter_map: dict[str, str] = field(default_factory=dict)      # old chapter id -> section id
    number_map: dict[tuple[str, int], str] = field(default_factory=dict)  # (old novel, number) -> section
    user_map: dict[str, str] = field(default_factory=dict)
    owner: str | None = None
    site_aliases: dict[str, str] = field(default_factory=dict)     # alias host -> canonical host (D16)
    expected_chapters: dict[str, dict] = field(default_factory=dict)   # section id -> old-shaped row
    live_novels: set[str] = field(default_factory=set)
    recomputed_counters: set[str] = field(default_factory=set)    # merged works that gained sections
    report: dict[str, Any] = field(default_factory=dict)


def _short(i: str) -> str:
    return i[:8]


def _evidence_status(c: dict) -> str:
    """The furthest stage a chapter row has evidence of. Normally its status; but a chapter
    retried after translation or audio keeps its audio path and hashes while its status says
    'scraped' (or 'translated'). Its stage records then reflect that evidence, and a pending
    job keeps the old status (see the jobs section)."""
    st = c["status"]
    if st == "scraped" and (c["audio_path"] or c["post_replacements_hash"]):
        return "audio_ready"
    if st == "scraped" and c["pre_replacements_hash"]:
        return "translated"
    if st == "translated" and (c["audio_path"] or c["post_replacements_hash"]):
        return "audio_ready"
    return st


def build_plan(old: OldData, options: dict[str, Any], now: str) -> Plan:
    voice = options.get("voice")
    if not voice:
        raise ValueError("the import needs options['voice'] (the voice of existing MP3s; decision 8)")
    preset = VoicePreset.single(voice, options.get("tts_engine", "kokoro"), float(options.get("speed", 1.0)),
                                legacy=True)
    source_lang = options.get("source_lang", "zh")
    merge_into_owner = list(options.get("merge_into_owner", ["", "local"]))
    A = dict(options.get("site_aliases") or {})       # D16: alias domains are the same work

    def identity_of(url: str) -> str:
        return canonical_url(url, A)

    plan = Plan(site_aliases=A)
    R = plan.rows
    report: dict[str, Any] = {}
    novels = {n["id"]: n for n in old.novels}
    plan.live_novels = set(novels)
    by_novel = old.chapters_by_novel()

    # ---------------- orphan chapters (their novel row is gone) ----------------
    orphan_ch = Counter(c["novel_id"] for c in old.chapters if c["novel_id"] not in novels)
    report["orphans"] = {"chapters_of_missing_novels": {_short(k): v for k, v in sorted(orphan_ch.items())}}

    # ---------------- duplicate works ----------------
    groups: dict[str, list[dict]] = defaultdict(list)
    for n in old.novels:
        groups[identity_of(n["source_url"])].append(n)
    audio = Counter(c["novel_id"] for c in old.chapters if c["status"] == "audio_ready")
    merges = []
    winners: list[dict] = []
    losers_of: dict[str, list[dict]] = {}
    for ident, members in groups.items():
        members.sort(key=lambda n: (-audio[n["id"]], n["created_at"] or "", n["id"]))
        win, rest = members[0], members[1:]
        winners.append(win)
        losers_of[win["id"]] = rest
        plan.alias[win["id"]] = win["id"]
        for l in rest:
            plan.alias[l["id"]] = win["id"]
    winners.sort(key=lambda n: (n["created_at"] or "", n["id"]))

    # ---------------- voice preset ----------------
    R["voice_presets"].append({"hash": preset.hash, "name": preset.name,
                               "body": json.dumps(preset.to_dict(), sort_keys=True), "created_at": now})

    # ---------------- works, sections, stage state ----------------
    effective: dict[str, dict] = {}       # section id -> chapter row that supplies its state
    section_novel: dict[str, str] = {}    # section id -> work id
    for w in winners:
        wid = w["id"]
        title = w["title"]
        R["works"].append({
            "id": wid, "title": title, "original_title": title if CJK.search(title or "") else None,
            "author": None, "source_lang": source_lang, "target_lang": "en", "kind": "web_serial",
            "cover_key": legacy_key(w["cover_image_path"]) if w["cover_image_path"] else None,
            "acquire_state": "failed" if w["status"] == "failed" else "done",
            "created_at": w["created_at"], "updated_at": w["updated_at"], "removed_at": None,
        })
        R["work_sources"].append({"work_id": wid, "source": source_of(w["source_url"], A),
                                  "identity": identity_of(w["source_url"]), "added_url": w["source_url"]})
        own = by_novel.get(wid, [])
        sec_rows = []
        url_to_sec: dict[str, str] = {}
        num_to_sec: dict[int, str] = {}
        for c in own:
            sec_rows.append(c)
            plan.chapter_map[c["id"]] = c["id"]
            plan.number_map[(wid, c["chapter_number"])] = c["id"]
            effective[c["id"]] = c
            section_novel[c["id"]] = wid
            if c["source_url"]:
                url_to_sec[identity_of(c["source_url"])] = c["id"]
            num_to_sec[c["chapter_number"]] = c["id"]

        for loser in losers_of[wid]:
            info = {"identity": identity_of(w["source_url"]), "winner": _short(wid), "loser": _short(loser["id"]),
                    "via_alias": is_alias(w["source_url"], A) or is_alias(loser["source_url"], A),
                    "winner_audio_ready": audio[wid], "loser_audio_ready": audio[loser["id"]],
                    "mapped_by_url": 0, "mapped_by_number": 0, "added_sections": 0, "audio_filled": 0}
            for c in by_novel.get(loser["id"], []):
                target = url_to_sec.get(identity_of(c["source_url"])) if c["source_url"] else None
                how = "mapped_by_url"
                if target is None:
                    target, how = num_to_sec.get(c["chapter_number"]), "mapped_by_number"
                if target is None:
                    how, target = "added_sections", c["id"]
                    effective[target] = c
                    section_novel[target] = wid
                    sec_rows.append({**c, "_number_taken": c["chapter_number"] in num_to_sec})
                    num_to_sec.setdefault(c["chapter_number"], target)
                elif effective[target]["status"] != "audio_ready" and c["status"] == "audio_ready":
                    effective[target] = c
                    info["audio_filled"] += 1
                info[how] += 1
                plan.chapter_map[c["id"]] = target
                plan.number_map[(loser["id"], c["chapter_number"])] = target
            merges.append(info)

        # ordinals: the winner's chapters by number, then sections added from losers
        ordered = sorted([c for c in sec_rows if c["novel_id"] == wid], key=lambda c: (c["chapter_number"], c["id"]))
        ordered += [c for c in sec_rows if c["novel_id"] != wid]
        for ordinal, c in enumerate(ordered, 1):
            number = None if c.get("_number_taken") else c["chapter_number"]
            R["sections"].append({
                "id": c["id"], "work_id": wid, "ordinal": ordinal, "number": number,
                "label": str(number) if number is not None else None, "title": c["title"],
                "title_translated": c["title_english"], "source_ref": c["source_url"],
                "created_at": c["created_at"], "removed_at": None,
            })
            src = effective[c["id"]]
            plan.expected_chapters[c["id"]] = {
                **{k: src[k] for k in ("title", "title_english", "source_url", "audio_path", "audio_duration_seconds",
                                       "audio_file_size_bytes", "status", "pre_replacements_hash",
                                       "post_replacements_hash")},
                "id": c["id"], "novel_id": wid, "chapter_number": number, "created_at": c["created_at"],
                "title": c["title"], "title_english": c["title_english"], "source_url": c["source_url"],
            }
    for m in merges:
        loser_id = next(l["id"] for ls in losers_of.values() for l in ls if _short(l["id"]) == m["loser"])
        used = sum(1 for c in effective.values() if c["novel_id"] == loser_id and c["status"] == "audio_ready")
        m["loser_mp3s_used"] = used
        m["loser_mp3s_left_unreferenced"] = m["loser_audio_ready"] - used
    report["merges"] = merges
    # D16: works added through an alias domain, merged into their canonical twin or standing alone
    alias_merged = [m for m in merges if m["via_alias"]]
    alias_alone = [{"work": _short(w["id"]), "added_on": source_of(w["source_url"]),
                    "identity": identity_of(w["source_url"])}
                   for w in winners if is_alias(w["source_url"], A) and not losers_of[w["id"]]]
    report["alias_domains"] = {"aliases": dict(sorted(A.items())), "merged_into_canonical": len(alias_merged),
                               "merges": [{k: m[k] for k in ("identity", "winner", "loser")} for m in alias_merged],
                               "no_canonical_twin": alias_alone}

    # ---------------- stage records and renders, from each section's effective chapter ----------------
    status_counts = Counter()
    unknown_status = Counter()
    for sid, c in effective.items():
        st = c["status"]
        status_counts[st] += 1
        if st not in KNOWN_STATUSES:
            unknown_status[st] += 1
            continue
        nid, num, t = c["novel_id"], c["chapter_number"], c["created_at"]
        st = _evidence_status(c)
        zh = text_key(nid, num, "zh")
        rec = lambda stage, state, inp, key=None, detail=None: R["stage_records"].append({
            "section_id": sid, "stage": stage, "state": state, "input_hash": inp, "config_hash": LEGACY,
            "output_hash": None, "output_key": key, "detail": json.dumps(detail, sort_keys=True) if detail else None,
            "updated_at": t})
        rec("acquire", "done", LEGACY, zh)
        rec("normalize", "done", LEGACY, zh)
        pre, post = legacy_hash(c["pre_replacements_hash"]), legacy_hash(c["post_replacements_hash"])
        if st in ("translated", "audio_ready"):
            rec("translate", "done", pre, text_key(nid, num, "en"), {"alignment": "none", "legacy": True})
        elif st == "error":
            rec("translate", "failed", pre, None, {"legacy_status": "error"})
        if st == "audio_ready":
            rec("speech_prep", "done", post, text_key(nid, num, "en"), {"legacy": True})
            rec("validate", "skipped", post, None, {"reason": "legacy: never validated by the new checks"})
            R["renders"].append({
                "section_id": sid, "preset_hash": preset.hash, "input_hash": post,
                "audio_key": legacy_key(c["audio_path"]) if c["audio_path"] else None,
                "duration_s": c["audio_duration_seconds"], "bytes": c["audio_file_size_bytes"],
                "alignment": "none", "created_at": t})

    # ---------------- queue ----------------
    queued = []
    dropped_queue = []
    for n in old.novels:
        if n["queue_position"] is None:
            continue
        if plan.alias[n["id"]] != n["id"]:
            dropped_queue.append({"novel": _short(n["id"]), "merged_into": _short(plan.alias[n["id"]]),
                                  "queue_status": n["queue_status"]})
            continue
        queued.append(n)
    queued.sort(key=lambda n: (n["queue_position"], n["created_at"] or "", n["id"]))
    positions = [n["queue_position"] for n in queued]
    renumber = len(positions) != len(set(positions))
    queued_ids = set()
    for i, n in enumerate(queued, 1):
        queued_ids.add(n["id"])
        R["queue_order"].append({"work_id": n["id"], "position": i if renumber else n["queue_position"],
                                 "paused": int(n["queue_status"] == "paused"), "requested_by": None,
                                 "updated_at": n["updated_at"]})
    report["queue"] = {"entries": len(queued), "renumbered_duplicate_positions": renumber,
                       "dropped_entries_of_merged_copies": dropped_queue}

    # ---------------- jobs ----------------
    job_counts = Counter()
    for sid, c in sorted(effective.items()):
        st, wid = c["status"], section_novel[sid]
        job = None
        retried = _evidence_status(c) != st
        if retried and st == "scraped":      # retried after translation/audio: keep it waiting
            job = ("translate", "translate", "pending", "", 0, legacy_hash(c["pre_replacements_hash"]))
        elif retried and st == "translated":
            job = ("render", "render", "pending", preset.hash, 0, legacy_hash(c["post_replacements_hash"]))
        elif st == "error":
            job = ("translate", "translate", "failed", "", 1, legacy_hash(c["pre_replacements_hash"]))
        elif wid in queued_ids and st == "scraped":
            job = ("translate", "translate", "pending", "", 0, legacy_hash(c["pre_replacements_hash"]))
        elif wid in queued_ids and st == "translated":
            job = ("render", "render", "pending", preset.hash, 0, legacy_hash(c["post_replacements_hash"]))
        if job:
            stage, pool, state, rkey, attempts, inp = job
            R["jobs"].append({
                "id": stable_id("job", sid, stage, rkey), "section_id": sid, "stage": stage, "render_key": rkey,
                "pool": pool, "state": state, "priority_hint": 0, "attempts": attempts, "lease_id": None,
                "leased_by": None, "lease_expires_at": None, "input_hash": inp, "config_hash": LEGACY,
                "last_error": "legacy: chapter was in error before the migration" if state == "failed" else None,
                "created_at": now, "updated_at": now})
            job_counts[f"{stage} {state}"] += 1
    report["status_mapping"] = {"chapters_by_status": dict(sorted(status_counts.items())),
                                "unknown_statuses": dict(unknown_status),
                                "jobs_created": dict(sorted(job_counts.items()))}

    # ---------------- compat: counters, activity, whole-novel jobs ----------------
    for w in winners:
        wid = w["id"]
        added = sum(1 for s in R["sections"] if s["work_id"] == wid) != len(by_novel.get(wid, []))
        total, processed = w["total_chapters"] or 0, w["processed_chapters"] or 0
        if added:
            secs = [s["id"] for s in R["sections"] if s["work_id"] == wid]
            total, processed = len(secs), sum(effective[s]["status"] == "audio_ready" for s in secs)
            plan.recomputed_counters.add(wid)
            for m in merges:
                if m["winner"] == _short(wid):
                    m["counters_recomputed"] = {"total_chapters": [w["total_chapters"], total],
                                                "processed_chapters": [w["processed_chapters"], processed]}
        activity = w["queue_status"] if w["queue_status"] in ("active", "scraping") and wid in queued_ids else None
        R["compat_work_state"].append({"work_id": wid, "total_chapters": total, "processed_chapters": processed,
                                       "queue_activity": activity})
    moved_jobs = 0
    for j in old.jobs:
        nid = plan.alias.get(j["novel_id"], j["novel_id"])
        moved_jobs += nid != j["novel_id"]
        R["compat_jobs"].append({**{k: j[k] for k in ("id", "job_type", "current_step", "error_message")},
                                 "novel_id": nid, "status": j["status"] or "queued",
                                 "progress_percent": j["progress_percent"] or 0,
                                 "created_at": j["created_at"], "updated_at": j["updated_at"]})
    report["compat_jobs_moved_to_merged_work"] = moved_jobs

    _plan_users(plan, old, merge_into_owner, now, report)
    _plan_rules(plan, old, report)
    plan.report = report
    return plan


def _plan_users(plan: Plan, old: OldData, merge_into_owner: list[str], now: str, report: dict) -> None:
    R = plan.rows
    activity = Counter()
    first_seen: dict[str, str] = {}
    for table, ts in ((old.playback, "updated_at"), (old.listened, "listened_at"),
                      (old.settings, "updated_at"), (old.notes, "created_at")):
        for r in table:
            activity[r["user_id"]] += 1
            t = r[ts] or now
            first_seen[r["user_id"]] = min(first_seen.get(r["user_id"], t), t)
    candidates = [u for u in activity if u not in merge_into_owner]
    owner = sorted(candidates, key=lambda u: (-activity[u], u))[0] if candidates else None
    plan.owner = owner
    for u in activity:
        plan.user_map[u] = owner if (u in merge_into_owner and owner) else u
    users = sorted(set(plan.user_map.values()))
    for u in users:
        seen = min(first_seen[o] for o, n in plan.user_map.items() if n == u)
        R["users"].append({"id": u, "display_name": None, "created_at": seen})
    merged_rows = {u or "(empty id)": activity[u] for u in plan.user_map if plan.user_map[u] != u}
    report["users"] = {"count": len(users), "owner": "the user with the most rows (the main listener)",
                       "owner_rows": activity.get(owner, 0), "rows_merged_into_owner": merged_rows,
                       "merge_into_owner": [u or "(empty id)" for u in merge_into_owner]}

    work_ids = [w["id"] for w in R["works"]]
    entries: dict[tuple[str, str], dict] = {}

    def entry(user: str, work: str, when: str) -> str:
        key = (user, work)
        if key not in entries:
            entries[key] = {"id": stable_id("entry", user, work), "user_id": user, "work_id": work,
                            "preset_hash": None, "added_at": when}
        else:
            entries[key]["added_at"] = min(entries[key]["added_at"], when)
        return entries[key]["id"]

    created = {w["id"]: w["created_at"] for w in R["works"]}
    if owner:
        for wid in work_ids:
            entry(owner, wid, created[wid])

    orphans = report["orphans"]
    # progress: latest wins (owner's own row preferred on a tie, then the merge winner's)
    best: dict[tuple[str, str], tuple] = {}
    dropped_pb, pb_conflicts = [], 0
    for p in old.playback:
        user, work = plan.user_map[p["user_id"]], plan.alias.get(p["novel_id"])
        sec = plan.number_map.get((p["novel_id"], p["chapter_number"]))
        if work is None or sec is None:
            dropped_pb.append({"novel": _short(p["novel_id"]), "chapter": p["chapter_number"]})
            continue
        rank = (p["updated_at"] or "", p["user_id"] == user, p["novel_id"] == work)
        cand = (rank, sec, p)
        if (user, work) in best:
            pb_conflicts += 1
            if rank <= best[(user, work)][0]:
                continue
        best[(user, work)] = cand
    for (user, work), (_, sec, p) in sorted(best.items()):
        R["progress"].append({"entry_id": entry(user, work, p["updated_at"] or now), "section_id": sec,
                              "position_s": p["position_seconds"], "block_id": None,
                              "speed": p["playback_speed"], "updated_at": p["updated_at"]})
    orphans["playback_dropped"] = dropped_pb
    report["progress_conflicts_resolved_latest_wins"] = pb_conflicts

    marks: dict[tuple[str, str], str] = {}
    dropped_ls, dup_ls = [], 0
    for l in old.listened:
        user, work = plan.user_map[l["user_id"]], plan.alias.get(l["novel_id"])
        sec = plan.number_map.get((l["novel_id"], l["chapter_number"]))
        if work is None or sec is None:
            dropped_ls.append({"novel": _short(l["novel_id"]), "chapter": l["chapter_number"]})
            continue
        eid = entry(user, work, l["listened_at"] or now)
        if (eid, sec) in marks:
            dup_ls += 1
            marks[(eid, sec)] = min(marks[(eid, sec)], l["listened_at"])
        else:
            marks[(eid, sec)] = l["listened_at"]
    R["listened_sections"].extend({"entry_id": e, "section_id": s, "listened_at": t}
                                  for (e, s), t in sorted(marks.items()))
    orphans["listened_dropped"] = dropped_ls
    report["listened_marks_unioned_duplicates"] = dup_ls

    tags = set()
    dropped_tags = 0
    for t in old.tags:
        work = plan.alias.get(t["novel_id"])
        if work is None or owner is None:
            dropped_tags += 1
            continue
        tags.add((entry(owner, work, created[work]), t["tag"]))
    R["entry_tags"].extend({"entry_id": e, "tag": t} for e, t in sorted(tags))
    orphans["tags_dropped"] = dropped_tags
    if owner:
        R["compat_settings"].append({"key": "tags_owner", "value": owner})

    settings: dict[tuple[str, str], dict] = {}
    for s in old.settings:
        user = plan.user_map[s["user_id"]]
        key = (user, s["key"])
        rank = (s["user_id"] == user, s["updated_at"] or "")
        if key not in settings or rank > settings[key]["_rank"]:
            settings[key] = {"user_id": user, "key": s["key"], "value": s["value"],
                             "updated_at": s["updated_at"] or now, "_rank": rank}
    R["user_settings"].extend({k: v for k, v in s.items() if k != "_rank"} for _, s in sorted(settings.items()))

    detached, dropped_notes = [], []
    for n in old.notes:
        work = plan.alias.get(n["novel_id"])
        if work is None:
            dropped_notes.append(n["id"])
            continue
        sec = None
        if n["chapter_number"] is not None:
            sec = plan.number_map.get((n["novel_id"], n["chapter_number"]))
            if sec is None:
                detached.append({"note": n["id"][:8], "chapter": n["chapter_number"]})
        R["notes"].append({"id": n["id"], "work_id": work, "section_id": sec, "block_id": None,
                           "author_id": plan.user_map[n["user_id"]], "title": n["title"], "body": n["body"],
                           "shared": n["shared"], "created_at": n["created_at"], "updated_at": n["updated_at"]})
    orphans["notes_dropped_missing_novel"] = dropped_notes
    orphans["notes_detached_to_book_notes"] = detached
    R["library_entries"].extend(e for _, e in sorted(entries.items()))


def _plan_rules(plan: Plan, old: OldData, report: dict) -> None:
    dropped = []
    for stage, rules in (("translate", old.pre_rules), ("speech_prep", old.post_rules)):
        for r in rules:
            work = None
            if r["novel_id"] is not None:
                work = plan.alias.get(r["novel_id"])
                if work is None:
                    dropped.append({"rule": r["id"][:8], "stage": stage, "novel": _short(r["novel_id"])})
                    continue
            plan.rows["replacement_rules"].append({
                "id": r["id"], "stage": stage, "work_id": work, "find_text": r["find_text"],
                "replace_text": r["replace_text"] or "", "created_by": None,
                "created_at": r["created_at"], "updated_at": r["updated_at"]})
    report["orphans"]["rules_dropped_missing_novel"] = dropped
