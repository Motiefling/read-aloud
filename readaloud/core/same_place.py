"""The same place in another narration of a chapter. Another voice reads faster or slower, so the seconds
differ, but the sentences are the same. Narrations from before and after DESIGN_LOG D60 cut some paragraphs
into other sentences; the paragraphs are the same then."""

from __future__ import annotations

from .stages import heading


def _paragraphs(sentences: list[dict]) -> list[dict]:
    out: list[dict] = []
    for s in sentences:
        if out and out[-1]["block_id"] == s["block_id"]:
            out[-1]["end_s"] = s["end_s"]
        else:
            out.append({k: s[k] for k in ("block_id", "start_s", "end_s")})
    return out


def same_place(at: float, before: dict | None, after: dict | None, lengths: tuple[float | None, float | None]) -> float:
    """``at`` seconds into one narration, in seconds of the other. ``before`` and ``after`` are their alignment files.
    Without both, or when they aren't of the same sentences, the place is as far into the chapter as it was."""
    if at <= 0:
        return 0.0
    old, new = ((x or {}).get("sentences") or [] for x in (before, after))
    if old and new and (old[0]["block_id"] == heading.BLOCK) != (new[0]["block_id"] == heading.BLOCK):     # only one of them says the title
        if at < (old := heading.without(old))[0]["start_s"]:
            return 0.0
        new = heading.without(new)
    if [s["block_id"] for s in old] != [s["block_id"] for s in new]:
        old, new = _paragraphs(old), _paragraphs(new)
    if old and [s["block_id"] for s in old] == [s["block_id"] for s in new]:
        n = next((i for i, s in enumerate(old) if at < s["end_s"]), len(old) - 1)
        length = old[n]["end_s"] - old[n]["start_s"]
        part = min(1.0, max(0.0, (at - old[n]["start_s"]) / length)) if length > 0 else 0.0
        return round(new[n]["start_s"] + part * (new[n]["end_s"] - new[n]["start_s"]), 2)
    if not (lengths[0] and lengths[1]):
        return at
    return round(min(1.0, at / lengths[0]) * lengths[1], 2)
