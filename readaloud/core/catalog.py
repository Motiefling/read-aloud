"""The catalog model (DESIGN_LOG D12, a refinement of decision 2: content vs library).

Like a shared media server: everyone browses the whole catalog, and each user keeps their own
shelf (library entries). A work is ``catalog`` (everyone can see it) or ``private`` (only
whoever added it). Web novels go to the catalog; uploads and stories from AO3 are private to whoever
added them, until they share them. Every feature must use ``can_see`` and never show another
user's private works.
"""

from __future__ import annotations

from ..base.models import Work
from ..base.vocab import Visibility, WorkKind


def default_visibility(kind: WorkKind) -> Visibility:
    return Visibility.PRIVATE if kind.is_upload or kind is WorkKind.AO3 else Visibility.CATALOG


def can_see(work: Work, user_id: str) -> bool:
    return work.removed_at is None and (work.visibility is Visibility.CATALOG or work.added_by == user_id)


def visibility_change_refused(work: Work, user_id: str, new: Visibility, other_followers: int) -> str | None:
    """Why ``user_id`` may not set ``work`` to ``new`` (None = allowed). Only whoever added a
    work changes its visibility. Sharing (private -> catalog) is always allowed for them; taking
    a work out of the catalog is refused while other users have it on their shelf, since it
    would vanish from their libraries."""
    if work.added_by != user_id:
        return "only the user who added this work can change who sees it"
    if new is Visibility.PRIVATE and work.visibility is Visibility.CATALOG and other_followers:
        return f"{other_followers} other user(s) have this work in their library"
    return None
