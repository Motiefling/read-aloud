"""Where "start from chapter N" is in a site's chapter list (DESIGN_LOG D49)."""

from __future__ import annotations

from .. import titles


def start_index(names: list[str], number: int) -> int:
    """The chapter whose title says N, or the Nth when none does. Lists with a prologue, notes or gaps are off by a few
    from their titles, and a book that counts from 1 again in each volume says N many times: the one nearest to place N."""
    place = min(number, len(names)) - 1
    said = [i for i, name in enumerate(names) if titles.split(name)[0] == number]
    return min(said, key=lambda i: abs(i - place)) if said else place
