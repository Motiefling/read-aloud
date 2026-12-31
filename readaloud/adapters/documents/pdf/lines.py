"""Runs of text put back together into the lines a reader sees."""

from __future__ import annotations

import collections
import statistics

import pymupdf

from .columns import assign_columns
from .display import find_pull_quotes, find_standfirst
from .figures import strip_figures_and_tables
from .fragments import collect_frags
from .model import Frag, Line


def page_lines(page: pymupdf.Page, raw: dict, page_no: int) -> list[Line]:
    """Everything up to classification: fragments, columns, visual lines.

    Tables and figures come out *before* the columns are worked out, because
    the gaps between table columns otherwise look like gutters. Their lines
    are still returned, marked dropped: later passes measure the page with them.
    """
    frags = collect_frags(raw)
    frags, removed = strip_figures_and_tables(frags, page, raw)
    quotes = {id(f) for f in find_pull_quotes(frags)}
    removed.extend((f, "margin note") for f in frags if id(f) in quotes)
    frags = [f for f in frags if id(f) not in quotes]
    standfirst = {id(f) for f in find_standfirst(frags, page_no)}
    assign_columns(
        [f for f in frags if id(f) not in standfirst], page.rect.width,
        [f for f in frags if id(f) in standfirst],
    )
    lines = _merge_visual_lines(frags, page_no)
    for reason in ("table", "figure", "caption", "margin note"):
        group = [f for f, r in removed if r == reason]
        for f in group:
            f.column = 0
        for ln in _merge_visual_lines(group, page_no):
            ln.drop = reason
            lines.append(ln)
    return lines


def _merge_visual_lines(frags: list[Frag], page_no: int) -> list[Line]:
    """Cluster fragments that share a baseline back into single lines.

    Without this an italicised term typeset a point below its neighbours is
    sorted after the whole rest of the line, producing text like
    "contents are simply 'heard' ( ); and the principles ... shruti".
    """
    lines: list[Line] = []
    by_col: dict[int, list[Frag]] = collections.defaultdict(list)
    for f in frags:
        by_col[f.column].append(f)

    for col in sorted(by_col):
        col_frags = sorted(by_col[col], key=lambda f: (f.cy, f.x0))
        sizes = [f.size for f in col_frags if f.text.strip()]
        med_size = statistics.median(sizes) if sizes else 10.0
        tol = max(2.5, med_size * 0.33)

        cluster: list[Frag] = []
        ref_y = 0.0
        for f in col_frags:
            # A drop cap stands as a line of its own. It spans three lines of
            # text, and its centre falls on the second, so joined to that one
            # it read "Acomputer systems ... requir-" ahead of the first line,
            # "rtificial intelligence". merge_drop_caps (footnotes.py) attaches it properly.
            text = f.text.strip()
            if len(text) <= 2 and text[:1].isalpha() and f.size >= med_size * 1.7:
                lines.append(_join_cluster([f], page_no, col))
                continue
            if cluster and abs(f.cy - ref_y) > tol:
                lines.append(_join_cluster(cluster, page_no, col))
                cluster = []
            if not cluster:
                ref_y = f.cy
            else:
                # Anchor on the tallest fragment so a superscript or a small
                # italic run cannot drag the reference baseline away.
                ref_y = (ref_y * len(cluster) + f.cy) / (len(cluster) + 1)
            cluster.append(f)
        if cluster:
            lines.append(_join_cluster(cluster, page_no, col))

    lines.sort(key=lambda l: (l.column, l.y0, l.x0))
    return lines


def _join_cluster(cluster: list[Frag], page_no: int, col: int) -> Line:
    parts = sorted(cluster, key=lambda f: f.x0)
    text = parts[0].text
    for prev, cur in zip(parts, parts[1:]):
        gap = cur.x0 - prev.x1
        # A space the next fragment is drawn over has no width on the page.
        # One heading set a stray Times space under the start of its next
        # word, and read "E FFECTIVE". Only a space's width of overlap: an
        # italic word placed back inside its line overlaps by far more, and
        # its space is real ("The li Book").
        if text[-1:].isspace() and -cur.size * 0.5 <= gap < -max(1.0, cur.size * 0.15):
            text = text.rstrip()
        # Only invent a space when the fragments are visibly apart and the
        # existing characters do not already supply one.
        if (
            gap > max(1.0, cur.size * 0.28)
            and not text.endswith((" ", " "))
            and not cur.text.startswith((" ", " "))
        ):
            text += " "
        text += cur.text

    real = [f for f in parts if f.text.strip()]
    if not real:
        real = parts
    return Line(
        text=text,
        x0=min(f.x0 for f in parts),
        y0=min(f.y0 for f in parts),
        x1=max(f.x1 for f in parts),
        y1=max(f.y1 for f in parts),
        # The dominant size of a line is the one most of its characters use.
        size=max(
            {f.size for f in real},
            key=lambda s: sum(len(f.text) for f in real if f.size == s),
        ),
        bold=any(f.bold for f in real if len(f.text.strip()) > 2) or all(f.bold for f in real),
        page=page_no,
        block=collections.Counter(f.block for f in real).most_common(1)[0][0],
        column=col,
        margin=any(f.margin for f in real),
    )
