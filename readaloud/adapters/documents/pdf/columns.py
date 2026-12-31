"""Which column each run of text is in, and the order columns are read in."""

from __future__ import annotations

import collections
import statistics
from typing import Sequence

from .model import Frag, body_type, text_margin

MIN_GUTTER = 0.012         # of page width; see min_gutter below
MIN_BAND_WIDTH = 0.12      # of page width, to count as a column
MIN_BAND_SHARE = 0.08      # of the page's lines
MARGIN_BAND_RATIO = 0.6    # narrower than this share of the widest band
GUTTER_VALLEY = 0.35       # of the columns' coverage either side, see below


def _find_gutters(body: list[Frag], page_width: float) -> list[float]:
    """The x positions of the page's gutters, or none for a single column."""
    if len(body) < 12:
        return []

    x0 = min(f.x0 for f in body)
    x1 = max(f.x1 for f in body)
    span = x1 - x0
    if span < page_width * 0.35:
        return []

    # A gutter is a strip almost nothing crosses -- not one nothing crosses at
    # all. The title and the running head span every column, and demanding a
    # perfectly empty strip lets those few lines hide the gap entirely. Nor can
    # they simply be filtered out by width: where the columns are lopsided the
    # main one is itself most of the page, so any width rule that excludes a
    # centred title excludes the body text too.
    bins = 600
    coverage = [0] * bins
    for f in body:
        a = max(0, int((f.x0 - x0) / span * (bins - 1)))
        b = min(bins - 1, int((f.x1 - x0) / span * (bins - 1)))
        for i in range(a, b + 1):
            coverage[i] += 1

    # Nor is a fixed share of the page's lines enough. A first page with a
    # full-width abstract under its title has a dozen lines in a hundred
    # crossing the gutter, and that article's opening read both columns
    # welded together line by line. So a strip also counts when it is a deep
    # valley: crossed by only a few of the lines that fill the columns on
    # either side of it. Prose has no such valley; every line of a single
    # column crosses the same strip.
    max_crossing = max(1, int(len(body) * 0.10))
    left_peak = [0] * bins
    right_peak = [0] * bins
    for i in range(1, bins):
        left_peak[i] = max(left_peak[i - 1], coverage[i - 1])
    for i in range(bins - 2, -1, -1):
        right_peak[i] = max(right_peak[i + 1], coverage[i + 1])
    runs, start = [], None
    for i, count in enumerate(coverage):
        shoulder = min(left_peak[i], right_peak[i])
        if count <= max(max_crossing, shoulder * GUTTER_VALLEY):
            if start is None:
                start = i
        elif start is not None:
            runs.append((start, i))
            start = None
    # A trailing run touches the right edge and is margin, not a gutter.

    # How wide a gap has to be to count as a gutter is a question about the
    # type, not about the paper: a gutter runs about one em, a stretched word
    # space in justified text a third of that. Measuring it as a share of page
    # width alone rejected a real 10.6pt gutter on a 567pt page by half a
    # point, and read that whole article's two columns welded together.
    sizes = [f.size for f in body if f.text.strip()]
    body_size = statistics.median(sizes) if sizes else 10.0
    min_gutter = max(page_width * MIN_GUTTER, body_size * 0.9)

    return [
        x0 + (a + b) / 2.0 / bins * span
        for a, b in runs
        if a > 0 and (b - a) / bins * span >= min_gutter
    ]


def assign_columns(frags: list[Frag], page_width: float, inserts: Sequence[Frag] = ()) -> int:
    """Split the page into vertical text bands and put them in reading order.

    Bands may be any number and any width, because journals do not only use
    the tidy symmetric two-column layout. This article's is typical of the
    awkward ones: a wide text column with a narrow apparatus column beside it
    holding pull-quotes and side-notes, on the *outer* edge, so it swaps from
    left to right on facing pages.

    Two details matter. Gutters are looked for across the whole page, not just
    the middle, since these columns are nothing like equal. And they are looked
    for using column-width lines only: the title and the running head span
    everything, and including them papers over the gap so the page reads as one
    column and the two get interleaved line by line.

    Bands much narrower than the widest are apparatus rather than text, and are
    ordered after the real columns (and dropped later),
    because a pull-quote repeats a sentence you are about to hear anyway.

    ``inserts`` are a standfirst (see find_standfirst): left out of the
    search for gutters, and read as a region of their own just before the
    text set beside them.
    """
    body = [f for f in frags if f.text.strip()]
    inserts = [f for f in inserts if f.text.strip()]
    insert_y = min((f.y0 for f in inserts), default=None)

    def single_column() -> int:
        for f in body:
            f.column = 0 if insert_y is None or f.y0 < insert_y else 2
        for f in inserts:
            f.column = 1
        return 1

    cuts = _find_gutters(body, page_width)
    if not cuts:
        # An opening page can set its title, standfirst and introduction in
        # display type across the gutter, with the columns only starting
        # underneath. Those big lines can be a third of the page's, and they
        # fill the gutter in: that article read both its columns welded
        # together line by line. Display type never hides a gutter from the
        # body text, though, so look again using only the lines set in it.
        size = body_type(body)
        typeset = [f for f in body if abs(f.size - size) <= 0.6]
        if len(typeset) < len(body):
            cuts = _find_gutters(typeset, page_width)
    if not cuts:
        return single_column()

    groups: dict[int, list[Frag]] = collections.defaultdict(list)
    for f in body:
        index = sum(1 for c in cuts if f.cx >= c)
        groups[index].append(f)

    # Measure each band by where its lines *usually* start and end, not by its
    # extremes. A running head spanning the whole page gets filed under
    # whichever band holds its centre, and taking the extremes would stretch
    # that band across the sheet -- making the genuine column beside it look
    # narrow enough to be discarded as a margin note.
    widths = {
        index: max(
            text_margin([m.x1 for m in members])
            - text_margin([m.x0 for m in members]),
            1.0,
        )
        for index, members in groups.items()
    }

    # A band only counts as a column if it is wide enough and busy enough to
    # hold body text. Anything else is apparatus -- a folio down the outer
    # edge, the page numbers on a contents page. Those must be *classified*,
    # not treated as fatal: a two-column paper with a page number in the
    # margin is still a two-column paper, and abandoning the split over that
    # sliver is what left one of these articles reading its columns welded
    # together line by line.
    columns = [
        i for i, members in groups.items()
        if widths[i] >= page_width * MIN_BAND_WIDTH
        and len(members) >= len(body) * MIN_BAND_SHARE
    ]
    if not columns:
        return single_column()

    widest = max(widths[i] for i in columns)
    text_bands = sorted(i for i in columns if widths[i] >= widest * MARGIN_BAND_RATIO)
    margin_bands = sorted(i for i in groups if i not in text_bands)

    order = {band: position for position, band in enumerate(text_bands)}
    for position, band in enumerate(margin_bands):
        order[band] = len(text_bands) + position

    # Pages are rarely columns all the way up. A title, an abstract or a
    # full-width figure spans the gutter, and the columns resume underneath.
    # So the page is cut into horizontal regions wherever a spanning line
    # occurs, and columns are ordered within a region: title, then abstract,
    # then left column, then right column -- rather than the whole left column
    # followed by an abstract stranded in the middle of the article.
    spans_gutter = {
        id(f): any(f.x0 < c < f.x1 for c in cuts) for f in body
    }
    # Where each block's full-width lines start. Measured per block, not from
    # the line just above: that is often a bold name or an italic word set as
    # its own fragment partway along the line.
    span_left: dict[int, float] = {}
    for f in body:
        if spans_gutter[id(f)]:
            span_left[f.block] = min(span_left.get(f.block, f.x0), f.x0)
    region = 0
    previous = None
    above: Frag | None = None
    regions: dict[int, int] = {}
    insert_region: int | None = None
    for f in sorted(body, key=lambda f: (f.y0, f.x0)):
        if insert_region is None and insert_y is not None and f.y0 >= insert_y:
            # The standfirst is a region to itself, between what is above it
            # and the text beside it. Joined to that text instead, the two
            # were read alternately, a line of each.
            insert_region = region + 1
            region += 2
            previous = None
        spanning = spans_gutter[id(f)]
        # The last line of a full-width paragraph usually runs short of the
        # gutter, but it still belongs to the paragraph above it -- not to
        # the left column, where it would be read as a paragraph of its own
        # ("behavior.") after the abstract it ends.
        if (
            not spanning and above is not None and spans_gutter[id(above)]
            and f.block == above.block and f.block in span_left
            and abs(f.x0 - span_left[f.block]) <= 2.0
            and -f.size * 0.5 <= f.y0 - above.y1 <= f.size
        ):
            spanning = spans_gutter[id(f)] = True
        if previous is not None and spanning != previous:
            region += 1
        previous = spanning
        above = f
        regions[id(f)] = region

    for index, members in groups.items():
        for f in members:
            spanning = spans_gutter[id(f)]
            # Spanners sit alone in their region, so 0 keeps them ahead of any
            # column text that ends up sharing it.
            f.column = regions[id(f)] * 100 + (0 if spanning else order[index] + 1)
            f.margin = (index in margin_bands) and not spanning
    if inserts:
        if insert_region is None:
            insert_region = region + 1        # nothing beside it after all
        for f in inserts:
            f.column = insert_region * 100
    return len(text_bands)
