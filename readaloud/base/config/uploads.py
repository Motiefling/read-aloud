from __future__ import annotations

from pydantic import BaseModel

STAMPS = (                                          # lines a library or publisher prints on a downloaded paper
    r"this content downloaded from",
    r"all use subject to",
    r"(about\.)?jstor\.org/(stable|terms)",
    r"ebscohost|ebsco publishing|ebsco\.com/terms-of-use",
    r"^\s*an:\s*\d+\s*;",
    r"^\s*account:\s*\S+\.(ehost|main)",
    r"printed on \d{1,2}/\d{1,2}/\d{2,4}",
    r"downloaded from .{0,60} on \w{3},? \d",
    r"^\s*copyright\s*(©|\(c\)|\d{4})",
    r"all rights reserved",
    r"may not be reproduced in any form without permission",
    r"^\s*(issn|isbn)\b",
    r"proquest|project muse|muse\.jhu\.edu",
    r"cambridge\.org/core|/core/terms",
    r"onlinelibrary\.wiley\.com|wiley online library",
    r"sagepub\.com|journals\.sagepub",
    r"link\.springer\.com",
    r"tandfonline\.com",
    r"^\s*doi:\s*\S+$",
    r"(dx\.)?doi\.org/10\.",
    r"unauthenticated",
    r"download date\s*\|",
    r"brought to you by",
    r"for personal use only",
    r"terms and conditions of use",
    r"this pdf is a selection from",
    r"^\s*licensed to\b",
    r"^\s*page \d+ of \d+\s*$",
)


class PdfSettings(BaseModel):
    """How the parts of a printed page are told from its text. Sizes are shares of the page's height."""
    header_zone: float = 0.16                       # running heads and page numbers are looked for in these bands
    footer_zone: float = 0.16
    repeat_threshold: float = 0.45                  # on this share of the pages, a line in the band is a running head
    footnote_size_delta: float = 1.4                # points smaller than the text; 1.0 took LaTeX's block quotations
    references_after: float = 0.40                  # a heading "References" counts only past this share of the text
    min_chars_per_page: int = 80                    # less than this is a scan
    ocr_data: str = ""                              # folder with eng.traineddata, to read scans; empty: the system's
    ocr_dpi: int = 300                              # below 200 it misreads more; 400 was no better
    stamps: tuple[str, ...] = STAMPS                # regular expressions, looked for anywhere in a line


class UploadSettings(BaseModel):
    max_mb: int = 200
    max_chapter_chars: int = 60_000                 # about an hour of audio; longer sections are cut between paragraphs
    languages: tuple[str, ...] = ("en", "zh")       # English is narrated as it is, Chinese is translated first
    pdf: PdfSettings = PdfSettings()
