"""Small PDFs drawn in the tests, set the way papers and books are."""

import pymupdf

TEXT = ("The keeper of the lantern had walked along the harbour wall every evening for as long as anyone in the town could "
        "remember. It was not a long walk, but it was one that nobody else would have taken in the winter, when the sea came "
        "over the stones and the wind took the words out of your mouth. ")
W, H = 595, 842


def put(page, x, y, text, size=10, font="helv"):
    page.insert_text((x, y), text, fontsize=size, fontname=font)


def column(page, x, y, width, text, size=10, leading=12.5):
    """Sets text line by line; returns where the next line would go."""
    line = ""
    for word in [*text.split(), None]:
        longer = f"{line} {word}".strip()
        if word is None or pymupdf.get_text_length(longer, "helv", size) > width:
            put(page, x, y, line, size)
            y, line = y + leading, word or ""
        else:
            line = longer
    return y


def paper(pages=4, cols=2, title="On Keeping Lanterns", author="A. Writer", password=None, outline=None, last=None):
    """Running heads, folios, a note number with its footnote, and body text in columns."""
    doc = pymupdf.open()
    for n in range(1, pages + 1):
        page = doc.new_page(width=W, height=H)
        put(page, 70, 40, "Journal of Made-Up Studies", 8)
        put(page, 290, 815, str(n), 8)
        width = (W - 140 - 25 * (cols - 1)) / cols
        for c in range(cols):
            words = f"Column {c + 1} of page {n} begins here. " + TEXT * (3 if cols == 2 else 5)
            y = column(page, 70 + c * (width + 25), 150, width, words)       # below where running heads are looked for
            if c == 0:
                put(page, 70, y + 12, "This claim has a note", 10)
                put(page, 70 + pymupdf.get_text_length("This claim has a note", "helv", 10), y + 8, "14", 6)
                page.draw_line((70, 740), (170, 740))
                put(page, 70, 752, "14 A footnote nobody wants to hear.", 7)
        if n == pages and last:
            last(page)
    doc.set_metadata({"title": title, "author": author})
    if outline:
        doc.set_toc(outline)
    kwargs = {"encryption": pymupdf.PDF_ENCRYPT_AES_256, "user_pw": password, "owner_pw": password} if password else {}
    return doc.tobytes(**kwargs)


def scan(data):
    """The same pages as pictures."""
    out = pymupdf.open()
    for page in pymupdf.open(stream=data):
        copy = out.new_page(width=page.rect.width, height=page.rect.height)
        copy.insert_image(copy.rect, stream=page.get_pixmap(dpi=200, colorspace=pymupdf.csGRAY).tobytes("jpg"))
    return out.tobytes()
