"""Small e-books built in the tests. No real book is in the repository."""

import io
import struct
import zipfile

PNG = b"\x89PNG\r\n\x1a\n" + b"\0" * 20
NCX = "http://www.daisy.org/z3986/2005/ncx/"


def page(body):
    return f'<?xml version="1.0"?><html xmlns="http://www.w3.org/1999/xhtml"><head><title>File</title></head><body>{body}</body></html>'


def epub(pages, contents=(), title="The Lantern", language="en", nav=None, extra=None, author="A. Writer"):
    """``pages``: {file name: html body}; ``contents``: (title, address, children) of the old kind of contents."""
    def points(entries):
        return "".join(f'<navPoint><navLabel><text>{t}</text></navLabel><content src="{a}"/>{points(c)}</navPoint>'
                       for t, a, c in entries)
    items = "".join(f'<item id="p{i}" href="{n.replace(" ", "%20")}" media-type="application/xhtml+xml"/>' for i, n in enumerate(pages))
    items += '<item id="ncx" href="toc.ncx" media-type="application/x-dtbncx+xml"/><item id="pic" href="c.png" media-type="image/png" properties="cover-image"/>'
    if nav:
        items += '<item id="nav" href="nav.xhtml" media-type="application/xhtml+xml" properties="nav"/>'
    spine = "".join(f'<itemref idref="p{i}"/>' for i in range(len(pages)))
    out = io.BytesIO()                       # ZipInfo without a time: the same book is the same file
    with zipfile.ZipFile(out, "w") as z:
        z.writestr(zipfile.ZipInfo("mimetype"), "application/epub+zip")
        z.writestr(zipfile.ZipInfo("META-INF/container.xml"), '<container xmlns="urn:oasis:names:tc:opendocument:xmlns:container"><rootfiles>'
                                             '<rootfile full-path="OPS/book.opf"/></rootfiles></container>')
        z.writestr(zipfile.ZipInfo("OPS/book.opf"), f'<package xmlns="http://www.idpf.org/2007/opf"><metadata xmlns:dc="http://purl.org/dc/elements/1.1/">'
                                   f'<dc:title>{title}</dc:title><dc:creator>{author}</dc:creator><dc:language>{language}</dc:language></metadata>'
                                   f'<manifest>{items}</manifest><spine toc="ncx">{spine}</spine></package>')
        z.writestr(zipfile.ZipInfo("OPS/toc.ncx"), f'<ncx xmlns="{NCX}"><navMap>{points(contents)}</navMap></ncx>')
        z.writestr(zipfile.ZipInfo("OPS/c.png"), PNG)
        if nav:
            z.writestr(zipfile.ZipInfo("OPS/nav.xhtml"), nav)
        for name, body in pages.items():
            z.writestr(zipfile.ZipInfo(f"OPS/{name}"), page(body))
        for name, data in (extra or {}).items():
            z.writestr(zipfile.ZipInfo(name), data)
    return out.getvalue()


def novel(chapters=3, words="It was a quiet evening, and the lantern burned low."):
    pages = {f"c{i}.xhtml": f"<h1>Chapter {i}</h1><p>{words}</p><p>Chapter {i} ends here.</p>" for i in range(1, chapters + 1)}
    return epub(pages, [(f"Chapter {i}", f"c{i}.xhtml", ()) for i in range(1, chapters + 1)])


def mobi(html, *, protected=0, version=6, compression=1, flags=0, trailer=b"", title="The Lantern", author="A. Writer"):
    """``html`` as bytes. Records of 50 bytes, so characters and tags are cut in the middle."""
    texts = [html[i:i + 50] + trailer for i in range(0, len(html), 50)]
    extra = b"".join(struct.pack(">II", k, 8 + len(v)) + v for k, v in ((100, author.encode()), (503, title.encode())))
    head = struct.pack(">HHIHHHH", compression, 0, len(html), len(texts), 4096, protected, 0)
    head += b"MOBI" + struct.pack(">IIII", 232, 2, 65001, 1) + struct.pack(">I", version)
    head = head.ljust(242, b"\0") + struct.pack(">H", flags)
    head = head.ljust(16 + 232, b"\0") + b"EXTH" + struct.pack(">II", 12 + len(extra), 2) + extra
    records = [head, *texts]
    at = 78 + 8 * len(records)
    table = b""
    for i, r in enumerate(records):
        table += struct.pack(">II", at, i)
        at += len(r)
    return b"The_Lantern".ljust(60, b"\0") + b"BOOKMOBI" + b"\0" * 8 + struct.pack(">H", len(records)) + table + b"".join(records)
