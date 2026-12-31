"""MOBI (Kindle) books: a Palm database whose first record describes the book and the next ones hold its text.

Three details are easy to get wrong, and each leaves subtly broken text:
- records end in extra bytes, announced by a flags field, which must go before a record is unpacked;
- a record can end in the middle of a character, so the text is decoded only once joined;
- newer Kindle files (KF8/AZW3) and copy-protected ones share the container. They are refused with a reason.

A chapter is what lies between two page breaks, named by the contents page (``mobi_contents``) or by how it opens.
"""

from __future__ import annotations

import struct

from ...base.vocab import WorkKind
from ...core.ports.document import Document, DocumentError, DocumentSection
from ...core.book_matter import authors_pages
from .html_text import paragraphs_of
from .mobi_contents import parts_of

UNCOMPRESSED, PALMDOC, HUFF_CDIC = 1, 2, 17480
NO_RECORD = 0xFFFFFFFF
AUTHOR, COVER_OFFSET, TITLE, LANGUAGE = 100, 201, 503, 524       # EXTH record types
_CONVERT = "Converting it to EPUB (Calibre can) makes it readable."


def unpack(data: bytes) -> bytes:
    """PalmDOC's LZ77: literals, back-references, and a space with a letter in one byte."""
    out = bytearray()
    i, n = 0, len(data)
    while i < n:
        byte = data[i]
        i += 1
        if 1 <= byte <= 8:
            out += data[i:i + byte]
            i += byte
        elif byte <= 0x7F:
            out.append(byte)
        elif byte <= 0xBF:
            if i >= n:
                break
            pair = ((byte << 8) | data[i]) & 0x3FFF
            i += 1
            distance, length = pair >> 3, (pair & 7) + 3
            if not 0 < distance <= len(out):
                break
            for _ in range(length):
                out.append(out[-distance])
        else:
            out += bytes((0x20, byte ^ 0x80))
    return bytes(out)


def _without_extras(data: bytes, flags: int) -> bytes:
    for _ in range(bin(flags >> 1).count("1")):
        size = 0
        for byte in data[-4:]:
            size = 0 if byte & 0x80 else size
            size = (size << 7) | (byte & 0x7F)
        if 0 < size <= len(data):
            data = data[:-size]
    if flags & 1 and data:
        data = data[:-((data[-1] & 3) + 1)]
    return data


class _Book:
    def __init__(self, raw: bytes) -> None:
        self.raw = raw
        count = struct.unpack_from(">H", raw, 76)[0]
        starts = [struct.unpack_from(">I", raw, 78 + 8 * i)[0] for i in range(count)]
        self.bounds = list(zip(starts, [*starts[1:], len(raw)]))
        if count < 2:
            raise DocumentError("This MOBI file is empty.")
        self.head = head = self.record(0)
        self.compression, _, self.length, self.text_records, _, protected = struct.unpack_from(">HHIHHH", head)
        if protected:
            raise DocumentError("This book is copy-protected (DRM), so its text can’t be read.")
        self.flags, self.header, version, self.first_picture, self.utf8 = 0, 0, 6, NO_RECORD, False
        if head[16:20] == b"MOBI":
            self.header, _, encoding = struct.unpack_from(">III", head, 20)
            self.utf8 = encoding == 65001
            version = struct.unpack_from(">I", head, 36)[0]
            if len(head) >= 112:
                self.first_picture = struct.unpack_from(">I", head, 108)[0]
            if self.header >= 228 and len(head) >= 244:
                self.flags = struct.unpack_from(">H", head, 242)[0]
        if version >= 8:
            raise DocumentError(f"This is a newer Kindle format (KF8 or AZW3) that can’t be read yet. {_CONVERT}")
        if self.compression == HUFF_CDIC:
            raise DocumentError(f"This book is packed in a way that can’t be read yet. {_CONVERT}")
        if self.compression not in (UNCOMPRESSED, PALMDOC):
            raise DocumentError("This MOBI file is packed in an unknown way.")
        self.extra = self._extra()

    def record(self, i: int) -> bytes:
        start, end = self.bounds[i]
        return self.raw[start:end]

    def _extra(self) -> dict[int, bytes]:
        at, out = 16 + self.header, {}
        if self.head[at:at + 4] != b"EXTH":
            return out
        count, at = struct.unpack_from(">I", self.head, at + 8)[0], at + 12
        for _ in range(count):
            if at + 8 > len(self.head):
                break
            kind, size = struct.unpack_from(">II", self.head, at)
            if size < 8:
                break
            out.setdefault(kind, self.head[at + 8:at + size])
            at += size
        return out

    def decode(self, data: bytes) -> str:
        if not self.utf8:
            return data.decode("cp1252", "replace")
        return data.decode("utf-8", "replace")

    def text(self) -> bytes:
        parts = []
        for i in range(1, min(self.text_records, len(self.bounds) - 1) + 1):
            data = _without_extras(self.record(i), self.flags)
            parts.append(unpack(data) if self.compression == PALMDOC else data)
        return b"".join(parts)[:self.length or None]

    def cover(self) -> bytes | None:
        offset = self.extra.get(COVER_OFFSET)
        if offset is None or len(offset) != 4 or self.first_picture == NO_RECORD:
            return None
        i = self.first_picture + struct.unpack(">I", offset)[0]
        return self.record(i) if i < len(self.bounds) else None

    def title(self) -> str | None:
        if len(self.head) >= 92 and self.header:       # the full name; the database's own is cut at 31 letters
            start, size = struct.unpack_from(">II", self.head, 84)
            full = self.decode(self.head[start:start + size]).strip("\0 ")
        else:
            full = ""
        return self.decode(self.extra.get(TITLE, b"")).strip() or full or self.raw[:32].split(b"\0")[0].decode("latin-1").replace("_", " ").strip() or None


def _sections(book: _Book, raw: bytes) -> list[DocumentSection]:
    parts, has_contents = parts_of(raw)
    read = [(part, found) for part in parts if (found := paragraphs_of(book.decode(part.raw))).texts]
    titles = [_named(book, part.names) or found.opening_title() for part, found in read]
    keep = authors_pages([(title, found.texts) for title, (_, found) in zip(titles, read)])
    placed: list[tuple[float, DocumentSection]] = []
    place = -1.0
    for i, (part, found) in enumerate(read):
        if part.names:
            place = part.names[0][0]
        elif has_contents and i and not keep[i - 1]:       # left out of the contents, among the publisher's pages at
            place = -1.0                                   # the end: it was in front of the story in print
        if keep[i]:
            placed.append((place, DocumentSection(tuple(found.texts), titles[i])))
    return [section for _, section in sorted(placed, key=lambda x: x[0])]


def _named(book: _Book, names: list[tuple[int, bytes]]) -> str | None:
    """"I" and "The Coming of the Storm" are often two links to the same place."""
    found = list(dict.fromkeys(t for _, raw in names if (t := " ".join(paragraphs_of(book.decode(raw)).texts))))
    if len(found) > 1 and len(found[0].split()) <= 3:
        return f"{found[0].rstrip(' .:')}: {found[1]}"[:160]
    return found[0][:160] if found else None


class MobiReader:
    id = "mobi"
    version = "2"
    kind = WorkKind.UPLOAD_MOBI
    extensions = (".mobi", ".azw", ".prc")
    paged = False                # its pages depend on the screen
    reads_pictures = False

    def recognizes(self, data: bytes) -> bool:
        return data[60:68] in (b"BOOKMOBI", b"TEXtREAd")

    def read(self, data: bytes) -> Document:
        try:
            book = _Book(data)
            raw = book.text()
        except (struct.error, IndexError):
            raise DocumentError("This MOBI file is damaged and can’t be read.") from None
        sections = _sections(book, raw)
        language = book.extra.get(LANGUAGE)
        return Document(title=book.title(), author=book.decode(book.extra.get(AUTHOR, b"")).strip() or None,
                        language=book.decode(language) if language else None, cover=book.cover(), sections=tuple(sections))
