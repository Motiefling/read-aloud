"""EPUB: a zip of web pages, with a package file that gives their order (the spine) and a table of contents.

Chapters and pages are not the same thing: converters split a long chapter over several pages, and others put
many chapters on one page. The table of contents knows where chapters begin, as a page or a place in one, so it
is used when it names at least two; otherwise each page is a chapter.
"""

from __future__ import annotations

import io
import posixpath
import zipfile
from dataclasses import dataclass
from urllib.parse import unquote
from xml.etree import ElementTree as ET

from ...base.vocab import WorkKind
from ...core.book_matter import authors_pages
from ...core.ports.document import Document, DocumentError, DocumentSection
from .html_text import Paragraphs, paragraphs_of, with_title

PAGE_TYPES = ("application/xhtml+xml", "text/html", "application/x-dtbook+xml")
MAX_UNPACKED = 1_000_000_000         # a small zip can unpack to something that fills the memory
TYPE = "{http://www.idpf.org/2007/ops}type"


@dataclass(frozen=True)
class Entry:
    """One line of the table of contents."""
    title: str
    page: str
    anchor: str
    depth: int


def _words(el: ET.Element | None) -> str:
    return " ".join("".join(el.itertext()).split()) if el is not None else ""


def _decode(raw: bytes) -> str:
    for encoding in ("utf-8-sig", "utf-16" if raw[:2] in (b"\xff\xfe", b"\xfe\xff") else "utf-8", "cp1252"):
        try:
            return raw.decode(encoding)
        except UnicodeDecodeError:
            pass
    return raw.decode("latin-1")


class _Package:
    """The zip and its package file, with addresses resolved."""

    def __init__(self, data: bytes) -> None:
        try:
            self.zip = zipfile.ZipFile(io.BytesIO(data))
        except zipfile.BadZipFile:
            raise DocumentError("This EPUB is damaged and can’t be opened.") from None
        if sum(i.file_size for i in self.zip.infolist()) > MAX_UNPACKED:
            raise DocumentError("This EPUB is too big to read.")
        self.names = {n.lower(): n for n in self.zip.namelist()}
        if "meta-inf/encryption.xml" in self.names and self._protected():
            raise DocumentError("This book is copy-protected (DRM), so its text can’t be read.")
        self.path = self._package_path()
        self.xml = self.parse(self.path)
        if self.xml is None:
            raise DocumentError("This EPUB’s list of contents is damaged, so it can’t be read.")
        self.items = {i.get("id"): i for i in self.xml.findall(".//{*}manifest/{*}item") if i.get("href")}

    def _protected(self) -> bool:
        """Fonts are often scrambled in books that are otherwise open; only pages count."""
        found = self.parse("META-INF/encryption.xml")
        uris = [e.get("URI") or "" for e in found.iter("{http://www.w3.org/2001/04/xmlenc#}CipherReference")] if found is not None else []
        return any(u.lower().endswith((".html", ".xhtml", ".htm", ".opf")) for u in uris)

    def _package_path(self) -> str:
        container = self.parse("META-INF/container.xml")
        root = container.find(".//{*}rootfile") if container is not None else None
        path = (root.get("full-path") if root is not None else None) or next(
            (n for n in self.zip.namelist() if n.lower().endswith(".opf")), None)
        if not path:
            raise DocumentError("This isn’t a complete EPUB: its list of contents is missing.")
        return path

    def read(self, name: str) -> bytes | None:
        real = self.names.get(name.lower())            # some books disagree with themselves about capitals
        if real is None:
            return None
        try:
            return self.zip.read(real)
        except (RuntimeError, zipfile.BadZipFile, OSError, EOFError, ValueError, NotImplementedError):
            return None                                # one bad page doesn't cost the book

    def parse(self, name: str) -> ET.Element | None:
        raw = self.read(name)
        try:
            return ET.fromstring(raw) if raw else None
        except (ET.ParseError, LookupError, ValueError):
            return None

    @staticmethod
    def resolve(base: str, href: str) -> tuple[str, str]:
        """(path in the zip, anchor) of an address written in the file ``base``."""
        page, _, anchor = href.partition("#")
        path = posixpath.normpath(posixpath.join(posixpath.dirname(base), unquote(page))) if page else base
        return path.lstrip("/"), unquote(anchor)

    def item_path(self, item: ET.Element) -> str:
        return self.resolve(self.path, item.get("href") or "")[0]

    def meta(self, name: str) -> str | None:
        return _words(self.xml.find(f".//{{*}}metadata/{{*}}{name}")) or None

    # ---------------- order and contents ----------------
    def pages(self) -> list[str]:
        spine = [self.items.get(r.get("idref")) for r in self.xml.findall(".//{*}spine/{*}itemref")
                 if (r.get("linear") or "yes").lower() != "no"]
        items = [i for i in spine if i is not None] or list(self.items.values())
        return [self.item_path(i) for i in items if (i.get("media-type") or PAGE_TYPES[0]).lower() in PAGE_TYPES]

    def contents(self) -> list[Entry]:
        spine = self.xml.find(".//{*}spine")
        named = self.items.get(spine.get("toc")) if spine is not None else None
        places = [i for i in self.items.values() if "nav" in (i.get("properties") or "").split()]
        places += [i for i in (named, *self.items.values())
                   if i is not None and (i is named or (i.get("href") or "").lower().endswith(".ncx"))]
        for item in places:
            path = self.item_path(item)
            tree = self.parse(path)
            if tree is None:
                continue
            found = self._ncx(tree, path) or self._nav(tree, path)
            if len(found) >= 2:                        # a contents with one entry says nothing
                return found
        return []

    def _ncx(self, tree: ET.Element, path: str) -> list[Entry]:
        out: list[Entry] = []

        def walk(el: ET.Element, depth: int) -> None:
            for point in el.findall("{*}navPoint"):
                target = point.find("{*}content")
                self._add(out, _words(point.find("{*}navLabel")), target.get("src") if target is not None else None, path, depth)
                walk(point, depth + 1)
        for nav_map in tree.findall(".//{*}navMap"):
            walk(nav_map, 1)
        return out

    def _nav(self, tree: ET.Element, path: str) -> list[Entry]:
        out: list[Entry] = []
        navs = tree.findall(".//{*}nav")
        nav = next((n for n in navs if "toc" in (n.get(TYPE) or "").split()), navs[0] if navs else None)

        def walk(el: ET.Element, depth: int) -> None:
            for child in el:
                if child.tag.endswith("}a"):
                    self._add(out, _words(child), child.get("href"), path, depth)
                else:
                    walk(child, depth + child.tag.endswith("}ol"))
        if nav is not None:
            walk(nav, 0)
        return out

    def _add(self, out: list[Entry], title: str, href: str | None, path: str, depth: int) -> None:
        if title and href:
            out.append(Entry(title, *self.resolve(path, href), depth))

    def cover(self) -> bytes | None:
        item = next((i for i in self.items.values() if "cover-image" in (i.get("properties") or "").split()), None)
        if item is None:
            named = next((m.get("content") for m in self.xml.findall(".//{*}metadata/{*}meta") if m.get("name") == "cover"), None)
            item = self.items.get(named)
        if item is None or not (item.get("media-type") or "").startswith("image/"):
            return None
        return self.read(self.item_path(item))


def _starts(entries: list[Entry], pages: dict[str, Paragraphs]) -> dict[str, dict[int, str]]:
    """page -> {paragraph where a chapter begins: its title}. Entries deeper than the second level only count when
    they open a new page, or a textbook would become hundreds of chapters."""
    out: dict[str, dict[int, str]] = {}
    for e in entries:
        page = pages.get(e.page.lower())
        if page is None or (e.depth > 2 and e.page.lower() in out):
            continue
        out.setdefault(e.page.lower(), {}).setdefault(page.anchors.get(e.anchor, 0) if e.anchor else 0, e.title)
    return out


class EpubReader:
    id = "epub"
    version = "2"
    kind = WorkKind.UPLOAD_EPUB
    extensions = (".epub",)
    paged = False                # its pages depend on the screen
    reads_pictures = False

    def recognizes(self, data: bytes) -> bool:
        if not data.startswith(b"PK"):
            return False
        try:
            names = zipfile.ZipFile(io.BytesIO(data)).namelist()
        except zipfile.BadZipFile:
            return b"application/epub+zip" in data[:200]
        return any(n.lower() == "meta-inf/container.xml" or n.lower().endswith(".opf") for n in names)

    def read(self, data: bytes) -> Document:
        book = _Package(data)
        order = list(dict.fromkeys(book.pages()))
        pages = {p.lower(): paragraphs_of(_decode(raw)) for p in order if (raw := book.read(p)) is not None}
        starts = _starts(book.contents(), pages)
        order = [p for p in order if p.lower() in pages and pages[p.lower()].texts]
        named = [(starts.get(p.lower(), {}).get(0) or pages[p.lower()].opening_title(), pages[p.lower()].texts) for p in order]
        order = [p for p, keep in zip(order, authors_pages(named)) if keep]
        sections: list[tuple[str | None, list[str]]] = []
        for path in order:
            page = pages[path.lower()]
            here = starts.get(path.lower(), {})
            if not starts:
                here = {0: page.opening_title() or ""}
            cuts = sorted({0, *here})
            for start, end in zip(cuts, [*cuts[1:], len(page.texts)]):
                texts = page.texts[start:end]
                if start in here or not sections:
                    sections.append((here.get(start) or page.opening_title(start, end), []))
                sections[-1][1].extend(texts)
        return Document(title=book.meta("title"), author=book.meta("creator"), language=book.meta("language"),
                        cover=book.cover(),
                        sections=tuple(DocumentSection(with_title(title, texts), title) for title, texts in sections if texts))
