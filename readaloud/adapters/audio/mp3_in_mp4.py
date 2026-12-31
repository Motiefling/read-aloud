"""An MP3 as an MP4 file, without touching a byte of the sound: the MP3's frames behind an MP4 header.

An MP4 header lists the size of every frame (24 to 72 ms of sound), so a player finds any moment exactly. The header is
worked out from the MP3 itself and takes about 2% extra; the stored file stays what it is.
"""

from __future__ import annotations

import struct
from dataclasses import dataclass
from pathlib import Path

from ...core.ports.audio import SeekableFile

MEDIA_TYPE = "audio/mp4"
_RATES = {3: (44100, 48000, 32000), 2: (22050, 24000, 16000), 0: (11025, 12000, 8000)}     # by MPEG version bits
_KBPS_1 = (0, 32, 40, 48, 56, 64, 80, 96, 112, 128, 160, 192, 224, 256, 320)
_KBPS_2 = (0, 8, 16, 24, 32, 40, 48, 56, 64, 80, 96, 112, 128, 144, 160)
_DECODER_DELAY = 529                 # samples every MP3 decoder is late by
_FRAMES_A_CHUNK = 40
_LONGEST = 2**32 - 2**24             # bytes: 32-bit positions, with room for the header


@dataclass(frozen=True)
class _Frames:
    start: int                       # of the first frame with sound
    sizes: list[int]
    rate: int
    channels: int
    samples: int                     # in each frame
    delay: int                       # samples of silence the encoder put in front
    padding: int                     # and behind


def _size_table(first: int) -> dict[int, int] | None:
    """Size of a frame by its third header byte's upper seven bits, for the file's version and rate."""
    version, rate_bits = (first >> 19) & 3, (first >> 10) & 3
    if version == 1 or (first >> 17) & 3 != 1 or rate_bits == 3:          # only layer III
        return None
    rate = _RATES[version][rate_bits]
    kbps, factor = (_KBPS_1, 144_000) if version == 3 else (_KBPS_2, 72_000)
    return {(b << 4) | (rate_bits << 2) | (pad << 1): factor * kbps[b] // rate + pad for b in range(1, 15) for pad in (0, 1)}


def _frames(data: bytes) -> _Frames | None:
    at = 0
    if data[:3] == b"ID3" and len(data) > 10:
        size = data[6] << 21 | data[7] << 14 | data[8] << 7 | data[9]
        at = 10 + size
    if len(data) < at + 4 or data[at] != 0xFF or data[at + 1] & 0xE0 != 0xE0:
        return None
    first = int.from_bytes(data[at:at + 4], "big")
    table = _size_table(first)
    if table is None:
        return None
    version, second = (first >> 19) & 3, data[at + 1]
    channels = 1 if data[at + 3] >> 6 == 3 else 2
    end, delay, padding = len(data), 0, 0
    info = at + 4 + (0 if second & 1 else 2) + ((17 if channels == 1 else 32) if version == 3 else (9 if channels == 1 else 17))
    if data[info:info + 4] in (b"Xing", b"Info"):                          # a frame about the file, without sound
        flags = int.from_bytes(data[info + 4:info + 8], "big")
        lame = info + 8 + 4 * (flags & 1) + 4 * (flags >> 1 & 1) + 100 * (flags >> 2 & 1) + 4 * (flags >> 3 & 1)
        if data[lame:lame + 4] in (b"LAME", b"Lavc", b"Lavf"):
            both = int.from_bytes(data[lame + 21:lame + 24], "big")
            delay, padding = both >> 12, both & 0xFFF
        at += table.get(data[at + 2] & 0xFE, 0)
    sizes, start = [], at
    while at + 4 <= end:
        size = table.get(data[at + 2] & 0xFE) if data[at] == 0xFF and data[at + 1] == second else None
        if size is None:
            if end - at > 4096 and data[at:at + 3] != b"TAG":              # damaged in the middle: leave it alone
                return None
            break
        if at + size > end:
            break
        sizes.append(size)
        at += size
    if not sizes:
        return None
    rate = _RATES[version][(first >> 10) & 3]
    return _Frames(start, sizes, rate, channels, 1152 if version == 3 else 576, delay, padding)


def _box(kind: bytes, *parts: bytes) -> bytes:
    body = b"".join(parts)
    return struct.pack(">I", 8 + len(body)) + kind + body


def _full(kind: bytes, *parts: bytes, flags: int = 0) -> bytes:
    return _box(kind, struct.pack(">I", flags), *parts)


def _numbers(*values: int) -> bytes:
    return struct.pack(f">{len(values)}I", *values)


_MATRIX = _numbers(0x10000, 0, 0, 0, 0x10000, 0, 0, 0, 0x40000000)


def _sound(f: _Frames) -> bytes:
    """The sample description: "MPEG audio" as an MP4 names it."""
    total = sum(f.sizes)
    average = total * 8 * f.rate // (len(f.sizes) * f.samples)
    config = bytes([0x6B if f.samples == 1152 else 0x69, 0x15]) + b"\0\0\0" + _numbers(max(f.sizes) * 8 * f.rate // f.samples, average)
    decoder = bytes([4, len(config)]) + config
    stream = bytes([3, 3 + len(decoder) + 3]) + b"\0\1\0" + decoder + b"\x06\x01\x02"
    return _box(b"mp4a", b"\0" * 6, struct.pack(">H8xHHHHI", 1, f.channels, 16, 0, 0, f.rate << 16), _full(b"esds", stream))


def _header(f: _Frames) -> bytes:
    """Everything before the sound. Its own length moves the chunks, so their places are filled in last."""
    count, total = len(f.sizes), len(f.sizes) * f.samples
    skip = f.delay + _DECODER_DELAY if f.delay else 0
    heard = max(1, total - f.delay - f.padding) if f.delay else total
    chunks, at = [], 0
    for i in range(0, count, _FRAMES_A_CHUNK):
        chunks.append(at)
        at += sum(f.sizes[i:i + _FRAMES_A_CHUNK])
    last = count - _FRAMES_A_CHUNK * (len(chunks) - 1)
    layout = [(1, _FRAMES_A_CHUNK, 1)] if len(chunks) > 1 else []
    if last != _FRAMES_A_CHUNK or not layout:
        layout.append((len(chunks), last, 1))

    def moov(offset: int) -> bytes:
        table = _box(b"stbl", _full(b"stsd", _numbers(1), _sound(f)), _full(b"stts", _numbers(1, count, f.samples)),
                     _full(b"stsc", _numbers(len(layout), *(n for entry in layout for n in entry))),
                     _full(b"stsz", _numbers(0, count, *f.sizes)),
                     _full(b"stco", _numbers(len(chunks), *(offset + c for c in chunks))))
        media = _box(b"mdia", _full(b"mdhd", _numbers(0, 0, f.rate, total), struct.pack(">HH", 0x55C4, 0)),
                     _full(b"hdlr", b"\0" * 4, b"soun", b"\0" * 12, b"sound\0"),
                     _box(b"minf", _full(b"smhd", b"\0" * 4),
                          _box(b"dinf", _full(b"dref", _numbers(1), _full(b"url ", flags=1))), table))
        edit = _box(b"edts", _full(b"elst", _numbers(1, heard, skip, 0x10000)))
        track = _box(b"trak", _full(b"tkhd", _numbers(0, 0, 1, 0, heard, 0, 0), struct.pack(">HHHH", 0, 0, 0x100, 0), _MATRIX,
                                    _numbers(0, 0), flags=3), edit, media)
        return _box(b"moov", _full(b"mvhd", _numbers(0, 0, f.rate, heard, 0x10000), struct.pack(">H10x", 0x100), _MATRIX,
                                   b"\0" * 24, _numbers(2)), track)

    kind = _box(b"ftyp", b"isom", _numbers(0x200), b"isomiso2mp41")
    before = len(kind) + len(moov(0)) + 8
    return kind + moov(before) + _numbers(8 + sum(f.sizes)) + b"mdat"


class Mp3InMp4:
    def describe(self, path: Path) -> SeekableFile | None:
        if path.suffix.lower() != ".mp3" or path.stat().st_size > _LONGEST:
            return None
        frames = _frames(path.read_bytes())
        if frames is None:
            return None
        return SeekableFile(_header(frames), frames.start, sum(frames.sizes), MEDIA_TYPE)
