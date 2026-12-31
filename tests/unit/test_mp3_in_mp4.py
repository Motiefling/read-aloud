"""The MP4 made around an MP3's frames holds exactly the same sound, for the kinds of MP3 there are."""

import shutil
import subprocess

import pytest

from readaloud.adapters.audio.mp3_in_mp4 import Mp3InMp4

ffmpeg = pytest.mark.skipif(shutil.which("ffmpeg") is None, reason="needs ffmpeg")


def _mp3(path, *how, rate=24000, channels=1, seconds=7):
    subprocess.run(["ffmpeg", "-y", "-loglevel", "error", "-f", "lavfi", "-i",
                    f"anoisesrc=d={seconds}:r={rate}:a=0.2:seed=1,tremolo=f=0.2:d=0.99",
                    "-ac", str(channels), "-codec:a", "libmp3lame", *how, str(path)], check=True)
    return path


def _sound(path):
    return subprocess.run(["ffmpeg", "-loglevel", "error", "-i", str(path), "-f", "s16le", "-"], check=True, capture_output=True).stdout


def _whole(path):
    found = Mp3InMp4().describe(path)
    return found.head + path.read_bytes()[found.start:found.start + found.length]


@ffmpeg
@pytest.mark.parametrize("how, kind", [
    (("-qscale:a", "2"), {}), (("-b:a", "64k"), {}), (("-qscale:a", "4"), dict(rate=44100, channels=2)),
    (("-b:a", "48k", "-write_id3v1", "1", "-metadata", "title=Lamp"), {})])
def test_the_sound_is_the_same(tmp_path, how, kind):
    path, mp4 = _mp3(tmp_path / "a.mp3", *how, **kind), tmp_path / "a.mp4"
    mp4.write_bytes(_whole(path))
    a, b = _sound(path), _sound(mp4)
    shorter = min(len(a), len(b))
    assert shorter > 24000 and abs(len(a) - len(b)) <= 4 * 1152 and a[:shorter] == b[:shorter]


@ffmpeg
def test_an_mp3_without_a_header_about_itself_keeps_every_frame(tmp_path):
    with_it = Mp3InMp4().describe(_mp3(tmp_path / "a.mp3", "-b:a", "64k"))
    without = Mp3InMp4().describe(_mp3(tmp_path / "b.mp3", "-b:a", "64k", "-write_xing", "0", "-id3v2_version", "0"))
    assert without.start == 0 and without.length == with_it.length


def test_what_isnt_an_mp3_goes_out_as_it_is(tmp_path):
    for name, data in (("a.mp3", b""), ("b.mp3", b"RIFF" + b"\0" * 5000), ("c.mp3", b"\xff\xfb\x90\x00" + b"\0" * 9000),
                       ("d.wav", b"\xff\xfb\x90\x00")):
        (tmp_path / name).write_bytes(data)
        assert Mp3InMp4().describe(tmp_path / name) is None


@ffmpeg
def test_a_file_damaged_in_the_middle_is_left_alone(tmp_path):
    path = _mp3(tmp_path / "a.mp3", "-qscale:a", "2")
    data = bytearray(path.read_bytes())
    data[len(data) // 2:len(data) // 2 + 3000] = b"\0" * 3000
    path.write_bytes(data)
    assert Mp3InMp4().describe(path) is None
