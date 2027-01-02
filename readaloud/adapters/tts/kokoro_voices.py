"""Kokoro's English voices, with the grades its makers give them (VOICES.md in hexgrad/Kokoro-82M). It needs no
audio packages: the server shows this list.

The other languages' voices read English too, with an accent. They aren't listed, but can be mixed in the voice
workbench and added."""

from __future__ import annotations

from ...base.models import ListedVoice

ENGLISH = {"a": ("American", ""), "b": ("British", "en-gb")}       # '' = the engine's default, American
GENDERS = {"f": "Female", "m": "Male"}
_GRADES = """
af_heart A   af_bella A-  af_nicole B-  af_aoede C+  af_kore C+  af_sarah C+  af_alloy C  af_nova C  af_sky C-
af_river D   af_jessica D
am_fenrir C+ am_michael C+ am_puck C+   am_echo D    am_eric D   am_liam D    am_onyx D   am_santa D- am_adam F+
bf_emma B-   bf_isabella C bf_alice D   bf_lily D
bm_fable C   bm_george C  bm_lewis D+   bm_daniel D
""".split()


def name_of(voice_id: str) -> str:
    """'ff_siwis' -> 'Siwis', for any of Kokoro's voices."""
    return voice_id.split("_", 1)[-1].replace("_", " ").title()


def pronunciation_of(voice_id: str) -> str:
    """How a voice reads English. Text becomes sounds before the voice comes in, by British rules for the British
    voices and American ones for all others, whatever language they were trained on."""
    return ENGLISH.get(voice_id[:1], ENGLISH["a"])[1] or "en-us"


VOICES: tuple[ListedVoice, ...] = tuple(
    ListedVoice(id, name_of(id), ENGLISH[id[0]][0], GENDERS[id[1]], grade, ENGLISH[id[0]][1])
    for id, grade in zip(_GRADES[::2], _GRADES[1::2]))
