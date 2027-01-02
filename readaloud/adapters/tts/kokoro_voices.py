"""Kokoro's voices, with the grades its makers give them (VOICES.md in hexgrad/Kokoro-82M; '-' where they give
none). It needs no audio packages: the server shows this list.

The other languages' voices read English too, with an accent. They borrow the rhythm of an English voice, because
with their own they read English less naturally (DESIGN_LOG D58)."""

from __future__ import annotations

from ...base.models import ListedVoice

ENGLISH = {"a": ("American", ""), "b": ("British", "en-gb")}       # '' = the engine's default, American
OTHERS = {"p": "Brazilian Portuguese", "f": "French", "h": "Hindi", "i": "Italian", "j": "Japanese", "z": "Mandarin", "e": "Spanish"}
RHYTHM = {"f": "af_heart", "m": "am_michael"}                      # lent to the other languages' voices
GENDERS = {"f": "Female", "m": "Male"}
_GRADES = """
af_heart A   af_bella A-  af_nicole B-  af_aoede C+  af_kore C+  af_sarah C+  af_alloy C  af_nova C  af_sky C-
af_river D   af_jessica D
am_fenrir C+ am_michael C+ am_puck C+   am_echo D    am_eric D   am_liam D    am_onyx D   am_santa D- am_adam F+
bf_emma B-   bf_isabella C bf_alice D   bf_lily D
bm_fable C   bm_george C  bm_lewis D+   bm_daniel D
pf_dora -    pm_alex -    pm_santa -
ff_siwis B-
hf_alpha C   hf_beta C    hm_omega C   hm_psi C
if_sara C    im_nicola C
jf_alpha C+  jf_gongitsune C  jf_tebukuro C  jf_nezumi C-  jm_kumo C-
zf_xiaobei D zf_xiaoni D  zf_xiaoxiao D zf_xiaoyi D  zm_yunjian D zm_yunxi D  zm_yunxia D zm_yunyang D
ef_dora -    em_alex -    em_santa -
""".split()


def name_of(voice_id: str) -> str:
    """'ff_siwis' -> 'Siwis', for any of Kokoro's voices."""
    return voice_id.split("_", 1)[-1].replace("_", " ").title()


def pronunciation_of(voice_id: str) -> str:
    """How a voice reads English. Text becomes sounds before the voice comes in, by British rules for the British
    voices and American ones for all others, whatever language they were trained on."""
    return ENGLISH.get(voice_id[:1], ENGLISH["a"])[1] or "en-us"


def _listed(id: str, grade: str) -> ListedVoice:
    name, gender = name_of(id), GENDERS[id[1]]
    if id[0] in ENGLISH:
        accent, pronunciation = ENGLISH[id[0]]
        return ListedVoice(id, name, accent, gender, grade, f"{accent} English", name, pronunciation=pronunciation)
    language = OTHERS[id[0]]               # in the full name too: there are three Santas
    return ListedVoice(id, name, language, gender, grade, language, f"{name} ({language})", delivery=RHYTHM[id[1]])


VOICES: tuple[ListedVoice, ...] = tuple(
    _listed(id, grade)
    for id, grade in zip(_GRADES[::2], _GRADES[1::2]))
