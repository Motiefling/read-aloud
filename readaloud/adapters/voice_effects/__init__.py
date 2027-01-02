"""``VoiceEffects`` with WORLD (pyworld) and pedalboard: the effects of CALVIN's voice workbench."""

from .effects import WorkbenchEffects
from .workbench import WorkbenchVoice, read_workbench

__all__ = ["WorkbenchEffects", "WorkbenchVoice", "read_workbench"]
