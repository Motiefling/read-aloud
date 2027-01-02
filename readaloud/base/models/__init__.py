"""Domain models: plain frozen dataclasses, one file per area. Change a value with
``dataclasses.replace``. No behavior beyond small derived properties."""

from .content import Render, ReplacementRule, Section, StageRecord, StopPoint, Work, WorkSource
from .library import LibraryEntry, Note, Progress, User
from .queue import Job, QueueEntry
from .section_doc import Block, SectionDoc, TextLayer
from .voice import AddedVoice, ListedVoice, Pauses, PostOp, VoicePreset, VoiceWeight

__all__ = [
    "Work", "WorkSource", "Section", "StageRecord", "Render", "ReplacementRule", "StopPoint",
    "User", "LibraryEntry", "Progress", "Note",
    "QueueEntry", "Job",
    "VoicePreset", "VoiceWeight", "PostOp", "Pauses", "ListedVoice", "AddedVoice",
    "SectionDoc", "TextLayer", "Block",
]
