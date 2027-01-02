"""Ports: the interfaces the core is written against. One file per port, Protocols only.
Adapters in ``readaloud/adapters`` implement them."""

from .identity import Identity, LoginRequired
from .library import LibraryRepository, ListenedMark, ProgressView
from .rules import RuleRepository
from .queue import JobStore
from .storage import SectionStore
from .voices import VoiceRepository
from .works import WorkRepository

__all__ = ["Identity", "LoginRequired", "WorkRepository", "LibraryRepository", "ListenedMark", "ProgressView", "RuleRepository", "SectionStore", "JobStore", "VoiceRepository"]
