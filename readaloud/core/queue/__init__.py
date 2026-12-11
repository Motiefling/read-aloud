"""Queue rules (proposal section 8): which job a worker gets next, and what happens when a
lease expires or a stage fails. ``rules`` is pure; ``service`` applies it through the
``JobStore`` port."""

from .rules import Candidate, boost_for, eligible, on_expiry, on_failure, pick, sort_key
from .service import LeaseGrant, LeaseProblem, QueueService

__all__ = ["Candidate", "boost_for", "eligible", "on_expiry", "on_failure", "pick", "sort_key",
           "QueueService", "LeaseGrant", "LeaseProblem"]
