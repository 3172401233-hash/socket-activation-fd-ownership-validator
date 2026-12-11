"""Socket activation listener FD ownership validator.

The package is a deterministic reference model and acceptance harness for
safe listener handoff, rolling restart, generation-scoped rollback, and
descriptor-number reuse.  It uses only the Python standard library.
"""

from .bounded import BoundedMap, BoundedQueue, BoundedRing, MemoryLimits
from .coordinator import ListenerOwnershipCoordinator
from .errors import ListenerOwnershipError
from .models import (
    HandleRef,
    MemoryReport,
    RollbackPlan,
    ReplacementPlan,
)
from .scenario import (
    run_acceptance,
    run_canonical_incident,
    run_chaos_campaign,
    run_legacy_incident,
)

__version__ = "1.0.0"

__all__ = [
    "BoundedMap",
    "BoundedQueue",
    "BoundedRing",
    "MemoryLimits",
    "ListenerOwnershipCoordinator",
    "ListenerOwnershipError",
    "HandleRef",
    "MemoryReport",
    "RollbackPlan",
    "ReplacementPlan",
    "run_acceptance",
    "run_canonical_incident",
    "run_chaos_campaign",
    "run_legacy_incident",
]
