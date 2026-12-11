"""Stable error codes used by the ownership state machine."""

from __future__ import annotations

from typing import Any


class ListenerOwnershipError(Exception):
    """Base class for all protocol failures."""

    code = "LISTENER_OWNERSHIP_ERROR"

    def __init__(self, message: str, *, code: str | None = None, **context: Any) -> None:
        super().__init__(message)
        self.message = message
        if code is not None:
            self.code = code
        self.context = context

    def to_dict(self) -> dict[str, Any]:
        return {"code": self.code, "message": self.message, "context": self.context}


class CapacityExceeded(ListenerOwnershipError):
    code = "CAPACITY_EXCEEDED"


class StaleGenerationError(ListenerOwnershipError):
    code = "STALE_GENERATION"


class StaleDescriptorEpochError(ListenerOwnershipError):
    code = "STALE_DESCRIPTOR_EPOCH"


class SocketIdentityMismatchError(ListenerOwnershipError):
    code = "SOCKET_IDENTITY_MISMATCH"


class UnknownResourceError(ListenerOwnershipError):
    code = "UNKNOWN_RESOURCE"


class OwnerMismatchError(ListenerOwnershipError):
    code = "OWNER_MISMATCH"


class InvalidTransitionError(ListenerOwnershipError):
    code = "INVALID_TRANSITION"


class RollbackError(ListenerOwnershipError):
    code = "ROLLBACK_FAILED"


class AuditViolationError(ListenerOwnershipError):
    code = "AUDIT_VIOLATION"
