"""Domain records for listener generations and connection ownership."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any

from .bounded import StoreStats


class GenerationState(str, Enum):
    PREPARED = "prepared"
    ACTIVE = "active"
    DRAINING = "draining"
    FENCED = "fenced"
    FAILED = "failed"
    ROLLED_BACK = "rolled_back"
    RETIRED = "retired"
    ABORTED = "aborted"


class ConnectionState(str, Enum):
    ACTIVE = "active"
    DRAINING = "draining"
    CANCELING = "canceling"
    COMPLETED = "completed"
    CANCELED = "canceled"
    OWNER_LOST = "owner_lost"


class RequestState(str, Enum):
    WAITING = "waiting"
    BACKPRESSURED = "backpressured"
    PROCESSING = "processing"
    COMPLETED = "completed"
    CANCELED = "canceled"


class ProcessRole(str, Enum):
    SUPERVISOR = "supervisor"
    ACCEPTOR = "acceptor"
    WORKER = "worker"
    CONTROL = "control"


class ProcessState(str, Enum):
    RUNNING = "running"
    STOPPING = "stopping"
    STOPPED = "stopped"
    EXITED = "exited"


class RestartMode(str, Enum):
    INITIAL = "initial"
    HOT_REPLACE = "hot_replace"
    ROLLBACK = "rollback"
    ABORT = "abort"


class RestartPhase(str, Enum):
    PLANNED = "planned"
    PREPARING = "preparing"
    CUTOVER = "cutover"
    OLD_FENCED = "old_fenced"
    COMMITTED = "committed"
    ROLLBACK_CUTOVER = "rollback_cutover"
    COMPLETED = "completed"
    FAILED = "failed"
    ABORTED = "aborted"


class EventKind(str, Enum):
    ENDPOINT_REGISTERED = "endpoint_registered"
    SOCKET_CREATED = "socket_created"
    DESCRIPTOR_OPENED = "descriptor_opened"
    DESCRIPTOR_CLOSED = "descriptor_closed"
    STALE_HANDLE_REJECTED = "stale_handle_rejected"
    CONNECTION_ARRIVED = "connection_arrived"
    CONNECTION_ACCEPTED = "connection_accepted"
    ACCEPT_REJECTED = "accept_rejected"
    REQUEST_CREATED = "request_created"
    BACKPRESSURE = "backpressure"
    CANCEL = "cancel"
    CONTROL_PROCESSED = "control_processed"
    GENERATION_PREPARED = "generation_prepared"
    GENERATION_CUTOVER = "generation_cutover"
    GENERATION_FENCED = "generation_fenced"
    ROLLBACK_PREPARED = "rollback_prepared"
    ROLLBACK_COMMITTED = "rollback_committed"
    REPLACEMENT_ABORTED = "replacement_aborted"
    PROCESS_EXITED = "process_exited"
    OWNER_REAPED = "owner_reaped"
    LISTENER_STATE_DELETE_REJECTED = "listener_state_delete_rejected"
    HEALTH_FAILED = "health_failed"
    AUDIT_FINDING = "audit_finding"


@dataclass(frozen=True)
class EndpointIdentity:
    endpoint_id: str
    service: str
    tenant_id: str
    host: str
    port: int
    protocol: str = "tcp"
    backlog: int = 256

    @property
    def address(self) -> str:
        return f"{self.host}:{self.port}"

    def to_dict(self) -> dict[str, Any]:
        return {
            "endpointId": self.endpoint_id,
            "service": self.service,
            "tenantId": self.tenant_id,
            "host": self.host,
            "port": self.port,
            "protocol": self.protocol,
            "address": self.address,
            "backlog": self.backlog,
        }


@dataclass(frozen=True)
class ConfigSnapshot:
    snapshot_id: str
    endpoint_id: str
    generation_id: str
    content_digest: str
    address: str
    tenant_id: str
    backlog: int
    max_connections: int
    routes: tuple[str, ...]
    created_at_ms: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "snapshotId": self.snapshot_id,
            "endpointId": self.endpoint_id,
            "generationId": self.generation_id,
            "contentDigest": self.content_digest,
            "address": self.address,
            "tenantId": self.tenant_id,
            "backlog": self.backlog,
            "maxConnections": self.max_connections,
            "routes": list(self.routes),
            "createdAtMs": self.created_at_ms,
        }


@dataclass
class SocketRecord:
    socket_id: str
    endpoint_id: str
    kind: str
    created_at_ms: int
    inode_token: str
    open_reference_count: int = 0
    closed: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "socketId": self.socket_id,
            "endpointId": self.endpoint_id,
            "kind": self.kind,
            "createdAtMs": self.created_at_ms,
            "inodeToken": self.inode_token,
            "openReferenceCount": self.open_reference_count,
            "closed": self.closed,
        }


@dataclass(frozen=True)
class HandleRef:
    """An untrusted descriptor handle.

    The integer ``fd`` is only a local table index.  Security decisions use
    ``fd_epoch`` and the stable kernel/socket identity together with the
    generation fence.
    """

    namespace: str
    process_id: str
    fd: int
    fd_epoch: int
    socket_id: str
    endpoint_id: str
    generation_id: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "namespace": self.namespace,
            "processId": self.process_id,
            "fd": self.fd,
            "fdEpoch": self.fd_epoch,
            "socketId": self.socket_id,
            "endpointId": self.endpoint_id,
            "generationId": self.generation_id,
        }


@dataclass
class DescriptorBinding:
    handle_id: str
    namespace: str
    process_id: str
    fd: int
    fd_epoch: int
    socket_id: str
    endpoint_id: str
    generation_id: str | None
    role: ProcessRole
    created_at_ms: int
    revoked: bool = False

    def as_handle(self) -> HandleRef:
        return HandleRef(
            namespace=self.namespace,
            process_id=self.process_id,
            fd=self.fd,
            fd_epoch=self.fd_epoch,
            socket_id=self.socket_id,
            endpoint_id=self.endpoint_id,
            generation_id=self.generation_id,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "handleId": self.handle_id,
            "namespace": self.namespace,
            "processId": self.process_id,
            "fd": self.fd,
            "fdEpoch": self.fd_epoch,
            "socketId": self.socket_id,
            "endpointId": self.endpoint_id,
            "generationId": self.generation_id,
            "role": self.role.value,
            "createdAtMs": self.created_at_ms,
            "revoked": self.revoked,
        }


@dataclass
class ProcessRecord:
    process_id: str
    endpoint_id: str | None
    generation_id: str | None
    role: ProcessRole
    state: ProcessState = ProcessState.RUNNING
    started_at_ms: int = 0
    exited_at_ms: int | None = None
    listener_handle_ids: list[str] = field(default_factory=list)
    owned_connection_ids: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "processId": self.process_id,
            "endpointId": self.endpoint_id,
            "generationId": self.generation_id,
            "role": self.role.value,
            "state": self.state.value,
            "startedAtMs": self.started_at_ms,
            "exitedAtMs": self.exited_at_ms,
            "listenerHandleIds": list(self.listener_handle_ids),
            "ownedConnectionIds": list(self.owned_connection_ids),
        }


@dataclass
class GenerationRecord:
    generation_id: str
    endpoint_id: str
    sequence: int
    kind: RestartMode
    state: GenerationState
    snapshot: ConfigSnapshot
    restored_from_generation_id: str | None = None
    created_at_ms: int = 0
    activated_at_ms: int | None = None
    fenced_at_ms: int | None = None
    completed_at_ms: int | None = None
    acceptor_process_ids: list[str] = field(default_factory=list)
    listener_handle_ids: list[str] = field(default_factory=list)
    rejection_count: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "generationId": self.generation_id,
            "endpointId": self.endpoint_id,
            "sequence": self.sequence,
            "kind": self.kind.value,
            "state": self.state.value,
            "snapshot": self.snapshot.to_dict(),
            "restoredFromGenerationId": self.restored_from_generation_id,
            "createdAtMs": self.created_at_ms,
            "activatedAtMs": self.activated_at_ms,
            "fencedAtMs": self.fenced_at_ms,
            "completedAtMs": self.completed_at_ms,
            "acceptorProcessIds": list(self.acceptor_process_ids),
            "listenerHandleIds": list(self.listener_handle_ids),
            "rejectionCount": self.rejection_count,
        }


@dataclass(frozen=True)
class PendingConnection:
    connection_id: str
    endpoint_id: str
    queue_sequence: int
    arrived_at_ms: int
    peer_address: str
    tenant_id: str
    connection_socket_id: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "connectionId": self.connection_id,
            "endpointId": self.endpoint_id,
            "queueSequence": self.queue_sequence,
            "arrivedAtMs": self.arrived_at_ms,
            "peerAddress": self.peer_address,
            "tenantId": self.tenant_id,
            "connectionSocketId": self.connection_socket_id,
        }


@dataclass
class AcceptedConnection:
    connection_id: str
    endpoint_id: str
    tenant_id: str
    peer_address: str
    connection_socket_id: str
    listener_socket_id: str
    listener_handle_id: str
    accepted_generation_id: str
    owner_process_id: str
    accepted_at_ms: int
    state: ConnectionState = ConnectionState.ACTIVE
    last_event_ms: int = 0
    drain_deadline_ms: int | None = None
    terminal_reason: str | None = None
    request_ids: list[str] = field(default_factory=list)
    backpressure_count: int = 0
    cancel_count: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "connectionId": self.connection_id,
            "endpointId": self.endpoint_id,
            "tenantId": self.tenant_id,
            "peerAddress": self.peer_address,
            "connectionSocketId": self.connection_socket_id,
            "listenerSocketId": self.listener_socket_id,
            "listenerHandleId": self.listener_handle_id,
            "acceptedGenerationId": self.accepted_generation_id,
            "ownerProcessId": self.owner_process_id,
            "acceptedAtMs": self.accepted_at_ms,
            "state": self.state.value,
            "lastEventMs": self.last_event_ms,
            "drainDeadlineMs": self.drain_deadline_ms,
            "terminalReason": self.terminal_reason,
            "requestIds": list(self.request_ids),
            "backpressureCount": self.backpressure_count,
            "cancelCount": self.cancel_count,
        }


@dataclass
class WaitingRequest:
    request_id: str
    connection_id: str
    endpoint_id: str
    tenant_id: str
    owner_generation_id: str
    owner_process_id: str
    created_at_ms: int
    size_bytes: int
    state: RequestState = RequestState.WAITING

    def to_dict(self) -> dict[str, Any]:
        return {
            "requestId": self.request_id,
            "connectionId": self.connection_id,
            "endpointId": self.endpoint_id,
            "tenantId": self.tenant_id,
            "ownerGenerationId": self.owner_generation_id,
            "ownerProcessId": self.owner_process_id,
            "createdAtMs": self.created_at_ms,
            "sizeBytes": self.size_bytes,
            "state": self.state.value,
        }


@dataclass
class ControlEvent:
    event_id: str
    at_ms: int
    kind: str
    target_process_id: str
    endpoint_id: str
    generation_id: str | None = None
    connection_id: str | None = None
    request_id: str | None = None
    handle_id: str | None = None
    reason: str = ""
    processed: bool = False
    result: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "eventId": self.event_id,
            "atMs": self.at_ms,
            "kind": self.kind,
            "targetProcessId": self.target_process_id,
            "endpointId": self.endpoint_id,
            "generationId": self.generation_id,
            "connectionId": self.connection_id,
            "requestId": self.request_id,
            "handleId": self.handle_id,
            "reason": self.reason,
            "processed": self.processed,
            "result": self.result,
        }


@dataclass
class RestartState:
    restart_id: str
    endpoint_id: str
    mode: RestartMode
    phase: RestartPhase
    started_at_ms: int
    deadline_ms: int
    old_generation_id: str | None = None
    target_generation_id: str | None = None
    restored_from_generation_id: str | None = None
    fault_at_ms: int | None = None
    committed_at_ms: int | None = None
    completed_at_ms: int | None = None
    recovery_ms: int | None = None
    reason: str = ""
    attempts: int = 1

    def to_dict(self) -> dict[str, Any]:
        return {
            "restartId": self.restart_id,
            "endpointId": self.endpoint_id,
            "mode": self.mode.value,
            "phase": self.phase.value,
            "startedAtMs": self.started_at_ms,
            "deadlineMs": self.deadline_ms,
            "oldGenerationId": self.old_generation_id,
            "targetGenerationId": self.target_generation_id,
            "restoredFromGenerationId": self.restored_from_generation_id,
            "faultAtMs": self.fault_at_ms,
            "committedAtMs": self.committed_at_ms,
            "completedAtMs": self.completed_at_ms,
            "recoveryMs": self.recovery_ms,
            "reason": self.reason,
            "attempts": self.attempts,
        }


@dataclass
class AuditFinding:
    at_ms: int
    severity: str
    code: str
    message: str
    context: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "atMs": self.at_ms,
            "severity": self.severity,
            "code": self.code,
            "message": self.message,
            "context": self.context,
        }


@dataclass
class AcceptLease:
    endpoint_id: str
    generation_id: str
    process_id: str
    handle_id: str
    granted_at_ms: int
    active: bool = True

    def key(self) -> tuple[str, str]:
        return self.endpoint_id, self.process_id


@dataclass
class ReplacementPlan:
    restart: RestartState
    endpoint_id: str
    old_generation_id: str | None
    new_generation_id: str
    snapshot_id: str
    prepared_at_ms: int
    cutover_started_at_ms: int | None = None
    committed_at_ms: int | None = None
    old_acceptor_process_ids: list[str] = field(default_factory=list)
    new_acceptor_process_ids: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "restart": self.restart.to_dict(),
            "endpointId": self.endpoint_id,
            "oldGenerationId": self.old_generation_id,
            "newGenerationId": self.new_generation_id,
            "snapshotId": self.snapshot_id,
            "preparedAtMs": self.prepared_at_ms,
            "cutoverStartedAtMs": self.cutover_started_at_ms,
            "committedAtMs": self.committed_at_ms,
            "oldAcceptorProcessIds": list(self.old_acceptor_process_ids),
            "newAcceptorProcessIds": list(self.new_acceptor_process_ids),
        }


@dataclass
class RollbackPlan:
    restart: RestartState
    endpoint_id: str
    failed_generation_id: str
    recovery_generation_id: str
    restored_from_generation_id: str
    snapshot_id: str
    prepared_at_ms: int
    fault_at_ms: int
    committed_at_ms: int | None = None
    recovery_acceptor_process_ids: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "restart": self.restart.to_dict(),
            "endpointId": self.endpoint_id,
            "failedGenerationId": self.failed_generation_id,
            "recoveryGenerationId": self.recovery_generation_id,
            "restoredFromGenerationId": self.restored_from_generation_id,
            "snapshotId": self.snapshot_id,
            "preparedAtMs": self.prepared_at_ms,
            "faultAtMs": self.fault_at_ms,
            "committedAtMs": self.committed_at_ms,
            "recoveryAcceptorProcessIds": list(self.recovery_acceptor_process_ids),
        }


@dataclass
class MemoryReport:
    stores: list[StoreStats]

    def to_dict(self) -> dict[str, Any]:
        return {"stores": [store.to_dict() for store in self.stores]}
