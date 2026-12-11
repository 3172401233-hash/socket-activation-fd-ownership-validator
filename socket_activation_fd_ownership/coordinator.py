"""Linearizable coordinator for listener generations and connection owners."""

from __future__ import annotations

import hashlib
import itertools
import json
import threading
from collections import defaultdict
from dataclasses import replace
from typing import Any

from .bounded import BoundedMap, BoundedQueue, BoundedRing, MemoryLimits, estimate_bytes
from .errors import (
    CapacityExceeded,
    InvalidTransitionError,
    ListenerOwnershipError,
    OwnerMismatchError,
    RollbackError,
    SocketIdentityMismatchError,
    StaleDescriptorEpochError,
    StaleGenerationError,
    UnknownResourceError,
)
from .models import (
    AcceptLease,
    AcceptedConnection,
    AuditFinding,
    ConfigSnapshot,
    ConnectionState,
    ControlEvent,
    DescriptorBinding,
    EndpointIdentity,
    EventKind,
    GenerationRecord,
    GenerationState,
    HandleRef,
    MemoryReport,
    PendingConnection,
    ProcessRecord,
    ProcessRole,
    ProcessState,
    RequestState,
    RestartMode,
    RestartPhase,
    RestartState,
    ReplacementPlan,
    RollbackPlan,
    SocketRecord,
    WaitingRequest,
)


class ListenerOwnershipCoordinator:
    """In-memory authority for one or more listener endpoints."""

    ROLLBACK_DEADLINE_MS = 2_000

    def __init__(
        self,
        limits: MemoryLimits | None = None,
        *,
        namespace: str = "socket-activation",
    ) -> None:
        self.limits = limits or MemoryLimits()
        self.limits.validate()
        self.namespace = namespace
        self.now_ms = 0
        self._sequence = itertools.count(1)
        self._lock = threading.RLock()

        self.endpoints = BoundedMap(
            "listener_endpoints",
            max_entries=self.limits.listener_endpoints,
            max_bytes=self.limits.listener_endpoint_bytes,
        )
        self.sockets = BoundedMap(
            "listener_sockets",
            max_entries=self.limits.listener_endpoints * 8,
            max_bytes=self.limits.listener_endpoint_bytes * 4,
        )
        self.bindings = BoundedMap(
            "descriptor_bindings",
            max_entries=self.limits.listener_handles,
            max_bytes=self.limits.listener_handle_bytes,
        )
        self.processes = BoundedMap(
            "processes",
            max_entries=self.limits.processes,
            max_bytes=self.limits.process_bytes,
        )
        self.generations = BoundedMap(
            "generations",
            max_entries=self.limits.generations,
            max_bytes=self.limits.generation_bytes,
        )
        self.connections = BoundedMap(
            "accepted_connections",
            max_entries=self.limits.accepted_connections,
            max_bytes=self.limits.accepted_connection_bytes,
        )
        self.requests = BoundedMap(
            "waiting_requests",
            max_entries=self.limits.waiting_requests,
            max_bytes=self.limits.waiting_request_bytes,
        )
        self.restarts = BoundedMap(
            "restart_states",
            max_entries=self.limits.restart_states,
            max_bytes=self.limits.restart_state_bytes,
        )
        self.control_history = BoundedRing(
            "control_events",
            max_entries=self.limits.control_events,
            max_bytes=self.limits.control_event_bytes,
        )
        self.event_log = BoundedRing(
            "event_log",
            max_entries=self.limits.event_ring,
            max_bytes=self.limits.event_ring_bytes,
        )
        self.security_findings = BoundedRing(
            "security_findings",
            max_entries=self.limits.audit_ring,
            max_bytes=self.limits.audit_ring_bytes,
        )

        self.pending_queues: dict[str, BoundedQueue[PendingConnection]] = {}
        self.inboxes: dict[str, BoundedQueue[ControlEvent]] = {}
        self.accept_leases: dict[tuple[str, str], AcceptLease] = {}
        self.fd_slots: dict[str, dict[int, DescriptorBinding]] = {}
        self.fd_epochs: dict[str, dict[int, int]] = {}
        self.endpoint_current: dict[str, str] = {}
        self.endpoint_last_good_snapshot: dict[str, ConfigSnapshot] = {}
        self.endpoint_sequences: dict[str, int] = {}
        self.queue_sequences: dict[str, int] = {}
        self.replacement_plans: dict[str, ReplacementPlan] = {}
        self.rollback_plans: dict[str, RollbackPlan] = {}
        self.counters: dict[str, int] = defaultdict(int)
        self._supervisor_fd_next = 3

    # ------------------------------------------------------------------
    # Basic helpers
    # ------------------------------------------------------------------

    def _next_id(self, prefix: str) -> str:
        return f"{prefix}-{next(self._sequence):06d}"

    def _time(self, at_ms: int | None) -> int:
        return self.now_ms if at_ms is None else int(at_ms)

    def advance(self, now_ms: int) -> None:
        self.now_ms = int(now_ms)

    def _record_event(self, kind: EventKind | str, **payload: Any) -> dict[str, Any]:
        event = {
            "eventId": self._next_id("evt"),
            "atMs": payload.pop("at_ms", self.now_ms),
            "kind": kind.value if isinstance(kind, EventKind) else str(kind),
            "payload": payload,
        }
        self.event_log.append(event)
        self.counters[f"event:{event['kind']}"] += 1
        return event

    def _security_rejection(
        self,
        code: str,
        message: str,
        *,
        at_ms: int,
        **context: Any,
    ) -> None:
        finding = AuditFinding(
            at_ms=at_ms,
            severity="warning",
            code=code,
            message=message,
            context=context,
        )
        self.security_findings.append(finding)
        self.counters[f"rejection:{code}"] += 1
        self._record_event(EventKind.STALE_HANDLE_REJECTED, at_ms=at_ms, code=code, **context)

    def _get_endpoint(self, endpoint_id: str) -> EndpointIdentity:
        endpoint = self.endpoints.get(endpoint_id)
        if endpoint is None:
            raise UnknownResourceError("unknown listener endpoint", endpoint_id=endpoint_id)
        return endpoint

    def _get_generation(self, generation_id: str) -> GenerationRecord:
        generation = self.generations.get(generation_id)
        if generation is None:
            raise UnknownResourceError("unknown generation", generation_id=generation_id)
        return generation

    def _get_connection(self, connection_id: str) -> AcceptedConnection:
        connection = self.connections.get(connection_id)
        if connection is None:
            raise UnknownResourceError("unknown connection", connection_id=connection_id)
        return connection

    def _canonical_socket_id(self, endpoint_id: str) -> str:
        for socket in self.sockets.values():
            if socket.endpoint_id == endpoint_id and socket.kind == "listening":
                return socket.socket_id
        raise UnknownResourceError("canonical listener socket missing", endpoint_id=endpoint_id)

    @staticmethod
    def snapshot_digest(snapshot: ConfigSnapshot) -> str:
        material = json.dumps(
            {
                "endpointId": snapshot.endpoint_id,
                "address": snapshot.address,
                "tenantId": snapshot.tenant_id,
                "backlog": snapshot.backlog,
                "maxConnections": snapshot.max_connections,
                "routes": list(snapshot.routes),
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        return hashlib.sha256(material).hexdigest()[:20]

    # ------------------------------------------------------------------
    # Endpoint, process and descriptor identity
    # ------------------------------------------------------------------

    def register_endpoint(
        self,
        endpoint_id: str,
        service: str,
        tenant_id: str,
        *,
        host: str = "127.0.0.1",
        port: int = 0,
        backlog: int = 256,
        supervisor_id: str = "launcher",
        at_ms: int | None = None,
    ) -> EndpointIdentity:
        at = self._time(at_ms)
        with self._lock:
            if endpoint_id in self.endpoints:
                raise InvalidTransitionError("endpoint already registered", endpoint_id=endpoint_id)
            endpoint = EndpointIdentity(
                endpoint_id=endpoint_id,
                service=service,
                tenant_id=tenant_id,
                host=host,
                port=port,
                backlog=backlog,
            )
            self.endpoints.put(endpoint_id, endpoint)
            socket_id = self._next_id("sock")
            socket_record = SocketRecord(
                socket_id=socket_id,
                endpoint_id=endpoint_id,
                kind="listening",
                created_at_ms=at,
                inode_token=f"inode-{100000 + next(self._sequence)}",
            )
            self.sockets.put(socket_id, socket_record)
            self.pending_queues[endpoint_id] = BoundedQueue(
                f"pending_accept:{endpoint_id}",
                max_entries=self.limits.pending_accept_queue,
                max_bytes=self.limits.pending_accept_bytes,
            )
            self.queue_sequences[endpoint_id] = 0
            self.endpoint_sequences[endpoint_id] = 0

            if supervisor_id not in self.processes:
                self.register_process(
                    supervisor_id,
                    ProcessRole.SUPERVISOR,
                    at_ms=at,
                )
            supervisor_fd = self._supervisor_fd_next
            self._supervisor_fd_next += 1
            self.open_descriptor(
                process_id=supervisor_id,
                fd=supervisor_fd,
                socket_id=socket_id,
                endpoint_id=endpoint_id,
                generation_id=None,
                role=ProcessRole.SUPERVISOR,
                at_ms=at,
            )
            self._record_event(
                EventKind.ENDPOINT_REGISTERED,
                at_ms=at,
                endpoint=endpoint.to_dict(),
                socketId=socket_id,
            )
            return endpoint

    def register_process(
        self,
        process_id: str,
        role: ProcessRole | str,
        *,
        endpoint_id: str | None = None,
        generation_id: str | None = None,
        at_ms: int | None = None,
    ) -> ProcessRecord:
        at = self._time(at_ms)
        if isinstance(role, str):
            role = ProcessRole(role)
        with self._lock:
            existing = self.processes.get(process_id)
            if existing is not None:
                return existing
            process = ProcessRecord(
                process_id=process_id,
                endpoint_id=endpoint_id,
                generation_id=generation_id,
                role=role,
                state=ProcessState.RUNNING,
                started_at_ms=at,
            )
            self.processes.put(process_id, process)
            self.inboxes[process_id] = BoundedQueue(
                f"inbox:{process_id}",
                max_entries=min(2_048, self.limits.control_events),
                max_bytes=4 << 20,
            )
            self.fd_slots[process_id] = {}
            self.fd_epochs[process_id] = {}
            return process

    def make_snapshot(
        self,
        endpoint_id: str,
        generation_id: str,
        *,
        routes: tuple[str, ...] | list[str] = (),
        max_connections: int = 10_000,
        at_ms: int | None = None,
        snapshot_id: str | None = None,
    ) -> ConfigSnapshot:
        at = self._time(at_ms)
        endpoint = self._get_endpoint(endpoint_id)
        snapshot = ConfigSnapshot(
            snapshot_id=snapshot_id or self._next_id("snap"),
            endpoint_id=endpoint_id,
            generation_id=generation_id,
            content_digest="",
            address=endpoint.address,
            tenant_id=endpoint.tenant_id,
            backlog=endpoint.backlog,
            max_connections=max_connections,
            routes=tuple(routes),
            created_at_ms=at,
        )
        object.__setattr__(snapshot, "content_digest", self.snapshot_digest(snapshot))
        return snapshot

    def open_descriptor(
        self,
        *,
        process_id: str,
        fd: int,
        socket_id: str,
        endpoint_id: str,
        generation_id: str | None,
        role: ProcessRole,
        at_ms: int | None = None,
        handle_id: str | None = None,
    ) -> DescriptorBinding:
        at = self._time(at_ms)
        with self._lock:
            process = self.processes.get(process_id)
            if process is None:
                raise UnknownResourceError("unknown process", process_id=process_id)
            socket_record = self.sockets.get(socket_id)
            if socket_record is None:
                raise UnknownResourceError("unknown socket", socket_id=socket_id)
            slots = self.fd_slots.setdefault(process_id, {})
            if fd in slots:
                raise InvalidTransitionError(
                    "descriptor number is already in use",
                    process_id=process_id,
                    fd=fd,
                    handle_id=slots[fd].handle_id,
                )
            epochs = self.fd_epochs.setdefault(process_id, {})
            epoch = epochs.get(fd, 0) + 1
            epochs[fd] = epoch
            binding = DescriptorBinding(
                handle_id=handle_id or self._next_id("handle"),
                namespace=self.namespace,
                process_id=process_id,
                fd=fd,
                fd_epoch=epoch,
                socket_id=socket_id,
                endpoint_id=endpoint_id,
                generation_id=generation_id,
                role=role,
                created_at_ms=at,
            )
            self.bindings.put(binding.handle_id, binding)
            slots[fd] = binding
            socket_record.open_reference_count += 1
            if socket_record.kind == "listening":
                process.listener_handle_ids.append(binding.handle_id)
            self._record_event(
                EventKind.DESCRIPTOR_OPENED,
                at_ms=at,
                binding=binding.to_dict(),
            )
            return binding

    def open_listener_handle(
        self,
        *,
        process_id: str,
        endpoint_id: str,
        generation_id: str,
        fd: int = 7,
        at_ms: int | None = None,
    ) -> DescriptorBinding:
        socket_id = self._canonical_socket_id(endpoint_id)
        return self.open_descriptor(
            process_id=process_id,
            fd=fd,
            socket_id=socket_id,
            endpoint_id=endpoint_id,
            generation_id=generation_id,
            role=ProcessRole.ACCEPTOR,
            at_ms=at_ms,
        )

    def resolve_handle(self, handle: HandleRef) -> DescriptorBinding:
        with self._lock:
            slots = self.fd_slots.get(handle.process_id, {})
            current = slots.get(handle.fd)
            current_epoch = self.fd_epochs.get(handle.process_id, {}).get(handle.fd)
            if current is None:
                raise StaleDescriptorEpochError(
                    "stale descriptor handle: fd slot is closed",
                    handle=handle.to_dict(),
                    currentEpoch=current_epoch,
                )
            if current.fd_epoch != handle.fd_epoch:
                raise StaleDescriptorEpochError(
                    "descriptor number was reused by a newer binding",
                    handle=handle.to_dict(),
                    currentBinding=current.to_dict(),
                )
            if current.socket_id != handle.socket_id:
                raise SocketIdentityMismatchError(
                    "descriptor number resolves to a different socket identity",
                    handle=handle.to_dict(),
                    currentSocketId=current.socket_id,
                )
            if current.endpoint_id != handle.endpoint_id:
                raise SocketIdentityMismatchError(
                    "descriptor number resolves to a different endpoint",
                    handle=handle.to_dict(),
                    currentEndpointId=current.endpoint_id,
                )
            if handle.generation_id is not None and current.generation_id != handle.generation_id:
                raise StaleGenerationError(
                    "handle belongs to a different generation",
                    handle=handle.to_dict(),
                    currentGenerationId=current.generation_id,
                )
            if current.revoked:
                raise StaleGenerationError(
                    "listener handle has been revoked",
                    handle=handle.to_dict(),
                    handleId=current.handle_id,
                )
            return current

    def close_handle(self, handle: HandleRef, *, at_ms: int | None = None) -> DescriptorBinding:
        at = self._time(at_ms)
        with self._lock:
            binding = self.resolve_handle(handle)
            slots = self.fd_slots[binding.process_id]
            if slots.get(binding.fd) is binding:
                del slots[binding.fd]
            self.bindings.pop(binding.handle_id)
            socket_record = self.sockets.get(binding.socket_id)
            if socket_record is not None:
                socket_record.open_reference_count = max(0, socket_record.open_reference_count - 1)
            process = self.processes.get(binding.process_id)
            if process is not None and binding.handle_id in process.listener_handle_ids:
                process.listener_handle_ids.remove(binding.handle_id)
            self._record_event(
                EventKind.DESCRIPTOR_CLOSED,
                at_ms=at,
                handle=handle.to_dict(),
                handleId=binding.handle_id,
            )
            return binding

    def safe_close_handle(
        self,
        handle: HandleRef,
        *,
        at_ms: int | None = None,
    ) -> tuple[bool, str | None]:
        try:
            self.close_handle(handle, at_ms=at_ms)
            return True, None
        except ListenerOwnershipError as exc:
            at = self._time(at_ms)
            self._security_rejection(
                exc.code,
                f"refused stale close: {exc.message}",
                at_ms=at,
                handle=handle.to_dict(),
            )
            return False, exc.code

    # ------------------------------------------------------------------
    # Generations and restart transactions
    # ------------------------------------------------------------------

    def _new_generation_id(self, endpoint_id: str) -> tuple[int, str]:
        sequence = self.endpoint_sequences[endpoint_id] + 1
        self.endpoint_sequences[endpoint_id] = sequence
        safe_endpoint = endpoint_id.replace(":", "-").replace("/", "-")
        return sequence, f"gen-{safe_endpoint}-{sequence:04d}"

    def bootstrap_initial_generation(
        self,
        endpoint_id: str,
        acceptor_process_ids: list[str],
        *,
        routes: tuple[str, ...] = ("route-default",),
        at_ms: int = 0,
    ) -> GenerationRecord:
        with self._lock:
            endpoint = self._get_endpoint(endpoint_id)
            sequence, generation_id = self._new_generation_id(endpoint_id)
            snapshot = self.make_snapshot(
                endpoint_id,
                generation_id,
                routes=routes,
                at_ms=at_ms,
                snapshot_id=f"snap-{endpoint_id}-g{sequence}-good",
            )
            generation = GenerationRecord(
                generation_id=generation_id,
                endpoint_id=endpoint_id,
                sequence=sequence,
                kind=RestartMode.INITIAL,
                state=GenerationState.ACTIVE,
                snapshot=snapshot,
                created_at_ms=at_ms,
                activated_at_ms=at_ms,
                acceptor_process_ids=list(acceptor_process_ids),
            )
            self.generations.put(generation_id, generation)
            self.endpoint_current[endpoint_id] = generation_id
            self.endpoint_last_good_snapshot[endpoint_id] = snapshot

            restart = RestartState(
                restart_id=self._next_id("restart"),
                endpoint_id=endpoint_id,
                mode=RestartMode.INITIAL,
                phase=RestartPhase.COMPLETED,
                started_at_ms=at_ms,
                deadline_ms=at_ms + self.ROLLBACK_DEADLINE_MS,
                target_generation_id=generation_id,
                committed_at_ms=at_ms,
                completed_at_ms=at_ms,
                recovery_ms=0,
            )
            self.restarts.put(restart.restart_id, restart)

            for process_id in acceptor_process_ids:
                self.register_process(
                    process_id,
                    ProcessRole.ACCEPTOR,
                    endpoint_id=endpoint_id,
                    generation_id=generation_id,
                    at_ms=at_ms,
                )
                binding = self.open_listener_handle(
                    process_id=process_id,
                    endpoint_id=endpoint_id,
                    generation_id=generation_id,
                    fd=7,
                    at_ms=at_ms,
                )
                generation.listener_handle_ids.append(binding.handle_id)
                self.accept_leases[endpoint_id, process_id] = AcceptLease(
                    endpoint_id=endpoint_id,
                    generation_id=generation_id,
                    process_id=process_id,
                    handle_id=binding.handle_id,
                    granted_at_ms=at_ms,
                )
            self._record_event(
                EventKind.GENERATION_CUTOVER,
                at_ms=at_ms,
                generation=generation.to_dict(),
            )
            return generation

    def prepare_hot_replace(
        self,
        endpoint_id: str,
        *,
        routes: tuple[str, ...] = ("route-v2",),
        acceptor_count: int = 2,
        at_ms: int | None = None,
        reason: str = "planned hot replacement",
    ) -> ReplacementPlan:
        at = self._time(at_ms)
        with self._lock:
            endpoint = self._get_endpoint(endpoint_id)
            old_generation_id = self.endpoint_current.get(endpoint_id)
            if old_generation_id is None:
                raise InvalidTransitionError("endpoint has no current generation")
            old_generation = self._get_generation(old_generation_id)
            restart_id = self._next_id("restart")
            sequence, new_generation_id = self._new_generation_id(endpoint_id)
            snapshot = self.make_snapshot(
                endpoint_id,
                new_generation_id,
                routes=routes,
                at_ms=at,
                snapshot_id=f"snap-{endpoint_id}-g{sequence}-v2",
            )
            restart = RestartState(
                restart_id=restart_id,
                endpoint_id=endpoint_id,
                mode=RestartMode.HOT_REPLACE,
                phase=RestartPhase.PREPARING,
                started_at_ms=at,
                deadline_ms=at + self.ROLLBACK_DEADLINE_MS,
                old_generation_id=old_generation_id,
                target_generation_id=new_generation_id,
                reason=reason,
            )
            self.restarts.put(restart_id, restart)
            new_generation = GenerationRecord(
                generation_id=new_generation_id,
                endpoint_id=endpoint_id,
                sequence=sequence,
                kind=RestartMode.HOT_REPLACE,
                state=GenerationState.PREPARED,
                snapshot=snapshot,
                created_at_ms=at,
            )
            self.generations.put(new_generation_id, new_generation)

            new_process_ids: list[str] = []
            for index in range(acceptor_count):
                process_id = f"proc-{restart_id}-acceptor-{index + 1}"
                new_process_ids.append(process_id)
                self.register_process(
                    process_id,
                    ProcessRole.ACCEPTOR,
                    endpoint_id=endpoint_id,
                    generation_id=new_generation_id,
                    at_ms=at,
                )
                binding = self.open_listener_handle(
                    process_id=process_id,
                    endpoint_id=endpoint_id,
                    generation_id=new_generation_id,
                    fd=7,
                    at_ms=at,
                )
                new_generation.listener_handle_ids.append(binding.handle_id)
            new_generation.acceptor_process_ids = list(new_process_ids)

            plan = ReplacementPlan(
                restart=restart,
                endpoint_id=endpoint_id,
                old_generation_id=old_generation_id,
                new_generation_id=new_generation_id,
                snapshot_id=snapshot.snapshot_id,
                prepared_at_ms=at,
                old_acceptor_process_ids=list(old_generation.acceptor_process_ids),
                new_acceptor_process_ids=list(new_process_ids),
            )
            self.replacement_plans[restart_id] = plan
            self._record_event(
                EventKind.GENERATION_PREPARED,
                at_ms=at,
                plan=plan.to_dict(),
            )
            return plan

    def _post_control(
        self,
        *,
        kind: str,
        target_process_id: str,
        endpoint_id: str,
        at_ms: int,
        generation_id: str | None = None,
        connection_id: str | None = None,
        request_id: str | None = None,
        handle_id: str | None = None,
        reason: str = "",
    ) -> ControlEvent:
        if target_process_id not in self.inboxes:
            self.register_process(target_process_id, ProcessRole.WORKER, at_ms=at_ms)
        event = ControlEvent(
            event_id=self._next_id("ctrl"),
            at_ms=at_ms,
            kind=kind,
            target_process_id=target_process_id,
            endpoint_id=endpoint_id,
            generation_id=generation_id,
            connection_id=connection_id,
            request_id=request_id,
            handle_id=handle_id,
            reason=reason,
        )
        self.inboxes[target_process_id].push(event)
        self.control_history.append(event)
        self.counters[f"control:{kind}"] += 1
        return event

    def start_cutover(self, plan: ReplacementPlan, *, at_ms: int | None = None) -> list[ControlEvent]:
        at = self._time(at_ms)
        with self._lock:
            restart = self.restarts[plan.restart.restart_id]
            if restart.phase not in (RestartPhase.PREPARING, RestartPhase.CUTOVER):
                raise InvalidTransitionError("replacement is not cuttable", phase=restart.phase.value)
            restart.phase = RestartPhase.CUTOVER
            plan.cutover_started_at_ms = at
            old_generation = self._get_generation(plan.old_generation_id or "")
            old_generation.state = GenerationState.DRAINING
            events: list[ControlEvent] = []
            for process_id in plan.old_acceptor_process_ids:
                lease = self.accept_leases.pop((plan.endpoint_id, process_id), None)
                if lease is not None:
                    lease.active = False
                process = self.processes.get(process_id)
                if process is not None:
                    process.state = ProcessState.STOPPING
                events.append(
                    self._post_control(
                        kind=EventKind.GENERATION_FENCED.value,
                        target_process_id=process_id,
                        endpoint_id=plan.endpoint_id,
                        at_ms=at,
                        generation_id=old_generation.generation_id,
                        reason="cutover fence: stop accepting and close listener handle",
                    )
                )
            self._record_event(
                EventKind.GENERATION_FENCED,
                at_ms=at,
                endpointId=plan.endpoint_id,
                generationId=old_generation.generation_id,
                events=[event.event_id for event in events],
            )
            return events

    def close_generation_listeners(
        self,
        generation_id: str,
        *,
        at_ms: int | None = None,
        reason: str = "generation listener revocation",
    ) -> list[str]:
        at = self._time(at_ms)
        closed: list[str] = []
        with self._lock:
            generation = self._get_generation(generation_id)
            for handle_id in list(generation.listener_handle_ids):
                binding = self.bindings.get(handle_id)
                if binding is None:
                    generation.listener_handle_ids.remove(handle_id)
                    continue
                handle = binding.as_handle()
                self.close_handle(handle, at_ms=at)
                closed.append(handle_id)
            generation.state = GenerationState.FENCED
            generation.fenced_at_ms = at
            for process_id in generation.acceptor_process_ids:
                process = self.processes.get(process_id)
                if process is not None and process.state != ProcessState.EXITED:
                    process.state = ProcessState.STOPPED
                self._post_control(
                    kind=EventKind.DESCRIPTOR_CLOSED.value,
                    target_process_id=process_id,
                    endpoint_id=generation.endpoint_id,
                    at_ms=at,
                    generation_id=generation.generation_id,
                    reason=reason,
                )
            restart = self._find_restart_for_generation(generation_id)
            if restart is not None and restart.mode == RestartMode.HOT_REPLACE:
                restart.phase = RestartPhase.OLD_FENCED
            self._record_event(
                EventKind.DESCRIPTOR_CLOSED,
                at_ms=at,
                generationId=generation_id,
                closedHandles=closed,
                reason=reason,
            )
            return closed

    def _find_restart_for_generation(self, generation_id: str) -> RestartState | None:
        for restart in self.restarts.values():
            if restart.target_generation_id == generation_id or restart.old_generation_id == generation_id:
                return restart
        return None

    def commit_replacement(
        self,
        plan: ReplacementPlan,
        *,
        at_ms: int | None = None,
    ) -> GenerationRecord:
        at = self._time(at_ms)
        with self._lock:
            restart = self.restarts[plan.restart.restart_id]
            if restart.phase not in (RestartPhase.CUTOVER, RestartPhase.OLD_FENCED):
                raise InvalidTransitionError("old generation has not been fenced")
            old_generation = self._get_generation(plan.old_generation_id or "")
            if any(self.bindings.get(handle_id) is not None for handle_id in old_generation.listener_handle_ids):
                raise InvalidTransitionError("old listener handles are still open")
            new_generation = self._get_generation(plan.new_generation_id)
            if new_generation.state != GenerationState.PREPARED:
                raise InvalidTransitionError("new generation is not prepared")

            new_generation.state = GenerationState.ACTIVE
            new_generation.activated_at_ms = at
            self.endpoint_current[plan.endpoint_id] = new_generation.generation_id
            for process_id in plan.new_acceptor_process_ids:
                process = self.processes[process_id]
                process.state = ProcessState.RUNNING
                handle_id = next(
                    handle_id
                    for handle_id in new_generation.listener_handle_ids
                    if self.bindings.get(handle_id) is not None
                    and self.bindings[handle_id].process_id == process_id
                )
                self.accept_leases[plan.endpoint_id, process_id] = AcceptLease(
                    endpoint_id=plan.endpoint_id,
                    generation_id=new_generation.generation_id,
                    process_id=process_id,
                    handle_id=handle_id,
                    granted_at_ms=at,
                )
            restart.phase = RestartPhase.COMPLETED
            restart.committed_at_ms = at
            restart.completed_at_ms = at
            self._record_event(
                EventKind.GENERATION_CUTOVER,
                at_ms=at,
                endpointId=plan.endpoint_id,
                oldGenerationId=old_generation.generation_id,
                newGenerationId=new_generation.generation_id,
                cutoverMs=at - plan.prepared_at_ms,
            )
            return new_generation

    def perform_hot_replace(
        self,
        endpoint_id: str,
        *,
        routes: tuple[str, ...] = ("route-v2",),
        at_ms: int = 100,
        fence_at_ms: int = 145,
        commit_at_ms: int = 150,
        acceptor_count: int = 2,
    ) -> tuple[ReplacementPlan, GenerationRecord]:
        plan = self.prepare_hot_replace(
            endpoint_id,
            routes=routes,
            acceptor_count=acceptor_count,
            at_ms=at_ms,
        )
        self.start_cutover(plan, at_ms=fence_at_ms - 3)
        self.close_generation_listeners(plan.old_generation_id or "", at_ms=fence_at_ms)
        generation = self.commit_replacement(plan, at_ms=commit_at_ms)
        return plan, generation

    def mark_generation_healthy(self, generation_id: str, *, at_ms: int | None = None) -> None:
        at = self._time(at_ms)
        with self._lock:
            generation = self._get_generation(generation_id)
            self.endpoint_last_good_snapshot[generation.endpoint_id] = generation.snapshot
            self._record_event(
                EventKind.AUDIT_FINDING,
                at_ms=at,
                healthyGenerationId=generation_id,
            )

    def record_health_failure(
        self,
        endpoint_id: str,
        *,
        reason: str,
        at_ms: int,
    ) -> None:
        with self._lock:
            self._record_event(
                EventKind.HEALTH_FAILED,
                at_ms=at_ms,
                endpointId=endpoint_id,
                reason=reason,
                currentGenerationId=self.endpoint_current.get(endpoint_id),
            )
            self.counters["health_failures"] += 1

    def abort_replacement(
        self,
        plan: ReplacementPlan,
        *,
        at_ms: int | None = None,
        reason: str = "pre-commit validation failed",
    ) -> GenerationRecord:
        at = self._time(at_ms)
        with self._lock:
            new_generation = self._get_generation(plan.new_generation_id)
            for handle_id in list(new_generation.listener_handle_ids):
                binding = self.bindings.get(handle_id)
                if binding is not None:
                    self.close_handle(binding.as_handle(), at_ms=at)
            new_generation.state = GenerationState.ABORTED
            for process_id in plan.new_acceptor_process_ids:
                process = self.processes.get(process_id)
                if process is not None:
                    process.state = ProcessState.STOPPED
            restart = self.restarts[plan.restart.restart_id]
            restart.phase = RestartPhase.ABORTED
            restart.completed_at_ms = at
            restart.reason = reason
            self._record_event(
                EventKind.REPLACEMENT_ABORTED,
                at_ms=at,
                plan=plan.to_dict(),
                reason=reason,
            )
            return self._get_generation(plan.old_generation_id or "")

    def prepare_rollback(
        self,
        endpoint_id: str,
        *,
        reason: str,
        fault_at_ms: int,
        failed_generation_id: str | None = None,
        acceptor_count: int = 2,
        deadline_ms: int = ROLLBACK_DEADLINE_MS,
    ) -> RollbackPlan:
        with self._lock:
            current_id = self.endpoint_current.get(endpoint_id)
            failed_id = failed_generation_id or current_id
            if failed_id is None:
                raise InvalidTransitionError("endpoint has no failed generation")
            failed_generation = self._get_generation(failed_id)
            good_snapshot = self.endpoint_last_good_snapshot.get(endpoint_id)
            if good_snapshot is None:
                raise RollbackError("no complete last-good snapshot is available")
            restart_id = self._next_id("restart")
            sequence, recovery_id = self._new_generation_id(endpoint_id)
            recovery_snapshot = replace(
                good_snapshot,
                snapshot_id=self._next_id("snap"),
                generation_id=recovery_id,
                created_at_ms=fault_at_ms,
            )
            restart = RestartState(
                restart_id=restart_id,
                endpoint_id=endpoint_id,
                mode=RestartMode.ROLLBACK,
                phase=RestartPhase.PREPARING,
                started_at_ms=fault_at_ms,
                deadline_ms=fault_at_ms + deadline_ms,
                old_generation_id=failed_id,
                target_generation_id=recovery_id,
                restored_from_generation_id=good_snapshot.generation_id,
                fault_at_ms=fault_at_ms,
                reason=reason,
            )
            self.restarts.put(restart_id, restart)
            recovery = GenerationRecord(
                generation_id=recovery_id,
                endpoint_id=endpoint_id,
                sequence=sequence,
                kind=RestartMode.ROLLBACK,
                state=GenerationState.PREPARED,
                snapshot=recovery_snapshot,
                restored_from_generation_id=good_snapshot.generation_id,
                created_at_ms=fault_at_ms,
            )
            self.generations.put(recovery_id, recovery)

            recovery_process_ids: list[str] = []
            for index in range(acceptor_count):
                process_id = f"proc-{restart_id}-recovery-acceptor-{index + 1}"
                recovery_process_ids.append(process_id)
                self.register_process(
                    process_id,
                    ProcessRole.ACCEPTOR,
                    endpoint_id=endpoint_id,
                    generation_id=recovery_id,
                    at_ms=fault_at_ms,
                )
                binding = self.open_listener_handle(
                    process_id=process_id,
                    endpoint_id=endpoint_id,
                    generation_id=recovery_id,
                    fd=7,
                    at_ms=fault_at_ms,
                )
                recovery.listener_handle_ids.append(binding.handle_id)
            recovery.acceptor_process_ids = list(recovery_process_ids)

            plan = RollbackPlan(
                restart=restart,
                endpoint_id=endpoint_id,
                failed_generation_id=failed_id,
                recovery_generation_id=recovery_id,
                restored_from_generation_id=good_snapshot.generation_id,
                snapshot_id=recovery_snapshot.snapshot_id,
                prepared_at_ms=fault_at_ms,
                fault_at_ms=fault_at_ms,
                recovery_acceptor_process_ids=recovery_process_ids,
            )
            self.rollback_plans[restart_id] = plan
            self._record_event(
                EventKind.ROLLBACK_PREPARED,
                at_ms=fault_at_ms,
                plan=plan.to_dict(),
                digestMatch=recovery_snapshot.content_digest == good_snapshot.content_digest,
            )
            return plan

    def execute_rollback(self, plan: RollbackPlan, *, at_ms: int | None = None) -> GenerationRecord:
        at = self._time(at_ms)
        with self._lock:
            restart = self.restarts[plan.restart.restart_id]
            if at - plan.fault_at_ms > restart.deadline_ms - plan.fault_at_ms:
                raise RollbackError(
                    "rollback exceeded recovery deadline",
                    elapsed_ms=at - plan.fault_at_ms,
                    deadline_ms=restart.deadline_ms - plan.fault_at_ms,
                )
            failed = self._get_generation(plan.failed_generation_id)
            recovery = self._get_generation(plan.recovery_generation_id)
            if recovery.state != GenerationState.PREPARED:
                raise InvalidTransitionError("recovery generation is not prepared")

            restart.phase = RestartPhase.ROLLBACK_CUTOVER
            for process_id in failed.acceptor_process_ids:
                lease = self.accept_leases.pop((plan.endpoint_id, process_id), None)
                if lease is not None:
                    lease.active = False
                process = self.processes.get(process_id)
                if process is not None:
                    process.state = ProcessState.STOPPING
                self._post_control(
                    kind=EventKind.GENERATION_FENCED.value,
                    target_process_id=process_id,
                    endpoint_id=plan.endpoint_id,
                    at_ms=at,
                    generation_id=failed.generation_id,
                    reason=plan.restart.reason,
                )
            for handle_id in list(failed.listener_handle_ids):
                binding = self.bindings.get(handle_id)
                if binding is not None:
                    self.close_handle(binding.as_handle(), at_ms=at)
            failed.state = GenerationState.FAILED
            failed.fenced_at_ms = at
            for process_id in failed.acceptor_process_ids:
                process = self.processes.get(process_id)
                if process is not None and process.state != ProcessState.EXITED:
                    process.state = ProcessState.STOPPED

            recovery.state = GenerationState.ACTIVE
            recovery.activated_at_ms = at
            self.endpoint_current[plan.endpoint_id] = recovery.generation_id
            for process_id in plan.recovery_acceptor_process_ids:
                process = self.processes[process_id]
                process.state = ProcessState.RUNNING
                handle_id = next(
                    handle_id
                    for handle_id in recovery.listener_handle_ids
                    if self.bindings.get(handle_id) is not None
                    and self.bindings[handle_id].process_id == process_id
                )
                self.accept_leases[plan.endpoint_id, process_id] = AcceptLease(
                    endpoint_id=plan.endpoint_id,
                    generation_id=recovery.generation_id,
                    process_id=process_id,
                    handle_id=handle_id,
                    granted_at_ms=at,
                )

            self.endpoint_last_good_snapshot[plan.endpoint_id] = recovery.snapshot
            restart.phase = RestartPhase.COMPLETED
            restart.committed_at_ms = at
            restart.completed_at_ms = at
            restart.recovery_ms = at - plan.fault_at_ms
            plan.committed_at_ms = at
            self._record_event(
                EventKind.ROLLBACK_COMMITTED,
                at_ms=at,
                plan=plan.to_dict(),
                recoveryMs=restart.recovery_ms,
            )
            return recovery

    # ------------------------------------------------------------------
    # Accept queue and connections
    # ------------------------------------------------------------------

    def arrive_connection(
        self,
        endpoint_id: str,
        *,
        peer_address: str | None = None,
        tenant_id: str | None = None,
        at_ms: int | None = None,
        connection_id: str | None = None,
    ) -> PendingConnection:
        at = self._time(at_ms)
        with self._lock:
            endpoint = self._get_endpoint(endpoint_id)
            if tenant_id is not None and tenant_id != endpoint.tenant_id:
                raise OwnerMismatchError(
                    "pending connection belongs to a different tenant",
                    endpoint_id=endpoint_id,
                    expected_tenant=endpoint.tenant_id,
                    actual_tenant=tenant_id,
                )
            self.queue_sequences[endpoint_id] += 1
            queue_sequence = self.queue_sequences[endpoint_id]
            pending = PendingConnection(
                connection_id=connection_id or self._next_id("conn"),
                endpoint_id=endpoint_id,
                queue_sequence=queue_sequence,
                arrived_at_ms=at,
                peer_address=peer_address or f"10.0.{queue_sequence // 256}.{queue_sequence % 256 + 1}:{40000 + queue_sequence}",
                tenant_id=endpoint.tenant_id,
                connection_socket_id=self._next_id("csock"),
            )
            self.pending_queues[endpoint_id].push(pending)
            self.counters["connections_arrived"] += 1
            self._record_event(EventKind.CONNECTION_ARRIVED, at_ms=at, pending=pending.to_dict())
            return pending

    def accept_connection(self, handle: HandleRef, *, at_ms: int | None = None) -> AcceptedConnection | None:
        at = self._time(at_ms)
        with self._lock:
            try:
                binding = self.resolve_handle(handle)
            except ListenerOwnershipError as exc:
                self._security_rejection(
                    exc.code,
                    f"accept denied: {exc.message}",
                    at_ms=at,
                    handle=handle.to_dict(),
                )
                raise

            socket_record = self.sockets.get(binding.socket_id)
            if socket_record is None or socket_record.kind != "listening":
                self._security_rejection(
                    SocketIdentityMismatchError.code,
                    "handle is not a listening socket",
                    at_ms=at,
                    handle=handle.to_dict(),
                )
                raise SocketIdentityMismatchError(
                    "handle does not reference a listening socket",
                    socket_id=binding.socket_id,
                )

            generation = self._get_generation(binding.generation_id or "")
            current_generation_id = self.endpoint_current.get(binding.endpoint_id)
            lease = self.accept_leases.get((binding.endpoint_id, binding.process_id))
            authorized = (
                generation.state == GenerationState.ACTIVE
                and current_generation_id == generation.generation_id
                and lease is not None
                and lease.active
                and lease.generation_id == generation.generation_id
                and lease.handle_id == binding.handle_id
            )
            if not authorized:
                code = StaleGenerationError.code
                self._security_rejection(
                    code,
                    "accept denied because generation or acceptor lease is not current",
                    at_ms=at,
                    handle=handle.to_dict(),
                    currentGenerationId=current_generation_id,
                    lease=lease.to_dict() if lease else None,
                    generationState=generation.state.value,
                )
                raise StaleGenerationError(
                    "only the current generation's leased acceptor may accept",
                    endpoint_id=binding.endpoint_id,
                    generation_id=generation.generation_id,
                    current_generation_id=current_generation_id,
                )

            queue = self.pending_queues[binding.endpoint_id]
            if len(queue) == 0:
                return None
            pending = queue.pop()
            connection = AcceptedConnection(
                connection_id=pending.connection_id,
                endpoint_id=pending.endpoint_id,
                tenant_id=pending.tenant_id,
                peer_address=pending.peer_address,
                connection_socket_id=pending.connection_socket_id,
                listener_socket_id=binding.socket_id,
                listener_handle_id=binding.handle_id,
                accepted_generation_id=generation.generation_id,
                owner_process_id=binding.process_id,
                accepted_at_ms=at,
                last_event_ms=at,
            )
            try:
                self.connections.put(connection.connection_id, connection)
            except CapacityExceeded:
                queue.push_front(pending)
                raise
            process = self.processes[binding.process_id]
            process.owned_connection_ids.append(connection.connection_id)
            self.counters["connections_accepted"] += 1
            self._record_event(
                EventKind.CONNECTION_ACCEPTED,
                at_ms=at,
                connection=connection.to_dict(),
            )
            return connection

    def accept_available(
        self,
        handle: HandleRef,
        count: int,
        *,
        at_ms: int,
    ) -> list[AcceptedConnection]:
        accepted: list[AcceptedConnection] = []
        for _ in range(count):
            connection = self.accept_connection(handle, at_ms=at_ms)
            if connection is None:
                break
            accepted.append(connection)
        return accepted

    # ------------------------------------------------------------------
    # Requests, backpressure and cancellation
    # ------------------------------------------------------------------

    def open_request(
        self,
        connection_id: str,
        *,
        request_id: str | None = None,
        size_bytes: int = 1_024,
        at_ms: int | None = None,
    ) -> WaitingRequest:
        at = self._time(at_ms)
        with self._lock:
            connection = self._get_connection(connection_id)
            if connection.state in (ConnectionState.COMPLETED, ConnectionState.CANCELED, ConnectionState.OWNER_LOST):
                raise InvalidTransitionError(
                    "cannot open request on terminal connection",
                    connection_id=connection_id,
                    state=connection.state.value,
                )
            request = WaitingRequest(
                request_id=request_id or self._next_id("req"),
                connection_id=connection_id,
                endpoint_id=connection.endpoint_id,
                tenant_id=connection.tenant_id,
                owner_generation_id=connection.accepted_generation_id,
                owner_process_id=connection.owner_process_id,
                created_at_ms=at,
                size_bytes=size_bytes,
            )
            self.requests.put(request.request_id, request)
            connection.request_ids.append(request.request_id)
            self.counters["requests_opened"] += 1
            self._record_event(EventKind.REQUEST_CREATED, at_ms=at, request=request.to_dict())
            return request

    def apply_backpressure(
        self,
        connection_id: str,
        *,
        reason: str = "consumer slow",
        expected_generation_id: str | None = None,
        at_ms: int | None = None,
    ) -> ControlEvent:
        at = self._time(at_ms)
        with self._lock:
            connection = self._get_connection(connection_id)
            if expected_generation_id is not None and expected_generation_id != connection.accepted_generation_id:
                self._security_rejection(
                    OwnerMismatchError.code,
                    "backpressure target is owned by another generation",
                    at_ms=at,
                    connectionId=connection_id,
                    expectedGenerationId=expected_generation_id,
                    actualGenerationId=connection.accepted_generation_id,
                )
                raise OwnerMismatchError(
                    "backpressure must be handled by the connection's actual owner",
                    connection_id=connection_id,
                    expected_generation=expected_generation_id,
                    actual_generation=connection.accepted_generation_id,
                )
            if connection.state in (ConnectionState.COMPLETED, ConnectionState.CANCELED, ConnectionState.OWNER_LOST):
                raise InvalidTransitionError("connection is terminal", connection_id=connection_id)
            connection.backpressure_count += 1
            connection.last_event_ms = at
            for request_id in connection.request_ids:
                request = self.requests.get(request_id)
                if request is not None and request.state == RequestState.WAITING:
                    request.state = RequestState.BACKPRESSURED
            event = self._post_control(
                kind=EventKind.BACKPRESSURE.value,
                target_process_id=connection.owner_process_id,
                endpoint_id=connection.endpoint_id,
                at_ms=at,
                generation_id=connection.accepted_generation_id,
                connection_id=connection_id,
                reason=reason,
            )
            self._record_event(EventKind.BACKPRESSURE, at_ms=at, event=event.to_dict())
            return event

    def request_cancel(
        self,
        connection_id: str,
        *,
        reason: str = "client canceled",
        expected_generation_id: str | None = None,
        at_ms: int | None = None,
    ) -> ControlEvent:
        at = self._time(at_ms)
        with self._lock:
            connection = self._get_connection(connection_id)
            if expected_generation_id is not None and expected_generation_id != connection.accepted_generation_id:
                self._security_rejection(
                    OwnerMismatchError.code,
                    "cancel target is owned by another generation",
                    at_ms=at,
                    connectionId=connection_id,
                    expectedGenerationId=expected_generation_id,
                    actualGenerationId=connection.accepted_generation_id,
                )
                raise OwnerMismatchError(
                    "cancellation must be handled by the connection's actual owner",
                    connection_id=connection_id,
                    expected_generation=expected_generation_id,
                    actual_generation=connection.accepted_generation_id,
                )
            if connection.state in (ConnectionState.COMPLETED, ConnectionState.CANCELED, ConnectionState.OWNER_LOST):
                return self._post_control(
                    kind=EventKind.CANCEL.value,
                    target_process_id=connection.owner_process_id,
                    endpoint_id=connection.endpoint_id,
                    at_ms=at,
                    generation_id=connection.accepted_generation_id,
                    connection_id=connection_id,
                    reason=reason,
                )
            connection.cancel_count += 1
            connection.state = ConnectionState.CANCELING
            connection.last_event_ms = at
            event = self._post_control(
                kind=EventKind.CANCEL.value,
                target_process_id=connection.owner_process_id,
                endpoint_id=connection.endpoint_id,
                at_ms=at,
                generation_id=connection.accepted_generation_id,
                connection_id=connection_id,
                reason=reason,
            )
            self._record_event(EventKind.CANCEL, at_ms=at, event=event.to_dict())
            return event

    def process_inbox(self, process_id: str, *, at_ms: int | None = None) -> list[ControlEvent]:
        at = self._time(at_ms)
        processed: list[ControlEvent] = []
        with self._lock:
            inbox = self.inboxes.get(process_id)
            if inbox is None:
                return processed
            while len(inbox):
                event = inbox.pop()
                if event.connection_id is not None:
                    connection = self.connections.get(event.connection_id)
                    if connection is None or connection.owner_process_id != process_id:
                        event.processed = True
                        event.result = "rejected:connection_not_owned_by_process"
                        self._security_rejection(
                            OwnerMismatchError.code,
                            "control event reached a non-owner process",
                            at_ms=at,
                            event=event.to_dict(),
                        )
                        processed.append(event)
                        continue
                    if event.kind == EventKind.BACKPRESSURE.value:
                        for request_id in connection.request_ids:
                            request = self.requests.get(request_id)
                            if request is not None:
                                request.state = RequestState.BACKPRESSURED
                        event.result = "backpressure-handled-by-owner"
                    elif event.kind == EventKind.CANCEL.value:
                        connection.state = ConnectionState.CANCELED
                        connection.terminal_reason = event.reason or "canceled"
                        connection.last_event_ms = at
                        for request_id in connection.request_ids:
                            request = self.requests.get(request_id)
                            if request is not None and request.state != RequestState.COMPLETED:
                                request.state = RequestState.CANCELED
                        event.result = "cancel-handled-by-owner"
                    else:
                        event.result = "control-acknowledged-by-owner"
                else:
                    if event.kind == EventKind.GENERATION_FENCED.value:
                        process = self.processes.get(process_id)
                        if process is not None and process.state == ProcessState.RUNNING:
                            process.state = ProcessState.STOPPING
                        event.result = "fence-acknowledged"
                    elif event.kind == EventKind.DESCRIPTOR_CLOSED.value:
                        event.result = "listener-descriptor-closed"
                    else:
                        event.result = "control-acknowledged"
                event.processed = True
                processed.append(event)
                self._record_event(
                    EventKind.CONTROL_PROCESSED,
                    at_ms=at,
                    eventId=event.event_id,
                    result=event.result,
                )
            return processed

    def process_all_inboxes(self, *, at_ms: int | None = None) -> list[ControlEvent]:
        result: list[ControlEvent] = []
        for process_id in list(self.inboxes):
            result.extend(self.process_inbox(process_id, at_ms=at_ms))
        return result

    def complete_connection(
        self,
        connection_id: str,
        *,
        reason: str = "request completed",
        at_ms: int | None = None,
    ) -> AcceptedConnection:
        at = self._time(at_ms)
        with self._lock:
            connection = self._get_connection(connection_id)
            connection.state = ConnectionState.COMPLETED
            connection.terminal_reason = reason
            connection.last_event_ms = at
            for request_id in connection.request_ids:
                request = self.requests.get(request_id)
                if request is not None and request.state != RequestState.CANCELED:
                    request.state = RequestState.COMPLETED
            self._record_event(
                EventKind.CONTROL_PROCESSED,
                at_ms=at,
                connectionId=connection_id,
                result="connection-completed",
            )
            return connection

    def process_exit(
        self,
        process_id: str,
        *,
        at_ms: int | None = None,
        reason: str = "process exited",
    ) -> ProcessRecord:
        at = self._time(at_ms)
        with self._lock:
            process = self.processes.get(process_id)
            if process is None:
                raise UnknownResourceError("unknown process", process_id=process_id)
            if process.state == ProcessState.EXITED:
                return process
            process.state = ProcessState.EXITED
            process.exited_at_ms = at

            for binding in list(self.fd_slots.get(process_id, {}).values()):
                self.fd_slots[process_id].pop(binding.fd, None)
                self.bindings.pop(binding.handle_id)
                socket_record = self.sockets.get(binding.socket_id)
                if socket_record is not None:
                    socket_record.open_reference_count = max(0, socket_record.open_reference_count - 1)
                if binding.handle_id in process.listener_handle_ids:
                    process.listener_handle_ids.remove(binding.handle_id)
                generation = self.generations.get(binding.generation_id or "")
                if generation is not None and binding.handle_id in generation.listener_handle_ids:
                    generation.listener_handle_ids.remove(binding.handle_id)

            lost: list[str] = []
            for connection_id in list(process.owned_connection_ids):
                connection = self.connections.get(connection_id)
                if connection is None:
                    continue
                if connection.state in (
                    ConnectionState.ACTIVE,
                    ConnectionState.DRAINING,
                    ConnectionState.CANCELING,
                ):
                    connection.state = ConnectionState.OWNER_LOST
                    connection.terminal_reason = f"owner process exited: {reason}"
                    connection.last_event_ms = at
                    for request_id in connection.request_ids:
                        request = self.requests.get(request_id)
                        if request is not None:
                            request.state = RequestState.CANCELED
                    lost.append(connection_id)
                    self._security_rejection(
                        "OWNER_PROCESS_EXITED",
                        "active connection lost its owner; explicitly terminated without handoff",
                        at_ms=at,
                        processId=process_id,
                        connectionId=connection_id,
                        generationId=connection.accepted_generation_id,
                    )
            if lost:
                self.counters["owner_lost_connections"] += len(lost)
            self._record_event(
                EventKind.PROCESS_EXITED,
                at_ms=at,
                process=process.to_dict(),
                ownerLostConnections=lost,
            )
            return process

    def delete_listener_state(
        self,
        endpoint_id: str,
        *,
        generation_id: str | None = None,
        process_id: str | None = None,
        at_ms: int | None = None,
    ) -> None:
        """Simulate the unsafe old-child cleanup call.

        The safe registry never lets a stale generation remove an endpoint.
        This method exists so scenarios and tests can prove the call is
        rejected and leaves current listener state intact.
        """
        at = self._time(at_ms)
        with self._lock:
            self._get_endpoint(endpoint_id)
            current = self.endpoint_current.get(endpoint_id)
            if generation_id is None or generation_id == current:
                code = "LISTENER_STATE_STILL_ACTIVE"
                message = "cannot delete listener state owned by the current generation"
            else:
                code = StaleGenerationError.code
                message = "old generation cannot delete current listener state"
            self._security_rejection(
                code,
                message,
                at_ms=at,
                endpointId=endpoint_id,
                requestedGenerationId=generation_id,
                currentGenerationId=current,
                processId=process_id,
            )
            raise StaleGenerationError(message, code=code, endpoint_id=endpoint_id)

    # ------------------------------------------------------------------
    # Audit and reporting
    # ------------------------------------------------------------------

    def audit(self) -> list[AuditFinding]:
        findings: list[AuditFinding] = []
        with self._lock:
            for endpoint_id, current_id in self.endpoint_current.items():
                current = self.generations.get(current_id)
                if current is None:
                    findings.append(AuditFinding(self.now_ms, "error", "MISSING_CURRENT_GENERATION", endpoint_id))
                    continue
                active = [
                    generation
                    for generation in self.generations.values()
                    if generation.endpoint_id == endpoint_id
                    and generation.state == GenerationState.ACTIVE
                ]
                if len(active) != 1 or active[0].generation_id != current_id:
                    findings.append(
                        AuditFinding(
                            self.now_ms,
                            "error",
                            "MULTIPLE_ACTIVE_GENERATIONS",
                            "endpoint does not have exactly one active generation",
                            {"endpointId": endpoint_id, "active": [g.generation_id for g in active]},
                        )
                    )
                lease_generations = {
                    lease.generation_id
                    for lease in self.accept_leases.values()
                    if lease.endpoint_id == endpoint_id and lease.active
                }
                if lease_generations != {current_id}:
                    findings.append(
                        AuditFinding(
                            self.now_ms,
                            "error",
                            "ACCEPT_LEASE_GENERATION_MISMATCH",
                            "active acceptor leases are not unique to current generation",
                            {"endpointId": endpoint_id, "leases": sorted(lease_generations)},
                        )
                    )
                for lease in self.accept_leases.values():
                    if lease.endpoint_id != endpoint_id or not lease.active:
                        continue
                    binding = self.bindings.get(lease.handle_id)
                    if binding is None:
                        findings.append(AuditFinding(self.now_ms, "error", "LEASE_HANDLE_MISSING", lease.handle_id))
                    elif binding.generation_id != lease.generation_id or binding.revoked:
                        findings.append(AuditFinding(self.now_ms, "error", "LEASE_HANDLE_FENCED", lease.handle_id))

            for process_id, slots in self.fd_slots.items():
                for fd, binding in slots.items():
                    if self.bindings.get(binding.handle_id) is None:
                        findings.append(
                            AuditFinding(
                                self.now_ms,
                                "error",
                                "FD_SLOT_WITHOUT_BINDING",
                                f"{process_id}:{fd}",
                            )
                        )
                    if binding.fd != fd or binding.process_id != process_id:
                        findings.append(AuditFinding(self.now_ms, "error", "FD_SLOT_BINDING_MISMATCH", binding.handle_id))

            for connection in self.connections.values():
                generation = self.generations.get(connection.accepted_generation_id)
                process = self.processes.get(connection.owner_process_id)
                if generation is None:
                    findings.append(AuditFinding(self.now_ms, "error", "CONNECTION_GENERATION_MISSING", connection.connection_id))
                if process is None:
                    findings.append(AuditFinding(self.now_ms, "error", "CONNECTION_OWNER_MISSING", connection.connection_id))
                elif connection.state not in (ConnectionState.COMPLETED, ConnectionState.CANCELED, ConnectionState.OWNER_LOST):
                    if process.state == ProcessState.EXITED:
                        findings.append(
                            AuditFinding(
                                self.now_ms,
                                "error",
                                "ACTIVE_CONNECTION_OWNER_EXITED",
                                connection.connection_id,
                            )
                        )
                if connection.tenant_id != self.endpoints[connection.endpoint_id].tenant_id:
                    findings.append(AuditFinding(self.now_ms, "error", "CONNECTION_TENANT_MISMATCH", connection.connection_id))

            for endpoint_id, queue in self.pending_queues.items():
                seen: set[str] = set()
                for pending in list(queue._items):
                    if pending.connection_id in seen:
                        findings.append(AuditFinding(self.now_ms, "error", "DUPLICATE_PENDING_CONNECTION", pending.connection_id))
                    seen.add(pending.connection_id)
                    if pending.endpoint_id != endpoint_id:
                        findings.append(AuditFinding(self.now_ms, "error", "PENDING_QUEUE_ENDPOINT_MISMATCH", pending.connection_id))

            for store in [
                self.endpoints,
                self.sockets,
                self.bindings,
                self.processes,
                self.generations,
                self.connections,
                self.requests,
                self.restarts,
            ]:
                stats = store.stats()
                if not stats.withinLimits:
                    findings.append(AuditFinding(self.now_ms, "error", "STORE_LIMIT_VIOLATION", store.name, stats.to_dict()))
            return findings

    def memory_report(self) -> MemoryReport:
        stores = [
            self.endpoints.stats(),
            self.sockets.stats(),
            self.bindings.stats(),
            self.processes.stats(),
            self.generations.stats(),
            self.connections.stats(),
            self.requests.stats(),
            self.restarts.stats(),
            self.control_history.stats(),
            self.event_log.stats(),
            self.security_findings.stats(),
        ]
        stores.extend(queue.stats() for queue in self.pending_queues.values())
        stores.extend(inbox.stats() for inbox in self.inboxes.values())
        return MemoryReport(stores)

    def snapshot_state(self) -> dict[str, Any]:
        return {
            "nowMs": self.now_ms,
            "currentGenerations": dict(self.endpoint_current),
            "counters": dict(self.counters),
            "auditFindings": [finding.to_dict() for finding in self.audit()],
            "memory": self.memory_report().to_dict(),
        }
