"""Deliberately unsafe reference implementation used as a negative oracle.

This module is not a production implementation.  It preserves the failure
modes described in the task: raw FD numbers as identity, no generation
fence, shared accept queues with overlapping acceptors, rollback that only
changes a pointer, and unbounded state.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any


@dataclass
class LegacyListenerSystem:
    fd_map: dict[tuple[str, int], dict[str, str]] = field(default_factory=dict)
    endpoints: dict[str, dict[str, Any]] = field(default_factory=dict)
    queues: dict[str, list[dict[str, Any]]] = field(default_factory=dict)
    connections: dict[str, dict[str, Any]] = field(default_factory=dict)
    current_generation: dict[str, str] = field(default_factory=dict)
    generation_processes: dict[str, list[str]] = field(default_factory=dict)
    control_routes: dict[str, str] = field(default_factory=dict)
    unbounded_records: list[dict[str, Any]] = field(default_factory=list)
    counts: dict[str, int] = field(default_factory=lambda: defaultdict(int))

    def create_endpoint(
        self,
        endpoint_id: str,
        tenant_id: str,
        *,
        process_id: str = "launcher",
        fd: int = 7,
        socket_id: str | None = None,
        generation_id: str = "g-legacy-1",
    ) -> None:
        self.endpoints[endpoint_id] = {
            "endpointId": endpoint_id,
            "tenantId": tenant_id,
            "state": "active",
            "currentGeneration": generation_id,
        }
        self.queues.setdefault(endpoint_id, [])
        self.current_generation[endpoint_id] = generation_id
        self.generation_processes.setdefault(generation_id, []).append(process_id)
        self.fd_map[(process_id, fd)] = {
            "socketId": socket_id or f"sock-{endpoint_id}",
            "endpointId": endpoint_id,
            "kind": "listening",
            "fdEpoch": 1,
        }

    def inject_connection(
        self,
        endpoint_id: str,
        connection_id: str,
        tenant_id: str | None = None,
    ) -> dict[str, Any]:
        item = {
            "connectionId": connection_id,
            "endpointId": endpoint_id,
            "tenantId": tenant_id or self.endpoints[endpoint_id]["tenantId"],
            "sequence": len(self.queues[endpoint_id]) + 1,
        }
        self.queues[endpoint_id].append(item)
        return item

    def raw_accept(self, process_id: str, fd: int, generation_id: str | None = None) -> dict[str, Any] | None:
        reference = self.fd_map.get((process_id, fd))
        if reference is None:
            self.counts["accept_without_fd"] += 1
            return None
        queue = self.queues.get(reference["endpointId"], [])
        if not queue:
            return None
        pending = queue.pop(0)
        owner_generation = generation_id or self.current_generation.get(pending["endpointId"], "g-unknown")
        connection = {
            **pending,
            "acceptedByProcess": process_id,
            "acceptedByFd": fd,
            "ownerGeneration": owner_generation,
            "listenerSocketId": reference["socketId"],
        }
        self.connections[pending["connectionId"]] = connection
        self.counts["raw_accepts"] += 1
        return connection

    def raw_close_fd(self, process_id: str, fd: int) -> dict[str, str] | None:
        reference = self.fd_map.pop((process_id, fd), None)
        self.counts["raw_closes"] += 1
        return reference

    def reuse_fd_as_control(self, process_id: str, fd: int, control_socket_id: str) -> None:
        self.fd_map[(process_id, fd)] = {
            "socketId": control_socket_id,
            "endpointId": "ep-control-plane",
            "kind": "control",
            "fdEpoch": 2,
        }
        self.endpoints.setdefault(
            "ep-control-plane",
            {"endpointId": "ep-control-plane", "tenantId": "tenant-control", "state": "active", "currentGeneration": "g-control"},
        )
        self.queues.setdefault("ep-control-plane", [])

    def adopt_fd_as_business_listener(self, process_id: str, fd: int, intended_endpoint: str) -> dict[str, str]:
        reference = self.fd_map[(process_id, fd)]
        self.counts["wrong_fd_adoptions"] += 1
        if reference["endpointId"] != intended_endpoint:
            self.counts["wrong_endpoint_binding"] += 1
        return reference

    def delete_endpoint_state(self, endpoint_id: str, generation_id: str) -> int:
        queue = self.queues.pop(endpoint_id, [])
        self.endpoints.pop(endpoint_id, None)
        self.counts["listener_state_deletes"] += 1
        self.counts["queued_connections_dropped"] += len(queue)
        return len(queue)

    def rollback_pointer(self, endpoint_id: str, previous_generation: str) -> None:
        self.current_generation[endpoint_id] = previous_generation
        self.counts["pointer_rollbacks"] += 1

    def route_control_to_current(self, connection_id: str) -> str:
        connection = self.connections[connection_id]
        endpoint_id = connection["endpointId"]
        current_generation = self.current_generation[endpoint_id]
        processes = self.generation_processes.get(current_generation, [])
        target = processes[0] if processes else "proc-current"
        self.control_routes[connection_id] = target
        if target != connection["acceptedByProcess"]:
            self.counts["control_misrouted"] += 1
        return target

    def accept_and_requeue_on_registration_failure(
        self,
        process_id: str,
        fd: int,
        endpoint_id: str,
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        first = self.raw_accept(process_id, fd)
        assert first is not None
        self.queues[endpoint_id].insert(0, first)
        self.counts["naive_requeues"] += 1
        second = self.raw_accept(process_id, fd)
        self.counts["duplicate_accepts"] += 1
        return first, second

    def grow_unbounded_state(self, count: int = 10_000) -> None:
        for index in range(count):
            self.unbounded_records.append({"index": index, "payload": "x" * 64})
        self.counts["unbounded_records"] += count


def run_legacy_incident() -> dict[str, Any]:
    """Execute the compressed unsafe timeline and return reproduced defects."""

    system = LegacyListenerSystem()

    # 1. A stopped old process group still has an acceptor dequeuing work.
    system.create_endpoint("ep-old-stop", "tenant-a", process_id="proc-old", fd=7, generation_id="g-old-1")
    for index in range(3):
        system.inject_connection("ep-old-stop", f"old-stop-conn-{index}")
    system.counts["old_received_stop_signal"] += 1
    old_accepted_after_stop = 0
    for _ in range(2):
        connection = system.raw_accept("proc-old", 7, "g-old-1")
        if connection is not None:
            old_accepted_after_stop += 1

    # 2. FD number 7 is reused by a control socket; the new instance trusts
    #    the integer and treats the control endpoint as its business listener.
    system.create_endpoint(
        "ep-fd-reuse",
        "tenant-a",
        process_id="launcher-reuse",
        fd=7,
        socket_id="sock-business-old",
        generation_id="g-reuse-1",
    )
    system.raw_close_fd("launcher-reuse", 7)
    system.reuse_fd_as_control("launcher-reuse", 7, "sock-control-channel")
    system.inject_connection("ep-control-plane", "control-connection-1", tenant_id="tenant-control")
    wrong_reference = system.adopt_fd_as_business_listener("launcher-reuse", 7, "ep-fd-reuse")
    misaccepted = system.raw_accept("launcher-reuse", 7, "g-reuse-2")
    wrong_endpoint_accept = int(wrong_reference["endpointId"] == "ep-control-plane" and misaccepted is not None)
    cross_tenant_misaccept = int(
        misaccepted is not None and misaccepted["tenantId"] == "tenant-control"
    )

    # 3. A stale integer close reuses the new generation's listener FD; an
    #    old child exit then deletes the new endpoint queue/state.
    system.create_endpoint(
        "ep-stale-close",
        "tenant-a",
        process_id="proc-close",
        fd=7,
        socket_id="sock-old-generation",
        generation_id="g-close-old",
    )
    system.raw_close_fd("proc-close", 7)
    system.create_endpoint(
        "ep-current-generation",
        "tenant-a",
        process_id="proc-close",
        fd=7,
        socket_id="sock-new-generation",
        generation_id="g-close-new",
    )
    stale_close_reference = system.raw_close_fd("proc-close", 7)
    for index in range(2):
        system.inject_connection("ep-current-generation", f"new-queued-{index}")
    deleted_queued = system.delete_endpoint_state("ep-current-generation", "g-close-old")

    # 4. Rollback flips a pointer while both old and new acceptors retain the
    #    shared endpoint and queue.
    system.create_endpoint(
        "ep-rollback",
        "tenant-a",
        process_id="proc-rb-old",
        fd=7,
        socket_id="sock-shared-rollback",
        generation_id="g-rb-old",
    )
    system.create_endpoint(
        "ep-rollback",
        "tenant-a",
        process_id="proc-rb-new",
        fd=7,
        socket_id="sock-shared-rollback",
        generation_id="g-rb-new",
    )
    for index in range(4):
        system.inject_connection("ep-rollback", f"rb-queue-{index}")
    system.rollback_pointer("ep-rollback", "g-rb-old")
    old_after_rollback = system.raw_accept("proc-rb-old", 7, "g-rb-old")
    new_after_rollback = system.raw_accept("proc-rb-new", 7, "g-rb-new")
    new_after_rollback_bp = system.raw_accept("proc-rb-new", 7, "g-rb-new")
    dual_accept = int(old_after_rollback is not None and new_after_rollback is not None)
    cancel_target = system.route_control_to_current(new_after_rollback["connectionId"])
    backpressure_target = system.route_control_to_current(new_after_rollback_bp["connectionId"])

    # 5. A failed registration requeues the same queue entry and accepts it
    #    twice; control events are routed by current pointer rather than owner.
    system.create_endpoint("ep-duplicate", "tenant-a", process_id="proc-dup", fd=7, generation_id="g-dup")
    system.inject_connection("ep-duplicate", "duplicate-queue-1")
    first, second = system.accept_and_requeue_on_registration_failure("proc-dup", 7, "ep-duplicate")

    system.grow_unbounded_state(10_000)

    pathologies = {
        "old_accept_after_stop": old_accepted_after_stop,
        "wrong_endpoint_after_fd_reuse": wrong_endpoint_accept,
        "cross_tenant_misaccept": cross_tenant_misaccept,
        "stale_close_kills_new_listener": int(stale_close_reference is not None and stale_close_reference["socketId"] == "sock-new-generation"),
        "listener_state_deleted_by_old_child": system.counts["listener_state_deletes"],
        "queued_connections_dropped": deleted_queued,
        "rollback_dual_generation_accept": dual_accept,
        "control_misrouted_to_non_owner": system.counts["control_misrouted"],
        "duplicate_queue_accept": system.counts["duplicate_accepts"],
        "unbounded_memory_records": len(system.unbounded_records),
    }
    expected = {
        "old_accept_after_stop": 2,
        "wrong_endpoint_after_fd_reuse": 1,
        "cross_tenant_misaccept": 1,
        "stale_close_kills_new_listener": 1,
        "listener_state_deleted_by_old_child": 1,
        "queued_connections_dropped": 2,
        "rollback_dual_generation_accept": 1,
        "control_misrouted_to_non_owner": 2,
        "duplicate_queue_accept": 1,
        "unbounded_memory_records": 10_000,
    }
    reproduced = all(pathologies[name] >= minimum for name, minimum in expected.items())
    return {
        "system": "legacy-raw-fd-and-pointer-rollback",
        "passed": reproduced,
        "reproducedPathologies": pathologies,
        "expectedMinimum": expected,
        "counts": dict(system.counts),
        "summary": "Legacy sequence reproduces the task's unsafe failure chain.",
    }
