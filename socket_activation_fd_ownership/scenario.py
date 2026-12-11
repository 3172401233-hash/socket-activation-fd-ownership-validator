"""Deterministic canonical incident, chaos campaign and acceptance reports."""

from __future__ import annotations

import random
from typing import Any, Callable

from .coordinator import ListenerOwnershipCoordinator
from .errors import ListenerOwnershipError
from .legacy import run_legacy_incident
from .metrics import canonical_fingerprint, deterministic_slo_report
from .bounded import MemoryLimits
from .models import ConnectionState, GenerationState, ProcessRole, RestartMode, SocketRecord


PAY_ENDPOINT = "listener:payments:8443"
BILLING_ENDPOINT = "listener:billing:8444"


def gate(name: str, passed: bool, actual: Any = None, threshold: Any = None, **detail: Any) -> dict[str, Any]:
    result: dict[str, Any] = {"name": name, "pass": bool(passed), "actual": actual, "threshold": threshold}
    result.update(detail)
    return result


def attempt_call(function: Callable[..., Any], *args: Any, **kwargs: Any) -> dict[str, Any]:
    try:
        value = function(*args, **kwargs)
        return {"ok": True, "value": value}
    except ListenerOwnershipError as exc:
        return {"ok": False, "code": exc.code, "message": exc.message, "context": exc.context}


def attempt_accept(coordinator: ListenerOwnershipCoordinator, handle: Any, at_ms: int) -> dict[str, Any]:
    result = attempt_call(coordinator.accept_connection, handle, at_ms=at_ms)
    if result["ok"]:
        connection = result["value"]
        result["connectionId"] = connection.connection_id if connection else None
    return result


def handles_for_generation(coordinator: ListenerOwnershipCoordinator, generation_id: str) -> list[Any]:
    generation = coordinator.generations[generation_id]
    handles = []
    for handle_id in generation.listener_handle_ids:
        binding = coordinator.bindings.get(handle_id)
        if binding is not None:
            handles.append(binding.as_handle())
    return handles


def run_canonical_incident(seed: int = 7, slo_connections: int = 12_000) -> dict[str, Any]:
    """Run the full compressed hot-replace/rollback incident."""

    random.Random(seed)
    coordinator = ListenerOwnershipCoordinator(MemoryLimits())
    attack_checks: list[dict[str, Any]] = []

    coordinator.register_endpoint(
        PAY_ENDPOINT,
        service="payments",
        tenant_id="tenant-a",
        host="127.0.0.1",
        port=8443,
        backlog=256,
        at_ms=0,
    )
    coordinator.register_endpoint(
        BILLING_ENDPOINT,
        service="billing",
        tenant_id="tenant-b",
        host="127.0.0.1",
        port=8444,
        backlog=128,
        at_ms=0,
    )

    pay_old_acceptors = ["proc-pay-old-acceptor-1", "proc-pay-old-acceptor-2"]
    billing_acceptor = "proc-billing-acceptor-1"
    g1 = coordinator.bootstrap_initial_generation(
        PAY_ENDPOINT,
        pay_old_acceptors,
        routes=("pay-route-v1",),
        at_ms=0,
    )
    gb = coordinator.bootstrap_initial_generation(
        BILLING_ENDPOINT,
        [billing_acceptor],
        routes=("billing-route",),
        at_ms=0,
    )
    old_handles = handles_for_generation(coordinator, g1.generation_id)
    billing_handles = handles_for_generation(coordinator, gb.generation_id)

    # Baseline payments traffic, fully drained before replacement.
    baseline_ids: list[str] = []
    for index in range(32):
        at = 10 + index
        connection_id = f"pay-baseline-{index:03d}"
        coordinator.arrive_connection(PAY_ENDPOINT, connection_id=connection_id, at_ms=at)
        connection = coordinator.accept_connection(old_handles[index % 2], at_ms=at + 1)
        assert connection is not None
        coordinator.open_request(
            connection.connection_id,
            request_id=f"req-pay-baseline-{index:03d}",
            size_bytes=512 + (index % 17) * 64,
            at_ms=at + 2,
        )
        baseline_ids.append(connection.connection_id)
    for index, connection_id in enumerate(baseline_ids):
        coordinator.complete_connection(connection_id, reason="baseline complete", at_ms=80 + index)
    coordinator.process_all_inboxes(at_ms=95)

    # Unaffected billing endpoint keeps serving throughout the whole incident.
    billing_baseline_ids: list[str] = []
    for index in range(24):
        at = 12 + index
        connection_id = f"billing-baseline-{index:03d}"
        coordinator.arrive_connection(BILLING_ENDPOINT, connection_id=connection_id, at_ms=at)
        connection = coordinator.accept_connection(billing_handles[0], at_ms=at + 1)
        assert connection is not None
        coordinator.open_request(connection.connection_id, at_ms=at + 2, size_bytes=256)
        billing_baseline_ids.append(connection.connection_id)
    for index, connection_id in enumerate(billing_baseline_ids):
        coordinator.complete_connection(connection_id, at_ms=96 + index)

    # Prepare generation G2 and pass fresh descriptor references to new group.
    plan = coordinator.prepare_hot_replace(
        PAY_ENDPOINT,
        routes=("pay-route-v2", "pay-route-risk-control"),
        acceptor_count=2,
        at_ms=100,
        reason="deploy payments v2",
    )

    # G1 still owns two accepted connections that must drain under G1.
    old_live_ids = ["pay-old-live-1", "pay-old-live-2"]
    for index, (connection_id, handle) in enumerate(zip(old_live_ids, old_handles)):
        at = 132 + index * 4
        coordinator.arrive_connection(PAY_ENDPOINT, connection_id=connection_id, at_ms=at)
        connection = coordinator.accept_connection(handle, at_ms=at + 1)
        assert connection is not None
        coordinator.open_request(connection_id, request_id=f"req-{connection_id}", size_bytes=1024, at_ms=at + 2)

    coordinator.apply_backpressure(old_live_ids[0], reason="old owner slow consumer", at_ms=138)
    coordinator.process_inbox(pay_old_acceptors[0], at_ms=139)

    # The remaining completed-accept backlog is FIFO and will be drained by
    # the new generation only after the old leases and descriptors are revoked.
    cutover_queue_ids = [f"pay-cutover-queue-{index:02d}" for index in range(16)]
    for index, connection_id in enumerate(cutover_queue_ids):
        coordinator.arrive_connection(PAY_ENDPOINT, connection_id=connection_id, at_ms=140 + index)

    # Fence G1: revoke leases and notify the old process group.
    coordinator.start_cutover(plan, at_ms=142)
    rogue_after_fence = [attempt_accept(coordinator, handle, 143) for handle in old_handles]
    attack_checks.append(
        gate(
            "old_accept_after_fence_rejected",
            all(not item["ok"] and item["code"] == "STALE_GENERATION" for item in rogue_after_fence),
            actual=[item["code"] for item in rogue_after_fence],
        )
    )
    delete_old_during_cutover = attempt_call(
        coordinator.delete_listener_state,
        PAY_ENDPOINT,
        generation_id=g1.generation_id,
        process_id=pay_old_acceptors[0],
        at_ms=143,
    )
    attack_checks.append(
        gate(
            "old_delete_listener_after_fence_rejected",
            not delete_old_during_cutover["ok"],
            actual=delete_old_during_cutover.get("code"),
        )
    )

    # Old listener references are closed before G2 is allowed to accept.
    coordinator.close_generation_listeners(g1.generation_id, at_ms=145)
    coordinator.process_all_inboxes(at_ms=146)

    # FD 7 is immediately reused by a control-channel socket in old process 1.
    control_socket_id = "sock-control-reuse-old-1"
    coordinator.sockets.put(
        control_socket_id,
        SocketRecord(
            socket_id=control_socket_id,
            endpoint_id=PAY_ENDPOINT,
            kind="control",
            created_at_ms=145,
            inode_token="inode-control-reuse",
            open_reference_count=1,
        )
    )
    control_binding = coordinator.open_descriptor(
        process_id=pay_old_acceptors[0],
        fd=7,
        socket_id=control_socket_id,
        endpoint_id=PAY_ENDPOINT,
        generation_id=None,
        role=ProcessRole.CONTROL,
        at_ms=146,
    )
    stale_resolve = attempt_call(coordinator.resolve_handle, old_handles[0])
    stale_close_result = coordinator.safe_close_handle(old_handles[0], at_ms=147)
    control_resolved = coordinator.resolve_handle(control_binding.as_handle())
    attack_checks.append(
        gate(
            "reused_fd_stale_epoch_cannot_resolve",
            not stale_resolve["ok"] and stale_resolve.get("code") == "STALE_DESCRIPTOR_EPOCH",
            actual=stale_resolve.get("code"),
        )
    )
    attack_checks.append(
        gate(
            "stale_close_does_not_close_reused_control_fd",
            stale_close_result == (False, "STALE_DESCRIPTOR_EPOCH")
            and coordinator.bindings.get(control_binding.handle_id) is not None
            and coordinator.fd_slots[pay_old_acceptors[0]][7].handle_id == control_binding.handle_id,
            actual={"staleClose": stale_close_result, "controlStillOpen": coordinator.bindings.get(control_binding.handle_id) is not None},
        )
    )

    # Atomic commit: G2 is the unique accepting generation.
    g2 = coordinator.commit_replacement(plan, at_ms=150)
    new_handles = handles_for_generation(coordinator, g2.generation_id)

    cutover_accepted: list[Any] = []
    for index, connection_id in enumerate(cutover_queue_ids):
        connection = coordinator.accept_connection(new_handles[index % len(new_handles)], at_ms=151)
        assert connection is not None and connection.connection_id == connection_id
        cutover_accepted.append(connection)

    post_cutover_stale_accepts = [attempt_accept(coordinator, handle, 155) for handle in old_handles]
    post_cutover_stale_closes = [coordinator.safe_close_handle(handle, at_ms=156) for handle in old_handles]
    delete_old_after_cutover = attempt_call(
        coordinator.delete_listener_state,
        PAY_ENDPOINT,
        generation_id=g1.generation_id,
        process_id=pay_old_acceptors[1],
        at_ms=157,
    )
    attack_checks.append(
        gate(
            "old_generation_cannot_accept_after_g2_active",
            all(not item["ok"] for item in post_cutover_stale_accepts),
            actual=[item["code"] for item in post_cutover_stale_accepts],
        )
    )
    attack_checks.append(
        gate(
            "old_generation_cannot_close_current_descriptor",
            all(closed is False for closed, _code in post_cutover_stale_closes),
            actual=post_cutover_stale_closes,
        )
    )
    attack_checks.append(
        gate(
            "old_child_cleanup_cannot_delete_g2_state",
            not delete_old_after_cutover["ok"],
            actual=delete_old_after_cutover.get("code"),
        )
    )

    # G2 owns live connections and its backpressure/cancel must route to it.
    g2_backpressure_id = "pay-g2-live-backpressure"
    g2_cancel_id = "pay-g2-live-cancel"
    coordinator.arrive_connection(PAY_ENDPOINT, connection_id=g2_backpressure_id, at_ms=204)
    g2_bp_conn = coordinator.accept_connection(new_handles[0], at_ms=205)
    assert g2_bp_conn is not None
    coordinator.open_request(g2_backpressure_id, request_id="req-g2-backpressure", size_bytes=2048, at_ms=206)
    coordinator.apply_backpressure(g2_backpressure_id, reason="downstream queue full", at_ms=208)

    coordinator.arrive_connection(PAY_ENDPOINT, connection_id=g2_cancel_id, at_ms=206)
    g2_cancel_conn = coordinator.accept_connection(new_handles[1], at_ms=207)
    assert g2_cancel_conn is not None
    coordinator.open_request(g2_cancel_id, request_id="req-g2-cancel", size_bytes=128, at_ms=208)
    coordinator.request_cancel(g2_cancel_id, reason="tenant client timeout", at_ms=209)

    # G1's remaining live connection is canceled by its actual old owner.
    coordinator.request_cancel(old_live_ids[0], reason="old generation drain deadline", at_ms=180)
    coordinator.process_inbox(pay_old_acceptors[0], at_ms=181)
    coordinator.request_cancel(old_live_ids[1], reason="old generation drain deadline", at_ms=178)
    coordinator.process_inbox(pay_old_acceptors[1], at_ms=179)

    # G2 health fails. Rollback prepares a new monotonic recovery generation
    # carrying the complete G1 configuration digest, not a pointer resurrection.
    coordinator.record_health_failure(PAY_ENDPOINT, reason="new readiness probe returned 500", at_ms=210)
    rollback = coordinator.prepare_rollback(
        PAY_ENDPOINT,
        reason="G2 readiness failed after cutover",
        fault_at_ms=210,
        acceptor_count=2,
    )
    rollback_queue_ids = [f"pay-rollback-queue-{index:02d}" for index in range(12)]
    for index, connection_id in enumerate(rollback_queue_ids):
        coordinator.arrive_connection(PAY_ENDPOINT, connection_id=connection_id, at_ms=225 + index)

    g3 = coordinator.execute_rollback(rollback, at_ms=250)
    recovery_handles = handles_for_generation(coordinator, g3.generation_id)

    g2_accept_after_rollback = attempt_accept(coordinator, new_handles[0], 251)
    g1_accept_after_rollback = attempt_accept(coordinator, old_handles[1], 251)
    attack_checks.append(
        gate(
            "both_previous_generations_denied_after_rollback",
            not g2_accept_after_rollback["ok"] and not g1_accept_after_rollback["ok"],
            actual={"g2": g2_accept_after_rollback.get("code"), "g1": g1_accept_after_rollback.get("code")},
        )
    )

    rollback_accepted: list[Any] = []
    for index, connection_id in enumerate(rollback_queue_ids):
        connection = coordinator.accept_connection(recovery_handles[index % len(recovery_handles)], at_ms=252)
        assert connection is not None and connection.connection_id == connection_id
        rollback_accepted.append(connection)

    wrong_owner_backpressure = attempt_call(
        coordinator.apply_backpressure,
        g2_backpressure_id,
        expected_generation_id=g3.generation_id,
        at_ms=255,
    )
    attack_checks.append(
        gate(
            "rollback_does_not_move_g2_connection_control_to_g3",
            not wrong_owner_backpressure["ok"]
            and wrong_owner_backpressure.get("code") == "OWNER_MISMATCH",
            actual=wrong_owner_backpressure.get("code"),
        )
    )

    new_process_0 = plan.new_acceptor_process_ids[0]
    new_process_1 = plan.new_acceptor_process_ids[1]
    processed_new_0 = coordinator.process_inbox(new_process_0, at_ms=260)
    processed_new_1 = coordinator.process_inbox(new_process_1, at_ms=260)
    coordinator.process_all_inboxes(at_ms=261)

    g2_bp_connection = coordinator._get_connection(g2_backpressure_id)
    g2_cancel_connection = coordinator._get_connection(g2_cancel_id)
    attack_checks.append(
        gate(
            "g2_backpressure_handled_by_g2_owner",
            g2_bp_connection.backpressure_count == 1
            and g2_bp_connection.owner_process_id == new_process_0
            and g2_bp_connection.accepted_generation_id == g2.generation_id
            and any(event.result == "backpressure-handled-by-owner" for event in processed_new_0),
            actual={"state": g2_bp_connection.state.value, "owner": g2_bp_connection.owner_process_id},
        )
    )
    attack_checks.append(
        gate(
            "g2_cancel_handled_by_g2_owner",
            g2_cancel_connection.state == ConnectionState.CANCELED
            and g2_cancel_connection.owner_process_id == new_process_1
            and any(event.result == "cancel-handled-by-owner" for event in processed_new_1),
            actual={"state": g2_cancel_connection.state.value, "owner": g2_cancel_connection.owner_process_id},
        )
    )

    # Drain ordinary G2 cutover connections before the failed acceptor exits.
    for connection in cutover_accepted:
        coordinator.complete_connection(connection.connection_id, reason="G2 drain complete", at_ms=265)

    # A failed G2 worker exits while its one undrained connection remains.
    # The supervisor explicitly reaps it; it must not delete G3 listener state.
    coordinator.process_exit(new_process_0, at_ms=270, reason="failed generation worker crash")
    coordinator.process_exit(pay_old_acceptors[1], at_ms=280, reason="old process group reaped")
    delete_after_process_exit = attempt_call(
        coordinator.delete_listener_state,
        PAY_ENDPOINT,
        generation_id=g1.generation_id,
        process_id=pay_old_acceptors[1],
        at_ms=280,
    )
    attack_checks.append(
        gate(
            "old_child_exit_cannot_delete_recovery_listener",
            not delete_after_process_exit["ok"]
            and PAY_ENDPOINT in coordinator.endpoints
            and coordinator.endpoint_current[PAY_ENDPOINT] == g3.generation_id,
            actual=delete_after_process_exit.get("code"),
        )
    )

    after_exit_id = "pay-after-old-child-exit"
    coordinator.arrive_connection(PAY_ENDPOINT, connection_id=after_exit_id, at_ms=281)
    after_exit_connection = coordinator.accept_connection(recovery_handles[0], at_ms=281)
    assert after_exit_connection is not None

    # Unaffected billing traffic continues after both pay replacement and rollback.
    billing_after_ids: list[str] = []
    for index in range(12):
        connection_id = f"billing-after-rollback-{index:02d}"
        coordinator.arrive_connection(BILLING_ENDPOINT, connection_id=connection_id, at_ms=290 + index)
        connection = coordinator.accept_connection(billing_handles[0], at_ms=291 + index)
        assert connection is not None
        billing_after_ids.append(connection.connection_id)
    for index, connection_id in enumerate(billing_after_ids):
        coordinator.complete_connection(connection_id, at_ms=310 + index)

    for index, connection in enumerate(rollback_accepted):
        coordinator.complete_connection(connection.connection_id, reason="G3 recovery service complete", at_ms=400 + index)
    coordinator.complete_connection(after_exit_id, reason="G3 after process exit", at_ms=420)
    coordinator.process_all_inboxes(at_ms=1_000)

    violations = coordinator.audit()
    memory = coordinator.memory_report().to_dict()
    all_memory_within = all(store["withinLimits"] for store in memory["stores"])
    arrivals = coordinator.counters["connections_arrived"]
    accepted = coordinator.counters["connections_accepted"]
    queued_remaining = sum(len(queue) for queue in coordinator.pending_queues.values())
    connection_ids = [connection.connection_id for connection in coordinator.connections.values()]
    unique_connections = len(connection_ids) == len(set(connection_ids))
    pay_g3_count = sum(
        1
        for connection in coordinator.connections.values()
        if connection.endpoint_id == PAY_ENDPOINT and connection.accepted_generation_id == g3.generation_id
    )
    pay_old_after_cutover = sum(
        1
        for connection in coordinator.connections.values()
        if connection.endpoint_id == PAY_ENDPOINT
        and connection.accepted_generation_id == g1.generation_id
        and connection.accepted_at_ms >= 142
    )
    pay_g2_after_rollback = sum(
        1
        for connection in coordinator.connections.values()
        if connection.endpoint_id == PAY_ENDPOINT
        and connection.accepted_generation_id == g2.generation_id
        and connection.accepted_at_ms >= 250
    )
    billing_current_unchanged = (
        coordinator.generations[coordinator.endpoint_current[BILLING_ENDPOINT]].generation_id == gb.generation_id
        and coordinator.generations[gb.generation_id].state == GenerationState.ACTIVE
    )
    tenant_boundary_ok = all(
        connection.tenant_id == coordinator.endpoints[connection.endpoint_id].tenant_id
        for connection in coordinator.connections.values()
    )

    slo = deterministic_slo_report(
        seed=seed,
        connections=slo_connections,
        recovery_ms=int(rollback.restart.recovery_ms or 0),
        cutover_ms=int(g2.activated_at_ms or 0) - plan.prepared_at_ms,
        barrier_ms=16.0,
    )
    legacy = run_legacy_incident()

    gates = list(attack_checks) + [
        gate("audit_has_zero_structural_violations", not violations, actual=[item.to_dict() for item in violations]),
        gate("exactly_one_active_pay_generation", coordinator.endpoint_current[PAY_ENDPOINT] == g3.generation_id),
        gate("rollback_recovery_within_2000ms", int(rollback.restart.recovery_ms or 999_999) <= 2_000,
             actual=rollback.restart.recovery_ms, threshold=2_000),
        gate("rollback_restores_complete_last_good_digest",
             g3.snapshot.content_digest == g1.snapshot.content_digest,
             actual=g3.snapshot.content_digest, threshold=g1.snapshot.content_digest),
        gate("no_old_generation_accept_after_cutover", pay_old_after_cutover == 0, actual=pay_old_after_cutover),
        gate("no_failed_g2_accept_after_rollback", pay_g2_after_rollback == 0, actual=pay_g2_after_rollback),
        gate("recovery_generation_accepted_all_new_queue", pay_g3_count == 13, actual=pay_g3_count, threshold=13),
        gate("every_arrived_connection_accepted_once",
             arrivals == accepted and queued_remaining == 0 and unique_connections,
             actual={"arrived": arrivals, "accepted": accepted, "queuedRemaining": queued_remaining, "unique": unique_connections}),
        gate("tenant_boundary_preserved", tenant_boundary_ok),
        gate("unaffected_billing_listener_available", billing_current_unchanged),
        gate("all_memory_stores_within_hard_limits", all_memory_within, actual=memory),
        gate("slo_recovery_throughput_p99", slo["passed"], actual=slo["gates"], slo=slo),
        gate("legacy_negative_control_reproduces_faults", legacy["passed"], actual=legacy["reproducedPathologies"]),
    ]
    passed = all(item["pass"] for item in gates)
    report = {
        "status": "PASS" if passed else "FAIL",
        "passed": passed,
        "seed": seed,
        "scenario": "canonical-listener-fd-ownership-incident",
        "timeline": {
            "initialGeneration": g1.generation_id,
            "forwardGeneration": g2.generation_id,
            "rollbackRecoveryGeneration": g3.generation_id,
            "cutoverMs": int(g2.activated_at_ms or 0) - plan.prepared_at_ms,
            "rollbackRecoveryMs": rollback.restart.recovery_ms,
            "faultAtMs": 210,
            "rollbackCommittedAtMs": 250,
        },
        "counts": dict(coordinator.counters),
        "connectionCounts": {
            "arrived": arrivals,
            "accepted": accepted,
            "queuedRemaining": queued_remaining,
            "payRecoveryGeneration": pay_g3_count,
            "payOldAfterCutover": pay_old_after_cutover,
            "payG2AfterRollback": pay_g2_after_rollback,
        },
        "attackChecks": attack_checks,
        "gates": gates,
        "slo": slo,
        "memory": memory,
        "legacy": legacy,
        "auditViolations": [item.to_dict() for item in violations],
    }
    report["fingerprint"] = canonical_fingerprint(
        {
            "seed": seed,
            "timeline": report["timeline"],
            "connectionCounts": report["connectionCounts"],
            "gateNames": [(item["name"], item["pass"]) for item in gates],
            "sloFingerprint": slo["fingerprint"],
        }
    )
    return report


def run_chaos_case(seed: int, case_index: int) -> dict[str, Any]:
    rng = random.Random((seed * 1_000_003 + case_index * 97) & 0xFFFFFFFF)
    coordinator = ListenerOwnershipCoordinator(MemoryLimits())
    endpoint_a = "ep-chaos-a"
    endpoint_b = "ep-chaos-b"
    coordinator.register_endpoint(endpoint_a, "service-a", "tenant-a", at_ms=0)
    coordinator.register_endpoint(endpoint_b, "service-b", "tenant-b", at_ms=0)
    generation_a = coordinator.bootstrap_initial_generation(
        endpoint_a, ["chaos-a-acceptor-1", "chaos-a-acceptor-2"], at_ms=0
    )
    coordinator.bootstrap_initial_generation(endpoint_b, ["chaos-b-acceptor-1"], at_ms=0)
    handles_a = handles_for_generation(coordinator, generation_a.generation_id)
    handles_b = handles_for_generation(coordinator, coordinator.endpoint_current[endpoint_b])
    active_connections: list[str] = []
    stale_handles: list[Any] = []
    expected_rejections = 0
    at_ms = 100

    for step in range(36):
        at_ms += rng.randint(1, 8)
        action = rng.randrange(8)
        if action in (0, 1, 2):
            endpoint_id = endpoint_a if rng.random() < 0.72 else endpoint_b
            handles = handles_a if endpoint_id == endpoint_a else handles_b
            for offset in range(rng.randint(1, 4)):
                connection_id = f"chaos-{seed}-{case_index}-{step}-{offset}"
                try:
                    coordinator.arrive_connection(endpoint_id, connection_id=connection_id, at_ms=at_ms + offset)
                    connection = coordinator.accept_connection(handles[rng.randrange(len(handles))], at_ms=at_ms + offset)
                    if connection is not None:
                        active_connections.append(connection.connection_id)
                        if rng.random() < 0.5:
                            coordinator.open_request(connection.connection_id, at_ms=at_ms)
                except ListenerOwnershipError:
                    expected_rejections += 1
        elif action == 3 and active_connections:
            connection_id = rng.choice(active_connections)
            connection = coordinator.connections.get(connection_id)
            if connection is None:
                continue
            try:
                if rng.random() < 0.5:
                    coordinator.apply_backpressure(connection_id, at_ms=at_ms)
                else:
                    coordinator.request_cancel(connection_id, at_ms=at_ms)
                coordinator.process_inbox(connection.owner_process_id, at_ms=at_ms + 1)
                if connection.state == ConnectionState.CANCELED:
                    active_connections.remove(connection_id)
            except ListenerOwnershipError:
                expected_rejections += 1
        elif action == 4 and active_connections:
            connection_id = rng.choice(active_connections)
            coordinator.complete_connection(connection_id, at_ms=at_ms)
            active_connections.remove(connection_id)
        elif action == 5:
            try:
                plan = coordinator.prepare_hot_replace(
                    endpoint_a,
                    routes=(f"chaos-route-{step}",),
                    acceptor_count=rng.choice((1, 2)),
                    at_ms=at_ms,
                )
                old_handles = list(handles_a)
                coordinator.start_cutover(plan, at_ms=at_ms + 1)
                for handle in old_handles:
                    result = attempt_accept(coordinator, handle, at_ms + 2)
                    if not result["ok"]:
                        expected_rejections += 1
                coordinator.close_generation_listeners(plan.old_generation_id or "", at_ms=at_ms + 3)
                generation_a = coordinator.commit_replacement(plan, at_ms=at_ms + 4)
                handles_a = handles_for_generation(coordinator, generation_a.generation_id)
                stale_handles.extend(old_handles)
            except ListenerOwnershipError:
                expected_rejections += 1
        elif action == 6 and generation_a.kind == RestartMode.HOT_REPLACE:
            try:
                coordinator.record_health_failure(endpoint_a, reason="chaos failure", at_ms=at_ms)
                rollback = coordinator.prepare_rollback(
                    endpoint_a,
                    reason="chaos rollback",
                    fault_at_ms=at_ms,
                    acceptor_count=rng.choice((1, 2)),
                )
                stale_handles.extend(list(handles_a))
                recovery = coordinator.execute_rollback(rollback, at_ms=at_ms + 5)
                generation_a = recovery
                handles_a = handles_for_generation(coordinator, recovery.generation_id)
            except ListenerOwnershipError:
                expected_rejections += 1
        elif action == 7 and stale_handles:
            handle = rng.choice(stale_handles)
            result = attempt_accept(coordinator, handle, at_ms)
            if not result["ok"]:
                expected_rejections += 1
            _closed, code = coordinator.safe_close_handle(handle, at_ms=at_ms + 1)
            if code is not None:
                expected_rejections += 1

    for connection_id in list(active_connections):
        connection = coordinator.connections.get(connection_id)
        if connection is not None and connection.state not in (
            ConnectionState.COMPLETED,
            ConnectionState.CANCELED,
            ConnectionState.OWNER_LOST,
        ):
            coordinator.complete_connection(connection_id, at_ms=at_ms + 10)
    coordinator.process_all_inboxes(at_ms=at_ms + 11)
    violations = coordinator.audit()
    queued_remaining = sum(len(queue) for queue in coordinator.pending_queues.values())
    passed = not violations and queued_remaining == 0
    return {
        "seed": seed,
        "case": case_index,
        "passed": passed,
        "steps": 36,
        "arrived": coordinator.counters["connections_arrived"],
        "accepted": coordinator.counters["connections_accepted"],
        "expectedRejections": expected_rejections,
        "queuedRemaining": queued_remaining,
        "violations": [finding.to_dict() for finding in violations],
        "memoryWithinLimits": all(store["withinLimits"] for store in coordinator.memory_report().to_dict()["stores"]),
    }

def run_chaos_campaign(
    seeds: tuple[int, ...] | list[int] = (7, 42, 101, 20261210),
    cases_per_seed: int = 8,
) -> dict[str, Any]:
    cases: list[dict[str, Any]] = []
    for seed in seeds:
        for case_index in range(cases_per_seed):
            cases.append(run_chaos_case(seed, case_index))
    total_violations = sum(len(case["violations"]) for case in cases)
    passed = all(case["passed"] and case["memoryWithinLimits"] for case in cases)
    return {
        "passed": passed,
        "seeds": list(seeds),
        "casesPerSeed": cases_per_seed,
        "totalCases": len(cases),
        "totalViolations": total_violations,
        "totalExpectedRejections": sum(case["expectedRejections"] for case in cases),
        "cases": cases,
        "fingerprint": canonical_fingerprint(
            {
                "seeds": list(seeds),
                "casesPerSeed": cases_per_seed,
                "cases": [(case["seed"], case["case"], case["passed"], case["arrived"], case["accepted"]) for case in cases],
            }
        ),
    }


def run_acceptance(
    output_path: str | None = None,
    *,
    seeds: tuple[int, ...] | list[int] = (7, 42, 101, 20261210),
    chaos_cases: int = 8,
    connections: int = 12_000,
    strict: bool = False,
) -> dict[str, Any]:
    canonical_reports = [run_canonical_incident(seed=seed, slo_connections=connections) for seed in seeds]
    chaos = run_chaos_campaign(seeds=seeds, cases_per_seed=chaos_cases)
    legacy = run_legacy_incident()

    total_gates = sum(len(report["gates"]) for report in canonical_reports)
    passed_gates = sum(sum(1 for item in report["gates"] if item["pass"]) for report in canonical_reports)
    canonical_passed = all(report["passed"] for report in canonical_reports)
    overall_passed = canonical_passed and chaos["passed"] and legacy["passed"]
    report = {
        "status": "PASS" if overall_passed else "FAIL",
        "passed": overall_passed,
        "strict": strict,
        "seeds": list(seeds),
        "connectionModelCount": connections,
        "gateSummary": {
            "total": total_gates,
            "passed": passed_gates,
            "failed": total_gates - passed_gates,
            "canonicalAllPassed": canonical_passed,
            "chaosCases": chaos["totalCases"],
            "chaosViolations": chaos["totalViolations"],
            "chaosPassed": chaos["passed"],
            "legacyPassed": legacy["passed"],
        },
        "canonicalReports": canonical_reports,
        "chaosCampaign": chaos,
        "legacy": legacy,
        "fingerprint": canonical_fingerprint(
            {
                "seeds": list(seeds),
                "gateSummary": {
                    "total": total_gates,
                    "passed": passed_gates,
                    "chaos": chaos["totalCases"],
                    "chaosViolations": chaos["totalViolations"],
                    "legacy": legacy["passed"],
                },
                "canonicalFingerprints": [report["fingerprint"] for report in canonical_reports],
                "chaosFingerprint": chaos["fingerprint"],
            }
        ),
    }
    if output_path is not None:
        import json
        from pathlib import Path

        path = Path(output_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(report, indent=2, ensure_ascii=False, sort_keys=False) + "\n", encoding="utf-8")
    return report


def run_demo(seed: int = 7, output_path: str | None = None) -> dict[str, Any]:
    report = run_canonical_incident(seed=seed)
    if output_path is not None:
        import json
        from pathlib import Path

        path = Path(output_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return report
