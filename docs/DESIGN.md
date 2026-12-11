# Listener FD Ownership Generation Protocol

This document describes the safe listener handoff protocol implemented by
`socket_activation_fd_ownership`. The executable Python package is a
deterministic reference model and acceptance oracle; `os_lab.py` additionally
checks the relevant Linux socket and `SCM_RIGHTS` semantics on the host.

## 1. Threat model and failure chain

The incident combines four identity and lifecycle mistakes:

1. A listening socket is shared by the launcher, an old process group and a
   recovery instance. All holders can call `accept()` on the same completed
   accept queue.
2. A stop signal only changes application flags. Old acceptor children can
   still dequeue connections before their inherited listener descriptors are
   closed.
3. A raw integer FD number is treated as socket identity. After `close()`, the
   number can be reused by a control channel or a new listener, so a stale
   handle resolves to the wrong endpoint or closes a newer generation's FD.
4. Rollback changes only a current-pointer. The failed generation and the
   recovered previous-good generation continue to accept, while cleanup from
   an old child removes registry state owned by the new generation.

The required invariant is therefore:

> For each stable listener endpoint, exactly one monotonic generation owns the
> active accept lease at any linearization point. Every descriptor and control
> event is bound to a stable socket identity, FD epoch and generation. Each
> queued connection is dequeued and registered exactly once; every accepted
> connection has one actual owner process that handles backpressure and
> cancellation until its terminal state.

## 2. Identity layers

### Stable endpoint

`EndpointIdentity` is the logical service endpoint, for example
`listener:payments:8443`, with a fixed tenant and listen address. Port or FD
number reuse never creates a new endpoint identity.

### Physical listening socket

`SocketRecord` has a stable `socket_id` and a kernel identity token. On Linux
the real lab uses `os.fstat(fd).st_ino`; a duplicated or `SCM_RIGHTS`-passed FD
refers to the same socket inode even when its local FD number changes.

### Descriptor handle

Every untrusted handle is represented as:

```text
HandleRef(namespace, process_id, fd, fd_epoch, socket_id, endpoint_id, generation_id)
```

The descriptor table maintains the active `(process_id, fd)` slot and a
monotonic `fd_epoch`. Closing a binding removes the active slot; reopening the
same integer increments the epoch. Resolution requires all of:

- active slot exists;
- `fd_epoch` matches;
- `socket_id` matches the current binding;
- `endpoint_id` matches;
- generation matches when the handle carries one;
- binding is not revoked.

A stale `close()` is rejected before touching the current FD slot. This is the
model-level equivalent of never calling `close(saved_fd)` on a number that may
have been reused. In production, prefer closing a wrapped FD object/capability
or verifying `fstat` identity immediately before close.

## 3. Generation state machine

For each endpoint, generation sequence numbers are monotonic. A rollback does
not resurrect an old fence ID: it creates a new `ROLLBACK` generation whose
configuration snapshot has the same content digest as the last known good
snapshot and records `restored_from_generation_id`.

States:

```text
PREPARED -> ACTIVE -> DRAINING/FENCED -> FAILED/ROLLED_BACK -> RETIRED
PREPARED -> ABORTED
```

Only an `ACTIVE` generation whose ID equals `endpoint_current[endpoint]` and
whose acceptor has an active `AcceptLease` may call the safe accept path.

The registry is centralized in `ListenerOwnershipCoordinator` and protected by a
re-entrant lock. State transitions, queue pop, connection registration and
lease changes are linearized inside that lock.

## 4. Forward hot replacement ordering

The canonical cutover uses this order:

1. Register G2 as `PREPARED` with a complete `ConfigSnapshot` and pre-open fresh
   descriptor references to the same canonical listening socket for the new
   acceptor processes. Prepared handles have no accept lease.
2. Revoke all G1 accept leases, mark G1 `DRAINING`, and enqueue fence/stop
   controls to every old acceptor.
3. Old acceptors stop their non-blocking poll loops and close every listener
   descriptor reference they own. The coordinator removes the bindings and
   leases. Existing accepted connections are not affected because they are
   separate connected sockets.
4. Commit G2 atomically: G2 becomes `ACTIVE`, `endpoint_current` switches, and
   only G2 acceptor leases are installed.
5. G2 drains the FIFO completed-accept queue. Connections already in the
   queue are accepted under G2 and retain the endpoint's fixed tenant binding.

Closing all old listener references before installing the new accept lease makes
the exclusion stronger than an application flag: a correct old process cannot
accept even if its stop handler is delayed, because its descriptor reference is
closed or revoked. The supervisor retains the canonical socket anchor; passing
duplicate references does not close the underlying listener when one generation
releases its copy.

## 5. Rollback ordering

When G2 fails its readiness/health check:

1. The coordinator records the fault time and keeps the last-good G1 snapshot.
2. A recovery generation G3 is prepared with a new monotonic ID and a snapshot
   copied from G1; its content digest must equal G1's digest.
3. G3 acceptor processes and listener references are prepared but have no lease.
4. The rollback transaction revokes G2 leases, fences G2, closes G2 listener
   references and marks G2 `FAILED`.
5. G3 is committed as the sole `ACTIVE` generation and receives all accept
   leases. The rollback restart record stores `recovery_ms` and enforces the
   2,000 ms deadline in the model.

Live connections accepted by G2 are not moved to G3. They remain owned by G2
processes and continue to receive backpressure/cancellation through their owner
mailboxes until completion, cancellation or explicit owner-loss reaping. This
prevents two generations from concurrently controlling the same connection.

If replacement fails before commit, `abort_replacement()` closes the prepared
G2 listener references and leaves G1 active with its original leases.

## 6. Accept queue and connection ownership

`PendingConnection` represents an entry in the kernel completed accept queue.
It carries a stable queue/connection ID, endpoint, tenant, arrival time and a
connection socket identity. `arrive_connection()` enforces the per-endpoint
queue entry and byte caps.

`accept_connection()`:

1. resolves and authenticates the descriptor handle;
2. verifies listening-socket kind, current generation and active lease;
3. pops the FIFO queue entry;
4. creates and stores `AcceptedConnection` in the bounded connection map;
5. attaches the connection to the owner process's ID list;
6. records the acceptance event.

If connection-map capacity reservation fails after a pop, the pending item is
returned to the front of the queue. Thus a queued connection is neither
duplicated nor silently lost. `audit()` checks duplicate pending IDs and
endpoint/tenant consistency.

Each `AcceptedConnection` stores:

```text
connection_id, endpoint_id, tenant_id,
accepted_generation_id, owner_process_id, listener_handle_id,
connection_socket_id, state, request_ids,
backpressure_count, cancel_count, terminal_reason
```

`apply_backpressure()` and `request_cancel()` verify an optional expected
generation and enqueue `ControlEvent` in the owner process inbox. Processing an
inbox verifies that the event's connection is still owned by that process. A
stale generation cannot redirect a G2 connection's cancellation to G3.

## 7. Process exit and cleanup

`process_exit(pid)` is the only safe process teardown path in the model. It:

- marks the process exited;
- releases that process's active descriptor bindings and decrements socket
  reference counts;
- removes listener handle IDs from generation/process records;
- terminates or reaps still-active owned connections as `OWNER_LOST` with an
  explicit reason and cancels their requests;
- records an event and security finding for unexpected owner loss.

It never removes the endpoint registry or canonical listener state. The unsafe
`delete_listener_state()` path always rejects a stale or current-generation
cleanup request while an endpoint is active. In production, the supervisor
should own the endpoint registry and use process supervision, bounded drain
deadlines and connection FD handoff only when a connection must survive a
worker restart. A crashed process's non-inherited connected FDs are closed by
the kernel; clients must receive an explicit reset/error and the connection
must be counted as owner loss rather than omitted from metrics.

## 8. Bounded memory

`MemoryLimits` enforces both entry counts and estimated byte costs for:

- listener endpoints and sockets;
- descriptor bindings and processes;
- generations and restart states;
- per-endpoint pending accept queues;
- accepted connections;
- waiting requests;
- per-process control inboxes;
- control/event/security diagnostic rings.

`BoundedMap` and `BoundedQueue` fail closed with `CapacityExceeded` instead of
silently evicting protocol state. `BoundedRing` is the only lossy structure and
records evictions. `memory_report()` and `StoreStats` expose current and peak
entries/bytes plus rejection/eviction counters. The byte estimator is an
explicit model accounting cost, not Python RSS.

## 9. SLO and acceptance

The deterministic SLO model uses fixed-seed latency samples and explicit
protocol overhead. The contract gates are exactly:

- recovery time `<= 2000 ms`;
- hardened/baseline connection-establishment throughput `>= 0.85`;
- P99 ratio `<= 1.10`.

For real deployment measurements, fill a JSON file with actual switch time,
message/connection counts, loss, RPS and P99, then run
`python3 -m socket_activation_fd_ownership check-slo --input real.json`.

The acceptance command runs four seeds, 25 canonical gates per seed, 32
randomized chaos cases and the legacy negative control. It writes a JSON report
and returns non-zero under `--strict` if any gate fails.

## 10. Production mapping

A real service should implement the same protocol with these kernel mechanisms:

- A supervisor/launcher creates and owns canonical `AF_INET`/`AF_UNIX`
  listening sockets and the stable endpoint registry.
- Pass listener references to generation acceptors with `SCM_RIGHTS` or
  controlled inheritance. Record `st_dev`/`st_ino` and a local FD epoch in
  addition to a signed/opaque generation capability.
- Use non-blocking accept loops with `poll`/`epoll` and a control pipe/eventfd
  so fence signals are processed without blocking in `accept()`.
- On cutover, revoke leases in the supervisor/state store first, signal old
  acceptors, and wait for their listener FD closes/acknowledgements before
  activating the new lease.
- Avoid multiple independently active generations using `SO_REUSEPORT` on the
  same endpoint. If `SO_REUSEPORT` is used, the kernel load-balances across
  sockets and generation fencing must be enforced at a supervisor/proxy layer;
  the simple canonical-socket handoff in this validator is safer for the
  stated exclusive cutover guarantee.
- Track every child/worker PID and inherited FD. Set close-on-exec where
  appropriate and explicitly close listener FDs in forked workers that should
  not accept.
- Keep accepted connections in a stable ID registry with owner PID/generation.
  Route cancel/backpressure through per-owner mailboxes or socket-control
  messages; do not use a global current-generation pointer.
- Apply bounded listen backlog, connection table, request queue and restart
  state; turn capacity pressure into TCP/HTTP backpressure or explicit failure.
- Measure real cutover/rollback time, connect RPS, P99 and memory/FD counts in
  a staged chaos run before enabling the protocol in production.

## 11. Scope

This repository is an offline executable protocol validator and regression
oracle. It does not replace kernel TCP behavior, systemd socket activation,
`SO_REUSEPORT` semantics, eBPF/sockmap behavior or real load testing. The
`os_lab` checks exercise actual local sockets and FD passing; the timeline,
latency and memory-byte numbers outside those checks are deterministic model
measurements.
