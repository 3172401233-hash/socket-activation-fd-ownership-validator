"""Small real-kernel checks for the FD ownership assumptions."""

from __future__ import annotations

import os
import select
import socket
import struct
from typing import Any


def socket_inode(fd: int) -> int:
    return os.fstat(fd).st_ino


def _check_fd_reuse() -> dict[str, Any]:
    old = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    old.bind(("127.0.0.1", 0))
    old.listen(1)
    old_fd = old.fileno()
    old_inode = socket_inode(old_fd)
    old.close()

    new = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    new.bind(("127.0.0.1", 0))
    new.listen(1)
    new_fd = new.fileno()
    new_inode = socket_inode(new_fd)
    try:
        reused_number = new_fd == old_fd
        distinct_identity = new_inode != old_inode
        return {
            "name": "fd-number-reuse-has-distinct-socket-identity",
            "passed": reused_number and distinct_identity,
            "oldFd": old_fd,
            "newFd": new_fd,
            "oldInode": old_inode,
            "newInode": new_inode,
            "reusedNumber": reused_number,
            "distinctIdentity": distinct_identity,
        }
    finally:
        new.close()


def _check_shared_accept_queue() -> dict[str, Any]:
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.bind(("127.0.0.1", 0))
    listener.listen(8)
    listener.setblocking(False)
    duplicate = listener.dup()
    client = socket.create_connection(listener.getsockname(), timeout=2)
    readable, _unused, _errors = select.select([listener], [], [], 2.0)
    if not readable:
        raise TimeoutError("listening socket did not become readable after connect")
    accepted_by_first = False
    second_would_block = False
    accepted: socket.socket | None = None
    try:
        accepted, _peer = listener.accept()
        accepted_by_first = True
        try:
            duplicate.accept()
        except BlockingIOError:
            second_would_block = True
        except OSError as exc:
            second_would_block = exc.errno in (socket.EAGAIN, socket.EWOULDBLOCK)
        return {
            "name": "shared-accept-queue-dequeues-one-connection-once",
            "passed": accepted_by_first and second_would_block,
            "acceptedByFirstReference": accepted_by_first,
            "secondReferenceWouldBlock": second_would_block,
        }
    finally:
        if accepted is not None:
            accepted.close()
        client.close()
        duplicate.close()
        listener.close()


def _check_dup_reference_close() -> dict[str, Any]:
    root = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    root.bind(("127.0.0.1", 0))
    root.listen(8)
    old_reference = root.dup()
    current_reference = root.dup()
    old_reference.close()
    current_reference.settimeout(2)
    client = socket.create_connection(root.getsockname(), timeout=2)
    accepted: socket.socket | None = None
    try:
        accepted, _peer = current_reference.accept()
        return {
            "name": "closing-one-dup-reference-keeps-canonical-listener",
            "passed": accepted is not None and root.getsockname()[1] > 0,
            "acceptedThroughCurrentReference": accepted is not None,
            "canonicalAddress": root.getsockname(),
        }
    finally:
        if accepted is not None:
            accepted.close()
        client.close()
        current_reference.close()
        root.close()


def _check_scm_rights_handoff() -> dict[str, Any]:
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.bind(("127.0.0.1", 0))
    listener.listen(8)
    listener_inode = socket_inode(listener.fileno())
    sender, receiver = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    received_listener: socket.socket | None = None
    client: socket.socket | None = None
    accepted: socket.socket | None = None
    try:
        sender.sendmsg(
            [b"h"],
            [(socket.SOL_SOCKET, socket.SCM_RIGHTS, struct.pack("i", listener.fileno()))],
        )
        message, ancdata, _flags, _address = receiver.recvmsg(4096, socket.CMSG_SPACE(4))
        received_fd: int | None = None
        for level, kind, data in ancdata:
            if level == socket.SOL_SOCKET and kind == socket.SCM_RIGHTS:
                received_fd = struct.unpack("i", data)[0]
        if received_fd is None:
            raise RuntimeError("no SCM_RIGHTS fd received")
        received_listener = socket.socket(fileno=received_fd)
        received_inode = socket_inode(received_fd)
        client = socket.create_connection(listener.getsockname(), timeout=2)
        received_listener.settimeout(2)
        accepted, _peer = received_listener.accept()
        return {
            "name": "scm-rights-fd-handoff-preserves-socket-identity",
            "passed": received_inode == listener_inode and accepted is not None,
            "listenerInode": listener_inode,
            "receivedInode": received_inode,
            "receivedFd": received_fd,
            "acceptedAfterHandoff": accepted is not None,
        }
    finally:
        if accepted is not None:
            accepted.close()
        if client is not None:
            client.close()
        if received_listener is not None:
            received_listener.close()
        receiver.close()
        sender.close()
        listener.close()


def run_os_socket_lab() -> dict[str, Any]:
    checks = [
        _check_fd_reuse(),
        _check_shared_accept_queue(),
        _check_dup_reference_close(),
        _check_scm_rights_handoff(),
    ]
    return {
        "system": "linux-real-socket-lab",
        "passed": all(check["passed"] for check in checks),
        "checkCount": len(checks),
        "checks": checks,
    }
