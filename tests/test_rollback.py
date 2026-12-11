import unittest

from socket_activation_fd_ownership.bounded import MemoryLimits
from socket_activation_fd_ownership.coordinator import ListenerOwnershipCoordinator
from socket_activation_fd_ownership.errors import (
    ListenerOwnershipError,
    OwnerMismatchError,
    RollbackError,
)
from socket_activation_fd_ownership.models import ConnectionState
from socket_activation_fd_ownership.scenario import handles_for_generation


class RollbackTransactionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.c = ListenerOwnershipCoordinator()
        self.c.register_endpoint("ep-rb", "pay", "tenant-a", at_ms=0)
        self.g1 = self.c.bootstrap_initial_generation("ep-rb", ["old-1"], routes=("v1",), at_ms=0)
        self.old_handle = handles_for_generation(self.c, self.g1.generation_id)[0]
        self.plan = self.c.prepare_hot_replace("ep-rb", routes=("v2",), acceptor_count=1, at_ms=100)
        self.c.start_cutover(self.plan, at_ms=142)
        self.c.close_generation_listeners(self.g1.generation_id, at_ms=145)
        self.g2 = self.c.commit_replacement(self.plan, at_ms=150)
        self.new_handle = handles_for_generation(self.c, self.g2.generation_id)[0]

    def test_rollback_restores_unique_last_good_generation(self) -> None:
        self.c.arrive_connection("ep-rb", connection_id="g2-conn", at_ms=205)
        g2_conn = self.c.accept_connection(self.new_handle, at_ms=206)
        self.assertIsNotNone(g2_conn)
        self.c.open_request(g2_conn.connection_id, at_ms=207)
        self.c.request_cancel(g2_conn.connection_id, at_ms=209)

        self.c.record_health_failure("ep-rb", reason="bad v2", at_ms=210)
        rb = self.c.prepare_rollback("ep-rb", reason="health failed", fault_at_ms=210)
        self.assertEqual(rb.restored_from_generation_id, self.g1.generation_id)
        self.c.arrive_connection("ep-rb", connection_id="rb-q", at_ms=225)
        g3 = self.c.execute_rollback(rb, at_ms=250)

        self.assertEqual(rb.restart.recovery_ms, 40)
        self.assertLessEqual(rb.restart.recovery_ms, 2000)
        self.assertEqual(g3.snapshot.content_digest, self.g1.snapshot.content_digest)
        self.assertEqual(self.c.endpoint_current["ep-rb"], g3.generation_id)
        self.assertEqual(len([g for g in self.c.generations.values() if g.state.value == "active"]), 1)

        with self.assertRaises(ListenerOwnershipError):
            self.c.accept_connection(self.new_handle, at_ms=251)
        with self.assertRaises(ListenerOwnershipError):
            self.c.accept_connection(self.old_handle, at_ms=251)

        recovery_handle = handles_for_generation(self.c, g3.generation_id)[0]
        rb_conn = self.c.accept_connection(recovery_handle, at_ms=252)
        self.assertEqual(rb_conn.connection_id, "rb-q")
        self.assertEqual(rb_conn.accepted_generation_id, g3.generation_id)

        # The G2 connection is still owned by the failed G2 process.
        with self.assertRaises(OwnerMismatchError):
            self.c.request_cancel("g2-conn", expected_generation_id=g3.generation_id, at_ms=255)
        processed = self.c.process_inbox(self.plan.new_acceptor_process_ids[0], at_ms=260)
        self.assertTrue(any(event.result == "cancel-handled-by-owner" for event in processed))
        self.assertEqual(self.c._get_connection("g2-conn").state, ConnectionState.CANCELED)
        self.assertEqual(self.c.audit(), [])

    def test_rollback_deadline_is_enforced(self) -> None:
        c = ListenerOwnershipCoordinator()
        c.register_endpoint("ep-deadline", "svc", "tenant-a", at_ms=0)
        c.bootstrap_initial_generation("ep-deadline", ["p1"], at_ms=0)
        rb = c.prepare_rollback("ep-deadline", reason="fail", fault_at_ms=0)
        with self.assertRaises(RollbackError):
            c.execute_rollback(rb, at_ms=5_000)


if __name__ == "__main__":
    unittest.main()
