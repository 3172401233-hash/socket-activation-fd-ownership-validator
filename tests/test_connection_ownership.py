import unittest

from socket_activation_fd_ownership.coordinator import ListenerOwnershipCoordinator
from socket_activation_fd_ownership.errors import OwnerMismatchError, StaleGenerationError
from socket_activation_fd_ownership.models import ConnectionState
from socket_activation_fd_ownership.scenario import handles_for_generation


class ConnectionOwnershipTests(unittest.TestCase):
    def setUp(self) -> None:
        self.c = ListenerOwnershipCoordinator()
        self.c.register_endpoint("ep-conn", "svc", "tenant-a", at_ms=0)
        self.g = self.c.bootstrap_initial_generation("ep-conn", ["acceptor-1"], at_ms=0)
        self.handle = handles_for_generation(self.c, self.g.generation_id)[0]

    def test_fifo_queue_has_one_owner_per_connection(self) -> None:
        for index in range(3):
            self.c.arrive_connection("ep-conn", connection_id=f"q-{index}", at_ms=index)
        accepted = []
        for _ in range(3):
            connection = self.c.accept_connection(self.handle, at_ms=10)
            self.assertIsNotNone(connection)
            accepted.append(connection)
        self.assertEqual([c.connection_id for c in accepted], ["q-0", "q-1", "q-2"])
        self.assertEqual(len(self.c.pending_queues["ep-conn"]), 0)
        self.assertEqual(self.c.audit(), [])

    def test_backpressure_and_cancel_route_to_actual_owner(self) -> None:
        self.c.arrive_connection("ep-conn", connection_id="owned-conn", at_ms=1)
        connection = self.c.accept_connection(self.handle, at_ms=2)
        self.c.open_request("owned-conn", request_id="req-1", at_ms=3)
        self.c.apply_backpressure("owned-conn", at_ms=4)
        self.c.request_cancel("owned-conn", at_ms=5)
        events = self.c.process_inbox("acceptor-1", at_ms=6)
        results = [event.result for event in events]
        self.assertIn("backpressure-handled-by-owner", results)
        self.assertIn("cancel-handled-by-owner", results)
        self.assertEqual(connection.state, ConnectionState.CANCELED)

    def test_control_from_other_generation_is_rejected(self) -> None:
        self.c.arrive_connection("ep-conn", connection_id="old-conn", at_ms=1)
        self.c.accept_connection(self.handle, at_ms=2)
        with self.assertRaises(OwnerMismatchError):
            self.c.apply_backpressure("old-conn", expected_generation_id="gen-future", at_ms=3)

    def test_process_exit_reaps_connection_but_keeps_endpoint(self) -> None:
        self.c.arrive_connection("ep-conn", connection_id="exit-conn", at_ms=1)
        self.c.accept_connection(self.handle, at_ms=2)
        self.c.process_exit("acceptor-1", at_ms=3, reason="child exited")
        connection = self.c._get_connection("exit-conn")
        self.assertEqual(connection.state, ConnectionState.OWNER_LOST)
        self.assertIn("ep-conn", self.c.endpoints)
        self.assertEqual(self.c.endpoint_current["ep-conn"], self.g.generation_id)
        with self.assertRaises(StaleGenerationError):
            self.c.delete_listener_state("ep-conn", generation_id=self.g.generation_id, at_ms=4)

    def test_tenant_mismatch_is_rejected_at_queue_entry(self) -> None:
        with self.assertRaises(OwnerMismatchError):
            self.c.arrive_connection("ep-conn", connection_id="cross-tenant", tenant_id="tenant-b", at_ms=1)


if __name__ == "__main__":
    unittest.main()
