import unittest

from socket_activation_fd_ownership.coordinator import ListenerOwnershipCoordinator
from socket_activation_fd_ownership.errors import InvalidTransitionError, StaleGenerationError
from socket_activation_fd_ownership.scenario import handles_for_generation


class GenerationTransactionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.coordinator = ListenerOwnershipCoordinator()
        self.coordinator.register_endpoint("ep-roll", "svc", "tenant-a", at_ms=0)
        self.old = self.coordinator.bootstrap_initial_generation(
            "ep-roll", ["old-1", "old-2"], at_ms=0
        )
        self.old_handles = handles_for_generation(self.coordinator, self.old.generation_id)

    def test_cutover_orders_fence_before_new_accept(self) -> None:
        plan = self.coordinator.prepare_hot_replace("ep-roll", acceptor_count=2, at_ms=100)
        self.coordinator.arrive_connection("ep-roll", connection_id="q-1", at_ms=120)

        self.coordinator.start_cutover(plan, at_ms=142)
        for handle in self.old_handles:
            with self.assertRaises(StaleGenerationError):
                self.coordinator.accept_connection(handle, at_ms=143)

        with self.assertRaises(InvalidTransitionError):
            self.coordinator.commit_replacement(plan, at_ms=144)

        self.coordinator.close_generation_listeners(self.old.generation_id, at_ms=145)
        new_generation = self.coordinator.commit_replacement(plan, at_ms=150)
        new_handles = handles_for_generation(self.coordinator, new_generation.generation_id)
        connection = self.coordinator.accept_connection(new_handles[0], at_ms=151)
        self.assertIsNotNone(connection)
        self.assertEqual(connection.connection_id, "q-1")
        self.assertEqual(connection.accepted_generation_id, new_generation.generation_id)
        self.assertEqual(self.coordinator.audit(), [])

    def test_abort_keeps_previous_generation_unique(self) -> None:
        plan = self.coordinator.prepare_hot_replace("ep-roll", acceptor_count=1, at_ms=100)
        current = self.coordinator.abort_replacement(plan, at_ms=110)
        self.assertEqual(current.generation_id, self.old.generation_id)
        handle = handles_for_generation(self.coordinator, self.old.generation_id)[0]
        self.coordinator.arrive_connection("ep-roll", connection_id="keep-q", at_ms=111)
        connection = self.coordinator.accept_connection(handle, at_ms=112)
        self.assertIsNotNone(connection)
        self.assertEqual(self.coordinator.audit(), [])
        self.assertEqual(
            self.coordinator.generations[plan.new_generation_id].state.value,
            "aborted",
        )


if __name__ == "__main__":
    unittest.main()
