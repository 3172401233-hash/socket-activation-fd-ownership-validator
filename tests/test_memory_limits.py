import unittest

from socket_activation_fd_ownership.bounded import MemoryLimits
from socket_activation_fd_ownership.coordinator import ListenerOwnershipCoordinator
from socket_activation_fd_ownership.errors import CapacityExceeded
from socket_activation_fd_ownership.scenario import handles_for_generation


class MemoryLimitTests(unittest.TestCase):
    def test_four_required_state_classes_have_hard_caps(self) -> None:
        limits = MemoryLimits(
            listener_endpoints=1,
            accepted_connections=2,
            waiting_requests=2,
            restart_states=1,
            generations=16,
            listener_handles=32,
            processes=16,
        )
        coordinator = ListenerOwnershipCoordinator(limits)
        coordinator.register_endpoint("ep-cap", "svc", "tenant-a", at_ms=0)
        with self.assertRaises(CapacityExceeded):
            coordinator.register_endpoint("ep-second", "svc", "tenant-b", at_ms=0)

        generation = coordinator.bootstrap_initial_generation("ep-cap", ["p1"], at_ms=0)
        handle = handles_for_generation(coordinator, generation.generation_id)[0]

        for index in range(3):
            coordinator.arrive_connection("ep-cap", connection_id=f"conn-{index}", at_ms=index)
        coordinator.accept_connection(handle, at_ms=10)
        coordinator.accept_connection(handle, at_ms=11)
        with self.assertRaises(CapacityExceeded):
            coordinator.accept_connection(handle, at_ms=12)

        coordinator.open_request("conn-0", request_id="req-0", at_ms=1)
        coordinator.open_request("conn-1", request_id="req-1", at_ms=1)
        with self.assertRaises(CapacityExceeded):
            coordinator.open_request("conn-0", request_id="req-2", at_ms=1)

        with self.assertRaises(CapacityExceeded):
            coordinator.prepare_hot_replace("ep-cap", at_ms=100)

        report = coordinator.memory_report().to_dict()
        required_names = {"listener_endpoints", "accepted_connections", "waiting_requests", "restart_states"}
        present = {store["name"] for store in report["stores"]}
        self.assertTrue(required_names.issubset(present))
        self.assertTrue(all(store["withinLimits"] for store in report["stores"]))


if __name__ == "__main__":
    unittest.main()
