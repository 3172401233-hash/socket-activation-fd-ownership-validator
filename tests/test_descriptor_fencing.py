import unittest

from socket_activation_fd_ownership.coordinator import ListenerOwnershipCoordinator
from socket_activation_fd_ownership.errors import StaleDescriptorEpochError
from socket_activation_fd_ownership.models import ProcessRole, SocketRecord
from socket_activation_fd_ownership.scenario import handles_for_generation


class DescriptorFencingTests(unittest.TestCase):
    def setUp(self) -> None:
        self.coordinator = ListenerOwnershipCoordinator()
        self.coordinator.register_endpoint("ep-test", "svc", "tenant-a", at_ms=0)
        self.generation = self.coordinator.bootstrap_initial_generation(
            "ep-test", ["proc-acceptor"], at_ms=0
        )
        self.handle = handles_for_generation(self.coordinator, self.generation.generation_id)[0]

    def test_epoch_reuse_blocks_stale_handle(self) -> None:
        binding = self.coordinator.resolve_handle(self.handle)
        self.assertEqual(binding.fd_epoch, 1)
        self.coordinator.close_handle(self.handle, at_ms=1)

        control_socket_id = "sock-control-reuse"
        self.coordinator.sockets.put(
            control_socket_id,
            SocketRecord(
                socket_id=control_socket_id,
                endpoint_id="ep-test",
                kind="control",
                created_at_ms=2,
                inode_token="inode-control",
            ),
        )
        new_binding = self.coordinator.open_descriptor(
            process_id="proc-acceptor",
            fd=7,
            socket_id=control_socket_id,
            endpoint_id="ep-test",
            generation_id=None,
            role=ProcessRole.CONTROL,
            at_ms=2,
        )

        with self.assertRaises(StaleDescriptorEpochError):
            self.coordinator.resolve_handle(self.handle)
        closed, code = self.coordinator.safe_close_handle(self.handle, at_ms=3)
        self.assertFalse(closed)
        self.assertEqual(code, "STALE_DESCRIPTOR_EPOCH")
        self.assertIn(new_binding.handle_id, self.coordinator.bindings)
        self.assertEqual(
            self.coordinator.fd_slots["proc-acceptor"][7].handle_id,
            new_binding.handle_id,
        )

    def test_stale_accept_does_not_consume_queue(self) -> None:
        self.coordinator.close_handle(self.handle, at_ms=1)
        self.coordinator.arrive_connection("ep-test", connection_id="queued-1", at_ms=2)
        with self.assertRaises(StaleDescriptorEpochError):
            self.coordinator.accept_connection(self.handle, at_ms=3)
        self.assertEqual(len(self.coordinator.pending_queues["ep-test"]), 1)


if __name__ == "__main__":
    unittest.main()
