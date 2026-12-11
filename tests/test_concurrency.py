import unittest
from concurrent.futures import ThreadPoolExecutor

from socket_activation_fd_ownership.coordinator import ListenerOwnershipCoordinator
from socket_activation_fd_ownership.scenario import handles_for_generation


class ConcurrencyOwnershipTests(unittest.TestCase):
    def test_concurrent_accepts_dequeue_each_connection_once(self) -> None:
        coordinator = ListenerOwnershipCoordinator()
        coordinator.register_endpoint("ep-concurrent", "svc", "tenant-a", at_ms=0)
        generation = coordinator.bootstrap_initial_generation(
            "ep-concurrent", ["acceptor"], at_ms=0
        )
        handle = handles_for_generation(coordinator, generation.generation_id)[0]
        total = 256

        def arrive(index: int) -> str:
            connection_id = f"concurrent-{index:04d}"
            coordinator.arrive_connection("ep-concurrent", connection_id=connection_id, at_ms=index)
            return connection_id

        with ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(arrive, range(total)))

        accepted: list[str] = []
        errors: list[BaseException] = []

        def accept_many() -> None:
            try:
                while True:
                    connection = coordinator.accept_connection(handle, at_ms=100)
                    if connection is None:
                        return
                    accepted.append(connection.connection_id)
            except BaseException as exc:  # pragma: no cover - reported by future
                errors.append(exc)

        with ThreadPoolExecutor(max_workers=8) as pool:
            futures = [pool.submit(accept_many) for _ in range(8)]
            for future in futures:
                future.result(timeout=10)

        self.assertEqual(errors, [])
        self.assertEqual(len(accepted), total)
        self.assertEqual(len(set(accepted)), total)
        self.assertEqual(set(accepted), {f"concurrent-{index:04d}" for index in range(total)})
        self.assertEqual(len(coordinator.pending_queues["ep-concurrent"]), 0)
        self.assertEqual(coordinator.audit(), [])


if __name__ == "__main__":
    unittest.main()
