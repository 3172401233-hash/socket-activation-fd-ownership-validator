import unittest

from socket_activation_fd_ownership.bounded import BoundedMap, BoundedQueue, BoundedRing
from socket_activation_fd_ownership.errors import CapacityExceeded


class BoundedContainerTests(unittest.TestCase):
    def test_map_enforces_entry_limit(self) -> None:
        store = BoundedMap("test-map", max_entries=2, max_bytes=100_000)
        store.put("a", {"value": 1})
        store.put("b", {"value": 2})
        with self.assertRaises(CapacityExceeded):
            store.put("c", {"value": 3})
        self.assertEqual(len(store), 2)
        self.assertEqual(store.rejected, 1)
        self.assertTrue(store.stats().withinLimits)

    def test_map_enforces_byte_limit(self) -> None:
        store = BoundedMap("bytes", max_entries=10, max_bytes=32)
        with self.assertRaises(CapacityExceeded):
            store.put("large", "x" * 100)
        self.assertEqual(len(store), 0)

    def test_queue_fifo_and_hard_limit(self) -> None:
        queue = BoundedQueue("queue", max_entries=2, max_bytes=100_000)
        queue.push("first")
        queue.push("second")
        with self.assertRaises(CapacityExceeded):
            queue.push("third")
        self.assertEqual(queue.pop(), "first")
        queue.push_front("front-again")
        self.assertEqual(queue.pop(), "front-again")
        self.assertEqual(queue.pop(), "second")

    def test_ring_evicts_old_records(self) -> None:
        ring = BoundedRing("ring", max_entries=3)
        for index in range(5):
            ring.append({"index": index})
        values = ring.values()
        self.assertEqual([item["index"] for item in values], [2, 3, 4])
        self.assertEqual(ring.evicted, 2)


if __name__ == "__main__":
    unittest.main()
