"""Hard-bounded containers and explicit memory accounting.

The limits are enforced on both entry count and an estimated byte cost.  The
byte estimator is deliberately conservative and recursive; it is not a
process RSS measurement, but it makes unbounded model state impossible.
"""

from __future__ import annotations

import sys
from collections import deque
from dataclasses import dataclass, field, is_dataclass
from typing import Any, Generic, Iterable, Iterator, TypeVar

from .errors import CapacityExceeded

T = TypeVar("T")


def estimate_bytes(value: Any, seen: set[int] | None = None) -> int:
    """Return a conservative estimated object size in bytes."""

    if seen is None:
        seen = set()
    value_id = id(value)
    if value_id in seen:
        return 0

    if value is None or isinstance(value, (bool, int, float)):
        return sys.getsizeof(value)
    if isinstance(value, (str, bytes, bytearray, memoryview)):
        return sys.getsizeof(value)

    seen.add(value_id)
    total = sys.getsizeof(value)

    if isinstance(value, dict):
        total += sum(
            estimate_bytes(key, seen) + estimate_bytes(item, seen)
            for key, item in value.items()
        )
    elif isinstance(value, (list, tuple, set, frozenset, deque)):
        total += sum(estimate_bytes(item, seen) for item in value)
    elif is_dataclass(value) and not isinstance(value, type):
        total += sum(
            estimate_bytes(getattr(value, field_name), seen)
            for field_name in value.__dataclass_fields__
        )
    elif hasattr(value, "__dict__"):
        total += estimate_bytes(vars(value), seen)

    return total


@dataclass(frozen=True)
class MemoryLimits:
    """Production-shaped caps for every long-lived protocol store."""

    listener_endpoints: int = 64
    listener_endpoint_bytes: int = 1 << 20
    listener_handles: int = 512
    listener_handle_bytes: int = 4 << 20
    pending_accept_queue: int = 4_096
    pending_accept_bytes: int = 16 << 20
    accepted_connections: int = 100_000
    accepted_connection_bytes: int = 64 << 20
    waiting_requests: int = 100_000
    waiting_request_bytes: int = 64 << 20
    restart_states: int = 256
    restart_state_bytes: int = 8 << 20
    generations: int = 512
    generation_bytes: int = 8 << 20
    processes: int = 256
    process_bytes: int = 1 << 20
    control_events: int = 65_536
    control_event_bytes: int = 16 << 20
    audit_ring: int = 10_000
    audit_ring_bytes: int = 4 << 20
    event_ring: int = 32_768
    event_ring_bytes: int = 8 << 20

    def validate(self) -> None:
        for name, value in self.__dict__.items():
            if not isinstance(value, int) or value <= 0:
                raise ValueError(f"memory limit {name} must be a positive integer")


@dataclass
class StoreStats:
    name: str
    entries: int
    max_entries: int | None
    bytes_used: int
    max_bytes: int | None
    rejected: int = 0
    evicted: int = 0
    peak_entries: int = 0
    peak_bytes: int = 0

    @property
    def withinLimits(self) -> bool:
        return (
            (self.max_entries is None or self.entries <= self.max_entries)
            and (self.max_bytes is None or self.bytes_used <= self.max_bytes)
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "entries": self.entries,
            "maxEntries": self.max_entries,
            "bytesUsed": self.bytes_used,
            "maxBytes": self.max_bytes,
            "rejected": self.rejected,
            "evicted": self.evicted,
            "peakEntries": self.peak_entries,
            "peakBytes": self.peak_bytes,
            "withinLimits": self.withinLimits,
        }


class BoundedMap(Generic[T]):
    """Dictionary with hard entry and byte limits."""

    def __init__(
        self,
        name: str,
        *,
        max_entries: int | None = None,
        max_bytes: int | None = None,
    ) -> None:
        self.name = name
        self.max_entries = max_entries
        self.max_bytes = max_bytes
        self._items: dict[str, T] = {}
        self._sizes: dict[str, int] = {}
        self._bytes = 0
        self.rejected = 0
        self.peak_entries = 0
        self.peak_bytes = 0

    def __len__(self) -> int:
        return len(self._items)

    def __contains__(self, key: object) -> bool:
        return key in self._items

    def __getitem__(self, key: str) -> T:
        return self._items[key]

    def get(self, key: str, default: T | None = None) -> T | None:
        return self._items.get(key, default)

    def keys(self) -> Iterable[str]:
        return self._items.keys()

    def values(self) -> Iterable[T]:
        return self._items.values()

    def items(self) -> Iterable[tuple[str, T]]:
        return self._items.items()

    def put(self, key: str, value: T) -> T:
        size = estimate_bytes(value)
        old_size = self._sizes.get(key, 0)
        replacing = key in self._items
        next_entries = len(self._items) + (0 if replacing else 1)
        next_bytes = self._bytes - old_size + size

        if self.max_entries is not None and next_entries > self.max_entries:
            self.rejected += 1
            raise CapacityExceeded(
                f"{self.name} entry limit reached",
                store=self.name,
                entries=next_entries,
                max_entries=self.max_entries,
            )
        if self.max_bytes is not None and next_bytes > self.max_bytes:
            self.rejected += 1
            raise CapacityExceeded(
                f"{self.name} byte limit reached",
                store=self.name,
                bytes=next_bytes,
                max_bytes=self.max_bytes,
            )

        self._items[key] = value
        self._sizes[key] = size
        self._bytes = next_bytes
        self.peak_entries = max(self.peak_entries, len(self._items))
        self.peak_bytes = max(self.peak_bytes, self._bytes)
        return value

    def remove(self, key: str) -> T:
        if key not in self._items:
            raise KeyError(key)
        value = self._items.pop(key)
        self._bytes -= self._sizes.pop(key)
        return value

    def pop(self, key: str, default: T | None = None) -> T | None:
        if key not in self._items:
            return default
        return self.remove(key)

    def stats(self) -> StoreStats:
        return StoreStats(
            self.name,
            len(self._items),
            self.max_entries,
            self._bytes,
            self.max_bytes,
            self.rejected,
            0,
            self.peak_entries,
            self.peak_bytes,
        )


class BoundedQueue(Generic[T]):
    """FIFO queue with hard entry and byte limits."""

    def __init__(
        self,
        name: str,
        *,
        max_entries: int | None = None,
        max_bytes: int | None = None,
    ) -> None:
        self.name = name
        self.max_entries = max_entries
        self.max_bytes = max_bytes
        self._items: deque[T] = deque()
        self._sizes: deque[int] = deque()
        self._bytes = 0
        self.rejected = 0
        self.evicted = 0
        self.peak_entries = 0
        self.peak_bytes = 0

    def __len__(self) -> int:
        return len(self._items)

    def push(self, item: T) -> T:
        size = estimate_bytes(item)
        next_bytes = self._bytes + size
        if self.max_entries is not None and len(self._items) >= self.max_entries:
            self.rejected += 1
            raise CapacityExceeded(
                f"{self.name} queue entry limit reached",
                store=self.name,
                entries=len(self._items) + 1,
                max_entries=self.max_entries,
            )
        if self.max_bytes is not None and next_bytes > self.max_bytes:
            self.rejected += 1
            raise CapacityExceeded(
                f"{self.name} queue byte limit reached",
                store=self.name,
                bytes=next_bytes,
                max_bytes=self.max_bytes,
            )
        self._items.append(item)
        self._sizes.append(size)
        self._bytes = next_bytes
        self.peak_entries = max(self.peak_entries, len(self._items))
        self.peak_bytes = max(self.peak_bytes, self._bytes)
        return item

    def push_front(self, item: T) -> T:
        """Return an item to the front after a failed downstream reservation."""

        size = estimate_bytes(item)
        if self.max_entries is not None and len(self._items) >= self.max_entries:
            self.rejected += 1
            raise CapacityExceeded(
                f"{self.name} queue entry limit reached",
                store=self.name,
                entries=len(self._items) + 1,
                max_entries=self.max_entries,
            )
        if self.max_bytes is not None and self._bytes + size > self.max_bytes:
            self.rejected += 1
            raise CapacityExceeded(
                f"{self.name} queue byte limit reached",
                store=self.name,
                bytes=self._bytes + size,
                max_bytes=self.max_bytes,
            )
        self._items.appendleft(item)
        self._sizes.appendleft(size)
        self._bytes += size
        return item

    def pop(self) -> T:
        if not self._items:
            raise IndexError(f"{self.name} queue is empty")
        item = self._items.popleft()
        self._bytes -= self._sizes.popleft()
        return item

    def peek(self) -> T:
        return self._items[0]

    def drain(self) -> list[T]:
        result = list(self._items)
        self._items.clear()
        self._sizes.clear()
        self._bytes = 0
        return result

    def stats(self) -> StoreStats:
        return StoreStats(
            self.name,
            len(self._items),
            self.max_entries,
            self._bytes,
            self.max_bytes,
            self.rejected,
            self.evicted,
            self.peak_entries,
            self.peak_bytes,
        )


class BoundedRing(Generic[T]):
    """Lossy diagnostic ring with a hard entry cap and eviction accounting."""

    def __init__(
        self,
        name: str,
        max_entries: int = 10_000,
        max_bytes: int | None = None,
    ) -> None:
        self.name = name
        self.max_entries = max_entries
        self.max_bytes = max_bytes
        self._items: deque[T] = deque(maxlen=max_entries)
        self._bytes = 0
        self.evicted = 0
        self.rejected = 0
        self.peak_entries = 0
        self.peak_bytes = 0

    def __len__(self) -> int:
        return len(self._items)

    def append(self, item: T) -> None:
        size = estimate_bytes(item)
        if self.max_bytes is not None and self._bytes + size > self.max_bytes:
            self.rejected += 1
            return
        if len(self._items) == self.max_entries:
            old = self._items[0]
            self._bytes -= estimate_bytes(old)
            self.evicted += 1
        self._items.append(item)
        self._bytes += size
        self.peak_entries = max(self.peak_entries, len(self._items))
        self.peak_bytes = max(self.peak_bytes, self._bytes)

    def values(self) -> list[T]:
        return list(self._items)

    def stats(self) -> StoreStats:
        return StoreStats(
            self.name,
            len(self._items),
            self.max_entries,
            self._bytes,
            self.max_bytes,
            self.rejected,
            self.evicted,
            self.peak_entries,
            self.peak_bytes,
        )
