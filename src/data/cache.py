"""Thread-safe in-memory TTL + LRU cache with count and memory byte budgets.

Extracted from BaseStrategy so caching has zero database coupling and can be
unit-tested or reused anywhere in the system.
"""

from collections import OrderedDict
import sys
import threading
from time import monotonic
from typing import Any, Callable, Hashable, Optional, Tuple


def _estimate_size_bytes(value: Any) -> int:
    """Estimate in-memory footprint of common Python / pandas / numpy objects."""
    try:
        # pandas DataFrame / Series
        mem = getattr(value, "memory_usage", None)
        if callable(mem):
            usage = mem(deep=True)
            return int(usage.sum() if hasattr(usage, "sum") else usage)
        # numpy ndarray
        nbytes = getattr(value, "nbytes", None)
        if isinstance(nbytes, int):
            return nbytes
    except Exception:
        pass
    return sys.getsizeof(value)


class TTLCache:
    """Thread-safe key-value cache with TTL expiry, LRU eviction, and byte cap.

    Args:
        ttl_seconds: Time-to-live for each entry in seconds.
        max_size: Maximum number of cached entries before evicting least-recently
            used entries.
        evict_count: Number of LRU entries removed when ``max_size`` is exceeded.
        max_bytes: Optional upper bound on estimated memory usage across cached
            entries (defaults to 512 MiB; pass ``None`` for no byte limit).
        clock: Callable returning the current time in seconds (defaults to
            ``time.monotonic`` so TTL math is immune to wall-clock jumps and
            easy to fake in unit tests).
    """

    def __init__(
        self,
        ttl_seconds: float = 300.0,
        max_size: int = 100,
        evict_count: int = 20,
        max_bytes: Optional[int] = 512 * 1024 * 1024,
        clock: Callable[[], float] = monotonic,
    ) -> None:
        if ttl_seconds < 0:
            raise ValueError("ttl_seconds must be non-negative")
        if max_size < 1:
            raise ValueError("max_size must be at least 1")
        if evict_count < 1:
            raise ValueError("evict_count must be at least 1")
        if max_bytes is not None and max_bytes < 1:
            raise ValueError("max_bytes must be at least 1 when set")

        self.ttl_seconds = ttl_seconds
        self.max_size = max_size
        self.evict_count = evict_count
        self.max_bytes = max_bytes
        self._clock = clock
        self._lock = threading.RLock()
        # Maps cache key -> (value, stored_at_timestamp, size_bytes)
        self._entries: "OrderedDict[Hashable, Tuple[Any, float, int]]" = OrderedDict()
        self._total_bytes: int = 0

    @property
    def total_bytes(self) -> int:
        """Current estimated memory footprint of cached entries in bytes."""
        with self._lock:
            return self._total_bytes

    def get(self, key: Hashable) -> Optional[Any]:
        """Return cached value if present and unexpired (refreshing LRU order)."""
        with self._lock:
            entry = self._entries.get(key)
            if entry is None:
                return None

            value, stored_at, size_bytes = entry
            if (self._clock() - stored_at) >= self.ttl_seconds:
                del self._entries[key]
                self._total_bytes -= size_bytes
                return None

            self._entries.move_to_end(key)
            return value

    def set(self, key: Hashable, value: Any) -> None:
        """Store ``value`` under ``key`` and evict LRU entries if over limits."""
        size_bytes = _estimate_size_bytes(value)
        with self._lock:
            # Skip caching single objects that exceed the entire memory budget.
            if self.max_bytes is not None and size_bytes > self.max_bytes:
                if key in self._entries:
                    _, _, prev_size = self._entries.pop(key)
                    self._total_bytes -= prev_size
                return

            if key in self._entries:
                _, _, prev_size = self._entries.pop(key)
                self._total_bytes -= prev_size

            self._entries[key] = (value, self._clock(), size_bytes)
            self._total_bytes += size_bytes

            # Enforce entry-count cap using LRU order (oldest-used at front).
            # Clamp eviction so evict_count > max_size never wipes the cache empty (#91).
            if len(self._entries) > self.max_size:
                overflow = len(self._entries) - self.max_size
                to_remove = (
                    overflow
                    if self.evict_count >= self.max_size
                    else min(max(self.evict_count, overflow), len(self._entries) - 1)
                )
                for _ in range(to_remove):
                    _, (_, _, old_size) = self._entries.popitem(last=False)
                    self._total_bytes -= old_size

            # Enforce byte budget using LRU order.
            if self.max_bytes is not None:
                while self._total_bytes > self.max_bytes and self._entries:
                    _, (_, _, old_size) = self._entries.popitem(last=False)
                    self._total_bytes -= old_size

    def delete(self, key: Hashable) -> bool:
        """Remove a single key from the cache if present."""
        with self._lock:
            entry = self._entries.pop(key, None)
            if entry is None:
                return False
            self._total_bytes -= entry[2]
            return True

    def delete_matching(self, predicate: Callable[[Hashable], bool]) -> int:
        """Remove all entries whose keys satisfy ``predicate``."""
        with self._lock:
            matching = [k for k in self._entries if predicate(k)]
            for k in matching:
                _, _, old_size = self._entries.pop(k)
                self._total_bytes -= old_size
            return len(matching)

    def clear(self) -> None:
        """Remove all entries from the cache."""
        with self._lock:
            self._entries.clear()
            self._total_bytes = 0

    def __len__(self) -> int:
        with self._lock:
            return len(self._entries)
