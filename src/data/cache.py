"""Pure-Python in-memory TTL cache with bounded size.

Extracted from BaseStrategy so caching has zero database or pandas coupling
and can be unit-tested or reused anywhere in the system.
"""

from time import monotonic
from typing import Any, Callable, Dict, Optional, Tuple


class TTLCache:
    """Simple key-value cache where entries expire after ``ttl_seconds``.

    Args:
        ttl_seconds: Time-to-live for each entry in seconds.
        max_size: Maximum number of cached entries before evicting oldest ones.
        evict_count: Number of oldest entries removed when ``max_size`` is exceeded.
        clock: Callable returning the current time in seconds (defaults to
            ``time.monotonic`` so TTL math is immune to wall-clock jumps and
            easy to fake in unit tests).
    """

    def __init__(
        self,
        ttl_seconds: float = 300.0,
        max_size: int = 100,
        evict_count: int = 20,
        clock: Callable[[], float] = monotonic,
    ) -> None:
        if ttl_seconds < 0:
            raise ValueError("ttl_seconds must be non-negative")
        if max_size < 1:
            raise ValueError("max_size must be at least 1")
        if evict_count < 1:
            raise ValueError("evict_count must be at least 1")

        self.ttl_seconds = ttl_seconds
        self.max_size = max_size
        self.evict_count = evict_count
        self._clock = clock
        # Maps cache key -> (value, stored_at_timestamp)
        self._entries: Dict[str, Tuple[Any, float]] = {}

    def get(self, key: str) -> Optional[Any]:
        """Return the cached value if present and unexpired, otherwise ``None``."""
        entry = self._entries.get(key)
        if entry is None:
            return None

        value, stored_at = entry
        if (self._clock() - stored_at) >= self.ttl_seconds:
            # Lazily remove expired entry so stale objects don't linger in memory.
            del self._entries[key]
            return None

        return value

    def set(self, key: str, value: Any) -> None:
        """Store ``value`` under ``key`` and evict oldest entries if over capacity."""
        self._entries[key] = (value, self._clock())

        if len(self._entries) > self.max_size:
            oldest_keys = sorted(
                self._entries,
                key=lambda k: self._entries[k][1],
            )[: self.evict_count]
            for old_key in oldest_keys:
                del self._entries[old_key]

    def clear(self) -> None:
        """Remove all entries from the cache."""
        self._entries.clear()

    def __len__(self) -> int:
        return len(self._entries)
