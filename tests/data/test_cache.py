"""Unit tests for the pure-Python TTLCache."""

import pytest

from src.data.cache import TTLCache


class _FakeClock:
    """Deterministic clock so tests can verify TTL expiration without sleeping."""

    def __init__(self, start: float = 0.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def test_get_returns_none_for_missing_key():
    cache = TTLCache()
    assert cache.get("missing") is None


def test_set_and_get_within_ttl():
    clock = _FakeClock()
    cache = TTLCache(ttl_seconds=60, clock=clock)
    cache.set("k1", {"value": 42})

    clock.advance(59.9)
    assert cache.get("k1") == {"value": 42}


def test_entry_expires_at_ttl_and_is_removed():
    clock = _FakeClock()
    cache = TTLCache(ttl_seconds=60, clock=clock)
    cache.set("k1", "hello")

    clock.advance(60.0)
    assert cache.get("k1") is None
    assert len(cache) == 0


def test_evicts_oldest_entries_when_over_max_size():
    clock = _FakeClock()
    cache = TTLCache(ttl_seconds=300, max_size=3, evict_count=2, clock=clock)

    for i in range(4):
        cache.set(f"k{i}", i)
        clock.advance(1)

    # 4 entries exceeded max_size=3, so oldest 2 (k0, k1) were evicted
    assert cache.get("k0") is None
    assert cache.get("k1") is None
    assert cache.get("k2") == 2
    assert cache.get("k3") == 3
    assert len(cache) == 2


def test_clear_removes_all_entries():
    cache = TTLCache()
    cache.set("a", 1)
    cache.set("b", 2)
    cache.clear()
    assert len(cache) == 0


def test_invalid_configuration_raises():
    with pytest.raises(ValueError):
        TTLCache(ttl_seconds=-1)
    with pytest.raises(ValueError):
        TTLCache(max_size=0)
    with pytest.raises(ValueError):
        TTLCache(evict_count=0)
