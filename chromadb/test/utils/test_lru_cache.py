import pytest

from chromadb.utils.lru_cache import LRUCache


def test_negative_capacity_raises():
    with pytest.raises(ValueError):
        LRUCache(-1)


def test_zero_capacity_with_callback_invokes_and_stays_empty():
    calls = []
    cache = LRUCache(0, callback=lambda k, v: calls.append((k, v)))
    cache.set("a", 1)
    assert len(cache.cache) == 0
    assert cache.get("a") is None
    assert calls == [("a", 1)]


def test_zero_capacity_without_callback_does_not_raise():
    cache = LRUCache(0)
    cache.set("a", 1)
    assert len(cache.cache) == 0
    assert cache.get("a") is None


def test_capacity_one_evicts_and_update_does_not():
    evicted = []
    cache = LRUCache(1, callback=lambda k, v: evicted.append((k, v)))
    cache.set("a", 1)
    cache.set("a", 2)
    assert evicted == []
    assert cache.get("a") == 2

    cache.set("b", 3)
    assert evicted == [("a", 2)]
    assert cache.get("a") is None
    assert cache.get("b") == 3
