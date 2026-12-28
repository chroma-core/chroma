import pytest

from chromadb.utils.lru_cache import LRUCache


def test_rejects_nonpositive_capacity() -> None:
    with pytest.raises(ValueError, match="capacity must be a positive integer"):
        LRUCache(0)
    with pytest.raises(ValueError, match="capacity must be a positive integer"):
        LRUCache(-1)


def test_set_beyond_capacity_evicts_oldest() -> None:
    cache: LRUCache[int, int] = LRUCache(2)
    cache.set(1, 1)
    cache.set(2, 2)
    cache.set(3, 3)

    assert cache.get(1) is None
    assert cache.get(2) == 2
    assert cache.get(3) == 3
    assert len(cache.cache) == 2


def test_eviction_callback_receives_evicted_item() -> None:
    evicted: list = []
    cache: LRUCache[int, int] = LRUCache(
        1, callback=lambda k, v: evicted.append((k, v))
    )

    cache.set(1, 10)
    cache.set(2, 20)

    assert evicted == [(1, 10)]
    assert cache.get(2) == 20


def test_get_refreshes_recency() -> None:
    cache: LRUCache[int, int] = LRUCache(2)
    cache.set(1, 1)
    cache.set(2, 2)

    assert cache.get(1) == 1

    cache.set(3, 3)

    assert cache.get(2) is None
    assert cache.get(1) == 1
    assert cache.get(3) == 3
