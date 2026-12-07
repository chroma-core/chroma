import pytest

from chromadb.utils.lru_cache import LRUCache


@pytest.mark.parametrize("capacity", [0, -1])
def test_reject_nonpositive_capacity(capacity):
    with pytest.raises(ValueError, match="capacity must be positive"):
        LRUCache(capacity)


def test_valid_cache_preserves_recency_and_eviction_callback():
    evicted = []
    cache = LRUCache(2, lambda key, value: evicted.append((key, value)))
    cache.set("a", 1)
    cache.set("b", 2)
    assert cache.get("a") == 1
    cache.set("c", 3)
    assert cache.get("b") is None
    assert evicted == [("b", 2)]
    cache.set("a", 4)
    assert cache.get("a") == 4
    assert len(cache.cache) == 2
    assert evicted == [("b", 2)]
