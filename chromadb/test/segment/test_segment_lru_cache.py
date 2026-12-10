import uuid
from typing import Dict, List, Tuple

from chromadb.segment.impl.manager.cache.cache import SegmentLRUCache
from chromadb.types import Segment


def _segment() -> Segment:
    return {"id": uuid.uuid4()}  # type: ignore[typeddict-item]


def test_evicts_least_recently_used() -> None:
    evicted: List[Tuple[uuid.UUID, Segment]] = []
    cache = SegmentLRUCache(
        capacity=2, size_func=lambda _: 1, callback=lambda k, v: evicted.append((k, v))
    )
    a, b, c = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    seg_a = _segment()
    cache.set(a, seg_a)
    cache.set(b, _segment())
    cache.get(b)  # a is now the least recently used
    cache.set(c, _segment())

    assert evicted == [(a, seg_a)]
    assert cache.get(a) is None
    assert cache.get(b) is not None and cache.get(c) is not None


def test_eviction_without_callback() -> None:
    cache = SegmentLRUCache(capacity=1, size_func=lambda _: 1)
    a, b = uuid.uuid4(), uuid.uuid4()
    cache.set(a, _segment())
    cache.set(
        b, _segment()
    )  # used to raise TypeError: 'NoneType' object is not callable

    assert cache.get(a) is None
    assert cache.get(b) is not None


def test_history_only_tracks_cached_keys() -> None:
    sizes: Dict[uuid.UUID, int] = {}
    cache = SegmentLRUCache(
        capacity=3, size_func=lambda k: sizes.get(k, 1), callback=lambda k, v: None
    )

    for _ in range(100):
        cache.set(uuid.uuid4(), _segment())
    for _ in range(100):
        assert cache.get(uuid.uuid4()) is None  # misses must not be recorded

    assert len(cache.cache) == 3
    assert sorted(map(str, cache.history)) == sorted(map(str, cache.cache))
