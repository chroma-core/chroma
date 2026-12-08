import pytest

from chromadb.utils.rendezvous_hash import assign


def _hash(member: str, key: str) -> int:
    return len(member)


@pytest.mark.parametrize("members", [["a"], ["a", "bb"]])
def test_empty_key_rejected(members: list[str]) -> None:
    with pytest.raises(ValueError, match="Cannot assign empty key"):
        assign("", members, _hash, 1)


@pytest.mark.parametrize("members", [["a"], ["a", "bb"]])
def test_zero_replication(members: list[str]) -> None:
    assert assign("key", members, _hash, 0) == []


def test_positive_replication() -> None:
    assert assign("key", ["a"], _hash, 1) == ["a"]
    assert assign("key", ["a", "bb"], _hash, 2) == ["bb", "a"]


@pytest.mark.parametrize("members", [["a"], ["a", "bb"]])
def test_negative_replication_rejected(members: list[str]) -> None:
    with pytest.raises(ValueError, match="Replication factor cannot be negative"):
        assign("key", members, _hash, -1)


def test_single_member_uses_hasher() -> None:
    calls: list[tuple[str, str]] = []

    def record_hash(member: str, key: str) -> int:
        calls.append((member, key))
        return _hash(member, key)

    assert assign("key", ["a"], record_hash, 1) == ["a"]
    assert calls == [("a", "key")]
