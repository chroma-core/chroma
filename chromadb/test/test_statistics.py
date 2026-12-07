from typing import Any
from unittest.mock import Mock, patch

import pytest

from chromadb.api.models.Collection import Collection
from chromadb.utils.statistics import get_statistics


def run_statistics(pages: list[list[dict[str, Any]]], **kwargs: Any) -> dict[str, Any]:
    client = Mock()
    collection = Collection(client=client, model=Mock(), embedding_function=None)
    with patch.object(Collection, "get") as get:
        get.side_effect = [{"metadatas": page} for page in pages] + [{"metadatas": []}]
        result = get_statistics(collection, "stats", keys="status", **kwargs)
        offsets = [call.kwargs["offset"] for call in get.call_args_list]
        assert offsets == [0, len(pages[0]), sum(map(len, pages))]
        assert all(
            call.kwargs["where"] == {"key": {"$in": ["status", "summary"]}}
            for call in get.call_args_list
        )
    return result


@pytest.mark.parametrize("reverse_pages", [False, True])
def test_statistics_group_colliding_values_by_type(reverse_pages: bool) -> None:
    pages = [
        [
            {"key": "status", "value": "1", "type": "int", "count": 2},
        ],
        [
            {"key": "status", "value": "1", "type": "str", "count": 5},
            {
                "key": "status",
                "value": "1",
                "type": "sparse",
                "count": 3,
                "value_label": "token",
            },
            {
                "key": "status",
                "value": "2",
                "type": "sparse",
                "count": 4,
                "value_label": "token",
            },
            {"key": "summary", "value": "total_count", "type": "int", "count": 14},
        ],
    ]
    if reverse_pages:
        pages.reverse()

    assert run_statistics(pages, group_by_type=True) == {
        "statistics": {
            "status": {
                "int": {"1": {"count": 2}},
                "str": {"1": {"count": 5}},
                "sparse": {
                    "1": {"count": 3, "value_label": "token"},
                    "2": {"count": 4, "value_label": "token"},
                },
            }
        },
        "summary": {"total_count": 14},
    }


def test_statistics_default_keeps_display_keys() -> None:
    pages = [
        [{"key": "status", "value": "1", "type": "int", "count": 2}],
        [
            {
                "key": "status",
                "value": "2",
                "type": "sparse",
                "count": 3,
                "value_label": "token",
            },
            {"key": "summary", "value": "total_count", "type": "int", "count": 5},
        ],
    ]
    assert run_statistics(pages) == {
        "statistics": {"status": {"1": {"count": 2}, "token": {"count": 3}}},
        "summary": {"total_count": 5},
    }
