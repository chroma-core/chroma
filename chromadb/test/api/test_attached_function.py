import json
from typing import Any, Dict, Optional, cast
from unittest.mock import MagicMock
from uuid import UUID

from chromadb.api import ServerAPI
from chromadb.api.models.AttachedFunction import AttachedFunction


def _make_attached_function(
    params: Optional[Any],
    fn_id: Optional[UUID] = None,
    input_collection_id: Optional[UUID] = None,
) -> AttachedFunction:
    return AttachedFunction(
        client=cast(ServerAPI, MagicMock()),
        id=fn_id or UUID("11111111-1111-1111-1111-111111111111"),
        name="test_fn",
        function_name="record_counter",
        input_collection_id=input_collection_id
        or UUID("22222222-2222-2222-2222-222222222222"),
        output_collection="output_coll",
        params=params,
        tenant="default_tenant",
        database="default_database",
    )


def test_attached_function_hash_nested_params() -> None:
    params: Dict[str, Any] = {
        "fields": ["a", "b"],
        "nested": {"x": 1, "y": [10, {"deep": True}]},
    }
    fn = _make_attached_function(params=params)

    fn_hash = hash(fn)
    assert isinstance(fn_hash, int)

    fn_set = {fn}
    assert fn in fn_set

    fn_dict = {fn: "ok"}
    assert fn_dict[fn] == "ok"


def test_attached_function_hash_key_order_and_json_string_consistency() -> None:
    params_a: Dict[str, Any] = {
        "b": {"z": 2, "a": 1},
        "a": ["x", "y"],
    }
    params_b: Dict[str, Any] = {
        "a": ["x", "y"],
        "b": {"a": 1, "z": 2},
    }
    params_json = json.dumps(params_b)

    fn_a = _make_attached_function(params=params_a)
    fn_b = _make_attached_function(params=params_b)
    fn_json = _make_attached_function(params=cast(Any, params_json))

    assert fn_a == fn_b
    assert fn_a == fn_json
    assert hash(fn_a) == hash(fn_b)
    assert hash(fn_a) == hash(fn_json)
    assert len({fn_a, fn_b, fn_json}) == 1


def test_attached_function_hash_empty_params_variants() -> None:
    fn_none = _make_attached_function(params=None)
    fn_empty_str = _make_attached_function(params=cast(Any, ""))
    fn_empty_dict = _make_attached_function(params={})

    assert fn_none == fn_empty_str
    assert fn_none == fn_empty_dict
    assert hash(fn_none) == hash(fn_empty_str)
    assert hash(fn_none) == hash(fn_empty_dict)
    assert len({fn_none, fn_empty_str, fn_empty_dict}) == 1
