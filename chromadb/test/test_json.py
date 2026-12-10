import datetime
import importlib
import sys

import numpy as np

from chromadb.utils import json as chroma_json

_MISSING = object()


def test_dumps_returns_bytes_and_round_trips():
    payload = {"name": "x", "values": [1, 2.5, True, None]}
    raw = chroma_json.dumps(payload)
    assert isinstance(raw, bytes)
    assert chroma_json.loads(raw) == payload


def test_dumps_serializes_numpy_arrays():
    raw = chroma_json.dumps(
        {"payload": np.array([[1, 2], [3, 4]])},
        option=chroma_json.OPT_SERIALIZE_NUMPY,
    )
    assert chroma_json.loads(raw) == {"payload": [[1, 2], [3, 4]]}


def test_loads_accepts_str_and_bytes():
    assert chroma_json.loads(b'{"a": 1}') == {"a": 1}
    assert chroma_json.loads('{"a": 1}') == {"a": 1}


def test_stdlib_fallback_without_meteorjson():
    """Python 3.9 path: meteorjson is not installed."""
    import chromadb.utils.json as module

    saved = sys.modules.pop("meteorjson", None)
    sys.modules["meteorjson"] = None
    try:
        importlib.reload(module)
        raw = module.dumps(
            {"payload": np.array([1, 2]), "at": datetime.datetime(2026, 1, 1)},
            option=module.OPT_SERIALIZE_NUMPY,
        )
        assert isinstance(raw, bytes)
        assert module.loads(raw) == {
            "payload": [1, 2],
            "at": "2026-01-01T00:00:00",
        }
    finally:
        sys.modules.pop("meteorjson", None)
        if saved is not None:
            sys.modules["meteorjson"] = saved
        importlib.reload(module)


def test_ignores_installed_upstream_orjson():
    """A stale orjson install must never be selected as the backend."""
    import types

    import chromadb.utils.json as module

    calls = []

    upstream = types.ModuleType("orjson")
    upstream.OPT_SERIALIZE_NUMPY = 99
    upstream.OPT_APPEND_NEWLINE = 100
    upstream.dumps = lambda *args, **kwargs: calls.append("dumps") or b"{}"
    upstream.loads = lambda *args, **kwargs: calls.append("loads") or {}

    saved = {name: sys.modules.get(name, _MISSING) for name in ("meteorjson", "orjson")}
    sys.modules["meteorjson"] = None
    sys.modules["orjson"] = upstream
    try:
        importlib.reload(module)
        raw = module.dumps({"a": 1})
        assert raw == b'{"a":1}'
        assert module.loads(raw) == {"a": 1}
        assert calls == []
    finally:
        for name, entry in saved.items():
            sys.modules.pop(name, None)
            if entry is not _MISSING:
                sys.modules[name] = entry
        importlib.reload(module)
