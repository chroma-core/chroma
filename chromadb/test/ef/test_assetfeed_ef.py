import numpy as np
import pytest
from unittest.mock import MagicMock

from chromadb.utils.embedding_functions import config_to_embedding_function
from chromadb.utils.embedding_functions.assetfeed_embedding_function import (
    AssetFeedEmbeddingFunction,
)


def _fake_response(inputs: list, dim: int = 4) -> MagicMock:
    resp = MagicMock()
    resp.status_code = 200
    # Return items out of order to check sorting by index.
    resp.json.return_value = {
        "data": [
            {"index": i, "embedding": [float(i)] * dim}
            for i in reversed(range(len(inputs)))
        ]
    }
    return resp


def _make_ef(monkeypatch: pytest.MonkeyPatch, **kwargs) -> AssetFeedEmbeddingFunction:  # type: ignore
    monkeypatch.setenv("ASSETFEED_API_KEY", "test-key")
    ef = AssetFeedEmbeddingFunction(**kwargs)
    ef._session = MagicMock()
    ef._session.post.side_effect = lambda url, json, timeout: _fake_response(
        json["input"]
    )
    return ef


def test_batches_and_input_type(monkeypatch: pytest.MonkeyPatch) -> None:
    ef = _make_ef(monkeypatch, dimensions=256)
    out = ef(["x"] * 130)
    assert len(out) == 130
    assert all(isinstance(e, np.ndarray) for e in out)
    calls = ef._session.post.call_args_list
    assert [len(c.kwargs["json"]["input"]) for c in calls] == [64, 64, 2]
    assert all(c.kwargs["json"]["input_type"] == "document" for c in calls)
    assert all(c.kwargs["json"]["dimensions"] == 256 for c in calls)

    ef.embed_query(["q"])
    assert ef._session.post.call_args.kwargs["json"]["input_type"] == "query"


def test_sorted_by_index(monkeypatch: pytest.MonkeyPatch) -> None:
    ef = _make_ef(monkeypatch)
    out = ef(["a", "b", "c"])
    assert [float(e[0]) for e in out] == [0.0, 1.0, 2.0]


def test_http_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    ef = _make_ef(monkeypatch)
    resp = MagicMock()
    resp.status_code = 402
    ef._session.post.side_effect = None
    ef._session.post.return_value = resp
    with pytest.raises(RuntimeError, match="credits"):
        ef(["a"])


def test_config_roundtrip(monkeypatch: pytest.MonkeyPatch) -> None:
    ef = _make_ef(monkeypatch, dimensions=512)
    config = ef.get_config()
    AssetFeedEmbeddingFunction.validate_config(config)
    rebuilt = config_to_embedding_function({"name": ef.name(), "config": config})
    assert isinstance(rebuilt, AssetFeedEmbeddingFunction)
    assert rebuilt.get_config() == config
    assert rebuilt.default_space() == "cosine"


def test_invalid_dimensions(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ASSETFEED_API_KEY", "test-key")
    with pytest.raises(ValueError):
        AssetFeedEmbeddingFunction(dimensions=300)


def test_missing_key(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("ASSETFEED_API_KEY", raising=False)
    with pytest.raises(ValueError):
        AssetFeedEmbeddingFunction()
