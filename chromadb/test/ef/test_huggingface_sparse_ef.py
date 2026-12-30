import sys
from types import ModuleType
from typing import Any, List
import numpy as np
import pytest

from chromadb.utils.embedding_functions.huggingface_sparse_embedding_function import (
    HuggingFaceSparseEmbeddingFunction,
)


class _FakeTensor:
    def __init__(
        self, data: np.ndarray[Any, Any], on_cpu: bool = False, detached: bool = False
    ) -> None:
        self._data = data
        self._on_cpu = on_cpu
        self._detached = detached

    def detach(self) -> "_FakeTensor":
        return _FakeTensor(self._data, on_cpu=self._on_cpu, detached=True)

    def cpu(self) -> "_FakeTensor":
        return _FakeTensor(self._data, on_cpu=True, detached=self._detached)

    def numpy(self) -> np.ndarray[Any, Any]:
        if not self._on_cpu:
            raise TypeError(
                "can't convert cuda:0 device type tensor to numpy. "
                "Use Tensor.cpu() to copy the tensor to host memory first."
            )
        if not self._detached:
            raise RuntimeError(
                "Can't call numpy() on Tensor that requires grad. "
                "Use tensor.detach().numpy() instead."
            )
        return self._data


class _FakeSparseTensor:
    def __init__(
        self, data: np.ndarray[Any, Any], on_cpu: bool = False, detached: bool = False
    ) -> None:
        self._data = data
        self._on_cpu = on_cpu
        self._detached = detached

    def to_dense(self) -> _FakeTensor:
        return _FakeTensor(self._data, on_cpu=self._on_cpu, detached=self._detached)


def _install_fake_sentence_transformers(
    monkeypatch: pytest.MonkeyPatch,
    doc_outputs: List[Any],
    query_outputs: List[Any],
) -> None:
    class _FakeSparseEncoder:
        def __init__(self, model_name_or_path: str, device: str, **kwargs: Any) -> None:
            self.model_name_or_path = model_name_or_path
            self.device = device

        def encode_document(self, texts: List[str]) -> List[Any]:
            return doc_outputs

        def encode_query(self, texts: List[str]) -> List[Any]:
            return query_outputs

    fake_module = ModuleType("sentence_transformers")
    fake_module.SparseEncoder = _FakeSparseEncoder  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "sentence_transformers", fake_module)
    monkeypatch.setattr(HuggingFaceSparseEmbeddingFunction, "models", {})


def test_call_moves_gpu_sparse_and_dense_tensors_to_cpu(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install_fake_sentence_transformers(
        monkeypatch,
        doc_outputs=[
            _FakeSparseTensor(np.array([0.0, 1.5, 0.0, 2.5])),
            _FakeTensor(np.array([3.0, 0.0, 4.0])),
        ],
        query_outputs=[],
    )

    ef = HuggingFaceSparseEmbeddingFunction(model_name="fake-splade-doc", device="cuda")
    vectors = ef(["hello", "world"])

    assert len(vectors) == 2
    assert vectors[0].indices == [1, 3]
    assert vectors[0].values == [1.5, 2.5]
    assert vectors[1].indices == [0, 2]
    assert vectors[1].values == [3.0, 4.0]


def test_embed_query_moves_gpu_sparse_and_dense_tensors_to_cpu(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install_fake_sentence_transformers(
        monkeypatch,
        doc_outputs=[],
        query_outputs=[
            _FakeSparseTensor(np.array([0.0, 0.5, 1.0])),
            _FakeTensor(np.array([0.0, 2.0, 0.0])),
        ],
    )

    ef = HuggingFaceSparseEmbeddingFunction(
        model_name="fake-splade-query",
        device="cuda",
        query_config={"task": "query"},
    )
    vectors = ef.embed_query(["hello", "world"])

    assert len(vectors) == 2
    assert vectors[0].indices == [1, 2]
    assert vectors[0].values == [0.5, 1.0]
    assert vectors[1].indices == [1]
    assert vectors[1].values == [2.0]
