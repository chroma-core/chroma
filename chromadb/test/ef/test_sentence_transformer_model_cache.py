from typing import Any, List, Tuple
from unittest.mock import patch

import pytest

pytest.importorskip(
    "sentence_transformers", reason="sentence_transformers not installed"
)

from chromadb.utils.embedding_functions.huggingface_sparse_embedding_function import (  # noqa: E402
    HuggingFaceSparseEmbeddingFunction,
)
from chromadb.utils.embedding_functions.sentence_transformer_embedding_function import (  # noqa: E402
    SentenceTransformerEmbeddingFunction,
)


class _FakeModel:
    loads: List[Tuple[str, str, Any]] = []

    def __init__(self, model_name_or_path: str, device: str, **kwargs: Any) -> None:
        self.revision = kwargs.get("revision")
        _FakeModel.loads.append((model_name_or_path, device, self.revision))


@pytest.mark.parametrize(
    "ef_class, loader",
    [
        (SentenceTransformerEmbeddingFunction, "SentenceTransformer"),
        (HuggingFaceSparseEmbeddingFunction, "SparseEncoder"),
    ],
)
def test_model_cache_keys_on_kwargs_and_device(ef_class: Any, loader: str) -> None:
    # Two revisions of one model ID hold different weights; reusing the first
    # one's model would embed with weights other than those in the config.
    ef_class.models.clear()
    _FakeModel.loads.clear()
    with patch(f"sentence_transformers.{loader}", _FakeModel):
        a = ef_class(model_name="org/embedder", device="cpu", revision="rev-a")
        b = ef_class(model_name="org/embedder", device="cpu", revision="rev-b")
        a_again = ef_class(model_name="org/embedder", device="cpu", revision="rev-a")
        other_device = ef_class(
            model_name="org/embedder", device="mps", revision="rev-a"
        )

    assert a._model.revision == "rev-a"
    assert b._model.revision == "rev-b"
    assert a_again._model is a._model
    assert other_device._model is not a._model
    assert len(_FakeModel.loads) == 3
    ef_class.models.clear()
