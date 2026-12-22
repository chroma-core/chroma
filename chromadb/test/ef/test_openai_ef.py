import os
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import pytest

from chromadb.utils.embedding_functions.openai_embedding_function import (
    OpenAIEmbeddingFunction,
)


@pytest.mark.parametrize("indices", [(1, 0), (None, None)])
def test_embedding_order(indices: tuple) -> None:
    pytest.importorskip("openai")
    with patch("openai.OpenAI") as client:
        client.return_value.embeddings.create.return_value.data = [
            SimpleNamespace(index=indices[0], embedding=[0.0, 1.0]),
            SimpleNamespace(index=indices[1], embedding=[1.0, 0.0]),
        ]
        ef = OpenAIEmbeddingFunction(api_key="test")
        embeddings = ef(["first", "second"])

    expected = [[1.0, 0.0], [0.0, 1.0]]
    if indices[0] is None:
        expected.reverse()
    np.testing.assert_array_equal(embeddings, expected)


@pytest.mark.parametrize("indices", [(0, 0), (0, 2), (0, None), (0,), (True, False)])
def test_invalid_embedding_indices(indices: tuple) -> None:
    pytest.importorskip("openai")
    with patch("openai.OpenAI") as client:
        client.return_value.embeddings.create.return_value.data = [
            SimpleNamespace(index=index, embedding=[1.0]) for index in indices
        ]
        ef = OpenAIEmbeddingFunction(api_key="test")
        with pytest.raises(ValueError, match="indices"):
            ef(["first", "second"])


def test_with_embedding_dimensions() -> None:
    if os.environ.get("OPENAI_API_KEY") is None:
        pytest.skip("OPENAI_API_KEY not set")
    ef = OpenAIEmbeddingFunction(
        api_key=os.environ["OPENAI_API_KEY"],
        model_name="text-embedding-3-small",
        dimensions=64,
    )
    embeddings = ef(["hello world"])
    assert embeddings is not None
    assert len(embeddings) == 1
    assert len(embeddings[0]) == 64


def test_with_embedding_dimensions_not_working_with_old_model() -> None:
    if os.environ.get("OPENAI_API_KEY") is None:
        pytest.skip("OPENAI_API_KEY not set")
    ef = OpenAIEmbeddingFunction(api_key=os.environ["OPENAI_API_KEY"], dimensions=64)
    with pytest.raises(
        Exception, match="This model does not support specifying dimensions"
    ):
        ef(["hello world"])


def test_with_incorrect_api_key() -> None:
    pytest.importorskip("openai", reason="openai not installed")
    ef = OpenAIEmbeddingFunction(api_key="incorrect_api_key", dimensions=64)
    with pytest.raises(Exception, match="Incorrect API key provided"):
        ef(["hello world"])
