import base64
import sys
from unittest.mock import MagicMock

import numpy as np
import pytest

from chromadb.utils.embedding_functions.morph_embedding_function import (
    MorphEmbeddingFunction,
)


@pytest.mark.parametrize("encoding", ["float", "base64"])
def test_morph_decodes_embeddings(
    encoding: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    openai = MagicMock()
    monkeypatch.setitem(sys.modules, "openai", openai)
    monkeypatch.setenv("MORPH_API_KEY", "test")
    client = openai.OpenAI.return_value
    ef = MorphEmbeddingFunction(encoding_format=encoding)
    expected = np.array([0.25, -0.5, 1.0], dtype=np.float32)
    value = (
        base64.b64encode(expected.tobytes()).decode("ascii")
        if encoding == "base64"
        else expected.tolist()
    )
    client.embeddings.create.return_value.data = [MagicMock(embedding=value)]

    result = ef(["hello"])

    assert client.embeddings.create.call_args.kwargs["encoding_format"] == encoding
    assert result[0].dtype == np.float32
    np.testing.assert_array_equal(result[0], expected)
