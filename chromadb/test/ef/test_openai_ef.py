import os
from unittest.mock import MagicMock

import pytest

from chromadb.utils.embedding_functions.openai_embedding_function import (
    OpenAIEmbeddingFunction,
)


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


def _mock_embedding_response() -> MagicMock:
    response = MagicMock()
    response.data = [MagicMock(embedding=[0.1, 0.2, 0.3])]
    return response


def test_azure_deployment_alias_and_model_routing() -> None:
    pytest.importorskip("openai", reason="openai not installed")
    ef = OpenAIEmbeddingFunction(
        api_key="test-key",
        model_name="text-embedding-ada-002",
        api_base="https://example.openai.azure.com",
        api_type="azure",
        api_version="2023-05-15",
        azure_deployment="my-embedding-deployment",
    )
    assert ef.deployment_id == "my-embedding-deployment"
    ef.client = MagicMock()
    ef.client.embeddings.create.return_value = _mock_embedding_response()
    embeddings = ef(["hello world"])
    assert len(embeddings) == 1
    ef.client.embeddings.create.assert_called_once_with(
        model="my-embedding-deployment", input=["hello world"]
    )


def test_azure_deployment_conflicting_alias_raises() -> None:
    pytest.importorskip("openai", reason="openai not installed")
    with pytest.raises(ValueError, match="must match"):
        OpenAIEmbeddingFunction(
            api_key="test-key",
            api_base="https://example.openai.azure.com",
            api_type="azure",
            api_version="2023-05-15",
            deployment_id="deployment-a",
            azure_deployment="deployment-b",
        )
