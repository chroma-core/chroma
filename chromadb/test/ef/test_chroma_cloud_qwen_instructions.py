from unittest.mock import MagicMock

import httpx
import pytest

from chromadb.utils.embedding_functions.chroma_cloud_qwen_embedding_function import (
    ChromaCloudQwenEmbeddingFunction,
    ChromaCloudQwenEmbeddingModel,
    ChromaCloudQwenEmbeddingTarget,
)


@pytest.fixture
def make_embedding_function(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("CHROMA_API_KEY", "test-key")
    monkeypatch.setattr(httpx, "Client", MagicMock())

    def make(**kwargs):
        return ChromaCloudQwenEmbeddingFunction(
            model=ChromaCloudQwenEmbeddingModel.QWEN3_EMBEDDING_0p6B,
            task="nl_to_code",
            **kwargs,
        )

    return make


def test_default_instructions_are_isolated(make_embedding_function, monkeypatch):
    first = make_embedding_function()
    second = make_embedding_function()
    target = ChromaCloudQwenEmbeddingTarget.QUERY
    original = second.get_config()["instructions"]["nl_to_code"]["query"]

    monkeypatch.setitem(first.instructions["nl_to_code"], target, "changed")

    assert second.get_config()["instructions"]["nl_to_code"]["query"] == original
    third = make_embedding_function()
    assert third.get_config()["instructions"]["nl_to_code"]["query"] == original


def test_custom_instructions_are_copied(make_embedding_function):
    target = ChromaCloudQwenEmbeddingTarget.QUERY
    instructions = {
        "nl_to_code": {
            ChromaCloudQwenEmbeddingTarget.DOCUMENTS: "document instruction",
            target: "original",
        }
    }
    embedding_function = make_embedding_function(instructions=instructions)

    instructions["nl_to_code"][target] = "changed"

    assert (
        embedding_function.get_config()["instructions"]["nl_to_code"]["query"]
        == "original"
    )
    del instructions["nl_to_code"]
    assert embedding_function.get_config()["instructions"]["nl_to_code"] == {
        "documents": "document instruction",
        "query": "original",
    }


def test_reconstructed_instructions_are_independent(make_embedding_function):
    original = make_embedding_function()
    config = original.get_config()
    restored = ChromaCloudQwenEmbeddingFunction.build_from_config(config)
    assert restored.get_config() == config

    config["instructions"]["nl_to_code"]["query"] = "changed"

    assert restored.get_config() == original.get_config()
