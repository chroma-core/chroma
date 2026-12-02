from __future__ import annotations

from typing import Any
from unittest.mock import Mock
from uuid import UUID

import pytest

from chromadb.api.models.Collection import Collection
from chromadb.api.types import HnswIndexConfig, Schema, VectorIndexConfig
from chromadb.types import Collection as CollectionModel


@pytest.mark.parametrize("serialized_schema", [None, {}], ids=["absent", "empty"])
def test_modify_configuration_without_schema(
    serialized_schema: dict[str, Any] | None,
) -> None:
    model = CollectionModel(
        id=UUID(int=0),
        name="test_collection",
        configuration_json={"hnsw": {"ef_search": 10}},
        serialized_schema=serialized_schema,
        metadata=None,
        dimension=None,
        tenant="default_tenant",
        database="default_database",
    )
    client = Mock()
    collection = Collection(client, model, embedding_function=None)

    collection.modify(configuration={"hnsw": {"ef_search": 20}})

    client._modify.assert_called_once()
    assert collection.configuration_json["hnsw"]["ef_search"] == 20
    assert model.serialized_schema == serialized_schema


def test_modify_configuration_updates_populated_schema() -> None:
    schema = Schema().create_index(
        config=VectorIndexConfig(hnsw=HnswIndexConfig(ef_search=10))
    )
    model = CollectionModel(
        id=UUID(int=0),
        name="test_collection",
        configuration_json={"hnsw": {"ef_search": 10}},
        serialized_schema=schema.serialize_to_json(),
        metadata=None,
        dimension=None,
        tenant="default_tenant",
        database="default_database",
    )
    client = Mock()
    collection = Collection(client, model, embedding_function=None)

    collection.modify(configuration={"hnsw": {"ef_search": 20}})

    client._modify.assert_called_once()
    assert collection.configuration_json["hnsw"]["ef_search"] == 20
    assert model.serialized_schema is not None
    updated_schema = Schema.deserialize_from_json(model.serialized_schema)
    assert updated_schema.defaults.float_list is not None
    assert updated_schema.defaults.float_list.vector_index is not None
    assert updated_schema.defaults.float_list.vector_index.config.hnsw is not None
    assert updated_schema.defaults.float_list.vector_index.config.hnsw.ef_search == 20
    embedding_index = updated_schema.keys["#embedding"].float_list
    assert embedding_index is not None
    assert embedding_index.vector_index is not None
    assert embedding_index.vector_index.config.hnsw is not None
    assert embedding_index.vector_index.config.hnsw.ef_search == 20
