"""Public embedded-client sparse metadata transport and Search regression."""
from pathlib import Path
from typing import Any, cast

from chromadb.api.client import Client

import chromadb
import pytest
from chromadb.errors import InvalidArgumentError
from chromadb import K, Knn, Search
from chromadb.api.types import Schema, SparseVector, SparseVectorIndexConfig
from chromadb.config import Settings


def test_sparse_metadata_public_roundtrip(tmp_path: Path) -> None:
    client = chromadb.PersistentClient(
        path=str(tmp_path),
        settings=Settings(_env_file=None, anonymized_telemetry=False),  # type: ignore[call-arg]
    )
    try:
        schema = Schema()
        schema.create_index(key="sparse", config=SparseVectorIndexConfig(bm25=False))
        collection = client.create_collection(
            "sparse-roundtrip", schema=schema, embedding_function=None
        )
        vector = SparseVector(indices=[1], values=[2.0], labels=["token"])
        empty = SparseVector(indices=[], values=[], labels=[])
        collection.add(
            ids=["a", "b"],
            embeddings=[[1.0, 0.0], [0.0, 1.0]],
            metadatas=[
                {"sparse": vector, "scalar": True, "array": [1, 2]},
                {"sparse": empty},
            ],
        )
        metadata = collection.get(ids=["a", "b"])["metadatas"]
        assert metadata is not None
        assert metadata[0]["sparse"] == vector
        assert metadata[1]["sparse"] == empty
        assert metadata[0]["scalar"] is True
        assert metadata[0]["array"] == [1, 2]
        query = collection.query(query_embeddings=[[1.0, 0.0]], n_results=2)
        assert query["metadatas"] is not None
        assert query["metadatas"][0][0]["sparse"] == vector
        search = (
            Search()
            .rank(Knn(query=vector, key="sparse", limit=10))
            .select(K.SCORE, "sparse")
        )
        result = collection.search(search)
        # b is empty: it shares no dimension with the query, so it is not a candidate.
        assert result["ids"] == [["a"]]
        assert result["scores"] == [[-3.0]]
        assert result["metadatas"][0][0]["sparse"] == vector
        assert collection.search(search.where(K.ID.is_in(["b"])))["ids"] == [[]]
        assert collection.search(search.where(K.ID.not_in(["a"])))["ids"] == [[]]
        mixed = search.where({"$and": [{"#id": {"$eq": "a"}}, {"scalar": True}]})
        assert collection.search(mixed)["ids"] == [["a"]]
        # As in distributed Chroma, #id is the record id only for equality with a string, and #score is not a
        # metadata key: these filters match no record.
        no_match_filters: list[dict[str, Any]] = [
            {"#score": {"$eq": 0}},
            {"#id": {"$eq": 1}},
        ]
        for no_match_filter in no_match_filters:
            assert collection.search(search.where(no_match_filter))["ids"] == [[]]
        # The parsing of the request, shared with distributed Chroma, rejects $gt on a string.
        with pytest.raises(InvalidArgumentError, match="Invalid where clause"):
            collection.search(search.where({"#id": {"$gt": "a"}}))
        collection.update(ids=["a"], metadatas=[{"sparse": empty}])
        collection.upsert(
            ids=["b"], embeddings=[[0.0, 1.0]], metadatas=[{"sparse": vector}]
        )
        assert collection.search(search)["ids"] == [["b"]]
        collection.update(ids=["b"], metadatas=[{"sparse": None}])
        assert collection.search(search)["ids"] == [[]]
        final = collection.get(ids=["b"])["metadatas"]
        assert final is not None
        assert final[0] is None or "sparse" not in final[0]
    finally:
        cast(Client, client)._system.stop()


def test_bm25_scores_of_chroma_cloud(tmp_path: Path) -> None:
    """BM25 with IDF on the embedded client: the scores Chroma Cloud gives once the collection is indexed."""
    from chromadb.utils.embedding_functions import ChromaBm25EmbeddingFunction

    client = chromadb.PersistentClient(
        path=str(tmp_path),
        settings=Settings(_env_file=None, anonymized_telemetry=False),  # type: ignore[call-arg]
    )
    try:
        schema = Schema()
        schema.create_index(
            key="doc_bm25",
            config=SparseVectorIndexConfig(
                source_key=K.DOCUMENT,
                embedding_function=ChromaBm25EmbeddingFunction(),
                bm25=True,
            ),
        )
        collection = client.create_collection(
            "bm25-cloud", schema=schema, embedding_function=None
        )
        documents = [
            "The quick brown fox jumps over the lazy dog",
            "A fast auburn fox leaps over a sleepy canine",
            "Machine learning is a subset of artificial intelligence",
            "Grandma bakes an apple pie every Sunday",
        ] + [f"filler number {i} about the topic tech" for i in range(300)]
        ids = ["fox1", "fox2", "ml", "pie"] + [f"f{i}" for i in range(300)]
        collection.add(
            ids=ids,
            embeddings=[[float(i % 7), 1.0] for i in range(len(ids))],
            documents=documents,
        )
        result = collection.search(
            Search().rank(Knn(query="fox", key="doc_bm25")).limit(10).select(K.SCORE)
        )
        # The score Chroma Cloud gives for these 304 records, 2 of them containing "fox", once indexed: -12.50207.
        assert result["ids"] == [["fox1", "fox2"]]
        for score in result["scores"][0]:
            assert abs(score - (-12.50207)) < 5e-6
    finally:
        cast(Client, client)._system.stop()


def test_metadata_response_is_read_once(tmp_path: Path, monkeypatch: Any) -> None:
    client = cast(
        Client,
        chromadb.PersistentClient(
            path=str(tmp_path),
            settings=Settings(_env_file=None, anonymized_telemetry=False),  # type: ignore[call-arg]
        ),
    )
    try:
        schema = Schema().create_index(
            key="sparse", config=SparseVectorIndexConfig(bm25=False)
        )
        collection = client.create_collection(
            "metadata-read-once", schema=schema, embedding_function=None
        )
        vector = SparseVector(indices=[1], values=[2.0], labels=["token"])
        empty = SparseVector(indices=[], values=[], labels=[])
        collection.add(
            ids=["a", "b"],
            embeddings=[[1.0, 0.0], [0.0, 1.0]],
            metadatas=[
                {"sparse": vector, "scalar": True, "array": [1, 2]},
                {"sparse": empty},
            ],
        )
        collection.add(ids=["c"], embeddings=[[0.5, 0.5]])
        bindings = cast(Any, client._server).bindings

        class ResponseReads:
            def __init__(self, response: Any) -> None:
                self.response = response
                self.count = 0

            @property
            def metadatas(self) -> Any:
                self.count += 1
                return self.response.metadatas

            def __getattr__(self, name: str) -> Any:
                return getattr(self.response, name)

        reads: list[ResponseReads] = []

        class ObserveBindings:
            def get(self, *args: Any, **kwargs: Any) -> Any:
                response = ResponseReads(bindings.get(*args, **kwargs))
                reads.append(response)
                return response

            def query(self, *args: Any, **kwargs: Any) -> Any:
                response = ResponseReads(bindings.query(*args, **kwargs))
                reads.append(response)
                return response

            def __getattr__(self, name: str) -> Any:
                return getattr(bindings, name)

        monkeypatch.setattr(client._server, "bindings", ObserveBindings())
        result = collection.get(include=["metadatas"])
        assert reads[-1].count == 1
        assert result["metadatas"] is not None
        by_id = dict(zip(result["ids"], result["metadatas"]))
        assert by_id["a"] == {"sparse": vector, "scalar": True, "array": [1, 2]}
        assert by_id["b"] == {"sparse": empty}
        assert by_id["c"] is None
        query = collection.query(
            query_embeddings=[[1.0, 0.0], [0.0, 1.0]],
            n_results=3,
            include=["metadatas"],
        )
        assert reads[-1].count == 1
        assert query["metadatas"] is not None
        for ids, metadatas in zip(query["ids"], query["metadatas"]):
            assert dict(zip(ids, metadatas)) == by_id
        assert collection.get(include=[])["metadatas"] is None
        assert reads[-1].count == 1
        assert (
            collection.query(query_embeddings=[[1.0, 0.0]], include=[])["metadatas"]
            is None
        )
        assert reads[-1].count == 1
        empty_result = collection.get(ids=["missing"], include=["metadatas"])
        assert empty_result["ids"] == [] and empty_result["metadatas"] == []
        assert reads[-1].count == 1
    finally:
        client._system.stop()
