from concurrent.futures import ThreadPoolExecutor
import uuid
from chromadb.api import ClientAPI
from chromadb.errors import ChromaError, UniqueConstraintError
from chromadb.test.conftest import multi_region_test


@multi_region_test
def test_duplicate_collection_create(
    client: ClientAPI,
) -> None:
    client.reset()

    client.create_collection(
        name="test",
        metadata={"hnsw:construction_ef": 128, "hnsw:search_ef": 128, "hnsw:M": 128},
    )

    try:
        client.create_collection(
            name="test",
            metadata={
                "hnsw:construction_ef": 128,
                "hnsw:search_ef": 128,
                "hnsw:M": 128,
            },
        )
        assert False, "Expected exception"
    except Exception as e:
        print("Collection creation failed as expected with error ", e)
        assert "already exists" in e.args[0] or isinstance(e, UniqueConstraintError)


def test_not_existing_collection_delete(
    client: ClientAPI,
) -> None:
    try:
        client.delete_collection(
            name="test101",
        )
        assert False, "Expected exception"
    except Exception as e:
        print("Collection deletion failed as expected with error ", e)
        assert "does not exist" in e.args[0]


# TODO: Spanner emulator only supports one transaction at a time
def test_multithreaded_get_or_create(client: ClientAPI) -> None:
    N_THREADS = 50
    new_name = str(uuid.uuid4())

    def create_maybe_delete_collection(i: int) -> None:
        try:
            coll = client.get_or_create_collection(new_name)
            assert coll.name == new_name
        except ChromaError as e:
            if "concurrent" not in e.message():
                raise e

        try:
            if i % 2 == 0:
                client.delete_collection(new_name)
        except ChromaError as e:
            if "does not exist" not in e.message():
                raise e

    # Stress to trigger a potential race condition
    with ThreadPoolExecutor(max_workers=N_THREADS) as executor:
        futures = [
            executor.submit(create_maybe_delete_collection, i) for i in range(N_THREADS)
        ]
        for future in futures:
            try:
                future.result()
            except Exception as e:
                assert False, f"Thread raised an exception: {e}"


def test_cosine_collection_rejects_zero_vectors(client: ClientAPI) -> None:
    import pytest

    client.reset()
    collection = client.create_collection(
        name="cosine_zero", metadata={"hnsw:space": "cosine"}
    )
    collection.add(ids=["same", "opp"], embeddings=[[1.0, 0.0], [-1.0, 0.0]])

    # A zero-vector document has no defined cosine distance and must not
    # be stored to later match everything at distance 1.0.
    with pytest.raises(ValueError, match="zero vector"):
        collection.add(ids=["zero_doc"], embeddings=[[0.0, 0.0]])
    with pytest.raises(ValueError, match="zero vector"):
        collection.upsert(ids=["zero_doc"], embeddings=[[0.0, 0.0]])
    with pytest.raises(ValueError, match="zero vector"):
        collection.update(ids=["same"], embeddings=[[0.0, 0.0]])

    # Same for a zero-vector query; a tiny non-zero query still works.
    with pytest.raises(ValueError, match="zero vector"):
        collection.query(query_embeddings=[[0.0, 0.0]], n_results=2)
    result = collection.query(query_embeddings=[[1e-9, 0.0]], n_results=2)
    assert result["ids"][0][0] == "same"


def test_l2_collection_accepts_zero_vectors(client: ClientAPI) -> None:
    client.reset()
    collection = client.create_collection(name="l2_zero")
    collection.add(ids=["zero_doc"], embeddings=[[0.0, 0.0]])
    result = collection.query(query_embeddings=[[0.0, 0.0]], n_results=1)
    assert result["ids"][0] == ["zero_doc"]
