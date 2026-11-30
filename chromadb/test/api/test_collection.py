from concurrent.futures import ThreadPoolExecutor
import numpy as np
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


def test_embeddings_come_back_as_float32(client: ClientAPI) -> None:
    client.reset()
    collection = client.create_collection(name="float32-embeddings")
    collection.add(ids=["a", "b"], embeddings=[[0.1, 0.2, 0.3], [0.4, 0.5, 0.6]])

    got = collection.get(include=["embeddings"])
    assert got["embeddings"].dtype == np.float32

    peeked = collection.peek()
    assert peeked["embeddings"].dtype == np.float32

    queried = collection.query(
        query_embeddings=[[0.1, 0.2, 0.3]], n_results=2, include=["embeddings"]
    )
    for embedding in queried["embeddings"][0]:
        assert embedding.dtype == np.float32
