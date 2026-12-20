import pytest

from chromadb.base_types import SparseVector
from chromadb.utils.sparse_embedding_utils import normalize_sparse_vector


def test_normalize_sparse_vector_sorts_indices_values_and_labels() -> None:
    vec = normalize_sparse_vector(
        indices=[5, 1, 3],
        values=[0.5, 0.1, 0.3],
        labels=["e", "a", "c"],
    )
    assert vec == SparseVector(
        indices=[1, 3, 5],
        values=[0.1, 0.3, 0.5],
        labels=["a", "c", "e"],
    )


def test_normalize_sparse_vector_empty_inputs() -> None:
    assert normalize_sparse_vector([], []) == SparseVector(
        indices=[], values=[], labels=None
    )
    assert normalize_sparse_vector([], [], labels=[]) == SparseVector(
        indices=[], values=[], labels=[]
    )


@pytest.mark.parametrize(
    "indices,values",
    [
        ([2, 1], [0.5]),
        ([1], [0.5, 0.3]),
        ([], [0.5]),
        ([1, 2], []),
    ],
)
def test_normalize_sparse_vector_rejects_mismatched_values_length(
    indices: list[int], values: list[float]
) -> None:
    with pytest.raises(
        ValueError, match="indices and values must have the same length"
    ):
        normalize_sparse_vector(indices, values)


@pytest.mark.parametrize(
    "indices,values,labels",
    [
        ([2, 1], [0.5, 0.3], ["a"]),
        ([1], [0.5], ["a", "b"]),
        ([], [], ["extra"]),
        ([1, 2], [0.1, 0.2], []),
    ],
)
def test_normalize_sparse_vector_rejects_mismatched_labels_length(
    indices: list[int], values: list[float], labels: list[str]
) -> None:
    with pytest.raises(ValueError, match="labels must have the same length"):
        normalize_sparse_vector(indices, values, labels=labels)


def test_normalize_sparse_vector_rejects_duplicate_and_negative_indices() -> None:
    with pytest.raises(ValueError, match="strictly ascending"):
        normalize_sparse_vector([2, 1, 2], [0.1, 0.2, 0.3])

    with pytest.raises(ValueError, match="non-negative"):
        normalize_sparse_vector([1, -1], [0.1, 0.2])
