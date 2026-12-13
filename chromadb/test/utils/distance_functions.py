from chromadb.utils.distance_functions import cosine
import numpy as np


def test_cosine_zero() -> None:
    x = np.array([0.0, 0.0], dtype=np.float16)
    assert cosine(x, x) == 1.0


def test_cosine_tiny_nonzero_vector() -> None:
    # The float32 squared norm of this vector underflows to 0.0; the
    # distance used to come out as -9999.0 and outrank an exact match.
    query = np.array([1.0, 0.0, 0.0, 0.0], dtype=np.float32)
    almost_orthogonal = np.array([1e-26, 1e-25, 0.0, 0.0], dtype=np.float32)
    distance = cosine(almost_orthogonal, query)
    assert 0.0 <= distance <= 2.0
    assert abs(distance - 0.900496) < 1e-6
    # A tiny vector pointing the same way as the query is an exact match
    # directionally, not a hugely negative distance.
    tiny_same_direction = np.array([1e-25, 0.0, 0.0, 0.0], dtype=np.float32)
    assert cosine(tiny_same_direction, query) == 0.0
    # Ranking: exact match first, then almost-orthogonal, then orthogonal.
    exact = np.array([1.0, 0.0, 0.0, 0.0], dtype=np.float32)
    orthogonal = np.array([0.0, 1.0, 0.0, 0.0], dtype=np.float32)
    distances = [cosine(v, query) for v in (exact, almost_orthogonal, orthogonal)]
    assert distances == sorted(distances)
