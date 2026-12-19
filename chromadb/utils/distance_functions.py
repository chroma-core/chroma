"""
These functions match what the spec of hnswlib is.
"""
from typing import Union, cast
import numpy as np
from numpy.typing import NDArray

Vector = NDArray[Union[np.int32, np.float32, np.int16, np.float16]]


def l2(x: Vector, y: Vector) -> float:
    return (np.linalg.norm(x - y) ** 2).item()


def cosine(x: Vector, y: Vector) -> float:
    # Compute in float64: in float32 the squared norm of a tiny non-zero
    # vector (e.g. [1e-26, 1e-25]) underflows to 0.0 while the dot product
    # stays non-zero, so dividing by norm + epsilon produced distances far
    # outside [0, 2] (e.g. -9999.0) that hijacked nearest-neighbour ranking.
    x64 = x.astype(np.float64, copy=False)
    y64 = y.astype(np.float64, copy=False)
    norm_x = np.linalg.norm(x64)
    norm_y = np.linalg.norm(y64)
    if norm_x == 0.0 or norm_y == 0.0:
        # Cosine distance is undefined for a zero vector; hnswlib's spec
        # (and the previous epsilon behaviour) reports 1.0.
        return 1.0
    distance = 1.0 - np.dot(x64, y64) / (norm_x * norm_y)
    # Clamp rounding noise (e.g. -1e-16 for identical vectors) to the
    # valid cosine distance range.
    # Keep `distance` first in both calls: max(0.0, nan) is 0.0, which would
    # rank a NaN embedding as a perfect match; max(nan, 0.0) stays nan.
    return cast(float, float(min(max(distance, 0.0), 2.0)))


def ip(x: Vector, y: Vector) -> float:
    return cast(float, (1.0 - np.dot(x, y)).item())
