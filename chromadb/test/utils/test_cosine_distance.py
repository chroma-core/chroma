from typing import Type, Union, cast

import numpy as np
import pytest

from chromadb.utils.distance_functions import Vector, cosine


@pytest.mark.parametrize(
    "x_dtype,y_dtype,x_value,y_value",
    [
        (np.int16, np.int16, 20_000, 20_000),
        (np.int32, np.int32, 200_000, 200_000),
        (np.int16, np.int32, 20_000, 200_000),
        (np.int32, np.int16, 200_000, 20_000),
        (np.float32, np.float32, 20_000, 20_000),
    ],
)
@pytest.mark.parametrize("sign,expected", [(1, 0.0), (-1, 2.0)])
def test_cosine_collinear_vectors(
    x_dtype: Type[Union[np.int16, np.int32, np.float32]],
    y_dtype: Type[Union[np.int16, np.int32, np.float32]],
    x_value: int,
    y_value: int,
    sign: int,
    expected: float,
) -> None:
    x = cast(Vector, np.array([x_value, 0], dtype=x_dtype))
    y = cast(Vector, np.array([sign * y_value, 0], dtype=y_dtype))

    assert cosine(x, y) == pytest.approx(expected, abs=1e-6)
