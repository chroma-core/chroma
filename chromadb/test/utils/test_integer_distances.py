import numpy as np

from chromadb.utils.distance_functions import ip, l2


def test_l2_integer_subtraction() -> None:
    for dtype in (np.int16, np.int32):
        limit = int(np.iinfo(dtype).max)
        x = np.array([limit], dtype=dtype)
        assert l2(x, -x) == float((2 * limit) ** 2)


def test_ip_integer_dot_product() -> None:
    for dtype, value in ((np.int16, 256), (np.int32, 65536)):
        x = np.array([value], dtype=dtype)
        assert ip(x, x) == 1.0 - value**2
