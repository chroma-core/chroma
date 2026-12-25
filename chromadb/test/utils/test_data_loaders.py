from typing import Any, List, Optional

import numpy as np

from chromadb.utils.data_loaders import ImageLoader


class FakeImage:
    def __init__(self, uri: str, closed: List[str]) -> None:
        self.uri = uri
        self.closed = closed

    def __enter__(self) -> "FakeImage":
        return self

    def __exit__(self, *args: Any) -> None:
        self.closed.append(self.uri)

    def __array__(self, dtype: Any = None, copy: Any = None) -> Any:
        return np.array([1, 2, 3], dtype=dtype)


class FakePILImage:
    def __init__(self) -> None:
        self.closed: List[str] = []

    def open(self, uri: str) -> FakeImage:
        return FakeImage(uri, self.closed)


def test_image_loader_closes_opened_images() -> None:
    loader = ImageLoader.__new__(ImageLoader)
    fake_pil = FakePILImage()
    loader._PILImage = fake_pil  # type: ignore[attr-defined]
    loader._max_workers = 2  # type: ignore[attr-defined]

    images = loader(["a.png", None, "b.png"])

    assert [None if image is None else image.tolist() for image in images] == [
        [1, 2, 3],
        None,
        [1, 2, 3],
    ]
    assert sorted(fake_pil.closed) == ["a.png", "b.png"]
