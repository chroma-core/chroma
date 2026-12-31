import base64
from io import BytesIO
from typing import Any, Dict, List
from unittest.mock import MagicMock, patch

import numpy as np
import pytest

from chromadb.utils.embedding_functions.roboflow_embedding_function import (
    RoboflowEmbeddingFunction,
)

pytest.importorskip("PIL", reason="pillow not installed")


def _embed(image: Any) -> Dict[str, Any]:
    """Embed a single image with a mocked Roboflow API and return the request payload."""
    ef = RoboflowEmbeddingFunction(api_key="test-key")
    response = MagicMock()
    response.json.return_value = {"embeddings": [[0.1, 0.2, 0.3]]}
    calls: List[Dict[str, Any]] = []

    def fake_post(url: str, json: Dict[str, Any]) -> MagicMock:
        calls.append(json)
        return response

    with patch.object(ef._httpx, "post", side_effect=fake_post):
        embeddings = ef([image])

    assert len(embeddings) == 1
    assert len(calls) == 1
    return calls[0]


@pytest.mark.parametrize(
    "image",
    [
        np.zeros((4, 4, 3), dtype=np.uint8),  # RGB
        np.zeros((4, 4), dtype=np.uint8),  # 8-bit grayscale
        np.zeros((4, 4, 4), dtype=np.uint8),  # RGBA, e.g. a transparent PNG
        np.zeros((4, 4, 2), dtype=np.uint8),  # grayscale + alpha
    ],
    ids=["rgb", "grayscale", "rgba", "grayscale_alpha"],
)
def test_images_are_encoded_as_jpeg(image: Any) -> None:
    from PIL import Image

    payload = _embed(image)

    assert payload["image"]["type"] == "base64"
    decoded = Image.open(BytesIO(base64.b64decode(payload["image"]["value"])))
    assert decoded.format == "JPEG"
    assert decoded.size == (4, 4)
