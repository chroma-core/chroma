from typing import Any, List

import numpy as np
import pytest
from hypothesis import assume, given, settings, strategies as st

from chromadb.api.types import Documents, Embeddings, Images
from chromadb.utils.embedding_functions.open_clip_embedding_function import (
    BATCH_SIZE,
    OpenCLIPEmbeddingFunction,
)


def _image(seed: int) -> Any:
    rng = np.random.default_rng(seed)
    # Vary the size, since only preprocessed images share a shape.
    return rng.integers(0, 256, size=(20 + seed % 7, 40, 3), dtype=np.uint8)


def _numbered_item(kind: str, i: int) -> Any:
    if kind == "image":
        return np.full((2, 2), i)
    return str(i) if kind == "text" else None


class _RecordingOpenCLIP(OpenCLIPEmbeddingFunction):
    """Replaces the model calls so that batching runs without open_clip."""

    def __init__(self) -> None:
        self.batches: List[Any] = []

    def _encode_images(self, images: Images) -> Embeddings:
        self.batches.append(("image", len(images)))
        return [np.array([1, image[0, 0]], dtype=np.float32) for image in images]

    def _encode_texts(self, texts: Documents) -> Embeddings:
        self.batches.append(("text", len(texts)))
        return [np.array([0, int(text)], dtype=np.float32) for text in texts]


@given(
    runs=st.lists(
        st.tuples(
            st.sampled_from(["image", "text", "unsupported"]),
            st.integers(min_value=1, max_value=2 * BATCH_SIZE + 1),
        ),
        max_size=4,
    )
)
@settings(deadline=None)
def test_batches_keep_input_order(runs: Any) -> None:
    kinds = [kind for kind, count in runs for _ in range(count)]
    # An empty result is rejected by the EmbeddingFunction wrapper.
    assume(set(kinds) - {"unsupported"})
    ef = _RecordingOpenCLIP()

    embeddings = ef([_numbered_item(kind, i) for i, kind in enumerate(kinds)])

    assert [e.tolist() for e in embeddings] == [
        [int(kind == "image"), i]
        for i, kind in enumerate(kinds)
        if kind != "unsupported"
    ]
    assert all(size <= BATCH_SIZE for _, size in ef.batches)


@pytest.mark.parametrize("kind", ["image", "text"])
def test_uses_as_few_batches_as_possible(kind: str) -> None:
    ef = _RecordingOpenCLIP()
    count = 2 * BATCH_SIZE + 1

    ef([_numbered_item(kind, i) for i in range(count)])

    assert ef.batches == [(kind, BATCH_SIZE), (kind, BATCH_SIZE), (kind, 1)]


@pytest.fixture
def tiny_open_clip(monkeypatch: pytest.MonkeyPatch) -> OpenCLIPEmbeddingFunction:
    """A small, randomly initialized model, so no weights are downloaded."""
    open_clip = pytest.importorskip("open_clip")
    monkeypatch.setitem(
        open_clip.factory._MODEL_CONFIGS,
        "chroma-test-resnet",
        {
            "embed_dim": 8,
            # A ResNet has BatchNorm layers, which mix a batch in training mode.
            "vision_cfg": {"layers": [1, 1, 1, 1], "width": 8, "image_size": 32},
            "text_cfg": {
                "context_length": 8,
                "vocab_size": 49408,
                "width": 8,
                "heads": 1,
                "layers": 1,
            },
        },
    )
    return OpenCLIPEmbeddingFunction(model_name="chroma-test-resnet", checkpoint="")


@pytest.mark.parametrize("kind", ["image", "text"])
def test_batched_embeddings_match_single_item_embeddings(
    tiny_open_clip: OpenCLIPEmbeddingFunction, kind: str
) -> None:
    items: Any = [
        _image(i) if kind == "image" else f"document {i}" for i in range(BATCH_SIZE + 1)
    ]

    batched = tiny_open_clip(items)
    single = [tiny_open_clip([item])[0] for item in items]

    assert len(batched) == len(items)
    assert all(e.shape == (8,) and e.dtype == np.float32 for e in batched)
    np.testing.assert_allclose(np.linalg.norm(batched, axis=1), 1.0, atol=1e-5)
    np.testing.assert_allclose(batched, single, atol=1e-5)
    # Guard against a model that returns the same embedding for every item.
    assert len(np.unique(np.round(batched, 4), axis=0)) > 1
