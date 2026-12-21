from itertools import chain, repeat
from unittest.mock import Mock

import numpy as np

from chromadb.api import BaseAPI
from chromadb.utils.batch_utils import create_batches


def test_create_batches_uses_one_limit_for_all_fields() -> None:
    api = Mock(spec=BaseAPI)
    # If the limit is read again, a different answer must not affect this split.
    api.get_max_batch_size.side_effect = chain((2, 2), repeat(3))
    ids = ["a", "b", "c", "d", "e"]
    embeddings = [np.array([index], dtype=np.float32) for index in range(len(ids))]
    metadatas = [{"position": index} for index in range(len(ids))]
    documents = [f"document {key}" for key in ids]

    batches = create_batches(api, ids, embeddings, metadatas, documents)

    assert [batch[0] for batch in batches] == [["a", "b"], ["c", "d"], ["e"]]
    for start, (batch_ids, batch_embeddings, batch_metadatas, batch_documents) in zip(
        (0, 2, 4), batches
    ):
        end = start + len(batch_ids)
        assert batch_embeddings is not None
        np.testing.assert_array_equal(batch_embeddings, embeddings[start:end])
        assert batch_metadatas == metadatas[start:end]
        assert batch_documents == documents[start:end]
    api.get_max_batch_size.assert_called_once_with()
