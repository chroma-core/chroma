import numpy as np
import pytest

from chromadb.segment.impl.vector.batch import Batch
from chromadb.types import LogRecord, Operation, OperationRecord, ScalarEncoding


def _record(operation: Operation, offset: int) -> LogRecord:
    delete = operation == Operation.DELETE
    return LogRecord(
        log_offset=offset,
        record=OperationRecord(
            id="a",
            operation=operation,
            embedding=None if delete else np.array([offset], dtype=np.float32),
            encoding=None if delete else ScalarEncoding.FLOAT32,
            metadata=None,
        ),
    )


@pytest.mark.parametrize(
    "first,existed",
    [
        (Operation.ADD, False),
        (Operation.UPSERT, False),
        (Operation.UPDATE, True),
        (Operation.UPSERT, True),
    ],
)
def test_batch_rewrites_count_once(first: Operation, existed: bool) -> None:
    batch = Batch()
    batch.apply(_record(first, 1), exists_already=existed)
    batch.apply(_record(Operation.UPDATE, 2))

    expected_counts = (0, 1) if existed else (1, 0)
    assert (batch.add_count, batch.update_count) == expected_counts
    assert batch.get_record("a")["log_offset"] == 2

    batch.apply(_record(Operation.DELETE, 3))
    assert (batch.add_count, batch.update_count) == (0, 0)
    assert batch.is_deleted("a") == existed
