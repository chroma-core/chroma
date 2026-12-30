import pickle
from pathlib import Path
from typing import Optional
from uuid import uuid4

import pytest

from chromadb.config import System
from chromadb.db.impl.sqlite import SqliteDB
from chromadb.segment import SegmentType
from chromadb.segment.impl.vector.local_persistent_hnsw import (
    PersistentData,
    PersistentLocalHnswSegment,
)
from chromadb.types import Segment, SegmentScope


@pytest.mark.parametrize("legacy_seq_id", [None, 0, 42])
def test_missing_sqlite_max_seq_id(
    python_sqlite_persistent: System, legacy_seq_id: Optional[int]
) -> None:
    system = python_sqlite_persistent
    segment = Segment(
        id=uuid4(),
        type=SegmentType.HNSW_LOCAL_PERSISTED.value,
        scope=SegmentScope.VECTOR,
        collection=uuid4(),
        metadata=None,
        file_paths={},
    )
    directory = Path(system.settings.persist_directory) / str(segment["id"])
    directory.mkdir()
    data = PersistentData(None, 0, {}, {}, {})
    if legacy_seq_id is not None:
        data.max_seq_id = legacy_seq_id
    with (directory / PersistentLocalHnswSegment.METADATA_FILE).open("wb") as f:
        pickle.dump(data, f)

    if legacy_seq_id is None:
        with pytest.raises(RuntimeError, match=rf"{segment['id']}.*max_seq_id"):
            PersistentLocalHnswSegment(system, segment)
    else:
        index = PersistentLocalHnswSegment(system, segment)
        assert index.max_seqid() == legacy_seq_id

    db = system.instance(SqliteDB)
    with db.tx() as cur:
        cur.execute(
            "SELECT seq_id FROM max_seq_id WHERE segment_id = ?",
            (db.uuid_to_db(segment["id"]),),
        )
        assert cur.fetchone() == (None if legacy_seq_id is None else (legacy_seq_id,))
