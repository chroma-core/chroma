import os

import pytest

from chromadb.segment.impl.vector.local_persistent_hnsw import (
    PersistentLocalHnswSegment,
)


def _segment_at(tmp_path, segment_id="segment-1"):
    segment = PersistentLocalHnswSegment.__new__(PersistentLocalHnswSegment)
    segment._persist_directory = str(tmp_path)
    segment._id = segment_id
    os.makedirs(segment._get_storage_folder(), exist_ok=True)
    return segment


def test_missing_metadata_with_native_index_files_raises(tmp_path):
    """A persisted index that lost index_metadata.pickle must not start
    from an empty ID map: query would silently omit indexed vectors."""
    segment = _segment_at(tmp_path)
    for name in PersistentLocalHnswSegment.HNSW_INDEX_FILES:
        (tmp_path / "segment-1" / name).write_bytes(b"hnsw")

    with pytest.raises(RuntimeError, match="index_metadata.pickle"):
        segment._validate_index_metadata_present(has_persisted_watermark=True)


def test_missing_metadata_below_sync_threshold_replays_from_log(tmp_path):
    """Below the sync threshold the native files exist but no pickle or
    watermark was ever written; reopening must replay the log, not fail."""
    segment = _segment_at(tmp_path)
    for name in PersistentLocalHnswSegment.HNSW_INDEX_FILES:
        (tmp_path / "segment-1" / name).write_bytes(b"hnsw")

    segment._validate_index_metadata_present(has_persisted_watermark=False)


def test_missing_metadata_without_native_files_is_new_segment(tmp_path):
    segment = _segment_at(tmp_path)
    segment._validate_index_metadata_present(has_persisted_watermark=False)


def test_present_metadata_passes(tmp_path):
    segment = _segment_at(tmp_path)
    (tmp_path / "segment-1" / "data_level0.bin").write_bytes(b"hnsw")
    (tmp_path / "segment-1" / "index_metadata.pickle").write_bytes(b"meta")
    segment._validate_index_metadata_present(has_persisted_watermark=True)
