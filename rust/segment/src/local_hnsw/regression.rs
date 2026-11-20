// Changed from the original Chroma file; see the git history for the changes and their authors.
use super::*;
use chroma_sqlite::db::test_utils::get_new_sqlite_db;
use chroma_types::{
    Collection, InternalCollectionConfiguration, KnnIndex, OperationRecord, Schema, SegmentScope,
    SegmentType, SegmentUuid, VectorIndexConfiguration,
};
use proptest::prelude::*;

async fn fixture() -> (
    tempfile::TempDir,
    SqliteDb,
    Collection,
    Segment,
    LocalHnswSegmentWriter,
) {
    let root = tempfile::tempdir().unwrap();
    let sqlite = get_new_sqlite_db().await;
    let mut collection = Collection::test_collection(3);
    collection.schema = Some(Schema::new_default(KnnIndex::Hnsw));
    let segment = Segment {
        id: SegmentUuid::new(),
        r#type: SegmentType::HnswLocalPersisted,
        scope: SegmentScope::VECTOR,
        collection: collection.collection_id,
        metadata: None,
        file_path: Default::default(),
    };
    let writer = LocalHnswSegmentWriter::from_segment(
        &collection,
        &segment,
        3,
        Some(root.path().to_str().unwrap().into()),
        sqlite.clone(),
    )
    .await
    .unwrap();
    // These tests save at every sync_threshold, whatever the default.
    writer.index.set_save_interval(Duration::ZERO).await;
    (root, sqlite, collection, segment, writer)
}

fn record(offset: i64, id: u8, kind: u8) -> LogRecord {
    let operation = match kind {
        0 => Operation::Add,
        1 => Operation::Upsert,
        2 => Operation::Update,
        _ => Operation::Delete,
    };
    LogRecord {
        log_offset: offset,
        record: OperationRecord {
            id: id.to_string(),
            embedding: (kind != 3).then(|| vec![offset as f32; 3]),
            encoding: None,
            metadata: None,
            document: None,
            operation,
        },
    }
}

#[tokio::test]
async fn zero_results_before_and_after_deletion() {
    let (_root, _sqlite, _collection, _segment, mut writer) = fixture().await;
    writer
        .apply_log_chunk(Chunk::new(
            vec![
                record(1, 1, 0),
                record(2, 2, 0),
                record(3, 3, 0),
                record(4, 4, 0),
            ]
            .into(),
        ))
        .await
        .unwrap();
    let reader = LocalHnswSegmentReader::from_index(writer.index.clone());
    assert!(reader
        .query_embedding(&[], vec![1.0; 3], 0)
        .await
        .unwrap()
        .is_empty());

    // Deleting one of four vectors selects the small-index brute-force path.
    writer
        .apply_log_chunk(Chunk::new(vec![record(5, 1, 3)].into()))
        .await
        .unwrap();
    assert!(reader
        .query_embedding(&[], vec![1.0; 3], 0)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        reader
            .query_embedding(&[], vec![1.0; 3], 1)
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn persisted_capacity_is_bounded_by_native_slots() {
    for count in [0usize, 1, 101] {
        let (root, sqlite, collection, segment, mut writer) = fixture().await;
        let records = (1..=count)
            .map(|offset| record(offset as i64, offset as u8, 0))
            .collect::<Vec<_>>();
        writer
            .apply_log_chunk(Chunk::new(records.into()))
            .await
            .unwrap();
        // The bound must count tombstones as well as live vectors.
        if count > 1 {
            writer
                .apply_log_chunk(Chunk::new(vec![record(count as i64 + 1, 1, 3)].into()))
                .await
                .unwrap();
        }
        drop(persist(writer.index.inner.write().await).await.unwrap());
        writer.index.close().await;
        drop(writer);
        let folder = root.path().join(segment.id.to_string());
        let header_path = folder.join(HNSW_HEADER_FILE);
        let mut header = std::fs::read(&header_path).unwrap();
        let word = std::mem::size_of::<usize>();
        let capacity_offset = 4 + word;
        let limit = (count * 10).max(1000);
        let persist_path = Some(root.path().to_str().unwrap().to_owned());
        for capacity in [limit + 1, usize::try_from(1u64 << 40).unwrap_or(usize::MAX)] {
            header[capacity_offset..capacity_offset + word]
                .copy_from_slice(&capacity.to_ne_bytes());
            std::fs::write(&header_path, &header).unwrap();
            // Assert rejection before exercising a loader, so a regression
            // cannot make this test attempt the oversized native allocation.
            assert!(inspect_persisted_hnsw_index(&folder).is_err());
            assert!(inspect_persisted_hnsw_index_for_config_repair(&folder).is_err());
            assert!(LocalHnswSegmentReader::from_segment(
                &collection,
                &segment,
                3,
                persist_path.clone(),
                sqlite.clone(),
            )
            .await
            .is_err());
            assert!(LocalHnswSegmentWriter::from_segment(
                &collection,
                &segment,
                3,
                persist_path.clone(),
                sqlite.clone(),
            )
            .await
            .is_err());
            assert_eq!(get_current_seq_id(&segment, &sqlite).await.unwrap(), 0);
        }
        // Both the legacy initial allocation and the maximum supported growth
        // factor remain loadable, including a checkpoint containing a deletion.
        header[capacity_offset..capacity_offset + word].copy_from_slice(&limit.to_ne_bytes());
        std::fs::write(header_path, header).unwrap();
        assert_eq!(
            inspect_persisted_hnsw_index(&folder).unwrap().elements,
            count
        );
        let reader =
            LocalHnswSegmentReader::from_segment(&collection, &segment, 3, persist_path, sqlite)
                .await
                .unwrap();
        assert_eq!(
            reader.index.inner.read().await.index.len(),
            count - usize::from(count > 1)
        );
    }
}

#[tokio::test]
async fn minimum_neighbors_rejects_one_and_two_survives_reload() {
    for m in [1, 2] {
        let root = tempfile::tempdir().unwrap();
        let sqlite = get_new_sqlite_db().await;
        let mut collection = Collection::test_collection(3);
        let mut config = InternalCollectionConfiguration::default_hnsw();
        if let VectorIndexConfiguration::Hnsw(hnsw) = &mut config.vector_index {
            hnsw.max_neighbors = m;
            hnsw.sync_threshold = 2;
        }
        collection.schema = Some(Schema::try_from(&config).unwrap());
        let segment = Segment {
            id: SegmentUuid::new(),
            r#type: SegmentType::HnswLocalPersisted,
            scope: SegmentScope::VECTOR,
            collection: collection.collection_id,
            metadata: None,
            file_path: Default::default(),
        };
        let persist_path = Some(root.path().to_str().unwrap().to_owned());
        let writer = LocalHnswSegmentWriter::from_segment(
            &collection,
            &segment,
            3,
            persist_path.clone(),
            sqlite.clone(),
        )
        .await;
        if m == 1 {
            assert!(matches!(
                writer,
                Err(LocalHnswSegmentWriterError::InvalidHnswConfiguration(_))
            ));
            assert!(!root.path().join(segment.id.to_string()).exists());
            continue;
        }
        let mut writer = writer.unwrap();
        writer
            .apply_log_chunk(Chunk::new(vec![record(1, 1, 0), record(2, 2, 0)].into()))
            .await
            .unwrap();
        writer.index.close().await;
        drop(writer);
        let reader =
            LocalHnswSegmentReader::from_segment(&collection, &segment, 3, persist_path, sqlite)
                .await
                .unwrap();
        assert_eq!(
            reader
                .get_embedding_by_user_id(&"2".to_string())
                .await
                .unwrap(),
            vec![2.0; 3]
        );
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]
    #[test]
    fn replay_is_idempotent(history in prop::collection::vec((0..4u8, 0..4u8), 1..30)) {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let (_root, _sqlite, _collection, _segment, mut writer) = fixture().await;
            let records = history.iter().enumerate().map(|(i, &(id, kind))| record(i as i64 + 1, id, kind)).collect::<Vec<_>>();
            let chunk = Chunk::new(records.into());
            writer.apply_log_chunk(chunk.clone()).await.unwrap();
            let snapshot = |guard: &Inner| (
                guard.last_seen_seq_id, guard.num_elements_since_last_persist,
                guard.id_map.total_elements_added, guard.id_map.id_to_label.clone(),
                guard.id_map.label_to_id.clone(), guard.index.len_with_deleted(),
            );
            let before = snapshot(&*writer.index.inner.read().await);
            for _ in 0..3 {
                writer.apply_log_chunk(chunk.clone()).await.unwrap();
                assert_eq!(snapshot(&*writer.index.inner.read().await), before);
            }
        });
    }

    #[test]
    fn corrupt_checkpoints_fail_before_watermark_migration(file in 0..5usize, truncate in 0..4usize) {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let (root, sqlite, collection, segment, mut writer) = fixture().await;
            writer.apply_log_chunk(Chunk::new(vec![record(42, 1, 0)].into())).await.unwrap();
            writer.index.wait_for_save().await;
            let mut guard = writer.index.inner.write().await;
            guard.id_map.max_seq_id = Some(42);
            drop(persist(guard).await.unwrap());
            writer.index.close().await;
            drop(writer);
            let files = [METADATA_FILE, "header.bin", "data_level0.bin", "length.bin", "link_lists.bin"];
            let path = root.path().join(segment.id.to_string()).join(files[file]);
            std::fs::OpenOptions::new().write(true).open(&path).unwrap().set_len(truncate as u64).unwrap();
            let persist_path = Some(root.path().to_str().unwrap().to_string());
            assert!(LocalHnswSegmentReader::from_segment(&collection, &segment, 3, persist_path.clone(), sqlite.clone()).await.is_err());
            assert!(LocalHnswSegmentWriter::from_segment(&collection, &segment, 3, persist_path, sqlite.clone()).await.is_err());
            assert_eq!(get_current_seq_id(&segment, &sqlite).await.unwrap(), 0);
        });
    }
}

#[tokio::test]
async fn missing_pickle_does_not_reinitialize_durable_index() {
    let (root, sqlite, collection, segment, mut writer) = fixture().await;
    writer.index.inner.write().await.sync_threshold = 1;
    writer
        .apply_log_chunk(Chunk::new(vec![record(42, 1, 0)].into()))
        .await
        .unwrap();
    writer.index.close().await;
    drop(writer);
    let path = root.path().join(segment.id.to_string());
    let before = std::fs::read(path.join(HNSW_HEADER_FILE)).unwrap();
    std::fs::remove_file(path.join(METADATA_FILE)).unwrap();
    let persist_path = Some(root.path().to_str().unwrap().to_string());
    assert!(LocalHnswSegmentReader::from_segment(
        &collection,
        &segment,
        3,
        persist_path.clone(),
        sqlite.clone()
    )
    .await
    .is_err());
    assert!(LocalHnswSegmentWriter::from_segment(
        &collection,
        &segment,
        3,
        persist_path,
        sqlite.clone()
    )
    .await
    .is_err());
    assert_eq!(
        (
            std::fs::read(path.join(HNSW_HEADER_FILE)).unwrap(),
            get_current_seq_id(&segment, &sqlite).await.unwrap()
        ),
        (before, 42)
    );
}

#[tokio::test]
async fn persistence_reopens_evicted_files_and_empty_checkpoints_reload() {
    let (root, sqlite, collection, segment, mut writer) = fixture().await;
    writer.index.inner.write().await.sync_threshold = 1;
    writer.index.close().await;
    writer
        .apply_log_chunk(Chunk::new(vec![record(1, 1, 0)].into()))
        .await
        .unwrap();
    writer.index.close().await;
    writer
        .apply_log_chunk(Chunk::new(vec![record(2, 1, 3)].into()))
        .await
        .unwrap();
    writer.index.close().await;
    drop(writer);
    let reader = LocalHnswSegmentReader::from_segment(
        &collection,
        &segment,
        3,
        Some(root.path().to_str().unwrap().into()),
        sqlite,
    )
    .await
    .unwrap();
    let guard = reader.index.inner.read().await;
    assert_eq!(
        (
            guard.last_seen_seq_id,
            guard.index.len(),
            guard.id_map.total_elements_added
        ),
        (2, 0, 1)
    );
}

#[tokio::test]
async fn initialized_files_without_pickle_are_valid_until_first_persist() {
    let (root, _sqlite, _collection, segment, mut writer) = fixture().await;
    writer
        .apply_log_chunk(Chunk::new(vec![record(1, 1, 0)].into()))
        .await
        .unwrap();
    let path = root.path().join(segment.id.to_string());
    let info = inspect_persisted_hnsw_index(&path).unwrap();
    assert_eq!(
        (
            info.elements,
            info.dimensionality,
            path.join(METADATA_FILE).exists()
        ),
        (0, 3, false)
    );
}

// A power cut before the first save: the files that the creation of the index wrote with no sync come back empty or cut,
// with no pickle and no position in SQLite. Nothing of them was published, so the index is built again from the log, as
// Chroma 1.5.9 did, which did not read them.
#[tokio::test]
async fn files_cut_by_a_power_cut_before_the_first_save_are_built_again() {
    for keep in [0, 7] {
        let (root, sqlite, collection, segment, mut writer) = fixture().await;
        writer
            .apply_log_chunk(Chunk::new(vec![record(1, 1, 0)].into()))
            .await
            .unwrap();
        writer.index.close().await;
        drop(writer);
        let folder = root.path().join(segment.id.to_string());
        for name in HNSW_INDEX_FILES {
            let bytes = std::fs::read(folder.join(name)).unwrap();
            std::fs::write(folder.join(name), &bytes[..keep.min(bytes.len())]).unwrap();
        }
        let persist_path = Some(root.path().to_str().unwrap().to_string());
        let reader = LocalHnswSegmentReader::from_segment(
            &collection,
            &segment,
            3,
            persist_path.clone(),
            sqlite.clone(),
        )
        .await;
        assert!(
            matches!(
                reader,
                Err(LocalHnswSegmentReaderError::UninitializedSegment)
            ),
            "reader with {keep} bytes"
        );
        let mut reopened =
            LocalHnswSegmentWriter::from_segment(&collection, &segment, 3, persist_path, sqlite)
                .await
                .unwrap();
        reopened
            .apply_log_chunk(Chunk::new(vec![record(1, 1, 0), record(2, 2, 0)].into()))
            .await
            .unwrap();
        let reader = LocalHnswSegmentReader::from_index(reopened.index.clone());
        assert_eq!(
            reader
                .query_embedding(&[], vec![1.0; 3], 2)
                .await
                .unwrap()
                .len(),
            2
        );
    }
}

// Simulate a process dying at each publication boundary without invoking a
// destructor that could hide an incomplete checkpoint.
#[tokio::test]
async fn interrupted_checkpoints_replay_add_update_and_delete() {
    for first_save in [false, true] {
        for publish_pickle in [false, true] {
            let (root, sqlite, collection, segment, mut writer) = fixture().await;
            let initial = vec![record(1, 1, 0), record(2, 2, 0)];
            writer
                .apply_log_chunk(Chunk::new(initial.clone().into()))
                .await
                .unwrap();
            if !first_save {
                writer.index.inner.write().await.sync_threshold = 1;
                writer
                    .apply_log_chunk(Chunk::new(vec![record(3, 9, 2)].into()))
                    .await
                    .unwrap();
                writer.index.wait_for_save().await;
                writer.index.inner.write().await.sync_threshold = 1000;
            }
            let tail = vec![record(4, 1, 2), record(5, 2, 3), record(6, 3, 0)];
            writer
                .apply_log_chunk(Chunk::new(tail.clone().into()))
                .await
                .unwrap();
            if publish_pickle {
                drop(persist(writer.index.inner.write().await).await.unwrap());
            } else {
                // Bypass pickle publication to simulate an interrupted save,
                // but use the same bounded stream lifetime as checkpointing.
                let guard = writer.index.inner.write().await;
                let _permit = acquire_hnsw_files().await;
                let files = HnswFiles(&guard.index);
                files.0.open_fd().unwrap();
                files.0.save().unwrap();
            }
            writer.index.close().await;
            drop(writer);
            let folder = root.path().join(segment.id.to_string());
            let inspection = inspect_persisted_hnsw_index(&folder).unwrap();
            assert_eq!(inspection.recovery_required, !publish_pickle);
            let persist_path = Some(root.path().to_str().unwrap().to_string());
            let mut reopened = LocalHnswSegmentWriter::from_segment(
                &collection,
                &segment,
                3,
                persist_path.clone(),
                sqlite.clone(),
            )
            .await
            .unwrap();
            let records = if first_save {
                [initial, tail].concat()
            } else {
                tail
            };
            // A raised threshold must not postpone publishing recovery of an
            // existing checkpoint. Other cases exercise ordinary persistence.
            reopened.index.inner.write().await.sync_threshold = if !first_save && !publish_pickle {
                1000
            } else {
                1
            };
            reopened
                .apply_log_chunk(Chunk::new(records.into()))
                .await
                .unwrap();
            reopened.index.close().await;
            drop(reopened);
            let reader = LocalHnswSegmentReader::from_segment(
                &collection,
                &segment,
                3,
                persist_path,
                sqlite.clone(),
            )
            .await
            .unwrap();
            assert_eq!(
                reader
                    .get_embedding_by_user_id(&"1".to_string())
                    .await
                    .unwrap(),
                vec![4.0; 3]
            );
            assert_eq!(
                reader
                    .get_embedding_by_user_id(&"3".to_string())
                    .await
                    .unwrap(),
                vec![6.0; 3]
            );
            assert!(reader
                .get_offset_id_by_user_id(&"2".to_string())
                .await
                .is_err());
            assert_eq!(reader.index.inner.read().await.index.len(), 2);
            assert_eq!(get_current_seq_id(&segment, &sqlite).await.unwrap(), 6);
            assert!(
                !inspect_persisted_hnsw_index(&folder)
                    .unwrap()
                    .recovery_required
            );
        }
    }
}

// A save cut by a kill after its native files and before its pickle: the journal, with the ID map of the save in it, is
// written and synced, the four files written, the pickle still that of the save before.
async fn save_native_files_only(writer: &LocalHnswSegmentWriter) {
    let mut guard = writer.index.inner.write().await;
    guard.id_map.checkpoint_seq_id = Some(guard.last_seen_seq_id);
    let mut id_map = Vec::new();
    serde_pickle::to_writer(&mut id_map, &guard.id_map, SerOptions::new()).unwrap();
    let _permit = acquire_hnsw_files().await;
    let files = HnswFiles(&guard.index);
    files.0.open_fd().unwrap();
    files
        .0
        .write_persist_journal_file(METADATA_FILE, &id_map)
        .unwrap();
    files.0.save().unwrap();
}

// After a save cut between its native files and its pickle, the replay of the log puts the records where they were:
// the index does not keep a deleted slot for each record written after the last pickle.
#[tokio::test]
async fn a_save_cut_before_its_pickle_leaves_no_deleted_slots() {
    let (root, sqlite, collection, segment, mut writer) = fixture().await;
    writer.index.inner.write().await.sync_threshold = 1;
    writer
        .apply_log_chunk(Chunk::new(vec![record(1, 1, 0), record(2, 2, 0)].into()))
        .await
        .unwrap();
    writer.index.inner.write().await.sync_threshold = 1000;
    let tail = vec![record(3, 3, 0), record(4, 4, 0), record(5, 5, 0)];
    writer
        .apply_log_chunk(Chunk::new(tail.clone().into()))
        .await
        .unwrap();
    save_native_files_only(&writer).await;
    writer.index.close().await;
    drop(writer);
    let persist_path = Some(root.path().to_str().unwrap().to_string());
    let mut reopened = LocalHnswSegmentWriter::from_segment(
        &collection,
        &segment,
        3,
        persist_path,
        sqlite.clone(),
    )
    .await
    .unwrap();
    reopened
        .apply_log_chunk(Chunk::new(tail.into()))
        .await
        .unwrap();
    let guard = reopened.index.inner.read().await;
    assert_eq!(guard.index.len(), 5);
    assert_eq!(
        guard.index.len_with_deleted(),
        5,
        "deleted slots left by the replay"
    );
}

// A record deleted and added again after the last pickle, in a save cut before its pickle: the replay adds it again,
// A record deleted after the last pickle, in a save cut before its pickle, and added again after the save: the replay
// adds it again, though the native files hold its old label as deleted and the pickle still maps the record to it.
#[tokio::test]
async fn a_record_deleted_in_a_save_cut_before_its_pickle_and_added_again_replays() {
    let (root, sqlite, collection, segment, mut writer) = fixture().await;
    writer.index.inner.write().await.sync_threshold = 1;
    writer
        .apply_log_chunk(Chunk::new(vec![record(1, 1, 0), record(2, 2, 0)].into()))
        .await
        .unwrap();
    writer.index.inner.write().await.sync_threshold = 1000;
    writer
        .apply_log_chunk(Chunk::new(vec![record(3, 1, 3)].into()))
        .await
        .unwrap();
    save_native_files_only(&writer).await;
    let tail = vec![record(3, 1, 3), record(4, 1, 0)];
    writer.index.close().await;
    drop(writer);
    let persist_path = Some(root.path().to_str().unwrap().to_string());
    let mut reopened = LocalHnswSegmentWriter::from_segment(
        &collection,
        &segment,
        3,
        persist_path.clone(),
        sqlite.clone(),
    )
    .await
    .unwrap();
    // The tail is not in the log of SQLite, which a reader would replay: the replay is saved, so the reader finds it.
    reopened.index.set_sync_threshold(1).await;
    reopened
        .apply_log_chunk(Chunk::new(tail.into()))
        .await
        .expect("the replay of a record deleted and added again");
    reopened.index.close().await;
    drop(reopened);
    let reader =
        LocalHnswSegmentReader::from_segment(&collection, &segment, 3, persist_path, sqlite)
            .await
            .unwrap();
    assert_eq!(
        reader
            .get_embedding_by_user_id(&"1".to_string())
            .await
            .unwrap(),
        vec![4.0; 3]
    );
}

#[tokio::test]
async fn updates_keep_one_slot_and_survive_reload() {
    let (root, sqlite, collection, segment, mut writer) = fixture().await;
    writer.index.inner.write().await.sync_threshold = 1;
    for offset in 1..100 {
        writer
            .apply_log_chunk(Chunk::new(vec![record(offset, 1, 1)].into()))
            .await
            .unwrap();
    }
    assert_eq!(writer.index.inner.read().await.index.len_with_deleted(), 1);
    writer.index.close().await;
    drop(writer);
    let reader = LocalHnswSegmentReader::from_segment(
        &collection,
        &segment,
        3,
        Some(root.path().to_str().unwrap().into()),
        sqlite,
    )
    .await
    .unwrap();
    assert_eq!(
        reader
            .get_embedding_by_user_id(&"1".to_string())
            .await
            .unwrap(),
        vec![99.0; 3]
    );
}

#[tokio::test]
async fn partial_mutation_invalidates_all_handles_without_publishing_maps() {
    let (_root, sqlite, _collection, segment, mut writer) = fixture().await;
    let reader = LocalHnswSegmentReader::from_index(writer.index.clone());
    writer.index.inner.write().await.mutation_budget = Some(std::sync::atomic::AtomicUsize::new(1));
    let chunk = Chunk::new(vec![record(1, 1, 0), record(2, 1, 2)].into());
    assert!(writer.apply_log_chunk(chunk.clone()).await.is_err());
    {
        let guard = writer.index.inner.read().await;
        assert_eq!(guard.index.len(), 1); // The first native mutation succeeded.
        assert!(guard.id_map.id_to_label.is_empty());
        assert_eq!(guard.id_map.total_elements_added, 0);
        assert_eq!(guard.last_seen_seq_id, 0);
    }
    assert!(writer.index.ensure_usable().await.is_err());
    assert!(writer.apply_log_chunk(chunk).await.is_err());
    assert!(reader.query_embedding(&[], vec![0.0; 3], 10).await.is_err());
    assert_eq!(get_current_seq_id(&segment, &sqlite).await.unwrap(), 0);
}

#[tokio::test]
async fn resize_failure_does_not_publish_staged_maps() {
    let (_root, _sqlite, _collection, _segment, mut writer) = fixture().await;
    writer.index.inner.write().await.fail_resize = true;
    let records = (1..=200)
        .map(|offset| {
            let mut log = record(offset, 0, 0);
            log.record.id = offset.to_string();
            log
        })
        .collect::<Vec<_>>();
    let chunk = Chunk::new(records.into());
    assert!(writer.apply_log_chunk(chunk.clone()).await.is_err());
    {
        let guard = writer.index.inner.read().await;
        assert!(guard.id_map.id_to_label.is_empty());
        assert_eq!(guard.id_map.total_elements_added, 0);
        assert_eq!(guard.index.len(), 0);
    }
    writer.index.inner.write().await.fail_resize = false;
    writer.apply_log_chunk(chunk).await.unwrap();
    assert_eq!(writer.index.inner.read().await.index.len(), 200);
}

#[tokio::test]
async fn unsafe_header_values_are_rejected_before_load() {
    let (root, _sqlite, _collection, segment, mut writer) = fixture().await;
    writer
        .apply_log_chunk(Chunk::new(vec![record(1, 1, 0)].into()))
        .await
        .unwrap();
    drop(persist(writer.index.inner.write().await).await.unwrap());
    writer.index.close().await;
    drop(writer);
    let folder = root.path().join(segment.id.to_string());
    let header_path = folder.join(HNSW_HEADER_FILE);
    let header = std::fs::read(&header_path).unwrap();
    let word = std::mem::size_of::<usize>();
    let cases = [
        (4 + word, usize::MAX.to_ne_bytes().to_vec()),
        (4 + 8 * word + 8, 17usize.to_ne_bytes().to_vec()),
        (4 + 9 * word + 8, f64::NAN.to_ne_bytes().to_vec()),
        (4 + 9 * word + 8, f64::INFINITY.to_ne_bytes().to_vec()),
        (4 + 9 * word + 8, (-1.0f64).to_ne_bytes().to_vec()),
        (4 + 9 * word + 8, 1e100f64.to_ne_bytes().to_vec()),
    ];
    for (offset, bytes) in cases {
        let mut invalid = header.clone();
        invalid[offset..offset + bytes.len()].copy_from_slice(&bytes);
        std::fs::write(&header_path, invalid).unwrap();
        assert!(inspect_persisted_hnsw_index(&folder).is_err());
    }
}

#[tokio::test]
async fn upper_level_links_require_a_neighbor_at_that_level() {
    let (root, _sqlite, _collection, segment, mut writer) = fixture().await;
    let records = (1..=200)
        .map(|offset| {
            let mut log = record(offset, 0, 0);
            log.record.id = offset.to_string();
            log
        })
        .collect::<Vec<_>>();
    writer
        .apply_log_chunk(Chunk::new(records.into()))
        .await
        .unwrap();
    drop(persist(writer.index.inner.write().await).await.unwrap());
    writer.index.close().await;
    drop(writer);
    let folder = root.path().join(segment.id.to_string());
    assert!(inspect_persisted_hnsw_index(&folder).is_ok());
    let path = folder.join("link_lists.bin");
    let mut bytes = std::fs::read(&path).unwrap();
    let mut offset = 0;
    let mut zero_level = None;
    let mut upper_link = None;
    for node in 0..200u32 {
        let len = u32::from_ne_bytes(bytes[offset..offset + 4].try_into().unwrap()) as usize;
        if len == 0 {
            zero_level = Some(node);
        } else {
            upper_link = Some(offset + 4);
        }
        offset += 4 + len;
    }
    let offset = upper_link.unwrap();
    bytes[offset..offset + 4].copy_from_slice(&1u32.to_ne_bytes());
    bytes[offset + 4..offset + 8].copy_from_slice(&zero_level.unwrap().to_ne_bytes());
    std::fs::write(path, bytes).unwrap();
    assert!(inspect_persisted_hnsw_index(&folder).is_err());
}

/// The read calls of this thread so far, from the I/O accounting of Linux; reading them is one more.
#[cfg(target_os = "linux")]
fn read_calls() -> u64 {
    use std::io::Read;
    let mut io = [0; 1024];
    let len = std::fs::File::open("/proc/thread-self/io")
        .unwrap()
        .read(&mut io)
        .unwrap();
    std::str::from_utf8(&io[..len])
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix("syscr: "))
        .unwrap()
        .parse()
        .unwrap()
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn validation_reads_each_index_file_at_once() {
    let (root, _sqlite, _collection, segment, mut writer) = fixture().await;
    let records = (1..=1000)
        .map(|offset| {
            let mut log = record(offset, 0, 0);
            log.record.id = offset.to_string();
            log
        })
        .collect::<Vec<_>>();
    writer
        .apply_log_chunk(Chunk::new(records.into()))
        .await
        .unwrap();
    writer.index.wait_for_save().await;
    drop(persist(writer.index.inner.write().await).await.unwrap());
    writer.index.close().await;
    drop(writer);
    let folder = root.path().join(segment.id.to_string());
    // Many pieces of the 8 KB of a BufReader.
    assert!(
        std::fs::metadata(folder.join("data_level0.bin"))
            .unwrap()
            .len()
            > 16 * 8192
    );
    let before = read_calls();
    persistence::validate_files(&folder, None).unwrap();
    // header.bin, data_level0.bin and link_lists.bin.
    assert_eq!(read_calls() - before - 1, 3);
}

#[tokio::test]
async fn exhausted_labels_do_not_change_the_map_or_graph() {
    let (_root, _sqlite, _collection, _segment, mut writer) = fixture().await;
    writer.index.inner.write().await.id_map.total_elements_added = u32::MAX - 1;
    assert!(matches!(
        writer
            .apply_log_chunk(Chunk::new(vec![record(1, 1, 0)].into()))
            .await,
        Err(LocalHnswSegmentWriterError::LabelExhausted)
    ));
    let guard = writer.index.inner.read().await;
    assert!(guard.id_map.id_to_label.is_empty());
    assert_eq!(guard.index.len(), 0);
    assert_eq!(guard.last_seen_seq_id, 0);
}

#[tokio::test]
async fn checkpoint_offset_prevents_replaying_ignored_updates_after_restart() {
    for existing_watermark in [false, true] {
        for load_reader in [false, true] {
            let (root, sqlite, collection, segment, mut writer) = fixture().await;
            if existing_watermark {
                writer.index.inner.write().await.sync_threshold = 1;
                writer
                    .apply_log_chunk(Chunk::new(vec![record(1, 9, 0)].into()))
                    .await
                    .unwrap();
                writer.index.wait_for_save().await;
            }
            writer.index.inner.write().await.sync_threshold = 2;
            // The update is ignored because ID 1 does not exist until the add.
            let chunk = Chunk::new(vec![record(2, 1, 2), record(3, 1, 0)].into());
            sqlx::query("CREATE TRIGGER reject_checkpoint BEFORE INSERT ON max_seq_id BEGIN SELECT RAISE(ABORT, 'checkpoint failure'); END")
                .execute(sqlite.get_conn()).await.unwrap();
            // The save writes the files in the background and fails to publish its position in SQLite: the apply does
            // not wait for it, and its error goes to the log of the server.
            writer.apply_log_chunk(chunk.clone()).await.unwrap();
            writer.index.wait_for_save().await;
            assert!(writer.index.inner.read().await.recovery_checkpoint_pending);
            assert_eq!(
                get_current_seq_id(&segment, &sqlite).await.unwrap(),
                u64::from(existing_watermark)
            );
            writer.index.close().await;
            drop(writer);
            // A failed watermark restore must fail loading, leaving replay retryable.
            assert!(LocalHnswSegmentReader::from_segment(
                &collection,
                &segment,
                3,
                Some(root.path().to_str().unwrap().to_owned()),
                sqlite.clone(),
            )
            .await
            .is_err());
            assert_eq!(
                get_current_seq_id(&segment, &sqlite).await.unwrap(),
                u64::from(existing_watermark)
            );
            sqlx::query("DROP TRIGGER reject_checkpoint")
                .execute(sqlite.get_conn())
                .await
                .unwrap();

            let persist_path = Some(root.path().to_str().unwrap().to_owned());
            let index = if load_reader {
                LocalHnswSegmentReader::from_segment(
                    &collection,
                    &segment,
                    3,
                    persist_path,
                    sqlite.clone(),
                )
                .await
                .unwrap()
                .index
            } else {
                LocalHnswSegmentWriter::from_segment(
                    &collection,
                    &segment,
                    3,
                    persist_path,
                    sqlite.clone(),
                )
                .await
                .unwrap()
                .index
            };
            assert_eq!(get_current_seq_id(&segment, &sqlite).await.unwrap(), 3);
            let reader = LocalHnswSegmentReader::from_index(index.clone());
            let mut reopened = LocalHnswSegmentWriter::from_index(index).unwrap();
            reopened.apply_log_chunk(chunk).await.unwrap();
            assert_eq!(
                reader
                    .get_embedding_by_user_id(&"1".to_owned())
                    .await
                    .unwrap(),
                vec![3.0; 3]
            );
            reopened
                .apply_log_chunk(Chunk::new(vec![record(4, 1, 2)].into()))
                .await
                .unwrap();
            assert_eq!(
                reader
                    .get_embedding_by_user_id(&"1".to_owned())
                    .await
                    .unwrap(),
                vec![4.0; 3]
            );
        }
    }
}

#[tokio::test]
async fn persisted_construction_limits_are_checked_before_watermark_restore() {
    let (root, sqlite, collection, segment, mut writer) = fixture().await;
    writer
        .apply_log_chunk(Chunk::new(vec![record(1, 1, 0), record(2, 2, 0)].into()))
        .await
        .unwrap();
    drop(persist(writer.index.inner.write().await).await.unwrap());
    writer.index.close().await;
    drop(writer);
    let folder = root.path().join(segment.id.to_string());
    let header_path = folder.join(HNSW_HEADER_FILE);
    let header = std::fs::read(&header_path).unwrap();
    let word = std::mem::size_of::<usize>();
    let offset = 20 + 9 * word;
    let persist_path = Some(root.path().to_str().unwrap().to_owned());
    for value in [0usize, 4097, usize::MAX, 1, 4096] {
        let mut bytes = header.clone();
        bytes[offset..offset + word].copy_from_slice(&value.to_ne_bytes());
        std::fs::write(&header_path, bytes).unwrap();
        let valid = (1..=4096).contains(&value);
        assert_eq!(inspect_persisted_hnsw_index(&folder).is_ok(), valid);
        assert!(inspect_persisted_hnsw_index_for_config_repair(&folder).is_ok());
        let reader = LocalHnswSegmentReader::from_segment(
            &collection,
            &segment,
            3,
            persist_path.clone(),
            sqlite.clone(),
        )
        .await;
        assert_eq!(reader.is_ok(), valid);
        if let Ok(reader) = reader {
            reader.index.close().await;
        }
        let writer = LocalHnswSegmentWriter::from_segment(
            &collection,
            &segment,
            3,
            persist_path.clone(),
            sqlite.clone(),
        )
        .await;
        assert_eq!(writer.is_ok(), valid);
        if let Ok(writer) = writer {
            writer.index.close().await;
        }
        assert_eq!(
            get_current_seq_id(&segment, &sqlite).await.unwrap(),
            if valid { 2 } else { 0 }
        );
    }
}

#[tokio::test]
async fn stale_checkpoint_is_rejected_by_readers_and_writers() {
    let (root, sqlite, collection, segment, mut writer) = fixture().await;
    writer.index.set_sync_threshold(1).await;
    writer
        .apply_log_chunk(Chunk::new(vec![record(1, 1, 0)].into()))
        .await
        .unwrap();
    writer.index.close().await;
    drop(writer);
    sqlx::query("UPDATE max_seq_id SET seq_id = 3 WHERE segment_id = ?")
        .bind(segment.id.to_string())
        .execute(sqlite.get_conn())
        .await
        .unwrap();
    let path = Some(root.path().to_str().unwrap().to_owned());
    assert!(LocalHnswSegmentReader::from_segment(
        &collection,
        &segment,
        3,
        path.clone(),
        sqlite.clone(),
    )
    .await
    .is_err());
    assert!(
        LocalHnswSegmentWriter::from_segment(&collection, &segment, 3, path, sqlite.clone(),)
            .await
            .is_err()
    );
    assert_eq!(get_current_seq_id(&segment, &sqlite).await.unwrap(), 3);
    assert_eq!(
        inspect_persisted_hnsw_index(&root.path().join(segment.id.to_string()))
            .unwrap()
            .checkpoint_seq_id,
        Some(1),
    );
}

#[tokio::test]
async fn checkpoint_restore_preserves_legacy_offsets_and_rejects_stale_checkpoints() {
    let (_root, sqlite, _collection, segment, writer) = fixture().await;
    let mut map = IdMap::new(3);
    map.max_seq_id = Some(10);
    assert_eq!(
        restore_checkpoint_seq_id(&segment, &sqlite, &map)
            .await
            .unwrap(),
        10
    );
    map.max_seq_id = Some(20);
    // Legacy pickle offsets must not replace an existing SQLite watermark.
    assert_eq!(
        restore_checkpoint_seq_id(&segment, &sqlite, &map)
            .await
            .unwrap(),
        10
    );
    map.checkpoint_seq_id = Some(30);
    assert_eq!(
        restore_checkpoint_seq_id(&segment, &sqlite, &map)
            .await
            .unwrap(),
        30
    );
    map.checkpoint_seq_id = Some(25);
    assert!(restore_checkpoint_seq_id(&segment, &sqlite, &map)
        .await
        .is_err());
    assert_eq!(get_current_seq_id(&segment, &sqlite).await.unwrap(), 30);
    drop(writer);
}

#[tokio::test]
async fn config_repair_inspection_retains_structural_checks() {
    let (root, _sqlite, _collection, segment, mut writer) = fixture().await;
    writer
        .apply_log_chunk(Chunk::new(vec![record(1, 1, 0)].into()))
        .await
        .unwrap();
    drop(persist(writer.index.inner.write().await).await.unwrap());
    writer.index.close().await;
    drop(writer);
    let folder = root.path().join(segment.id.to_string());
    let header_path = folder.join(HNSW_HEADER_FILE);
    let original = std::fs::read(&header_path).unwrap();
    let word = std::mem::size_of::<usize>();
    let offset = 20 + 9 * word;
    let mut repairable = original.clone();
    repairable[offset..offset + word].copy_from_slice(&0usize.to_ne_bytes());
    std::fs::write(&header_path, &repairable).unwrap();
    assert!(inspect_persisted_hnsw_index_for_config_repair(&folder).is_ok());
    assert_eq!(std::fs::read(&header_path).unwrap(), repairable);
    assert!(inspect_persisted_hnsw_index(&folder).is_err());

    // Fixing only the construction setting makes ordinary validation succeed.
    std::fs::write(&header_path, &original).unwrap();
    assert!(inspect_persisted_hnsw_index(&folder).is_ok());

    // A bad capacity or truncated header is not a configuration-only repair.
    let mut bad_capacity = repairable.clone();
    bad_capacity[4 + word..4 + 2 * word].copy_from_slice(&0usize.to_ne_bytes());
    for bytes in [bad_capacity, repairable[..offset].to_vec()] {
        std::fs::write(&header_path, bytes).unwrap();
        assert!(inspect_persisted_hnsw_index_for_config_repair(&folder).is_err());
    }
    std::fs::write(&header_path, &repairable).unwrap();
    // Neither missing graph bytes nor a broken ID map can use the escape hatch.
    for name in ["data_level0.bin", METADATA_FILE] {
        let path = folder.join(name);
        let bytes = std::fs::read(&path).unwrap();
        std::fs::write(&path, []).unwrap();
        assert!(inspect_persisted_hnsw_index_for_config_repair(&folder).is_err());
        std::fs::write(path, bytes).unwrap();
    }
}

#[tokio::test]
async fn checkpoint_validation_reuses_successful_saves_and_detects_external_changes() {
    let (root, _sqlite, _collection, segment, mut writer) = fixture().await;
    writer.index.set_sync_threshold(1).await;
    writer
        .apply_log_chunk(Chunk::new(vec![record(1, 1, 0)].into()))
        .await
        .unwrap();
    writer.index.wait_for_save().await;
    let path = root.path().join(segment.id.to_string());
    assert!(writer
        .index
        .validate_persisted_checkpoint(&path, 0)
        .await
        .unwrap());
    assert!(!writer
        .index
        .validate_persisted_checkpoint(&path, 0)
        .await
        .unwrap());
    for offset in 2..=5 {
        writer
            .apply_log_chunk(Chunk::new(vec![record(offset, 1, 1)].into()))
            .await
            .unwrap();
        writer.index.wait_for_save().await;
        assert!(
            !writer
                .index
                .validate_persisted_checkpoint(&path, offset as u64)
                .await
                .unwrap(),
            "our successful save should preserve validation"
        );
    }
    // A file replacement before our own save must not be blessed merely
    // because that save succeeds. Inspect the resulting checkpoint again.
    let header = path.join(HNSW_HEADER_FILE);
    let bytes = std::fs::read(&header).unwrap();
    let replacement = path.join("replacement.bin");
    std::fs::write(&replacement, bytes).unwrap();
    writer.index.close().await;
    std::fs::rename(&replacement, &header).unwrap();
    writer
        .apply_log_chunk(Chunk::new(vec![record(6, 1, 1)].into()))
        .await
        .unwrap();
    writer.index.wait_for_save().await;
    assert!(writer
        .index
        .validate_persisted_checkpoint(&path, 0)
        .await
        .unwrap());
    // Same-size edits must also invalidate validation, not merely truncations.
    let data_path = path.join("data_level0.bin");
    let saved = std::fs::read(&data_path).unwrap();
    let modified = std::fs::metadata(&data_path).unwrap().modified().unwrap();
    let mut corrupt = saved.clone();
    corrupt[..4].copy_from_slice(&u32::MAX.to_ne_bytes());
    std::fs::write(&data_path, corrupt).unwrap();
    // A same-size rewrite can share the previous timestamp on coarse-resolution
    // filesystems. Advance it explicitly so validation inspects the corrupt bytes.
    std::fs::OpenOptions::new()
        .write(true)
        .open(&data_path)
        .unwrap()
        .set_modified(modified + std::time::Duration::from_secs(1))
        .unwrap();
    assert!(writer
        .index
        .validate_persisted_checkpoint(&path, 0)
        .await
        .is_err());
    std::fs::write(&data_path, saved).unwrap();
    assert!(writer
        .index
        .validate_persisted_checkpoint(&path, 0)
        .await
        .unwrap());
    // A failed metadata publication must not retain the previous validation.
    let pickle = path.join(METADATA_FILE);
    let saved = std::fs::read(&pickle).unwrap();
    std::fs::remove_file(&pickle).unwrap();
    std::fs::create_dir(&pickle).unwrap();
    // The save in the background fails: the apply does not wait for it, its error goes to the log of the server, and
    // the next apply saves again.
    writer
        .apply_log_chunk(Chunk::new(vec![record(7, 1, 1)].into()))
        .await
        .unwrap();
    writer.index.wait_for_save().await;
    assert!(writer.index.inner.read().await.recovery_checkpoint_pending);
    assert!(writer
        .index
        .inner
        .read()
        .await
        .verified_checkpoint
        .is_none());
    std::fs::remove_dir(&pickle).unwrap();
    std::fs::write(&pickle, saved).unwrap();
    // Live replay now has no new records; still retry the failed checkpoint.
    writer
        .apply_log_chunk(Chunk::new(vec![].into()))
        .await
        .unwrap();
    writer.index.wait_for_save().await;
    assert!(writer
        .index
        .validate_persisted_checkpoint(&path, 0)
        .await
        .unwrap());
    assert!(!writer
        .index
        .validate_persisted_checkpoint(&path, 0)
        .await
        .unwrap());
}

// A writer with the records 1-20 saved, then 21-60 and updates of 1-5 applied in memory only, and the records that the
// log replays after the saved checkpoint.
async fn journal_fixture() -> (
    tempfile::TempDir,
    SqliteDb,
    Collection,
    Segment,
    LocalHnswSegmentWriter,
    Vec<LogRecord>,
) {
    let (root, sqlite, collection, segment, mut writer) = fixture().await;
    writer.index.inner.write().await.sync_threshold = 1;
    let first: Vec<_> = (1..=20).map(|id| record(id, id as u8, 0)).collect();
    writer
        .apply_log_chunk(Chunk::new(first.into()))
        .await
        .unwrap();
    writer.index.wait_for_save().await;
    writer.index.inner.write().await.sync_threshold = 1000;
    let tail: Vec<_> = (21..=60)
        .map(|id| record(id, id as u8, 0))
        .chain((61..=65).map(|offset| record(offset, (offset - 60) as u8, 2)))
        .collect();
    writer
        .apply_log_chunk(Chunk::new(tail.clone().into()))
        .await
        .unwrap();
    (root, sqlite, collection, segment, writer, tail)
}

// After a stop in a save of journal_fixture: the writer opens the collection, replays the log after the saved
// checkpoint and saves; then the reader has all the records.
async fn assert_journal_fixture_recovers(
    root: &tempfile::TempDir,
    sqlite: &SqliteDb,
    collection: &Collection,
    segment: &Segment,
    tail: Vec<LogRecord>,
) {
    let folder = root.path().join(segment.id.to_string());
    let persist_path = Some(root.path().to_str().unwrap().to_string());
    let mut reopened = LocalHnswSegmentWriter::from_segment(
        collection,
        segment,
        3,
        persist_path.clone(),
        sqlite.clone(),
    )
    .await
    .unwrap();
    assert!(!folder.join(chroma_index::PERSIST_JOURNAL_FILE).exists());
    reopened.index.inner.write().await.sync_threshold = 1;
    reopened
        .apply_log_chunk(Chunk::new(tail.into()))
        .await
        .unwrap();
    reopened.index.close().await;
    drop(reopened);
    let reader =
        LocalHnswSegmentReader::from_segment(collection, segment, 3, persist_path, sqlite.clone())
            .await
            .unwrap();
    for id in 1..=60u8 {
        let offset = if id <= 5 { 60 + id } else { id };
        assert_eq!(
            reader
                .get_embedding_by_user_id(&id.to_string())
                .await
                .unwrap(),
            vec![offset as f32; 3]
        );
    }
    assert_eq!(reader.index.inner.read().await.index.len(), 60);
    assert_eq!(get_current_seq_id(segment, sqlite).await.unwrap(), 65);
}

// A save cut by a stop after header.bin, as a kill -9 in the middle of it: the header of the new checkpoint, the other
// files of the old one, which the validation of the files rejects. The journal of the save gives back the files of the
// new checkpoint before anything reads them, whether the writer or the reader opens the collection first.
#[tokio::test]
async fn a_save_cut_after_its_header_is_mended_by_its_journal() {
    for reader_first in [false, true] {
        let (root, sqlite, collection, segment, writer, tail) = journal_fixture().await;
        let folder = root.path().join(segment.id.to_string());
        let cut = ["data_level0.bin", "length.bin", "link_lists.bin"];
        let old: Vec<_> = cut
            .iter()
            .map(|name| std::fs::read(folder.join(name)).unwrap())
            .collect();
        {
            let guard = writer.index.inner.write().await;
            let _permit = acquire_hnsw_files().await;
            let files = HnswFiles(&guard.index);
            files.0.open_fd().unwrap();
            files.0.write_persist_journal().unwrap();
            files.0.save().unwrap();
        }
        writer.index.close().await;
        drop(writer);
        for (name, bytes) in cut.iter().zip(&old) {
            std::fs::write(folder.join(name), bytes).unwrap();
        }
        if reader_first {
            let reader = LocalHnswSegmentReader::from_segment(
                &collection,
                &segment,
                3,
                Some(root.path().to_str().unwrap().to_string()),
                sqlite.clone(),
            )
            .await
            .unwrap();
            assert!(!folder.join(chroma_index::PERSIST_JOURNAL_FILE).exists());
            assert_eq!(
                reader
                    .get_embedding_by_user_id(&"20".to_string())
                    .await
                    .unwrap(),
                vec![20.0; 3]
            );
        }
        assert_journal_fixture_recovers(&root, &sqlite, &collection, &segment, tail).await;
    }
}

// A save that fails in the middle, as on a full disk: hnswlib writes header.bin and fails on data_level0.bin, and the
// journal of the save stays. The next load gives back the files of that save.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_save_that_fails_in_the_middle_leaves_its_journal() {
    let (root, sqlite, collection, segment, writer, tail) = journal_fixture().await;
    let folder = root.path().join(segment.id.to_string());
    let data = folder.join("data_level0.bin");
    let backup = folder.join("data_level0.backup");
    std::fs::rename(&data, &backup).unwrap();
    std::os::unix::fs::symlink("/dev/full", &data).unwrap();
    assert!(persist(writer.index.inner.write().await).await.is_err());
    assert!(folder.join(chroma_index::PERSIST_JOURNAL_FILE).exists());
    std::fs::remove_file(&data).unwrap();
    std::fs::rename(&backup, &data).unwrap();
    writer.index.close().await;
    drop(writer);
    assert_journal_fixture_recovers(&root, &sqlite, &collection, &segment, tail).await;
}

async fn set_segment_position(sqlite: &SqliteDb, segment: &Segment, seq: u64) {
    sqlx::query("UPDATE max_seq_id SET seq_id = ? WHERE segment_id = ?")
        .bind(seq as i64)
        .bind(segment.id.to_string())
        .execute(sqlite.get_conn())
        .await
        .unwrap();
}

// The journal of a save of the writer, as a stop in the middle of persist leaves it, and its log position.
async fn journal_of_a_cut_save(writer: &LocalHnswSegmentWriter) -> u64 {
    let mut guard = writer.index.inner.write().await;
    guard.id_map.checkpoint_seq_id = Some(guard.last_seen_seq_id);
    let mut id_map = Vec::new();
    serde_pickle::to_writer(&mut id_map, &guard.id_map, SerOptions::new()).unwrap();
    let _permit = acquire_hnsw_files().await;
    let files = HnswFiles(&guard.index);
    files.0.open_fd().unwrap();
    files
        .0
        .write_persist_journal_file(METADATA_FILE, &id_map)
        .unwrap();
    guard.last_seen_seq_id
}

// A save cut by a stop after its journal, the position in SQLite not moved yet: the journal reaches past it, and the
// load applies it, so the writer has every record.
#[tokio::test]
async fn a_journal_newer_than_the_position_in_sqlite_is_applied() {
    let (root, sqlite, collection, segment, writer, tail) = journal_fixture().await;
    let saved = journal_of_a_cut_save(&writer).await;
    assert!(get_current_seq_id(&segment, &sqlite).await.unwrap() < saved);
    writer.index.close().await;
    drop(writer);
    let folder = root.path().join(segment.id.to_string());
    assert_eq!(HnswIndex::persist_journals(&folder).unwrap().len(), 1);
    assert_journal_fixture_recovers(&root, &sqlite, &collection, &segment, tail).await;
}

// The round trip with Chroma 1.5.9: this version stopped in the middle of a save leaves its journal; Chroma 1.5.9 opens the
// folder, applies the log past it and saves the files and the ID map with no journal. Back on this version the journal is
// older than the files: it is discarded, not applied over them, and the record of 1.5.9 stays.
#[tokio::test]
async fn a_journal_older_than_files_saved_by_chroma_1_5_9_is_discarded() {
    let (root, sqlite, collection, segment, mut writer, _tail) = journal_fixture().await;
    let folder = root.path().join(segment.id.to_string());
    let saved = journal_of_a_cut_save(&writer).await;
    // Chroma 1.5.9: a later record of the log, then the native files and the ID map saved with no journal.
    writer
        .apply_log_chunk(Chunk::new(vec![record(saved as i64 + 1, 1, 2)].into()))
        .await
        .unwrap();
    {
        let mut guard = writer.index.inner.write().await;
        guard.id_map.checkpoint_seq_id = None;
        guard.id_map.max_seq_id = Some(saved + 1);
        let _permit = acquire_hnsw_files().await;
        let files = HnswFiles(&guard.index);
        files.0.open_fd().unwrap();
        files.0.save().unwrap();
        drop(files);
        let mut id_map = Vec::new();
        serde_pickle::to_writer(&mut id_map, &guard.id_map, SerOptions::new()).unwrap();
        std::fs::write(folder.join(METADATA_FILE), id_map).unwrap();
    }
    set_segment_position(&sqlite, &segment, saved + 1).await;
    writer.index.close().await;
    drop(writer);
    assert_eq!(HnswIndex::persist_journals(&folder).unwrap().len(), 1);
    let persist_path = Some(root.path().to_str().unwrap().to_string());
    let reader = LocalHnswSegmentReader::from_segment(
        &collection,
        &segment,
        3,
        persist_path,
        sqlite.clone(),
    )
    .await
    .unwrap();
    assert!(HnswIndex::persist_journals(&folder).unwrap().is_empty());
    assert_eq!(
        reader
            .get_embedding_by_user_id(&"1".to_string())
            .await
            .unwrap(),
        vec![(saved + 1) as f32; 3]
    );
}

// As a count or a get of Chroma 1.5.9, which checked a flag of the collection and read SQLite: the checks of a read on a
// replayed instance answer while a backfill holds the write lock of the index for its apply and save.
#[tokio::test]
async fn the_checks_of_a_read_answer_while_a_backfill_holds_the_index() {
    let (_root, _sqlite, _collection, _segment, writer) = fixture().await;
    writer.index.set_replay_complete(true).await;
    let index = writer.index.clone();
    let backfill = writer.index.inner.write().await;
    let checks = async {
        index.ensure_usable().await.unwrap();
        index.replay_complete().await
    };
    let replayed = tokio::time::timeout(std::time::Duration::from_secs(1), checks)
        .await
        .expect("the checks of a read must not wait for the write lock");
    assert!(replayed);
    drop(backfill);
}

// A deleted instance answers Deleted to a read at once, also while the write lock of the index is held.
#[tokio::test]
async fn a_read_of_a_deleted_index_answers_while_the_index_is_held() {
    let (_root, _sqlite, _collection, _segment, writer) = fixture().await;
    writer.index.mark_deleted().await;
    let index = writer.index.clone();
    let held = writer.index.inner.write().await;
    let checked = tokio::time::timeout(std::time::Duration::from_secs(1), index.ensure_usable())
        .await
        .expect("the check of a read must not wait for the write lock");
    assert!(matches!(checked, Err(LocalHnswSegmentWriterError::Deleted)));
    drop(held);
}
