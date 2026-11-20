use super::config::{LocalExecutorConfig, RetryConfig};
use async_trait::async_trait;
use backon::{BackoffBuilder, ExponentialBackoff, ExponentialBuilder};
use chroma_config::{registry::Registry, Configurable};
use chroma_distance::{normalize, DistanceFunction};
use chroma_error::{ChromaError, ErrorCodes};
use chroma_log::{
    sqlite_log::SqliteLog, BackfillMessage, CompactionManagerError, LocalCompactionManager, Log,
    PurgeLogsMessage,
};
use chroma_segment::blockfile_record::{
    RecordSegmentReaderOptions, RecordSegmentReaderShard, RecordSegmentReaderShardCreationError,
};
use chroma_segment::distributed_spann::{SpannSegmentReaderShard, SpannSegmentReaderShardError};
use chroma_segment::spann_provider::SpannProvider;
use chroma_segment::{
    local_hnsw::{LocalHnswSegmentReader, LocalHnswView, QueriedRecord},
    local_segment_manager::LocalSegmentManager,
    sqlite_metadata::{
        DenseVectorReader, MetadataSnapshot, SqliteMetadataError, SqliteMetadataReader,
    },
    types::{
        materialize_logs, materialize_logs_incrementally, LogMaterializerError,
        MaterializeLogsResult,
    },
};
use chroma_sqlite::db::SqliteDb;
use chroma_system::ComponentHandle;
use chroma_types::{
    operator::{
        CountResult, Filter, GetResult, Key, KnnBatchResult, KnnProjection, KnnProjectionOutput,
        KnnProjectionRecord, Limit, Merge, Projection, ProjectionRecord, QueryVector,
        RecordMeasure, SearchPayloadResult, SearchRecord, SearchResult, Select,
    },
    plan::{Count, Get, Knn, ReadLevel, Search},
    ranking::EnrichedRecord,
    Chunk, CollectionAndSegments, ExecutorError, LogRecord, MaterializedLogOperation, Operation,
    Segment, SegmentShard, SegmentType, SegmentUuid, Space,
};
use futures::future::try_join_all;
use std::{
    collections::{BinaryHeap, HashMap, HashSet},
    future::Future,
};

#[derive(Clone, Debug)]
pub struct LocalExecutor {
    hnsw_manager: LocalSegmentManager,
    metadata_reader: SqliteMetadataReader,
    compactor_handle: ComponentHandle<LocalCompactionManager>,
    // The log, from which a read of a SPANN collection takes the records that its files do not hold yet.
    log: Option<SqliteLog>,
    spann: bool,
    retry: RetryConfig,
    // The records of the log after the last flush that a count of a SPANN collection reads at IndexAndBoundedWal.
    bounded_wal_limit: u32,
    spann_warm_up: SpannWarmUp,
    // The files of the last flush of each SPANN collection that a write found readable (validate_spann_index), so that
    // the next writes open them again only once a flush has replaced them, as the check of an HNSW index loads it once.
    validated_spann: ValidatedSpann,
    // The tail of the log of each SPANN collection after its last flush, as a read last took it from SQLite, so that the
    // next read takes only the records written since (snapshot_files).
    recent_tails: RecentTails,
    /// Test switch: a search of a SPANN collection runs all in its snapshot of SQLite, as before spann_search took it
    /// in two moments, for the test that compares the answers of the two.
    #[cfg(test)]
    pub(crate) search_in_one_snapshot: std::sync::Arc<std::sync::atomic::AtomicBool>,
    /// For tests: the rows that SQLite gave for the sparse leaves of the last search of a SPANN collection.
    #[cfg(test)]
    pub(crate) search_sparse_rows: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    /// Test switch: a read of a SPANN collection takes its tail by the reference path, the whole tail read from the log,
    /// materialized and searched by brute force, as today, for the oracle test that compares it with the default path.
    /// Today the two are the same path; a faster tail (an index of the recent records) goes behind the default only.
    #[cfg(test)]
    pub(crate) spann_tail_reference: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

impl LocalExecutor {
    pub fn new(
        hnsw_manager: LocalSegmentManager,
        sqlite_db: SqliteDb,
        compactor_handle: ComponentHandle<LocalCompactionManager>,
    ) -> Self {
        Self {
            hnsw_manager,
            metadata_reader: SqliteMetadataReader::new(sqlite_db),
            compactor_handle,
            log: None,
            spann: false,
            retry: RetryConfig::default(),
            bounded_wal_limit: LocalExecutorConfig::default().bounded_wal_limit,
            spann_warm_up: SpannWarmUp::default(),
            validated_spann: ValidatedSpann::default(),
            recent_tails: RecentTails::default(),
            #[cfg(test)]
            search_in_one_snapshot: Default::default(),
            #[cfg(test)]
            search_sparse_rows: Default::default(),
            #[cfg(test)]
            spann_tail_reference: Default::default(),
        }
    }

    /// SPANN collections, when the option asks for them and the data path can hold their files. Each flush of a SPANN
    /// collection read since its previous one then opens the new version of its record segment: see SpannWarmUp.
    pub fn with_spann(mut self, spann: bool) -> Self {
        self.spann = spann && self.hnsw_manager.spann_provider().is_some();
        if let Some(provider) = self
            .hnsw_manager
            .spann_provider()
            .filter(|_| self.spann)
            .cloned()
        {
            let warm_up = self.spann_warm_up.clone();
            self.hnsw_manager
                .on_spann_flushed(move |collection_id, record_segment| {
                    warm_up.flushed(collection_id, record_segment, provider.clone())
                });
        }
        self
    }

    /// How a read of a SPANN collection reads again, from the config, as the retry of the distributed executor.
    pub fn with_retry(mut self, retry: RetryConfig) -> Self {
        self.retry = retry;
        self
    }

    /// The records of the log that a count of a SPANN collection reads at IndexAndBoundedWal, from the config, as the
    /// bounded_wal_limit of the query service of distributed Chroma.
    pub fn with_bounded_wal_limit(mut self, bounded_wal_limit: u32) -> Self {
        self.bounded_wal_limit = bounded_wal_limit;
        self
    }

    /// The log of the single node, from which a read of a SPANN collection takes the records after the last flush of its
    /// files, as a read of distributed Chroma fetches the logs that its compaction has not applied.
    pub fn with_log(mut self, log: Option<SqliteLog>) -> Self {
        self.log = log;
        self
    }

    pub fn get_supported_segment_types(&self) -> Vec<SegmentType> {
        let mut types = vec![
            SegmentType::HnswLocalMemory,
            SegmentType::HnswLocalPersisted,
            SegmentType::Sqlite,
        ];
        if self.spann {
            types.extend([SegmentType::Spann, SegmentType::BlockfileRecord]);
        }
        types
    }
    pub async fn validate_index(
        &self,
        collection: &CollectionAndSegments,
    ) -> Result<(), Box<dyn ChromaError>> {
        if let Some(dim) = collection.collection.dimension {
            self.hnsw_manager
                .get_hnsw_writer(
                    &collection.collection,
                    &collection.vector_segment,
                    dim as usize,
                )
                .await
                .map_err(|err| err.boxed())?;
        }
        Ok(())
    }

    pub async fn delete_segments(
        &mut self,
        segments: &[Segment],
    ) -> Result<(), Box<dyn ChromaError>> {
        let (removed, failure) = self.remove_segment_files(segments).await;
        for segment in segments {
            self.recent_tails.forget(&segment.collection);
        }
        self.forget_deleted_indexes(&removed).await?;
        failure.map_or(Ok(()), Err)
    }
    /// The index files of deleted segments, removed. Their rows in index_cleanup wait for the sweep of
    /// cleanup_deleted_indexes, or go at once for indexes in memory, which no sweep visits.
    pub async fn delete_segment_files(
        &mut self,
        segments: &[Segment],
    ) -> Result<(), Box<dyn ChromaError>> {
        let (removed, failure) = self.remove_segment_files(segments).await;
        if !self.hnsw_manager.persists() {
            self.forget_deleted_indexes(&removed).await?;
        }
        failure.map_or(Ok(()), Err)
    }

    // Every segment is tried, so one that fails leaves the others removed.
    async fn remove_segment_files(
        &mut self,
        segments: &[Segment],
    ) -> (Vec<SegmentUuid>, Option<Box<dyn ChromaError>>) {
        let mut removed = Vec::new();
        let mut failure = None;
        for segment in segments {
            if !matches!(
                segment.r#type,
                SegmentType::HnswLocalMemory
                    | SegmentType::HnswLocalPersisted
                    | SegmentType::Spann
                    | SegmentType::BlockfileRecord
            ) {
                continue;
            }
            if segment.r#type == SegmentType::Spann {
                self.hnsw_manager
                    .set_spann_applied(segment.collection, false);
                self.spann_warm_up.forget(segment.collection);
            }
            match self.hnsw_manager.delete_hnsw_index_files(segment.id).await {
                Ok(true) => removed.push(segment.id),
                Ok(false) => {}
                Err(err) => {
                    failure.get_or_insert(err.boxed());
                }
            }
            // Only a segment of a SPANN collection has blockfiles to look for.
            if matches!(
                segment.r#type,
                SegmentType::Spann | SegmentType::BlockfileRecord
            ) {
                if let Err(err) = self
                    .hnsw_manager
                    .delete_blockfile_segment_files(segment.collection, segment.id)
                    .await
                {
                    failure.get_or_insert(err.boxed());
                }
            }
        }
        (removed, failure)
    }

    pub async fn forget_deleted_indexes(
        &self,
        segments: &[SegmentUuid],
    ) -> Result<(), Box<dyn ChromaError>> {
        self.hnsw_manager
            .forget_deleted_hnsw_indexes(segments)
            .await
            .map_err(|err| err.boxed())
    }

    pub async fn cleanup_deleted_indexes(&self) -> Result<(), Box<dyn ChromaError>> {
        self.hnsw_manager
            .cleanup_deleted_indexes()
            .await
            .map_err(|err| err.boxed())
    }
}

impl LocalExecutor {
    pub async fn count<F, Fut>(
        &mut self,
        plan: Count,
        replan: F,
    ) -> Result<CountResult, ExecutorError>
    where
        F: Fn(tonic::Code) -> Fut,
        Fut: Future<Output = Result<Count, Box<dyn ChromaError>>>,
    {
        if plan.scan.collection_and_segments.vector_segment.r#type == SegmentType::Spann {
            // A read that fails with an error that distributed Chroma retries reads again, as a get does.
            let mut delays = spann_backoff(&self.retry);
            let mut plan = plan;
            loop {
                match Box::pin(self.spann_count(plan.clone())).await {
                    Err(err) => plan = spann_replan(err, &mut delays, &replan).await?,
                    result => return result,
                }
            }
        }
        // Every read level counts the same records, as for a search: the local writes reach the indexes before they are
        // acknowledged, unless they cannot be applied yet, as on a full disk.
        self.try_backfill_collection(&plan.scan.collection_and_segments)
            .await?;
        self.metadata_reader
            .count(plan)
            .await
            .map_err(|err| ExecutorError::Internal(Box::new(err)))
    }

    // A count of a SPANN collection as distributed Chroma counts it (rust/worker/src/execution/operators/count_records.rs):
    // the records of the record segment, at the files of the last flush that a snapshot of SQLite gives before it closes,
    // with the tail of the log after that flush that its read level reads, as the CountOrchestrator of distributed Chroma
    // fetches it (rust/worker/src/execution/orchestration/count.rs).
    async fn spann_count(&mut self, plan: Count) -> Result<CountResult, ExecutorError> {
        let (snapshot, collection_and_segments, tail) = self
            .spann_snapshot(&plan.scan.collection_and_segments, plan.read_level)
            .await?;
        snapshot
            .close()
            .await
            .map_err(|err| ExecutorError::Internal(Box::new(err)))?;
        let count = match Box::pin(self.spann_view(&collection_and_segments, tail)).await? {
            Some(view) => view.count().await.map_err(ExecutorError::Internal)?,
            None => 0,
        };
        Ok(CountResult {
            count: count as u32,
            pulled_log_bytes: 0,
        })
    }

    // On the single node only a conditional read has a position of the log in its plan: the plan of another read has 0, and
    // a read token is never 0. It takes as its token the position that it read, which a snapshot of SQLite gives with its
    // records; another get does not pay for that snapshot, nor for the read of the position.
    fn is_conditional_read(plan: &Get) -> bool {
        plan.scan.log_upper_bound_offset != 0
    }

    // A get of an HNSW collection at a snapshot of SQLite, which gives the records and the last record of the log applied
    // to the metadata segment at one moment, so that a conditional read takes as its token what it read, as
    // log_upper_bound_offset in distributed Chroma.
    async fn get_at_snapshot(&mut self, plan: Get) -> Result<GetResult, ExecutorError> {
        let internal = |err: SqliteMetadataError| ExecutorError::Internal(Box::new(err));
        let collection_and_segments = plan.scan.collection_and_segments.clone();
        let mut snapshot = self.metadata_reader.snapshot().await.map_err(internal)?;
        let applied = snapshot
            .max_seq_id(&collection_and_segments.metadata_segment.id)
            .await
            .map_err(internal)?;
        let mut result = self
            .metadata_reader
            .get_at(&mut snapshot, plan)
            .await
            .map_err(internal)?;
        snapshot.close().await.map_err(internal)?;
        result.applied_log_offset = Some(applied);
        Ok(result)
    }

    // The local HNSW index of a collection, the tail of the log after its position and a snapshot of SQLite, at one
    // moment, in the order of distributed Chroma, whose reads take a version of every segment and the log after it
    // (LocalHnswRead): the read lock of the index first, then the snapshot, which holds every record of the index, and
    // from the snapshot the records of the log between the position of the index and the last one that SQLite applied.
    // A read with them waits for no backfill; the backfills wait for the read lock of the index while the view is held.
    // With the snapshot, the last record of the log that SQLite applied.
    async fn hnsw_view<'r>(
        &self,
        index: &'r LocalHnswSegmentReader,
        collection_and_segments: &CollectionAndSegments,
    ) -> Result<(LocalHnswView<'r>, MetadataSnapshot, u64), ExecutorError> {
        let internal = |err: SqliteMetadataError| ExecutorError::Internal(Box::new(err));
        let read = index
            .begin_read()
            .await
            .map_err(|err| ExecutorError::Internal(Box::new(err)))?;
        let mut snapshot = self.metadata_reader.snapshot().await.map_err(internal)?;
        let applied = snapshot
            .max_seq_id(&collection_and_segments.metadata_segment.id)
            .await
            .map_err(internal)?;
        let position = read.position();
        // A backfill commits to SQLite before it applies to the index: SQLite is never behind the index.
        if position > applied {
            return Err(ExecutorError::InconsistentData);
        }
        let tail = if position < applied {
            self.log
                .as_ref()
                .ok_or(ExecutorError::InconsistentData)?
                .read_tail(
                    snapshot.connection(),
                    collection_and_segments.collection.collection_id,
                    position as i64,
                    applied as i64,
                    None,
                )
                .await
                .map_err(|err| ExecutorError::Internal(err.boxed()))?
        } else {
            Vec::new()
        };
        let view = read
            .with_tail(&tail)
            .map_err(|err| ExecutorError::Internal(Box::new(err)))?;
        Ok((view, snapshot, applied))
    }

    // Pin the index through replay and the read. A collection-level "backfilled"
    // flag outlives evicted indexes and cannot establish that this instance has
    // applied the unpersisted tail of the log.
    pub async fn try_backfill_collection(
        &mut self,
        collection_and_segment: &CollectionAndSegments,
    ) -> Result<Option<LocalHnswSegmentReader>, ExecutorError> {
        // Capture pinning and replay failures so a backfill that failed part way still attempts purge.
        let spann = collection_and_segment.vector_segment.r#type == SegmentType::Spann;
        let mut backfilled = false;
        let backfill_result = async {
            let reader = if spann {
                None
            } else if let Some(dim) = collection_and_segment.collection.dimension {
                let writer = self
                    .hnsw_manager
                    .get_hnsw_writer(
                        &collection_and_segment.collection,
                        &collection_and_segment.vector_segment,
                        dim as usize,
                    )
                    .await
                    .map_err(|err| ExecutorError::Internal(Box::new(err)))?;
                Some(LocalHnswSegmentReader::from_index(writer.index))
            } else {
                None
            };
            let replay_complete = match &reader {
                Some(reader) => reader.index.replay_complete().await,
                None => false,
            };
            if !replay_complete {
                backfilled = true;
                let backfill_msg = BackfillMessage {
                    collection_id: collection_and_segment.collection.collection_id,
                };
                let applied = self
                    .compactor_handle
                    .request(backfill_msg, None)
                    .await
                    .map_err(|err| ExecutorError::BackfillError(Box::new(err)))?;
                match applied {
                    // The records that cannot be applied yet, as on a full disk, stay in the log: this read answers with
                    // what is applied, as a read of distributed Chroma with what is compacted, and the next one applies them.
                    Err(
                        err @ (CompactionManagerError::MetadataApplyLogsFailed
                        | CompactionManagerError::HnswApplyLogsError),
                    ) => {
                        tracing::warn!(
                            collection_id = %collection_and_segment.collection.collection_id,
                            error = %err,
                            "The log could not be applied yet; the read answers with what is applied"
                        );
                    }
                    applied => {
                        applied.map_err(|err| ExecutorError::BackfillError(Box::new(err)))?
                    }
                }
            }
            Ok::<_, ExecutorError>(reader)
        }
        .await;
        // Only a read that backfilled, or could not pin or replay its instance, asks for a purge, as in Chroma 1.5.9, where
        // a read after the first one does not reach the compactor: every write asks for one after its push (sqlite_log.rs), and a failed purge is asked
        // again by the next write. A read of a replayed instance waits for no work of the compactor, which takes longer
        // as the log grows and queues behind the backfills of the writes.
        let purge_result = if backfilled || backfill_result.is_err() {
            let purge_log_msg = PurgeLogsMessage {
                collection_id: collection_and_segment.collection.collection_id,
            };
            self.compactor_handle
                .request(purge_log_msg, None)
                .await
                .map_err(|err| ExecutorError::BackfillError(Box::new(err)))
        } else {
            Ok(Ok(()))
        };
        // A purge that cannot delete from the log, as on a full disk, leaves the log as it is: the read answers all the same.
        let purge_refused = matches!(
            purge_result,
            Ok(Err(CompactionManagerError::PurgeLogsFailure))
        );
        let purge_result = purge_result
            .and_then(|result| result.map_err(|err| ExecutorError::BackfillError(Box::new(err))));
        // Preserve purge failures even when the backfill error takes precedence.
        if let Err(err) = &purge_result {
            tracing::error!(
                collection_id = %collection_and_segment.collection.collection_id,
                error = %err,
                "Failed to purge logs after backfill attempt"
            );
        }
        let reader = backfill_result?;
        if !purge_refused {
            purge_result?;
        }
        Ok(reader)
    }

    pub async fn get<F, Fut>(&mut self, plan: Get, replan: F) -> Result<GetResult, ExecutorError>
    where
        F: Fn(tonic::Code) -> Fut,
        Fut: Future<Output = Result<Get, Box<dyn ChromaError>>>,
    {
        if plan.scan.collection_and_segments.vector_segment.r#type == SegmentType::Spann {
            // As the executor of distributed Chroma (distributed.rs): a read that fails with an error it retries, as the
            // NotFound of the files of its flush that later flushes removed, reads again from the plan that the frontend
            // gives back.
            let mut delays = spann_backoff(&self.retry);
            let mut plan = plan;
            loop {
                match Box::pin(self.spann_get(plan.clone())).await {
                    Err(err) => plan = spann_replan(err, &mut delays, &replan).await?,
                    result => return result,
                }
            }
        }
        let collection_and_segments = plan.scan.collection_and_segments.clone();
        let hnsw_reader = self
            .try_backfill_collection(&collection_and_segments)
            .await?;
        let internal = |err: SqliteMetadataError| ExecutorError::Internal(Box::new(err));
        // The embeddings of the records of the snapshot come from the index and the tail of the log of the same moment.
        let index = hnsw_reader.as_ref().filter(|_| plan.proj.embedding);
        let result = if let Some(index) = index {
            let (view, mut snapshot, applied) =
                self.hnsw_view(index, &collection_and_segments).await?;
            let mut result = self
                .metadata_reader
                .get_at(&mut snapshot, plan)
                .await
                .map_err(internal)?;
            for record in &mut result.result.records {
                record.embedding = Some(
                    view.embedding(&record.id)
                        .map_err(|err| ExecutorError::Internal(Box::new(err)))?,
                );
            }
            drop(view);
            snapshot.close().await.map_err(internal)?;
            result.applied_log_offset = Some(applied);
            result
        } else if Self::is_conditional_read(&plan) {
            self.get_at_snapshot(plan).await?
        } else {
            self.metadata_reader.get(plan).await.map_err(internal)?
        };
        Ok(result)
    }

    // One read of a SPANN collection: its log applied first, then a snapshot of SQLite, which reads the files of the
    // last flush with the records at one moment, as a read of distributed Chroma reads one version of every segment.
    // The files of a flush never change, and those of a replaced flush stay at least a grace: a get, a query, a count
    // and a search close the snapshot before they read the files, so that writers commit meanwhile. The read level says
    // how much of the tail of the log the read takes: only a count reads at the level of its request, as in distributed
    // Chroma; a get, a query and a search read all of it.
    async fn spann_snapshot(
        &mut self,
        collection_and_segments: &CollectionAndSegments,
        read_level: ReadLevel,
    ) -> Result<(MetadataSnapshot, CollectionAndSegments, Chunk<LogRecord>), ExecutorError> {
        self.spann_warm_up
            .read(collection_and_segments.collection.collection_id);
        self.spann_replay(collection_and_segments).await?;
        self.snapshot_files(collection_and_segments, read_level)
            .await
    }

    // A snapshot of SQLite, with the segments of a SPANN collection at the files of the last flush it reads, and the tail of
    // the log after that flush, up to the last record applied to the metadata: the records that the files do not hold yet,
    // which a read merges with them, as a read of distributed Chroma fetches the logs from the log position of the
    // collection plus one (rust/worker/src/execution/operators/fetch_log.rs). The metadata, the files and the tail are of
    // the same moment. At the read level IndexOnly the tail is empty, at IndexAndBoundedWal it has at most
    // bounded_wal_limit records, the first ones, as distributed Chroma fetches them at those levels
    // (rust/worker/src/execution/orchestration/count.rs).
    async fn snapshot_files(
        &self,
        collection_and_segments: &CollectionAndSegments,
        read_level: ReadLevel,
    ) -> Result<(MetadataSnapshot, CollectionAndSegments, Chunk<LogRecord>), ExecutorError> {
        let internal = |err: SqliteMetadataError| ExecutorError::Internal(Box::new(err));
        let mut snapshot = self.metadata_reader.snapshot().await.map_err(internal)?;
        let (collection_and_segments, flushed) =
            flushed_files(&mut snapshot, collection_and_segments).await?;
        let applied = snapshot
            .max_seq_id(&collection_and_segments.metadata_segment.id)
            .await
            .map_err(internal)?;
        let limit = match read_level {
            ReadLevel::IndexAndWal => None,
            ReadLevel::IndexOnly => Some(0),
            ReadLevel::IndexAndBoundedWal => Some(self.bounded_wal_limit),
        };
        #[cfg(test)]
        let reference = self
            .spann_tail_reference
            .load(std::sync::atomic::Ordering::Relaxed);
        #[cfg(not(test))]
        let reference = false;
        let log = self.log.as_ref().ok_or(ExecutorError::InconsistentData);
        let collection_id = collection_and_segments.collection.collection_id;
        let tail = if applied <= flushed || limit == Some(0) {
            Chunk::new(Vec::new().into())
        } else if limit.is_none() && !reference {
            // The whole tail: the records a read took before for the same flush, and from SQLite only those written since,
            // all under the lock of the collection. A snapshot older than the last flush a read saw takes its own tail
            // from SQLite and leaves them as they are.
            let entry = self.recent_tails.entry(collection_id);
            let mut tail = entry.lock().await;
            if flushed < tail.flushed {
                drop(tail);
                Chunk::new(
                    log?.read_tail(
                        snapshot.connection(),
                        collection_id,
                        flushed as i64,
                        applied as i64,
                        None,
                    )
                    .await
                    .map_err(|err| ExecutorError::Internal(err.boxed()))?
                    .into(),
                )
            } else {
                if flushed > tail.flushed {
                    *tail = RecentTail {
                        flushed,
                        last: flushed,
                        logs: None,
                        materialized: None,
                        next_offset_id: None,
                    };
                }
                if tail.last < applied {
                    let new = log?
                        .read_tail(
                            snapshot.connection(),
                            collection_id,
                            tail.last as i64,
                            applied as i64,
                            None,
                        )
                        .await
                        .map_err(|err| ExecutorError::Internal(err.boxed()))?;
                    #[cfg(test)]
                    {
                        self.recent_tails
                            .reads
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        self.recent_tails
                            .records_read
                            .fetch_add(new.len(), std::sync::atomic::Ordering::Relaxed);
                    }
                    // The tail is one chunk, shared with the reads and the cached materialization: the records are copied
                    // once, when new ones arrive, not on every read.
                    let old = tail.logs.take();
                    let old_len = old.as_ref().map_or(0, |logs| logs.total_len());
                    let mut logs = Vec::with_capacity(old_len + new.len());
                    if let Some(old) = &old {
                        logs.extend((0..old_len).filter_map(|index| old.get(index).cloned()));
                    }
                    logs.extend(new);
                    tail.logs = Some(Chunk::new(logs.into()));
                    tail.last = applied;
                }
                let logs = tail
                    .logs
                    .clone()
                    .unwrap_or_else(|| Chunk::new(Vec::new().into()));
                if tail.last > applied {
                    // A snapshot older than the last read takes the records of its own moment only.
                    Chunk::new(
                        logs.iter()
                            .map(|(record, _)| record)
                            .take_while(|record| record.log_offset as u64 <= applied)
                            .cloned()
                            .collect::<Vec<_>>()
                            .into(),
                    )
                } else {
                    logs
                }
            }
        } else {
            Chunk::new(
                log?.read_tail(
                    snapshot.connection(),
                    collection_id,
                    flushed as i64,
                    applied as i64,
                    limit,
                )
                .await
                .map_err(|err| ExecutorError::Internal(err.boxed()))?
                .into(),
            )
        };
        Ok((snapshot, collection_and_segments, tail))
    }

    /// The records of a SPANN collection in the files of its last flush, and the records of its log after that flush,
    /// which wait for the next one, at one snapshot of SQLite: indexing_status reports them as the operations indexed and
    /// not indexed, as distributed Chroma reports the operations of its log before and after the log position of its last
    /// compaction. A read that finds the files of its flush gone reads again, as a count does.
    pub async fn spann_indexing_status(
        &mut self,
        collection_and_segments: &CollectionAndSegments,
    ) -> Result<(u64, u64), ExecutorError> {
        let mut delays = spann_backoff(&self.retry);
        loop {
            match Box::pin(self.spann_indexed_and_waiting(collection_and_segments)).await {
                // Each try takes the files from a new snapshot: the plan stays.
                Err(err) => spann_replan(err, &mut delays, &|_| async { Ok(()) }).await?,
                result => return result,
            }
        }
    }

    async fn spann_indexed_and_waiting(
        &self,
        collection_and_segments: &CollectionAndSegments,
    ) -> Result<(u64, u64), ExecutorError> {
        let internal = |err: SqliteMetadataError| ExecutorError::Internal(Box::new(err));
        let mut snapshot = self.metadata_reader.snapshot().await.map_err(internal)?;
        let (collection_and_segments, flushed) =
            flushed_files(&mut snapshot, collection_and_segments).await?;
        let waiting = self
            .log
            .as_ref()
            .ok_or(ExecutorError::InconsistentData)?
            .count_tail(
                snapshot.connection(),
                collection_and_segments.collection.collection_id,
                flushed as i64,
            )
            .await
            .map_err(|err| ExecutorError::Internal(err.boxed()))?;
        snapshot.close().await.map_err(internal)?;
        let indexed = match Box::pin(
            self.spann_view(&collection_and_segments, Chunk::new(Vec::new().into())),
        )
        .await?
        {
            Some(view) => view.count().await.map_err(ExecutorError::Internal)? as u64,
            None => 0,
        };
        Ok((indexed, waiting))
    }

    /// Rejects a write to a SPANN collection whose files of the last flush cannot be read before it reaches the log, as
    /// validate_index does for a local HNSW index: the compaction would fail on those files with the write in the log
    /// and its records in SQLite. A collection never written has no files, and passes.
    pub async fn validate_spann_index(
        &self,
        collection_and_segments: &CollectionAndSegments,
    ) -> Result<(), Box<dyn ChromaError>> {
        // Only the files: the records of the tail are in the log, which the write reaches anyway.
        let (_, collection_and_segments, _) = self
            .snapshot_files(collection_and_segments, ReadLevel::IndexOnly)
            .await
            .map_err(|err| err.boxed())?;
        let files = (
            collection_and_segments.record_segment.file_path.clone(),
            collection_and_segments.vector_segment.file_path.clone(),
        );
        let collection_id = collection_and_segments.collection.collection_id;
        if self.validated_spann.lock().get(&collection_id) == Some(&files) {
            return Ok(());
        }
        #[cfg(test)]
        self.validated_spann
            .opened
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Box::pin(self.spann_view(&collection_and_segments, Chunk::new(Vec::new().into())))
            .await
            .map_err(|err| err.boxed())?;
        self.validated_spann.lock().insert(collection_id, files);
        Ok(())
    }

    // The log of a SPANN collection applied to its metadata, unless the compaction has applied all of it: a read of an
    // HNSW index replays nothing once its replay is complete, the same.
    async fn spann_replay(
        &mut self,
        collection_and_segments: &CollectionAndSegments,
    ) -> Result<(), ExecutorError> {
        if !self
            .hnsw_manager
            .spann_applied(collection_and_segments.collection.collection_id)
        {
            self.try_backfill_collection(collection_and_segments)
                .await?;
        }
        Ok(())
    }

    // A get of a SPANN collection as distributed Chroma runs it (rust/worker/src/execution/orchestration/get.rs): the filter
    // and the limit, then the projection from the record segment and the tail of the log. The filter and the limit run on
    // SQLite, the metadata segment of the single node, which holds the records of the tail too, in a snapshot that gives
    // the files of the same flush and the tail after them, and closes before them.
    async fn spann_get(&mut self, plan: Get) -> Result<GetResult, ExecutorError> {
        let internal = |err: SqliteMetadataError| ExecutorError::Internal(Box::new(err));
        let conditional = Self::is_conditional_read(&plan);
        let (mut snapshot, collection_and_segments, tail) = self
            .spann_snapshot(&plan.scan.collection_and_segments, ReadLevel::IndexAndWal)
            .await?;
        let projection = plan.proj.clone();
        let filter_limit = Get {
            proj: Projection {
                document: false,
                embedding: false,
                metadata: false,
            },
            ..plan
        };
        let mut result = self
            .metadata_reader
            .get_at(&mut snapshot, filter_limit)
            .await
            .map_err(internal)?;
        // As in get: the last record applied to the metadata segment, in the snapshot of the records.
        if conditional {
            result.applied_log_offset = Some(
                snapshot
                    .max_seq_id(&collection_and_segments.metadata_segment.id)
                    .await
                    .map_err(internal)?,
            );
        }
        snapshot.close().await.map_err(internal)?;
        if result.result.records.is_empty()
            || !(projection.document || projection.embedding || projection.metadata)
        {
            return Ok(result);
        }
        let view = Box::pin(self.spann_view(&collection_and_segments, tail))
            .await?
            .ok_or(ExecutorError::InconsistentData)?;
        // The offsets of the records, one by one, as the filter of distributed Chroma takes those of its user ids
        // (rust/worker/src/execution/operators/filter.rs).
        let mut offset_ids = Vec::with_capacity(result.result.records.len());
        for record in &result.result.records {
            offset_ids.push(
                view.offset_id(&record.id)
                    .await
                    .map_err(ExecutorError::Internal)?
                    .ok_or(ExecutorError::InconsistentData)?,
            );
        }
        result.result.records = view.projection(&offset_ids, &projection).await?;
        Ok(result)
    }

    pub async fn knn<F, Fut>(
        &mut self,
        plan: Knn,
        replan: F,
    ) -> Result<KnnBatchResult, ExecutorError>
    where
        F: Fn(tonic::Code) -> Fut,
        Fut: Future<Output = Result<Knn, Box<dyn ChromaError>>>,
    {
        if plan.scan.collection_and_segments.vector_segment.r#type == SegmentType::Spann {
            // A read that fails with an error that distributed Chroma retries reads again, as a get does.
            let mut delays = spann_backoff(&self.retry);
            let mut plan = plan;
            loop {
                match Box::pin(self.spann_knn(plan.clone())).await {
                    Err(err) => plan = spann_replan(err, &mut delays, &replan).await?,
                    result => return result,
                }
            }
        }
        let collection_and_segments = plan.scan.collection_and_segments.clone();
        let hnsw_reader = self
            .try_backfill_collection(&collection_and_segments)
            .await?;

        let empty_result = Ok(KnnBatchResult {
            pulled_log_bytes: 0,
            results: vec![Default::default(); plan.knn.embeddings.len()],
        });

        let Some(hnsw_reader) = hnsw_reader else {
            return empty_result;
        };
        if matches!(&plan.filter.query_ids, Some(uids) if uids.is_empty()) {
            return empty_result;
        }

        let hnsw_config = collection_and_segments
            .collection
            .schema
            .as_ref()
            .map(|schema| {
                schema.get_internal_hnsw_config_with_legacy_fallback(
                    &plan.scan.collection_and_segments.vector_segment,
                )
            })
            .transpose()
            .map_err(|err| ExecutorError::Internal(Box::new(err)))?
            .flatten()
            .ok_or(ExecutorError::CollectionMissingHnswConfiguration)?;

        let distance_function = hnsw_config.space;
        let internal = |err: SqliteMetadataError| ExecutorError::Internal(Box::new(err));

        // The filter, the search and the documents of the results at one moment: the index, the tail of the log after it
        // and a snapshot of SQLite (hnsw_view), as a query of distributed Chroma reads one version of every segment and
        // the log after it. Every record that the query gives is in the snapshot, with its document.
        let (view, mut snapshot, _) = self
            .hnsw_view(&hnsw_reader, &collection_and_segments)
            .await?;
        let allowed_user_ids = match plan.filter {
            Filter {
                query_ids: None,
                where_clause: None,
            } => None,
            Filter {
                query_ids: Some(uids),
                where_clause: None,
            } => Some(uids),
            filter => {
                let filter_plan = Get {
                    scan: plan.scan.clone(),
                    filter,
                    limit: Limit {
                        offset: 0,
                        limit: None,
                    },
                    proj: Default::default(),
                };
                let allowed_uids = self
                    .metadata_reader
                    .get_at(&mut snapshot, filter_plan)
                    .await
                    .map_err(internal)?
                    .result
                    .records
                    .into_iter()
                    .map(|record| record.id)
                    .collect::<Vec<_>>();
                if allowed_uids.is_empty() {
                    return empty_result;
                }
                Some(allowed_uids)
            }
        };

        let mut results = Vec::new();
        let mut returned_user_ids = Vec::new();
        for embedding in plan.knn.embeddings {
            let query_embedding = if let Space::Cosine = distance_function {
                normalize(&embedding)
            } else {
                embedding
            };
            let queried = view
                .query(
                    allowed_user_ids.as_deref(),
                    query_embedding,
                    plan.knn.fetch,
                    plan.proj.projection.embedding,
                )
                .map_err(|err| ExecutorError::Internal(Box::new(err)))?;

            let mut records = Vec::new();
            for QueriedRecord {
                user_id,
                measure,
                embedding,
                ..
            } in queried
            {
                returned_user_ids.push(user_id.clone());
                records.push(KnnProjectionRecord {
                    record: ProjectionRecord {
                        id: user_id,
                        document: None,
                        embedding,
                        metadata: None,
                    },
                    distance: plan.proj.distance.then_some(measure),
                });
            }

            results.push(KnnProjectionOutput { records });
        }
        drop(view);

        if plan.proj.projection.document || plan.proj.projection.metadata {
            let projection_plan = Get {
                scan: plan.scan,
                filter: Filter {
                    query_ids: Some(returned_user_ids),
                    where_clause: None,
                },
                limit: Limit {
                    offset: 0,
                    limit: None,
                },
                proj: Projection {
                    document: plan.proj.projection.document,
                    embedding: false,
                    metadata: plan.proj.projection.metadata,
                },
            };
            let hydrated_records = self
                .metadata_reader
                .get_at(&mut snapshot, projection_plan)
                .await
                .map_err(internal)?;
            let mut user_id_to_document = HashMap::new();
            let mut user_id_to_metadata = HashMap::new();
            for ProjectionRecord {
                id,
                document,
                embedding: _,
                metadata,
            } in hydrated_records.result.records
            {
                user_id_to_document.insert(id.clone(), document);
                user_id_to_metadata.insert(id, metadata);
            }

            for result in &mut results {
                for record in &mut result.records {
                    record.record.document = user_id_to_document
                        .get(&record.record.id)
                        .cloned()
                        .flatten();
                    record.record.metadata = user_id_to_metadata
                        .get(&record.record.id)
                        .cloned()
                        .flatten();
                }
            }
        }

        snapshot.close().await.map_err(internal)?;

        Ok(KnnBatchResult {
            pulled_log_bytes: 0,
            results,
        })
    }

    // A KNN of a SPANN collection: its filter at the moment of a snapshot of SQLite, which closes before the files, then
    // its nearest records with their documents and metadata from the files of that moment.
    async fn spann_knn(&mut self, plan: Knn) -> Result<KnnBatchResult, ExecutorError> {
        let internal = |err: SqliteMetadataError| ExecutorError::Internal(Box::new(err));
        let empty_result = Ok(KnnBatchResult {
            pulled_log_bytes: 0,
            results: vec![Default::default(); plan.knn.embeddings.len()],
        });
        let (mut snapshot, collection_and_segments, tail) = self
            .spann_snapshot(&plan.scan.collection_and_segments, ReadLevel::IndexAndWal)
            .await?;
        let allowed_user_ids = match plan.filter {
            Filter {
                query_ids: None,
                where_clause: None,
            } => Vec::new(),
            Filter {
                query_ids: Some(uids),
                where_clause: _,
            } if uids.is_empty() => return empty_result,
            Filter {
                query_ids: Some(uids),
                where_clause: None,
            } => uids,
            filter => {
                let filter_plan = Get {
                    scan: plan.scan.clone(),
                    filter,
                    limit: Limit {
                        offset: 0,
                        limit: None,
                    },
                    proj: Default::default(),
                };
                let allowed_uids = self
                    .metadata_reader
                    .get_at(&mut snapshot, filter_plan)
                    .await
                    .map_err(internal)?
                    .result
                    .records
                    .into_iter()
                    .map(|record| record.id)
                    .collect::<Vec<_>>();
                if allowed_uids.is_empty() {
                    return empty_result;
                }
                allowed_uids
            }
        };
        snapshot.close().await.map_err(internal)?;
        let results = Box::pin(self.spann_query(
            &collection_and_segments,
            tail,
            plan.knn.embeddings,
            plan.knn.fetch,
            &plan.proj,
            allowed_user_ids,
        ))
        .await?;
        Ok(KnnBatchResult {
            pulled_log_bytes: 0,
            results,
        })
    }

    // The record segment of a SPANN collection, from its files; none before its first flush.
    async fn spann_records(
        &self,
        collection_and_segments: &CollectionAndSegments,
    ) -> Result<Option<RecordSegmentReaderShard<'_>>, ExecutorError> {
        #[cfg(test)]
        stop_before_files(collection_and_segments.collection.collection_id).await;
        #[cfg(test)]
        fail_before_files(collection_and_segments.collection.collection_id)?;
        let Some(provider) = self.hnsw_manager.spann_provider() else {
            return Ok(None);
        };
        let shard = SegmentShard::try_from((&collection_and_segments.record_segment, 0))
            .map_err(|err| ExecutorError::Internal(err.boxed()))?;
        match RecordSegmentReaderShard::from_segment(&shard, &provider.blockfile_provider, None)
            .await
        {
            Ok(records) => Ok(Some(records)),
            Err(err)
                if matches!(
                    *err,
                    RecordSegmentReaderShardCreationError::UninitializedSegment
                ) =>
            {
                Ok(None)
            }
            Err(err) => Err(ExecutorError::Internal(err.boxed())),
        }
    }

    // The records of a SPANN collection at one moment: the SPANN index and the record segment at the files of its last
    // flush, none before its first flush, and the tail of the log after that flush, materialized on that record segment;
    // none for a collection without a dimension, which no write has reached yet.
    // The tail of a SPANN collection materialized on the record segment of its flush, as distributed Chroma materializes
    // the logs it fetches (rust/worker/src/execution/operators/knn_log.rs). When the tail is the one the cache of the
    // collection holds, its materialization is kept there and the next read materializes again only the ids that the
    // records written since touch (materialize_logs_incrementally); otherwise, as for an older snapshot or the reference
    // path of the tests, the whole tail is materialized.
    async fn materialize_tail(
        &self,
        collection_and_segments: &CollectionAndSegments,
        records: &Option<RecordSegmentReaderShard<'_>>,
        tail: Chunk<LogRecord>,
    ) -> Result<MaterializeLogsResult, LogMaterializerError> {
        let options = RecordSegmentReaderOptions::default();
        #[cfg(test)]
        let reference = self
            .spann_tail_reference
            .load(std::sync::atomic::Ordering::Relaxed);
        #[cfg(not(test))]
        let reference = false;
        let (Some(first), Some(last)) = (tail.get(0), tail.get(tail.total_len().wrapping_sub(1)))
        else {
            return materialize_logs(records, tail, None, &options).await;
        };
        let (first, last, len) = (
            first.log_offset as u64,
            last.log_offset as u64,
            tail.total_len(),
        );
        if reference {
            return materialize_logs(records, tail, None, &options).await;
        }
        let entry = self
            .recent_tails
            .entry(collection_and_segments.collection.collection_id);
        let mut cached = entry.lock().await;
        // The tail of this read must be the cached one, from its first record.
        let Some(logs) = cached.logs.clone() else {
            drop(cached);
            return materialize_logs(records, tail, None, &options).await;
        };
        let is_cached = logs.total_len() == len
            && logs.get(0).map(|log| log.log_offset as u64) == Some(first)
            && cached.last == last;
        if !is_cached {
            drop(cached);
            return materialize_logs(records, tail, None, &options).await;
        }
        let next_offset_id = cached
            .next_offset_id
            .get_or_insert_with(|| {
                let next = records
                    .as_ref()
                    .map(|reader| reader.get_max_offset_id() + 1)
                    .unwrap_or(1);
                std::sync::Arc::new(std::sync::atomic::AtomicU32::new(next))
            })
            .clone();
        let flushed = cached.flushed;
        let previous = cached.materialized.clone();
        if let Some((upto, previous)) = &previous {
            if *upto == last {
                return Ok(previous.clone());
            }
        }
        // The materialization runs without the lock, so that the other reads of the collection do not wait for it: two
        // reads may do the same work, and the newer result stays in the cache.
        drop(cached);
        #[cfg(test)]
        self.recent_tails
            .materializations
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let materialized = match previous {
            Some((upto, previous)) if upto < last => {
                materialize_logs_incrementally(records, &previous, logs, next_offset_id, &options)
                    .await?
            }
            _ => materialize_logs(records, tail, Some(next_offset_id), &options).await?,
        };
        #[cfg(test)]
        self.recent_tails.wait_at_a_gate().await;
        let mut cached = entry.lock().await;
        let newer = cached
            .materialized
            .as_ref()
            .is_some_and(|(upto, _)| *upto >= last);
        if cached.flushed == flushed && !newer {
            cached.materialized = Some((last, materialized.clone()));
        }
        Ok(materialized)
    }

    async fn spann_view(
        &self,
        collection_and_segments: &CollectionAndSegments,
        tail: Chunk<LogRecord>,
    ) -> Result<Option<SpannView<'_>>, ExecutorError> {
        let internal = |err: Box<dyn ChromaError>| ExecutorError::Internal(err);
        let (Some(provider), Some(dimension)) = (
            self.hnsw_manager.spann_provider(),
            collection_and_segments.collection.dimension,
        ) else {
            return Ok(None);
        };
        let records = self.spann_records(collection_and_segments).await?;
        let index = match &records {
            None => None,
            Some(_) => {
                let shard = SegmentShard::try_from((&collection_and_segments.vector_segment, 0))
                    .map_err(|err| internal(err.boxed()))?;
                match SpannSegmentReaderShard::from_segment(
                    &collection_and_segments.collection,
                    &shard,
                    &provider.blockfile_provider,
                    &provider.hnsw_provider,
                    dimension as usize,
                    provider.adaptive_search_nprobe,
                )
                .await
                {
                    Ok(reader) => Some(reader),
                    Err(SpannSegmentReaderShardError::UninitializedSegment) => None,
                    Err(err) => return Err(internal(err.boxed())),
                }
            }
        };
        let space = collection_and_segments
            .collection
            .schema
            .as_ref()
            .and_then(|schema| schema.get_internal_spann_config())
            .map(|config| config.space)
            .ok_or(ExecutorError::CollectionMissingHnswConfiguration)?;
        // As the operators of distributed Chroma materialize the logs they fetch on the record segment
        // (rust/worker/src/execution/operators/knn_log.rs, projection.rs).
        let tail = self
            .materialize_tail(collection_and_segments, &records, tail)
            .await
            .map_err(|err| internal(err.boxed()))?;
        let mut tail_ids = HashMap::with_capacity(tail.len());
        let mut overwritten = HashSet::new();
        for log in tail.iter() {
            let operation = log.get_operation();
            if !matches!(operation, MaterializedLogOperation::AddNew) {
                overwritten.insert(log.get_offset_id());
            }
            let user_id = log
                .get_user_id(records.as_ref())
                .await
                .map_err(|err| internal(err.boxed()))?;
            tail_ids.insert(
                user_id,
                (
                    log.get_offset_id(),
                    matches!(operation, MaterializedLogOperation::DeleteExisting),
                ),
            );
        }
        Ok(Some(SpannView {
            index,
            records,
            tail,
            tail_ids,
            overwritten,
            distance_function: DistanceFunction::from(space),
            adaptive: provider.adaptive_search_nprobe,
        }))
    }

    // The KNN of a SPANN collection for the query API. An empty filter allows every record, as in the HNSW path. The
    // nearest records come from the record segment and the tail of the log, with their documents, embeddings and
    // metadata as the projection asks, as the projection of distributed Chroma takes them
    // (rust/worker/src/execution/operators/projection.rs).
    async fn spann_query(
        &self,
        collection_and_segments: &CollectionAndSegments,
        tail: Chunk<LogRecord>,
        embeddings: Vec<Vec<f32>>,
        k: u32,
        proj: &KnnProjection,
        allowed_user_ids: Vec<String>,
    ) -> Result<Vec<KnnProjectionOutput>, ExecutorError> {
        let internal = |err: Box<dyn ChromaError>| ExecutorError::Internal(err);
        let Some(vectors) = Box::pin(self.spann_view(collection_and_segments, tail)).await? else {
            return Ok(vec![Default::default(); embeddings.len()]);
        };
        let allowed = if allowed_user_ids.is_empty() {
            None
        } else {
            Some(
                vectors
                    .allowed_offsets(&allowed_user_ids)
                    .await
                    .map_err(internal)?,
            )
        };
        let mut results = Vec::new();
        for embedding in embeddings {
            let nearest = vectors
                .nearest(embedding, k, allowed.as_ref())
                .await
                .map_err(internal)?;
            let offset_ids = nearest
                .iter()
                .map(|record| record.offset_id)
                .collect::<Vec<_>>();
            let records = vectors.projection(&offset_ids, &proj.projection).await?;
            results.push(KnnProjectionOutput {
                records: records
                    .into_iter()
                    .zip(nearest)
                    .map(
                        |(record, RecordMeasure { measure, .. })| KnnProjectionRecord {
                            record,
                            distance: proj.distance.then_some(measure),
                        },
                    )
                    .collect(),
            });
        }
        Ok(results)
    }

    pub async fn search<F, Fut>(
        &mut self,
        plan: Search,
        replan: F,
    ) -> Result<SearchResult, ExecutorError>
    where
        F: Fn(tonic::Code) -> Fut,
        Fut: Future<Output = Result<Search, Box<dyn ChromaError>>>,
    {
        if plan.scan.collection_and_segments.vector_segment.r#type == SegmentType::Spann {
            // A read that fails with an error that distributed Chroma retries reads again, as a get does.
            let mut delays = spann_backoff(&self.retry);
            let mut plan = plan;
            loop {
                match Box::pin(self.spann_search(plan.clone())).await {
                    Err(err) => plan = spann_replan(err, &mut delays, &replan).await?,
                    result => return result,
                }
            }
        }
        // Every read level reads the same records: the local writes reach the indexes before they are acknowledged,
        // and the replay below applies any write a previous process left in the log.
        let hnsw_reader = self
            .try_backfill_collection(&plan.scan.collection_and_segments)
            .await?;
        // As distributed Chroma (rust/worker/src/server.rs:697-701): an uninitialized collection has no results.
        if plan.scan.collection_and_segments.is_uninitialized() {
            return Ok(SearchResult {
                results: vec![Default::default(); plan.payloads.len()],
                pulled_log_bytes: 0,
            });
        }
        let internal = |err: SqliteMetadataError| ExecutorError::Internal(Box::new(err));
        // A dense KNN leaf and a selection of embeddings read the index and the tail of the log of the moment of the
        // snapshot of the search (hnsw_view), as a search of distributed Chroma reads one version of every segment and
        // the log after it. A search without them reads SQLite alone.
        let index = hnsw_reader
            .as_ref()
            .filter(|_| plan.payloads.iter().any(Self::reads_vectors));
        let Some(index) = index else {
            return self
                .metadata_reader
                .search(plan.scan.collection_and_segments, None, plan.payloads)
                .await
                .map_err(internal);
        };
        let collection_and_segments = plan.scan.collection_and_segments;
        let (view, mut snapshot, _) = self.hnsw_view(index, &collection_and_segments).await?;
        let result = self
            .metadata_reader
            .search_at(
                &mut snapshot,
                collection_and_segments,
                Some(&view as &dyn DenseVectorReader),
                plan.payloads,
            )
            .await
            .map_err(internal)?;
        drop(view);
        snapshot.close().await.map_err(internal)?;
        Ok(result)
    }

    // Whether a payload of a search reads vectors: a dense KNN leaf, or a selection of embeddings.
    fn reads_vectors(payload: &chroma_types::plan::SearchPayload) -> bool {
        payload
            .rank
            .knn_queries()
            .into_iter()
            .any(|knn| matches!(knn.query, chroma_types::operator::QueryVector::Dense(_)))
            || payload
                .select
                .keys
                .contains(&chroma_types::operator::Key::Embedding)
    }

    // A search of a SPANN collection: its files and its records at one moment, as a get, a query and a count. In its
    // snapshot of SQLite, what SQLite answers (spann_search_sqlite_at), the files of the last flush and the tail of the log
    // after it; then, with the snapshot closed, the dense KNN leaves, the rank, the group by and the selection from those
    // files and that tail, by their offsets, as the search of distributed Chroma reads one version of every segment and
    // the logs after it (rust/worker/src/execution/orchestration/rank.rs). Between records of the same score, the order
    // is by offset.
    async fn spann_search(&mut self, plan: Search) -> Result<SearchResult, ExecutorError> {
        #[cfg(test)]
        if self
            .search_in_one_snapshot
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return self.spann_search_in_one_snapshot(plan).await;
        }
        let internal = |err: SqliteMetadataError| ExecutorError::Internal(Box::new(err));
        // As distributed Chroma (rust/worker/src/server.rs:712): a search reads the log as its read level asks. SQLite
        // holds the records of the whole log, whatever the level: below IndexAndWal the records it gives that this read
        // does not see are left out. One difference from distributed Chroma, whose metadata stops at its last compaction:
        // filters and sparse leaves read the current data of the records.
        let read_level = plan.read_level;
        let whole_log = read_level == ReadLevel::IndexAndWal;
        let (mut snapshot, collection_and_segments, tail) = self
            .spann_snapshot(&plan.scan.collection_and_segments, read_level)
            .await?;
        // As distributed Chroma (rust/worker/src/server.rs:697-701): an uninitialized collection has no results.
        if collection_and_segments.is_uninitialized() {
            return Ok(SearchResult {
                results: vec![Default::default(); plan.payloads.len()],
                pulled_log_bytes: 0,
            });
        }
        // The rows of the log that a sparse leaf may give and this read leave out, at most one for each record after the flush:
        // a sparse leaf asks for as many more, so that its answer is not short.
        let unseen = if whole_log {
            0
        } else {
            let applied = snapshot
                .max_seq_id(&collection_and_segments.metadata_segment.id)
                .await
                .map_err(internal)?;
            let flushed = snapshot
                .max_seq_id(&collection_and_segments.vector_segment.id)
                .await
                .map_err(internal)?;
            u32::try_from(applied.saturating_sub(flushed)).unwrap_or(u32::MAX)
        };
        let sqlite = self
            .metadata_reader
            .spann_search_sqlite_at(
                &mut snapshot,
                &collection_and_segments,
                &plan.payloads,
                unseen,
            )
            .await
            .map_err(internal)?;
        #[cfg(test)]
        self.search_sparse_rows.store(
            sqlite
                .iter()
                .flat_map(|part| part.sparse.iter().flatten())
                .map(Vec::len)
                .sum(),
            std::sync::atomic::Ordering::SeqCst,
        );
        snapshot.close().await.map_err(internal)?;
        let Some(spann) = Box::pin(self.spann_view(&collection_and_segments, tail)).await? else {
            // A collection without its dimension, which no write has reached: SQLite holds none of its records either,
            // and the search answers none, as a query and a get do. Records in SQLite without the files or the log that
            // hold them would be inconsistent.
            let records = sqlite.iter().any(|part| {
                part.allowed_user_ids
                    .as_ref()
                    .is_some_and(|ids| !ids.is_empty())
                    || part.unranked.as_ref().is_some_and(|ids| !ids.is_empty())
                    || part.sparse.iter().flatten().any(|leaf| !leaf.is_empty())
            });
            if records {
                return Err(ExecutorError::InconsistentData);
            }
            return Ok(SearchResult {
                results: vec![Default::default(); plan.payloads.len()],
                pulled_log_bytes: 0,
            });
        };
        let mut results = Vec::with_capacity(plan.payloads.len());
        for (payload, sqlite) in plan.payloads.into_iter().zip(sqlite) {
            let records = match &payload.rank.expr {
                Some(expr) => {
                    // The KNN results in the DFS order of the leaves, as the rank evaluation consumes them.
                    let mut knn_results = Vec::new();
                    for (knn, sparse) in expr.knn_queries().into_iter().zip(sqlite.sparse) {
                        knn_results.push(match (knn.query, sparse) {
                            (_, Some(sparse)) => {
                                let mut measures =
                                    spann.measures_by_offset(sparse, whole_log).await?;
                                measures.sort_unstable();
                                measures.truncate(knn.limit as usize);
                                measures
                            }
                            (QueryVector::Dense(query), None) => {
                                match sqlite.allowed_user_ids.as_deref() {
                                    Some([]) => Vec::new(),
                                    allowed => spann.dense_leaf(query, knn.limit, allowed).await?,
                                }
                            }
                            (QueryVector::Sparse(_), None) => {
                                return Err(ExecutorError::InconsistentData)
                            }
                        });
                    }
                    let mut ranks = expr.rank(knn_results);
                    if payload.group_by.is_active() {
                        let offset_ids = ranks
                            .iter()
                            .map(|record| record.offset_id)
                            .collect::<Vec<_>>();
                        let metadata = Projection {
                            document: false,
                            embedding: false,
                            metadata: true,
                        };
                        let projected = spann.projection(&offset_ids, &metadata).await?;
                        ranks = payload.group_by.group_ranked(
                            ranks
                                .into_iter()
                                .zip(projected)
                                .map(|(record, projected)| EnrichedRecord {
                                    record,
                                    metadata: projected.metadata.unwrap_or_default(),
                                })
                                .collect(),
                        );
                    }
                    ranks
                        .into_iter()
                        .skip(payload.limit.offset as usize)
                        .take(payload.limit.limit.unwrap_or(u32::MAX) as usize)
                        .collect()
                }
                // Without a rank expression the records come in their storage order, and the score is the position.
                None => {
                    spann
                        .measures_by_offset(
                            sqlite
                                .unranked
                                .unwrap_or_default()
                                .into_iter()
                                .enumerate()
                                .map(|(position, user_id)| (user_id, position as f32))
                                .collect(),
                            whole_log,
                        )
                        .await?
                }
            };
            results.push(spann_select(&spann, records, &payload.select).await?);
        }
        Ok(SearchResult {
            results,
            pulled_log_bytes: 0,
        })
    }

    // The search of a SPANN collection all in its snapshot of SQLite, as before spann_search took it in two moments.
    #[cfg(test)]
    async fn spann_search_in_one_snapshot(
        &mut self,
        plan: Search,
    ) -> Result<SearchResult, ExecutorError> {
        let (mut snapshot, collection_and_segments, tail) = self
            .spann_snapshot(&plan.scan.collection_and_segments, ReadLevel::IndexAndWal)
            .await?;
        if collection_and_segments.is_uninitialized() {
            return Ok(SearchResult {
                results: vec![Default::default(); plan.payloads.len()],
                pulled_log_bytes: 0,
            });
        }
        let spann_vectors = Box::pin(self.spann_view(&collection_and_segments, tail)).await?;
        let vectors = spann_vectors
            .as_ref()
            .map(|spann| spann as &dyn DenseVectorReader);
        self.metadata_reader
            .search_at(
                &mut snapshot,
                collection_and_segments,
                vectors,
                plan.payloads,
            )
            .await
            .map_err(|error| ExecutorError::Internal(Box::new(error)))
    }

    pub async fn reset(&mut self) -> Result<(), Box<dyn ChromaError>> {
        self.recent_tails.clear();
        self.hnsw_manager.reset().await.map_err(|err| err.boxed())?;
        Ok(())
    }
}

// The opening of the record segment of a SPANN collection after each of its flushes, in the background, so that the next
// read finds the roots of its blockfiles in memory: a flush puts in the cache the blocks it writes but not the roots, and
// the first read after it loads them from the files (37 ms on a folder of Windows mounted in Docker). Only for a collection
// read since its previous flush, so that a collection that is only written never pushes out of the cache the roots of the
// collections that are read. One opening at a time for each collection, of its last version: a flush during an opening
// replaces the version that waits for it. An opening that fails, as on files that a later flush or a deletion removed,
// is only logged. A read never waits for an opening, and opens what it does not find in memory, as before.
// Distributed Chroma prefetches the record and the metadata segments at the start of each get instead
// (rust/worker/src/execution/orchestration/get.rs), into a cache on disk: its compactor runs in another process.
// The files of the record and the SPANN segments of the last flush of each collection that validate_spann_index read,
// shared by the clones of the executor.
type SegmentFiles = (
    std::collections::HashMap<String, Vec<String>>,
    std::collections::HashMap<String, Vec<String>>,
);

#[derive(Clone, Debug, Default)]
struct RecentTail {
    flushed: u64,
    last: u64,
    logs: Option<Chunk<LogRecord>>,
    // The tail materialized on the record segment of the flush, up to its last log position, and the offset ids given to
    // the new ids of the tail, so that the next read materializes again only the ids that later records touch.
    materialized: Option<(u64, MaterializeLogsResult)>,
    next_offset_id: Option<std::sync::Arc<std::sync::atomic::AtomicU32>>,
}

// The tails of the SPANN collections, each behind a lock of its own, so that a read of one collection that reads SQLite
// does not hold the reads of the others. A tail holds at most the records a write can leave waiting before the
// backpressure (num_records_before_backpressure, 100,000 by default), with their vectors: about 25 MB at 64 dimensions.
// The tail of a deleted collection goes with its segments (delete_segments), and all of them at a reset.
#[derive(Clone, Debug, Default)]
struct RecentTails {
    tails: std::sync::Arc<
        std::sync::Mutex<
            std::collections::HashMap<
                chroma_types::CollectionUuid,
                std::sync::Arc<tokio::sync::Mutex<RecentTail>>,
            >,
        >,
    >,
    /// For tests: the reads of the tail from SQLite on the default path, and the records they took.
    #[cfg(test)]
    reads: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    #[cfg(test)]
    records_read: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    /// For tests: the materializations of the cached tail that a read could not take from the cache.
    #[cfg(test)]
    materializations: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    /// For tests: the next materialization stops before it stores its result, tells the first Notify, and goes on when
    /// told by the second.
    #[cfg(test)]
    gates: std::sync::Arc<std::sync::Mutex<std::collections::VecDeque<TailGate>>>,
}

#[cfg(test)]
type TailGate = (
    std::sync::Arc<tokio::sync::Notify>,
    std::sync::Arc<tokio::sync::Notify>,
);

impl RecentTails {
    #[cfg(test)]
    async fn wait_at_a_gate(&self) {
        let gate = self
            .gates
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .pop_front();
        if let Some((reached, go)) = gate {
            reached.notify_one();
            go.notified().await;
        }
    }

    fn entry(
        &self,
        collection_id: chroma_types::CollectionUuid,
    ) -> std::sync::Arc<tokio::sync::Mutex<RecentTail>> {
        self.tails
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .entry(collection_id)
            .or_default()
            .clone()
    }

    fn forget(&self, collection_id: &chroma_types::CollectionUuid) {
        self.tails
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .remove(collection_id);
    }

    fn clear(&self) {
        self.tails
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .clear();
    }
}

#[derive(Clone, Debug, Default)]
struct ValidatedSpann {
    files: std::sync::Arc<
        std::sync::Mutex<std::collections::HashMap<chroma_types::CollectionUuid, SegmentFiles>>,
    >,
    /// For tests: how many times the check opened the files.
    #[cfg(test)]
    pub(crate) opened: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

impl ValidatedSpann {
    fn lock(
        &self,
    ) -> std::sync::MutexGuard<
        '_,
        std::collections::HashMap<chroma_types::CollectionUuid, SegmentFiles>,
    > {
        self.files.lock().unwrap_or_else(|err| err.into_inner())
    }
}

#[derive(Clone, Debug, Default)]
#[allow(clippy::type_complexity)]
struct SpannWarmUp {
    // The collections read since their last flush.
    read: std::sync::Arc<std::sync::Mutex<HashSet<chroma_types::CollectionUuid>>>,
    // The collections with an opening running, each with the version to open after it, if any.
    running:
        std::sync::Arc<std::sync::Mutex<HashMap<chroma_types::CollectionUuid, Option<Segment>>>>,
}

impl SpannWarmUp {
    fn lock<T>(mutex: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
        mutex
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    // A read of the collection: its next flush opens the new version.
    fn read(&self, collection_id: chroma_types::CollectionUuid) {
        Self::lock(&self.read).insert(collection_id);
    }

    // A deleted collection: its mark of a read goes with it.
    fn forget(&self, collection_id: chroma_types::CollectionUuid) {
        Self::lock(&self.read).remove(&collection_id);
    }

    // A flush of the collection, with its record segment at the files of the flush.
    fn flushed(
        &self,
        collection_id: chroma_types::CollectionUuid,
        record_segment: Segment,
        provider: SpannProvider,
    ) {
        if !Self::lock(&self.read).remove(&collection_id) {
            return;
        }
        {
            let mut running = Self::lock(&self.running);
            if let Some(next) = running.get_mut(&collection_id) {
                *next = Some(record_segment);
                return;
            }
            running.insert(collection_id, None);
        }
        let running = self.running.clone();
        tokio::spawn(async move {
            let mut record_segment = record_segment;
            loop {
                #[cfg(test)]
                stop_warm_up(collection_id).await;
                let opened = open_record_segment(&record_segment, &provider).await;
                match &opened {
                    Err(err) if err.code() == ErrorCodes::NotFound => tracing::debug!(
                        collection_id = %collection_id,
                        error = %err,
                        "a later flush or a deletion removed the files of a SPANN flush before their opening"
                    ),
                    Err(err) => tracing::warn!(
                        collection_id = %collection_id,
                        error = %err,
                        "the opening of the files of a SPANN flush failed; the next read opens them"
                    ),
                    Ok(()) => {}
                }
                #[cfg(test)]
                WARMED.lock().unwrap().push((
                    collection_id,
                    record_segment.file_path.clone(),
                    opened.is_ok(),
                ));
                let next = {
                    let mut running = Self::lock(&running);
                    let next = running.get_mut(&collection_id).and_then(Option::take);
                    if next.is_none() {
                        running.remove(&collection_id);
                    }
                    next
                };
                match next {
                    Some(next) => record_segment = next,
                    None => break,
                }
            }
            #[cfg(test)]
            warm_up_ended(collection_id);
        });
    }
}

// The record segment of a SPANN collection opened at the files given, which loads the roots of its blockfiles in the
// cache, then closed.
async fn open_record_segment(
    record_segment: &Segment,
    provider: &SpannProvider,
) -> Result<(), Box<dyn ChromaError>> {
    let shard = SegmentShard::try_from((record_segment, 0)).map_err(|err| err.boxed())?;
    RecordSegmentReaderShard::from_segment(&shard, &provider.blockfile_provider, None)
        .await
        .map(|_| ())
        .map_err(|err| err.boxed())
}

// The backoff of the reads of SPANN collections, from a retry config as the executor of distributed Chroma builds it.
fn spann_backoff(retry: &RetryConfig) -> ExponentialBackoff {
    ExponentialBuilder::from(retry).build()
}

// The segments of a SPANN collection at the files of the last flush that a snapshot of SQLite gives, and the log position
// of that flush.
async fn flushed_files(
    snapshot: &mut MetadataSnapshot,
    collection_and_segments: &CollectionAndSegments,
) -> Result<(CollectionAndSegments, u64), ExecutorError> {
    let internal = |err: SqliteMetadataError| ExecutorError::Internal(Box::new(err));
    let mut files = snapshot
        .segment_files(collection_and_segments.collection.collection_id)
        .await
        .map_err(internal)?;
    let flushed = snapshot
        .max_seq_id(&collection_and_segments.vector_segment.id)
        .await
        .map_err(internal)?;
    let mut collection_and_segments = collection_and_segments.clone();
    collection_and_segments.record_segment.file_path = files
        .remove(&collection_and_segments.record_segment.id.to_string())
        .unwrap_or_default();
    collection_and_segments.vector_segment.file_path = files
        .remove(&collection_and_segments.vector_segment.id.to_string())
        .unwrap_or_default();
    Ok((collection_and_segments, flushed))
}

// After a failed read of a SPANN collection, the plan to read again, as the executor of distributed Chroma decides it
// (is_retryable_error and its retries in distributed.rs): on the errors it retries, after the next delay of the backoff,
// or at once after a NotFound, the plan that the frontend gives back for that error; on any other error, or once the
// backoff is over, the error.
async fn spann_replan<P, F, Fut>(
    err: ExecutorError,
    delays: &mut ExponentialBackoff,
    replan: &F,
) -> Result<P, ExecutorError>
where
    F: Fn(tonic::Code) -> Fut,
    Fut: Future<Output = Result<P, Box<dyn ChromaError>>>,
{
    let code = err.code();
    let retried = matches!(
        code,
        ErrorCodes::Unavailable
            | ErrorCodes::DeadlineExceeded
            | ErrorCodes::Aborted
            | ErrorCodes::ResourceExhausted
            | ErrorCodes::NotFound
            | ErrorCodes::Unknown
    );
    let Some(delay) = delays.next().filter(|_| retried) else {
        return Err(err);
    };
    if code != ErrorCodes::NotFound {
        tokio::time::sleep(delay).await;
    }
    replan(code.into()).await.map_err(ExecutorError::Internal)
}

// The records of a SPANN collection at one moment, as distributed Chroma reads them: the SPANN index and the record segment
// at the files of the last flush, and the tail of the log after that flush, which the compaction has not applied yet,
// materialized on that record segment (rust/worker/src/execution/orchestration/spann_knn.rs, get.rs and count.rs). A record
// of the tail answers for its user id. The records of the files that the tail updates, overwrites or deletes are left out
// of what the files answer, as the filter of distributed Chroma leaves out the offsets that the logs overwrite
// (rust/worker/src/execution/operators/filter.rs).
struct SpannView<'me> {
    // None before the first flush.
    index: Option<SpannSegmentReaderShard<'me>>,
    records: Option<RecordSegmentReaderShard<'me>>,
    tail: MaterializeLogsResult,
    // The user ids of the tail, each with its offset and whether the tail deletes it.
    tail_ids: HashMap<String, (u32, bool)>,
    // The offsets of the files that the tail updates, overwrites or deletes.
    overwritten: HashSet<u32>,
    distance_function: DistanceFunction,
    adaptive: bool,
}

// The records of a SPANN collection for the adaptive number of probes of a query, which distributed Chroma takes from the
// count of its last compaction (total_records_post_compaction): the count of the record segment, read only when the probes
// adapt, since their number does not depend on it otherwise.
pub(crate) async fn spann_probe_records(
    adaptive: bool,
    records: &RecordSegmentReaderShard<'_>,
) -> Result<usize, Box<dyn ChromaError>> {
    if adaptive {
        records.count().await
    } else {
        Ok(0)
    }
}

// One of the k nearest, kept in a heap whose top is the furthest, as the brute force of the worker keeps them.
fn keep_nearest(nearest: &mut BinaryHeap<RecordMeasure>, record: RecordMeasure, k: u32) {
    if nearest.len() < k as usize {
        nearest.push(record);
    } else if nearest.peek().is_some_and(|furthest| &record < furthest) {
        nearest.pop();
        nearest.push(record);
    }
}

impl SpannView<'_> {
    // The offset of a user id: the one of the tail, or of the files; none for an id that neither holds, or that the tail
    // deletes.
    async fn offset_id(&self, user_id: &str) -> Result<Option<u32>, Box<dyn ChromaError>> {
        if let Some((offset_id, deleted)) = self.tail_ids.get(user_id) {
            return Ok((!deleted).then_some(*offset_id));
        }
        match &self.records {
            Some(records) => records
                .get_offset_id_for_user_id(user_id, &RecordSegmentReaderOptions::default())
                .await
                .map_err(|err| err.boxed()),
            None => Ok(None),
        }
    }

    // The offsets of the user ids; ids that the view does not hold are left out.
    async fn allowed_offsets(
        &self,
        user_ids: &[String],
    ) -> Result<HashSet<u32>, Box<dyn ChromaError>> {
        let mut allowed = HashSet::new();
        for user_id in user_ids {
            if let Some(offset_id) = self.offset_id(user_id).await? {
                allowed.insert(offset_id);
            }
        }
        Ok(allowed)
    }

    // The k nearest of the query among the allowed offsets, or all the records without them, nearest first: those of the
    // posting lists of the files under the filter, without the offsets that the tail overwrites, and those of the tail in
    // brute force, merged, as the KNN of distributed Chroma merges its KnnLog with the KNN of its files
    // (rust/worker/src/execution/orchestration/spann_knn.rs).
    async fn nearest(
        &self,
        query: Vec<f32>,
        k: u32,
        allowed: Option<&HashSet<u32>>,
    ) -> Result<Vec<RecordMeasure>, Box<dyn ChromaError>> {
        let query = if self.distance_function == DistanceFunction::Cosine {
            normalize(&query)
        } else {
            query
        };
        let mut batches = Vec::new();
        if let (Some(index), Some(records)) = (&self.index, &self.records) {
            let collection_size = spann_probe_records(self.adaptive, records).await?;
            let (centers, _, _) = index
                .rng_query(&query, collection_size, k as usize)
                .await
                .map_err(|err| err.boxed())?;
            for center in centers {
                let postings = index
                    .fetch_posting_list(center as u32)
                    .await
                    .map_err(|err| err.boxed())?;
                let mut nearest = BinaryHeap::with_capacity(k as usize);
                for posting in postings {
                    if self.overwritten.contains(&posting.doc_offset_id)
                        || allowed.is_some_and(|allowed| !allowed.contains(&posting.doc_offset_id))
                    {
                        continue;
                    }
                    let record = RecordMeasure {
                        offset_id: posting.doc_offset_id,
                        measure: self
                            .distance_function
                            .distance(&posting.doc_embedding, &query),
                    };
                    keep_nearest(&mut nearest, record, k);
                }
                // Merge takes the largest first, so the nearest go in reversed, as in the KnnMerge of the worker.
                batches.push(
                    nearest
                        .into_sorted_vec()
                        .into_iter()
                        .map(std::cmp::Reverse)
                        .collect::<Vec<_>>(),
                );
            }
        }
        // The tail, as the KnnLog of the worker (rust/worker/src/execution/operators/knn_log.rs).
        let mut nearest = BinaryHeap::with_capacity(k as usize);
        for log in self.tail.iter() {
            if matches!(
                log.get_operation(),
                MaterializedLogOperation::DeleteExisting
            ) || allowed.is_some_and(|allowed| !allowed.contains(&log.get_offset_id()))
            {
                continue;
            }
            let log = log
                .hydrate(self.records.as_ref())
                .await
                .map_err(|err| err.boxed())?;
            let normalized;
            let embedding = if self.distance_function == DistanceFunction::Cosine {
                normalized = normalize(log.merged_embeddings_ref());
                &normalized
            } else {
                log.merged_embeddings_ref()
            };
            let record = RecordMeasure {
                offset_id: log.get_offset_id(),
                measure: self.distance_function.distance(embedding, &query),
            };
            keep_nearest(&mut nearest, record, k);
        }
        batches.push(
            nearest
                .into_sorted_vec()
                .into_iter()
                .map(std::cmp::Reverse)
                .collect::<Vec<_>>(),
        );
        Ok((Merge { k })
            .merge(batches)
            .into_iter()
            .map(|std::cmp::Reverse(record)| record)
            .collect())
    }

    // The records of the offsets, with what the projection asks: those of the tail from the log, the others from the
    // record segment, as the projection of distributed Chroma takes them
    // (rust/worker/src/execution/operators/projection.rs).
    async fn projection(
        &self,
        offset_ids: &[u32],
        projection: &Projection,
    ) -> Result<Vec<ProjectionRecord>, ExecutorError> {
        if offset_ids.is_empty() {
            return Ok(Vec::new());
        }
        let internal = |err: Box<dyn ChromaError>| ExecutorError::Internal(err);
        let offset_id_set = offset_ids.iter().copied().collect::<HashSet<_>>();
        let tail = self
            .tail
            .iter()
            .filter(|log| offset_id_set.contains(&log.get_offset_id()))
            .map(|log| (log.get_offset_id(), log))
            .collect::<HashMap<_, _>>();
        let needs_data = projection.document || projection.embedding || projection.metadata;
        if let Some(records) = &self.records {
            let in_files = offset_id_set
                .iter()
                .filter(|offset_id| !tail.contains_key(offset_id))
                .copied()
                .collect::<Vec<_>>();
            if needs_data {
                records.load_id_to_data(in_files.into_iter()).await;
            } else {
                records.load_id_to_user_id(in_files.into_iter()).await;
            }
        }
        if !needs_data {
            // The user ids one by one, from the blocks loaded above, as the projection of the worker reads them when no
            // data is asked.
            let mut projected = Vec::with_capacity(offset_ids.len());
            for offset_id in offset_ids {
                let id = match tail.get(offset_id) {
                    Some(log) => log
                        .get_user_id(self.records.as_ref())
                        .await
                        .map_err(|err| internal(err.boxed()))?,
                    None => self
                        .records
                        .as_ref()
                        .ok_or(ExecutorError::InconsistentData)?
                        .get_user_id_for_offset_id(*offset_id)
                        .await
                        .map_err(|err| internal(err.boxed()))?
                        .to_string(),
                };
                projected.push(ProjectionRecord {
                    id,
                    document: None,
                    embedding: None,
                    metadata: None,
                });
            }
            return Ok(projected);
        }
        let tail = &tail;
        try_join_all(offset_ids.iter().map(|offset_id| async move {
            if let Some(log) = tail.get(offset_id) {
                let log = log
                    .hydrate(self.records.as_ref())
                    .await
                    .map_err(|err| internal(err.boxed()))?;
                return Ok(ProjectionRecord {
                    id: log.get_user_id().to_string(),
                    document: log
                        .merged_document_ref()
                        .filter(|_| projection.document)
                        .map(str::to_string),
                    embedding: projection
                        .embedding
                        .then(|| log.merged_embeddings_ref().to_vec()),
                    metadata: projection
                        .metadata
                        .then(|| log.merged_metadata())
                        .filter(|metadata| !metadata.is_empty()),
                });
            }
            let data = self
                .records
                .as_ref()
                .ok_or(ExecutorError::InconsistentData)?
                .get_data_for_offset_id(*offset_id)
                .await
                .map_err(|err| internal(err.boxed()))?
                .ok_or(ExecutorError::InconsistentData)?;
            Ok::<_, ExecutorError>(ProjectionRecord {
                id: data.id.to_string(),
                document: data
                    .document
                    .filter(|_| projection.document)
                    .map(str::to_string),
                embedding: projection.embedding.then(|| data.embedding.to_vec()),
                metadata: data.metadata.filter(|_| projection.metadata),
            })
        }))
        .await
    }

    // The records at the moment of the view, as the CountRecords of distributed Chroma counts them
    // (rust/worker/src/execution/operators/count_records.rs): those of the record segment, without the ids that the tail
    // deletes last and with the ids that the tail adds last and the record segment does not hold.
    async fn count(&self) -> Result<usize, Box<dyn ChromaError>> {
        let Some(reader) = &self.records else {
            // Before the first flush only the tail holds records.
            let mut seen_id_set = HashSet::new();
            for (log_record, _) in self.tail.logs.iter() {
                match log_record.record.operation {
                    Operation::Add | Operation::Upsert => {
                        seen_id_set.insert(log_record.record.id.clone());
                    }
                    Operation::Delete => {
                        seen_id_set.remove(log_record.record.id.as_str());
                    }
                    Operation::Update => {}
                    Operation::BackfillFn => {}
                }
            }
            return Ok(seen_id_set.len());
        };
        let options = RecordSegmentReaderOptions::default();
        // Ids that exist in both the log and the segment (can be in both deleted and not deleted state).
        let mut deleted_and_non_deleted_present_in_segment: HashSet<String> = HashSet::new();
        for (log_record, _) in self.tail.logs.iter() {
            if reader
                .data_exists_for_user_id(log_record.record.id.as_str(), &options)
                .await
                .map_err(|err| err.boxed())?
            {
                deleted_and_non_deleted_present_in_segment.insert(log_record.record.id.clone());
            }
        }
        // Ids that are present in the log and segment and their end state is not deleted.
        let mut non_deleted_present_in_segment: HashSet<String> =
            deleted_and_non_deleted_present_in_segment.clone();
        // Ids that are absent in the segment but present in log in non deleted state.
        let mut non_deleted_absent_in_segment: HashSet<String> = HashSet::new();
        for (log_record, _) in self.tail.logs.iter() {
            let present =
                deleted_and_non_deleted_present_in_segment.contains(log_record.record.id.as_str());
            let ids = if present {
                &mut non_deleted_present_in_segment
            } else {
                &mut non_deleted_absent_in_segment
            };
            match log_record.record.operation {
                Operation::Add | Operation::Upsert => {
                    ids.insert(log_record.record.id.clone());
                }
                Operation::Delete => {
                    ids.remove(log_record.record.id.as_str());
                }
                Operation::Update => {}
                Operation::BackfillFn => {}
            }
        }
        let count = reader.count().await? as i64;
        Ok((count
            - (deleted_and_non_deleted_present_in_segment.len()
                - non_deleted_present_in_segment.len()) as i64
            + non_deleted_absent_in_segment.len() as i64) as usize)
    }

    // A dense KNN leaf of a search: the limit nearest of the query among the allowed user ids, or all the records
    // without them, by offset, by distance and then by offset, as the merge of the KNN results of distributed Chroma
    // orders them.
    async fn dense_leaf(
        &self,
        query: Vec<f32>,
        limit: u32,
        allowed_user_ids: Option<&[String]>,
    ) -> Result<Vec<RecordMeasure>, ExecutorError> {
        let internal = |err: Box<dyn ChromaError>| ExecutorError::Internal(err);
        let allowed = match allowed_user_ids {
            Some(user_ids) => Some(self.allowed_offsets(user_ids).await.map_err(internal)?),
            None => None,
        };
        let mut nearest = SpannView::nearest(self, query, limit, allowed.as_ref())
            .await
            .map_err(internal)?;
        nearest.sort_unstable();
        Ok(nearest)
    }

    // The records that SQLite gives by user id, with their measures, by their offsets, in their order. SQLite holds no
    // record that the files of its flush and the tail after it do not.
    async fn measures_by_offset(
        &self,
        measures: Vec<(String, f32)>,
        whole_log: bool,
    ) -> Result<Vec<RecordMeasure>, ExecutorError> {
        let mut by_offset = Vec::with_capacity(measures.len());
        for (user_id, measure) in measures {
            match self
                .offset_id(&user_id)
                .await
                .map_err(ExecutorError::Internal)?
            {
                Some(offset_id) => by_offset.push(RecordMeasure { offset_id, measure }),
                None if whole_log => return Err(ExecutorError::InconsistentData),
                None => {}
            }
        }
        Ok(by_offset)
    }

    // The user id of an offset: the one of the tail, or of the files.
    async fn user_id(&self, offset_id: u32) -> Result<String, Box<dyn ChromaError>> {
        for log in self.tail.iter() {
            if log.get_offset_id() == offset_id {
                return log
                    .get_user_id(self.records.as_ref())
                    .await
                    .map_err(|err| err.boxed());
            }
        }
        match &self.records {
            Some(records) => Ok(records
                .get_user_id_for_offset_id(offset_id)
                .await
                .map_err(|err| err.boxed())?
                .to_string()),
            None => Err(Box::new(ExecutorError::InconsistentData)),
        }
    }
}

// The selected keys of the records of a search of a SPANN collection, in their order, from the record segment and the
// tail of the log, as the select of distributed Chroma reads them (rust/worker/src/execution/operators/select.rs), and in
// the shape of the select of the single node (rust/segment/src/sqlite_metadata.rs): only the metadata keys selected, and
// no metadata as none.
async fn spann_select(
    view: &SpannView<'_>,
    ranked: Vec<RecordMeasure>,
    select: &Select,
) -> Result<SearchPayloadResult, ExecutorError> {
    if ranked.is_empty() {
        return Ok(SearchPayloadResult {
            records: Vec::new(),
        });
    }
    let select_document = select.keys.contains(&Key::Document);
    let select_embedding = select.keys.contains(&Key::Embedding);
    let select_score = select.keys.contains(&Key::Score);
    let select_all_metadata = select.keys.contains(&Key::Metadata);
    let metadata_fields = select
        .keys
        .iter()
        .filter_map(|key| match key {
            Key::MetadataField(field) => Some(field.clone()),
            _ => None,
        })
        .collect::<HashSet<_>>();
    let offset_ids = ranked
        .iter()
        .map(|record| record.offset_id)
        .collect::<Vec<_>>();
    let projection = Projection {
        document: select_document,
        embedding: select_embedding,
        metadata: select_all_metadata || !metadata_fields.is_empty(),
    };
    let projected = view.projection(&offset_ids, &projection).await?;
    Ok(SearchPayloadResult {
        records: ranked
            .into_iter()
            .zip(projected)
            .map(|(record, data)| {
                let mut metadata = data.metadata.unwrap_or_default();
                if !select_all_metadata {
                    metadata.retain(|key, _| metadata_fields.contains(key));
                }
                SearchRecord {
                    id: data.id,
                    document: data.document,
                    embedding: data.embedding,
                    metadata: (!metadata.is_empty()).then_some(metadata),
                    score: select_score.then_some(record.measure),
                }
            })
            .collect(),
    })
}

// The dense leaves of the Search API on a SPANN collection.
#[async_trait]
impl DenseVectorReader for SpannView<'_> {
    async fn nearest(
        &self,
        _: &CollectionAndSegments,
        query: Vec<f32>,
        allowed_user_ids: Option<&[String]>,
        limit: u32,
    ) -> Result<Vec<(u32, String, f32)>, SqliteMetadataError> {
        let spann = SqliteMetadataError::DenseVectors;
        let allowed = match allowed_user_ids {
            Some(user_ids) => Some(self.allowed_offsets(user_ids).await.map_err(spann)?),
            None => None,
        };
        let mut nearest = Vec::new();
        for RecordMeasure { offset_id, measure } in
            SpannView::nearest(self, query, limit, allowed.as_ref())
                .await
                .map_err(spann)?
        {
            let user_id = self.user_id(offset_id).await.map_err(spann)?;
            nearest.push((offset_id, user_id, measure));
        }
        Ok(nearest)
    }

    async fn embedding(&self, user_id: &str) -> Result<Vec<f32>, SqliteMetadataError> {
        let spann = SqliteMetadataError::DenseVectors;
        let offset_id = self.offset_id(user_id).await.map_err(spann)?;
        let embedding = match offset_id {
            Some(offset_id) => self
                .projection(
                    &[offset_id],
                    &Projection {
                        document: false,
                        embedding: true,
                        metadata: false,
                    },
                )
                .await
                .map_err(|err| spann(err.boxed()))?
                .pop()
                .and_then(|record| record.embedding),
            None => None,
        };
        embedding.ok_or_else(|| SqliteMetadataError::MissingEmbedding(user_id.to_string()))
    }
}

#[async_trait]
impl Configurable<LocalExecutorConfig> for LocalExecutor {
    async fn try_from_config(
        config: &LocalExecutorConfig,
        registry: &Registry,
    ) -> Result<Self, Box<dyn ChromaError>> {
        let hnsw_manager = registry
            .get::<LocalSegmentManager>()
            .map_err(|err| err.boxed())?;
        let sqlite_db = registry.get::<SqliteDb>().map_err(|err| err.boxed())?;
        let compactor_handle = registry
            .get::<ComponentHandle<LocalCompactionManager>>()
            .map_err(|err| err.boxed())?;
        let log = match registry.get::<Log>() {
            Ok(Log::Sqlite(log)) => Some(log),
            _ => None,
        };
        Ok(Self::new(hnsw_manager, sqlite_db, compactor_handle.clone())
            .with_spann(config.spann)
            .with_retry(config.retry.clone())
            .with_bounded_wal_limit(config.bounded_wal_limit)
            .with_log(log))
    }
}

/// Test hook: the stops of reads of SPANN collections before their files, so that a test puts writes and their flushes
/// between the snapshot of SQLite of a read and the files it reads. The first opening of the files of a collection
/// takes its stop, tells the test, and waits until the test lets it go on.
#[cfg(test)]
pub(crate) static STOP_BEFORE_FILES: std::sync::Mutex<Vec<StopBeforeFiles>> =
    std::sync::Mutex::new(Vec::new());

#[cfg(test)]
pub(crate) struct StopBeforeFiles {
    pub(crate) collection_id: chroma_types::CollectionUuid,
    pub(crate) stopped: tokio::sync::oneshot::Sender<()>,
    pub(crate) go_on: tokio::sync::oneshot::Receiver<()>,
}

// The stop of STOP_BEFORE_FILES for the collection, when a test set one.
#[cfg(test)]
async fn stop_before_files(collection_id: chroma_types::CollectionUuid) {
    let stop = {
        let mut stops = STOP_BEFORE_FILES.lock().unwrap();
        stops
            .iter()
            .position(|stop| stop.collection_id == collection_id)
            .map(|at| stops.swap_remove(at))
    };
    if let Some(stop) = stop {
        let _ = stop.stopped.send(());
        let _ = stop.go_on.await;
    }
}

/// Test hook: the failures of reads of SPANN collections at their opening of the files, so that a test sees which
/// errors a read takes again. Each opening of the files of a collection takes its first failure, in order.
#[cfg(test)]
pub(crate) static FAIL_BEFORE_FILES: std::sync::Mutex<
    Vec<(chroma_types::CollectionUuid, ErrorCodes)>,
> = std::sync::Mutex::new(Vec::new());

/// The error of a failure of FAIL_BEFORE_FILES.
#[cfg(test)]
#[derive(Debug, thiserror::Error)]
#[error("failure of a test: {0:?}")]
pub(crate) struct TestFailure(pub(crate) ErrorCodes);

#[cfg(test)]
impl ChromaError for TestFailure {
    fn code(&self) -> ErrorCodes {
        self.0
    }
}

// The failure of FAIL_BEFORE_FILES for the collection, when a test set one.
#[cfg(test)]
fn fail_before_files(collection_id: chroma_types::CollectionUuid) -> Result<(), ExecutorError> {
    let failure = {
        let mut failures = FAIL_BEFORE_FILES.lock().unwrap();
        failures
            .iter()
            .position(|(id, _)| *id == collection_id)
            .map(|at| failures.remove(at))
    };
    match failure {
        Some((_, code)) => Err(ExecutorError::Internal(Box::new(TestFailure(code)))),
        None => Ok(()),
    }
}

/// Test hook: the stops of the openings after a flush of a SPANN collection, before they open the files, until the test
/// lets them go on.
#[cfg(test)]
pub(crate) static STOP_WARM_UP: std::sync::Mutex<Vec<StopBeforeFiles>> =
    std::sync::Mutex::new(Vec::new());

// The stop of STOP_WARM_UP for the collection, when a test set one.
#[cfg(test)]
async fn stop_warm_up(collection_id: chroma_types::CollectionUuid) {
    let stop = {
        let mut stops = STOP_WARM_UP.lock().unwrap();
        stops
            .iter()
            .position(|stop| stop.collection_id == collection_id)
            .map(|at| stops.swap_remove(at))
    };
    if let Some(stop) = stop {
        let _ = stop.stopped.send(());
        let _ = stop.go_on.await;
    }
}

/// Test hook: the openings after a flush, each with its collection, the files it opened and whether it opened them.
#[cfg(test)]
#[allow(clippy::type_complexity)]
pub(crate) static WARMED: std::sync::Mutex<
    Vec<(
        chroma_types::CollectionUuid,
        HashMap<String, Vec<String>>,
        bool,
    )>,
> = std::sync::Mutex::new(Vec::new());

/// Test hook: the tests that wait for the end of the openings of a collection.
#[cfg(test)]
pub(crate) static WARM_UP_ENDS: std::sync::Mutex<
    Vec<(
        chroma_types::CollectionUuid,
        tokio::sync::oneshot::Sender<()>,
    )>,
> = std::sync::Mutex::new(Vec::new());

// The end of the openings of a collection, to the tests that wait for it.
#[cfg(test)]
fn warm_up_ended(collection_id: chroma_types::CollectionUuid) {
    let mut ends = WARM_UP_ENDS.lock().unwrap();
    let mut at = 0;
    while at < ends.len() {
        if ends[at].0 == collection_id {
            let (_, end) = ends.swap_remove(at);
            let _ = end.send(());
        } else {
            at += 1;
        }
    }
}

#[cfg(test)]
impl LocalExecutor {
    /// Whether an opening after a flush runs for the collection.
    pub(crate) fn spann_warm_up_runs(&self, collection_id: chroma_types::CollectionUuid) -> bool {
        SpannWarmUp::lock(&self.spann_warm_up.running).contains_key(&collection_id)
    }

    /// Whether the collection is marked as read since its last flush.
    pub(crate) fn spann_marked_read(&self, collection_id: chroma_types::CollectionUuid) -> bool {
        SpannWarmUp::lock(&self.spann_warm_up.read).contains(&collection_id)
    }

    /// For tests: how many times a read took the tail of a SPANN collection from SQLite on the default path, and the
    /// records those reads took.
    #[cfg(test)]
    pub(crate) fn spann_tail_reads(&self) -> usize {
        self.recent_tails
            .reads
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn spann_tail_materializations(&self) -> usize {
        self.recent_tails
            .materializations
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// For tests: stops the next materialization of a tail before it stores its result. The first Notify says that it
    /// stopped, the second lets it go on.
    #[cfg(test)]
    pub(crate) fn spann_tail_gate(&self) -> TailGate {
        let gate = (
            std::sync::Arc::new(tokio::sync::Notify::new()),
            std::sync::Arc::new(tokio::sync::Notify::new()),
        );
        self.recent_tails
            .gates
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .push_back(gate.clone());
        gate
    }

    #[cfg(test)]
    pub(crate) fn spann_tail_records_read(&self) -> usize {
        self.recent_tails
            .records_read
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// For tests: how many times the check of the files of a SPANN collection before a write opened them.
    #[cfg(test)]
    pub(crate) fn spann_files_checked(&self) -> usize {
        self.validated_spann
            .opened
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The manager of the segments, whose cleanup of SPANN files the tests call.
    pub(crate) fn segment_manager(&self) -> &LocalSegmentManager {
        &self.hnsw_manager
    }

    /// A round of the timer of the flushes, at once, with its thresholds: see ScheduledCompactMessage. As every round, it
    /// schedules the next one. It answers once the flushes of the round are done.
    pub(crate) async fn compaction_round(&self) -> Result<(), Box<dyn ChromaError>> {
        self.compactor_handle
            .clone()
            .request(chroma_log::ScheduledCompactMessage {}, None)
            .await
            .map_err(|err| err.boxed())?
            .await
            .map_err(|err| {
                chroma_log::CompactionManagerError::SpannFlushFailed(err.to_string()).boxed()
            })
    }

    /// A flush of a SPANN collection at once, whatever the thresholds: see OneOffCompactMessage. It answers once the flush
    /// is done; with a flush of the collection in progress, after its own flush, which follows that one.
    pub(crate) async fn flush_spann(
        &self,
        collection_id: chroma_types::CollectionUuid,
    ) -> Result<(), Box<dyn ChromaError>> {
        let answers = self
            .compactor_handle
            .clone()
            .request(
                chroma_log::OneOffCompactMessage {
                    collection_ids: vec![collection_id],
                },
                None,
            )
            .await
            .map_err(|err| err.boxed())?;
        for answer in answers {
            answer
                .await
                .map_err(|err| {
                    chroma_log::CompactionManagerError::SpannFlushFailed(err.to_string()).boxed()
                })?
                .map_err(|err| err.boxed())?;
        }
        Ok(())
    }
}

// The BM25 setting of a sparse key, as the search reads it.
#[cfg(test)]
use chroma_segment::sqlite_metadata::sparse_bm25_enabled;

#[cfg(test)]
#[path = "local_backfill_tests.rs"]
mod backfill_tests;

#[cfg(test)]
mod tests {
    use chroma_config::registry::Registry;
    use chroma_config::Configurable;
    use chroma_system::System;
    use chroma_types::{
        AddCollectionRecordsRequest, CreateCollectionRequest, DatabaseName, IncludeList,
        QueryRequest,
    };

    use crate::{Frontend, FrontendConfig};

    #[test]
    fn sparse_bm25_key_override_and_default_inheritance() {
        use chroma_types::{
            KnnIndex, Schema, SparseIndexAlgorithm, SparseVectorIndexConfig, SparseVectorIndexType,
            SparseVectorValueType,
        };
        let value = |flag| SparseVectorValueType {
            sparse_vector_index: Some(SparseVectorIndexType {
                enabled: true,
                config: SparseVectorIndexConfig {
                    bm25: flag,
                    embedding_function: None,
                    source_key: None,
                    algorithm: SparseIndexAlgorithm::Wand,
                },
            }),
        };
        let mut schema = Schema::new_default(KnnIndex::Hnsw);
        assert!(!super::sparse_bm25_enabled(&schema, "sparse"));
        schema.defaults.sparse_vector = Some(value(Some(true)));
        assert!(super::sparse_bm25_enabled(&schema, "sparse"));
        schema
            .keys
            .entry("sparse".into())
            .or_default()
            .sparse_vector = Some(value(None));
        assert!(super::sparse_bm25_enabled(&schema, "sparse"));
        schema.keys.get_mut("sparse").unwrap().sparse_vector = Some(value(Some(false)));
        assert!(!super::sparse_bm25_enabled(&schema, "sparse"));
        schema.defaults.sparse_vector = Some(value(Some(false)));
        schema.keys.get_mut("sparse").unwrap().sparse_vector = Some(value(Some(true)));
        assert!(super::sparse_bm25_enabled(&schema, "sparse"));
    }

    #[tokio::test]
    async fn test_query() {
        let registry = Registry::new();
        let system = System::new();

        let config_and_system = (FrontendConfig::sqlite_in_memory(), system);
        let mut frontend = Frontend::try_from_config(&config_and_system, &registry)
            .await
            .unwrap();

        // Add data
        let database_name =
            DatabaseName::new("default_database").expect("database name should be valid");
        let collection = frontend
            .create_collection(
                CreateCollectionRequest::try_new(
                    "default_tenant".to_string(),
                    database_name,
                    "test".to_string(),
                    None,
                    None,
                    None,
                    false,
                )
                .unwrap(),
            )
            .await
            .unwrap();

        frontend
            .add(
                AddCollectionRecordsRequest::try_new(
                    "default_tenant".to_string(),
                    "default_database".to_string(),
                    collection.collection_id,
                    vec!["id1".to_string(), "id2".to_string()],
                    vec![vec![-1.0, -1.0], vec![1.0, 1.0]],
                    None,
                    None,
                    None,
                )
                .unwrap(),
            )
            .await
            .unwrap();

        // Knn should work
        let result = Box::pin(
            frontend.query(
                QueryRequest::try_new(
                    "default_tenant".to_string(),
                    "default_database".to_string(),
                    collection.collection_id,
                    None,
                    None,
                    vec![vec![0.5, 0.5]],
                    10,
                    IncludeList::default_query(),
                )
                .unwrap(),
            ),
        )
        .await
        .unwrap();
        assert_eq!(result.ids[0], vec!["id2".to_string(), "id1".to_string()]);

        // An empty list of IDs should return no results
        let result = Box::pin(
            frontend.query(
                QueryRequest::try_new(
                    "default_tenant".to_string(),
                    "default_database".to_string(),
                    collection.collection_id,
                    Some(vec![]),
                    None,
                    vec![vec![0.5, 0.5]],
                    10,
                    IncludeList::default_query(),
                )
                .unwrap(),
            ),
        )
        .await
        .unwrap();
        assert_eq!(result.ids[0].len(), 0);
    }
}
