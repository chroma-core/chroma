// Changed from the original Chroma file; see the git history for the changes and their authors.
use super::utils::to_records;
use crate::{
    config::FrontendConfig, executor::Executor, types::errors::ValidationError,
    CollectionsWithSegmentsProvider,
};
use backon::{ExponentialBuilder, Retryable};
use chroma_api_types::{HeartbeatResponse, OccReadMode, OccReadToken, StaleReadError};
use chroma_config::{registry, Configurable};
use chroma_error::{status_from_chroma_error, ChromaError, ErrorCodes};
use chroma_log::{LocalCompactionManager, Log, PushLogsError};
use chroma_metering::{
    CollectionForkContext, CollectionReadContext, CollectionWriteContext, Enterable,
    ExternalCollectionReadContext, FinishRequest, FtsQueryLength, LatestCollectionLogicalSizeBytes,
    LogSizeBytes, MetadataPredicateCount, MeterEvent, MeteredFutureExt, PulledLogSizeBytes,
    QueryEmbeddingCount, ReadAction, ReturnBytes, WriteAction,
};
use chroma_segment::local_segment_manager::LocalSegmentManager;
use chroma_sqlite::db::SqliteDb;
use chroma_sysdb::{DatabaseOrTopology, GetCollectionsOptions, SysDb};
use chroma_system::System;
use chroma_types::chroma_proto::PushLogsCondition;
use chroma_types::{
    buffered_write_to_records,
    operator::{
        Aggregate, CountResult, Filter, GetResult, GroupBy, Key, KnnBatch, KnnBatchResult,
        KnnProjection, KnnProjectionOutput, Limit, Projection, ProjectionOutput, Scan,
        SearchPayloadResult, SearchRecord, SearchResult, Select,
    },
    plan::{Count, Get, Knn, Search, SearchPayload},
    validate_conditional_commit_scope, AddAttachedFunctionInputRequest,
    AddAttachedFunctionInputResponse, AddCollectionRecordsError, AddCollectionRecordsRequest,
    AddCollectionRecordsResponse, AttachFunctionRequest, AttachFunctionResponse,
    AttachedFunctionApiResponse, Cmek, Collection, CollectionAndSegments, CollectionUuid,
    ConditionalBufferedWrite, ConditionalCommitError, ConditionalCommitRequest,
    ConditionalCommitResult, ConditionalTransactionError, CountCollectionsError,
    CountCollectionsRequest, CountCollectionsResponse, CountRequest, CountResponse,
    CreateCollectionError, CreateCollectionRequest, CreateCollectionResponse, CreateDatabaseError,
    CreateDatabaseRequest, CreateDatabaseResponse, CreateTenantError, CreateTenantRequest,
    CreateTenantResponse, DatabaseName, DeleteCollectionError, DeleteCollectionRecordsError,
    DeleteCollectionRecordsRequest, DeleteCollectionRecordsResponse, DeleteCollectionRequest,
    DeleteCollectionResponse, DeleteDatabaseError, DeleteDatabaseRequest, DeleteDatabaseResponse,
    DetachFunctionError, DetachFunctionRequest, DetachFunctionResponse, ExecutorError,
    ForkCollectionError, ForkCollectionRequest, ForkCollectionResponse, GetCollectionByCrnError,
    GetCollectionByCrnRequest, GetCollectionByCrnResponse, GetCollectionByIdError,
    GetCollectionByIdRequest, GetCollectionByIdResponse, GetCollectionError, GetCollectionRequest,
    GetCollectionResponse, GetCollectionWithSegmentsError, GetCollectionsError, GetDatabaseError,
    GetDatabaseRequest, GetDatabaseResponse, GetRequest, GetResponse, GetTenantError,
    GetTenantRequest, GetTenantResponse, HealthCheckResponse, HeartbeatError, Include,
    IndexStatusError, IndexStatusResponse, KnnIndex, ListCollectionsRequest,
    ListCollectionsResponse, ListDatabasesError, ListDatabasesRequest, ListDatabasesResponse,
    MetadataValue, Operation, OperationRecord, QueryError, QueryRequest, QueryResponse, ResetError,
    ResetResponse, Schema, SearchRequest, SearchResponse, SegmentType, UpdateCollectionError,
    UpdateCollectionRecordsError, UpdateCollectionRecordsRequest, UpdateCollectionRecordsResponse,
    UpdateCollectionRequest, UpdateCollectionResponse, UpdateTenantError, UpdateTenantRequest,
    UpdateTenantResponse, UpsertCollectionRecordsError, UpsertCollectionRecordsRequest,
    UpsertCollectionRecordsResponse, Where, CHROMA_URI_KEY,
};
use opentelemetry::global;
use opentelemetry::metrics::Counter;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use uuid::Uuid;

#[derive(Debug)]
struct Metrics {
    fork_retries_counter: Counter<u64>,
    delete_retries_counter: Counter<u64>,
    add_retries_counter: Counter<u64>,
    update_retries_counter: Counter<u64>,
    upsert_retries_counter: Counter<u64>,
    metering_fork_counter: Counter<u64>,
    metering_read_counter: Counter<u64>,
    metering_write_counter: Counter<u64>,
    metering_external_read_counter: Counter<u64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct GetReadPlan {
    /// Exclusive upper bound passed to the read executor. A value of 0 is only
    /// used for non-OCC reads on the legacy worker-scouting path.
    log_upper_bound_offset: i64,
    /// Token to attach to this response when the caller asked us to capture a
    /// new OCC read position. This is `None` when consuming an existing token:
    /// reading at a token should not mint or return a replacement token.
    response_read_token: Option<OccReadToken>,
    /// Token whose snapshot must remain materializable for this read. This is
    /// present both when capturing a new token and when reading at an existing
    /// token, because both paths must fail as stale instead of falling forward
    /// to newer data after compaction or log GC.
    stale_read_token: Option<OccReadToken>,
}

#[derive(Clone, Copy, Debug, Default)]
struct ConditionalCommitWriteMetering {
    add_log_size_bytes: u64,
    update_log_size_bytes: u64,
    upsert_log_size_bytes: u64,
    delete_log_size_bytes: u64,
}

impl ConditionalCommitWriteMetering {
    fn add_log_size_bytes(&mut self, action: WriteAction, log_size_bytes: u64) {
        match action {
            WriteAction::Add => {
                self.add_log_size_bytes = self.add_log_size_bytes.saturating_add(log_size_bytes)
            }
            WriteAction::Update => {
                self.update_log_size_bytes =
                    self.update_log_size_bytes.saturating_add(log_size_bytes)
            }
            WriteAction::Upsert => {
                self.upsert_log_size_bytes =
                    self.upsert_log_size_bytes.saturating_add(log_size_bytes)
            }
            WriteAction::Delete => {
                self.delete_log_size_bytes =
                    self.delete_log_size_bytes.saturating_add(log_size_bytes)
            }
        }
    }

    fn into_events(self) -> [(WriteAction, u64); 4] {
        [
            (WriteAction::Add, self.add_log_size_bytes),
            (WriteAction::Update, self.update_log_size_bytes),
            (WriteAction::Upsert, self.upsert_log_size_bytes),
            (WriteAction::Delete, self.delete_log_size_bytes),
        ]
    }
}

#[derive(Clone, Debug)]
pub struct ServiceBasedFrontend {
    allow_reset: bool,
    executor: Executor,
    log_client: Log,
    sysdb_client: SysDb,
    collections_with_segments_provider: CollectionsWithSegmentsProvider,
    max_batch_size: u32,
    metrics: Arc<Metrics>,
    default_knn_index: KnnIndex,
    enable_schema: bool,
    retries_builder: ExponentialBuilder,
    min_records_for_invocation: u64,
    tenants_with_quantization_enabled: Vec<String>,
    tenants_with_maxscore_enabled: Vec<String>,
    tenants_with_token_bitmap_fts_enabled: Vec<String>,
    tenants_with_transactions_enabled: Vec<String>,
    enable_log_scouting: bool,
    enable_transactions: bool,
}

impl ServiceBasedFrontend {
    fn tenant_list_contains(tenants: &[String], tenant_id: &str) -> bool {
        tenants.iter().any(|t| t == "*" || t == tenant_id)
    }

    pub fn ensure_conditional_transactions_supported(
        &self,
    ) -> Result<(), ConditionalTransactionError> {
        if !self.enable_transactions && self.tenants_with_transactions_enabled.is_empty() {
            return Err(ConditionalTransactionError::TransactionsDisabled);
        }
        if self.log_client.supports_conditional_transactions() {
            return Ok(());
        }

        Err(ConditionalTransactionError::UnsupportedLogImplementation {
            implementation: self.log_client.implementation_name().to_string(),
        })
    }

    pub fn ensure_conditional_transactions_supported_for_tenant(
        &self,
        tenant_id: &str,
    ) -> Result<(), ConditionalTransactionError> {
        if !self.should_enable_transactions_for_tenant(tenant_id) {
            return Err(ConditionalTransactionError::TransactionsDisabled);
        }
        if self.log_client.supports_conditional_transactions() {
            return Ok(());
        }

        Err(ConditionalTransactionError::UnsupportedLogImplementation {
            implementation: self.log_client.implementation_name().to_string(),
        })
    }

    pub fn ensure_conditional_commit_supported(&self) -> Result<(), ConditionalCommitError> {
        if !self.enable_transactions && self.tenants_with_transactions_enabled.is_empty() {
            return Err(ConditionalCommitError::TransactionsDisabled);
        }
        if self.log_client.supports_conditional_transactions() {
            return Ok(());
        }

        Err(ConditionalCommitError::TransactionsNotSupported {
            implementation: self.log_client.implementation_name().to_string(),
        })
    }

    pub fn ensure_conditional_commit_supported_for_tenant(
        &self,
        tenant_id: &str,
    ) -> Result<(), ConditionalCommitError> {
        if !self.should_enable_transactions_for_tenant(tenant_id) {
            return Err(ConditionalCommitError::TransactionsDisabled);
        }
        if self.log_client.supports_conditional_transactions() {
            return Ok(());
        }

        Err(ConditionalCommitError::TransactionsNotSupported {
            implementation: self.log_client.implementation_name().to_string(),
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new(
        allow_reset: bool,
        sysdb_client: SysDb,
        collections_with_segments_provider: CollectionsWithSegmentsProvider,
        log_client: Log,
        executor: Executor,
        max_batch_size: u32,
        default_knn_index: KnnIndex,
        enable_schema: bool,
        min_records_for_invocation: u64,
        tenants_with_quantization_enabled: Vec<String>,
        tenants_with_maxscore_enabled: Vec<String>,
        tenants_with_token_bitmap_fts_enabled: Vec<String>,
        tenants_with_transactions_enabled: Vec<String>,
        enable_log_scouting: bool,
        enable_transactions: bool,
    ) -> Self {
        let meter = global::meter("chroma");
        let fork_retries_counter = meter.u64_counter("fork_retries").build();
        let delete_retries_counter = meter.u64_counter("delete_retries").build();
        let add_retries_counter = meter.u64_counter("add_retries").build();
        let update_retries_counter = meter.u64_counter("update_retries").build();
        let upsert_retries_counter = meter.u64_counter("upsert_retries").build();
        let metering_fork_counter = meter.u64_counter("metering_events_sent.fork").with_description("The number of fork metering events sent by the frontend to the metering event receiver.").build();
        let metering_read_counter = meter.u64_counter("metering_events_sent.read").with_description("The number of read metering events sent by the frontend to the metering event receiver.").build();
        let metering_write_counter = meter.u64_counter("metering_events_sent.write").with_description("The number of write metering events sent by the frontend to the metering event receiver.").build();
        let metering_external_read_counter = meter.u64_counter("metering_events_sent.external_read").with_description("The number of external read metering events sent by the frontend to the metering event receiver.").build();
        let metrics = Arc::new(Metrics {
            fork_retries_counter,
            delete_retries_counter,
            add_retries_counter,
            update_retries_counter,
            upsert_retries_counter,
            metering_fork_counter,
            metering_read_counter,
            metering_write_counter,
            metering_external_read_counter,
        });
        // factor: 2.0,
        // min_delay_ms: 100,
        // max_delay_ms: 5000,
        // max_attempts: 5,
        // jitter: true,
        // TODO(Sanket): Ideally config for this.
        let retries_builder = ExponentialBuilder::default()
            .with_max_times(5)
            .with_factor(2.0)
            .with_max_delay(Duration::from_millis(5000))
            .with_min_delay(Duration::from_millis(100))
            .with_jitter();
        ServiceBasedFrontend {
            allow_reset,
            executor,
            log_client,
            sysdb_client,
            collections_with_segments_provider,
            max_batch_size,
            metrics,
            default_knn_index,
            enable_schema,
            retries_builder,
            min_records_for_invocation,
            tenants_with_quantization_enabled,
            tenants_with_maxscore_enabled,
            tenants_with_token_bitmap_fts_enabled,
            tenants_with_transactions_enabled,
            enable_log_scouting,
            enable_transactions,
        }
    }

    // A read of the single node reads what its segments applied, whatever the tail of the log: only a conditional read
    // looks at the log, so that the others cost what they cost in Chroma 1.5.9.
    fn scouts_every_read(&self) -> bool {
        self.enable_log_scouting && !matches!(self.log_client, Log::Sqlite(_))
    }

    fn log_upper_bound_offset_to_i64(log_upper_bound_offset: u64) -> Result<i64, QueryError> {
        i64::try_from(log_upper_bound_offset).map_err(|_| {
            QueryError::Other(Box::new(ValidationError::InvalidArgument(format!(
                "log upper bound offset {log_upper_bound_offset} exceeds i64 range"
            ))) as Box<dyn ChromaError>)
        })
    }

    fn get_read_plan(
        enable_log_scouting: bool,
        occ_read_mode: OccReadMode,
        scouted_log_upper_bound_offset: Option<u64>,
    ) -> Result<GetReadPlan, QueryError> {
        match occ_read_mode {
            OccReadMode::None => {
                let log_upper_bound_offset = if enable_log_scouting {
                    Self::log_upper_bound_offset_to_i64(
                        scouted_log_upper_bound_offset.ok_or_else(|| {
                            QueryError::Other(Box::new(ValidationError::InvalidArgument(
                                "missing scouted log upper bound offset".to_string(),
                            ))
                                as Box<dyn ChromaError>)
                        })?,
                    )?
                } else {
                    0
                };
                Ok(GetReadPlan {
                    log_upper_bound_offset,
                    response_read_token: None,
                    stale_read_token: None,
                })
            }
            OccReadMode::Capture => {
                if !enable_log_scouting {
                    return Err(StaleReadError::ReadTokenGenerationDisabled.into());
                }
                let log_upper_bound_offset = scouted_log_upper_bound_offset.ok_or_else(|| {
                    QueryError::Other(Box::new(ValidationError::InvalidArgument(
                        "missing scouted log upper bound offset".to_string(),
                    )) as Box<dyn ChromaError>)
                })?;
                let read_token = OccReadToken::try_new(log_upper_bound_offset)?;
                Ok(GetReadPlan {
                    log_upper_bound_offset: Self::log_upper_bound_offset_to_i64(
                        log_upper_bound_offset,
                    )?,
                    // Capturing both executes at this exact offset and returns
                    // the token so later transaction state can remember it.
                    response_read_token: Some(read_token),
                    stale_read_token: Some(read_token),
                })
            }
            OccReadMode::AtToken(read_token) => Ok(GetReadPlan {
                log_upper_bound_offset: Self::log_upper_bound_offset_to_i64(
                    read_token.log_upper_bound_offset(),
                )?,
                // Consuming a token pins execution and stale detection, but
                // intentionally does not expose a new token to the caller.
                response_read_token: None,
                stale_read_token: Some(read_token),
            }),
        }
    }

    fn validate_occ_read_snapshot(
        collection_log_position: i64,
        read_token: OccReadToken,
    ) -> Result<(), QueryError> {
        let compacted_past_read_token = match u64::try_from(collection_log_position) {
            Ok(position) => position >= read_token.log_upper_bound_offset(),
            Err(_) => false,
        };
        if compacted_past_read_token {
            return Err(StaleReadError::version_too_old(
                read_token.log_upper_bound_offset(),
                collection_log_position,
            )
            .into());
        }
        Ok(())
    }

    fn map_occ_read_executor_error(
        error: ExecutorError,
        read_token: Option<OccReadToken>,
    ) -> QueryError {
        let Some(read_token) = read_token else {
            return QueryError::Executor(error);
        };
        match &error {
            ExecutorError::Grpc(status)
                if matches!(
                    status.code(),
                    tonic::Code::NotFound | tonic::Code::FailedPrecondition
                ) =>
            {
                StaleReadError::version_purged(
                    read_token.log_upper_bound_offset(),
                    status.message(),
                )
                .into()
            }
            _ => QueryError::Executor(error),
        }
    }

    fn validate_collection_scope(
        collection: &Collection,
        database_name: Option<&DatabaseName>,
        tenant_id: &str,
    ) -> Result<(), GetCollectionWithSegmentsError> {
        let database_matches = match database_name {
            Some(database_name) => collection.database == database_name.as_ref(),
            None => true,
        };
        if collection.tenant == tenant_id && database_matches {
            return Ok(());
        }

        tracing::warn!(
            collection_id = %collection.collection_id,
            requested_tenant = %tenant_id,
            actual_tenant = %collection.tenant,
            requested_database = %database_name.map(|database_name| database_name.as_ref()).unwrap_or("<none>"),
            actual_database = %collection.database,
            "collection scope mismatch"
        );
        Err(GetCollectionWithSegmentsError::NotFound(
            collection.collection_id.to_string(),
        ))
    }

    async fn get_collection_with_segments_for_tenant(
        provider: &mut CollectionsWithSegmentsProvider,
        database_name: Option<DatabaseName>,
        collection_id: CollectionUuid,
        tenant_id: &str,
    ) -> Result<CollectionAndSegments, Box<dyn ChromaError>> {
        let collection_and_segments = provider
            .get_collection_with_segments(database_name.clone(), collection_id)
            .await
            .map_err(|err| Box::new(err) as Box<dyn ChromaError>)?;
        Self::validate_collection_scope(
            &collection_and_segments.collection,
            database_name.as_ref(),
            tenant_id,
        )
        .map_err(|err| Box::new(err) as Box<dyn ChromaError>)?;
        Ok(collection_and_segments)
    }

    async fn fan_out_count(
        &self,
        tenant_id: String,
        cas: CollectionAndSegments,
        read_level: chroma_types::plan::ReadLevel,
        log_upper_bound_offset: i64,
    ) -> Result<CountResult, ExecutorError> {
        let num_shards = cas
            .record_segment
            .num_shards()
            .map_err(|e| ExecutorError::Internal(Box::new(e)))? as u32;
        let collection_id = cas.collection.collection_id;
        let database_name = DatabaseName::new(cas.collection.database.clone());
        if num_shards <= 1 {
            let provider = self.collections_with_segments_provider.clone();
            let tenant_id = tenant_id.clone();
            return Box::pin(self.executor.clone().count(
                Count {
                    scan: Scan {
                        collection_and_segments: cas,
                        shard_index: 0,
                        num_shards: 1,
                        log_upper_bound_offset,
                    },
                    read_level,
                },
                move |code: tonic::Code| {
                    let mut provider = provider.clone();
                    let database_name = database_name.clone();
                    let tenant_id = tenant_id.clone();
                    async move {
                        if code == tonic::Code::NotFound {
                            provider
                                .collections_with_segments_cache
                                .remove(&collection_id)
                                .await;
                        }
                        let new_cas = Self::get_collection_with_segments_for_tenant(
                            &mut provider,
                            database_name,
                            collection_id,
                            &tenant_id,
                        )
                        .await?;
                        Ok(Count {
                            scan: Scan {
                                collection_and_segments: new_cas,
                                shard_index: 0,
                                num_shards: 1,
                                log_upper_bound_offset,
                            },
                            read_level,
                        })
                    }
                },
            ))
            .await;
        }
        let futs: Vec<_> = (0..num_shards)
            .map(|shard_index| {
                let mut executor = self.executor.clone();
                let cas = cas.clone();
                let provider = self.collections_with_segments_provider.clone();
                let database_name = database_name.clone();
                let tenant_id = tenant_id.clone();
                async move {
                    Box::pin(executor.count(
                        Count {
                            scan: Scan {
                                collection_and_segments: cas,
                                shard_index,
                                num_shards,
                                log_upper_bound_offset,
                            },
                            read_level,
                        },
                        move |code: tonic::Code| {
                            let mut provider = provider.clone();
                            let database_name = database_name.clone();
                            let tenant_id = tenant_id.clone();
                            async move {
                                if code == tonic::Code::NotFound {
                                    provider
                                        .collections_with_segments_cache
                                        .remove(&collection_id)
                                        .await;
                                }
                                let new_cas = Self::get_collection_with_segments_for_tenant(
                                    &mut provider,
                                    database_name,
                                    collection_id,
                                    &tenant_id,
                                )
                                .await?;
                                Ok(Count {
                                    scan: Scan {
                                        collection_and_segments: new_cas,
                                        shard_index,
                                        num_shards,
                                        log_upper_bound_offset,
                                    },
                                    read_level,
                                })
                            }
                        },
                    ))
                    .await
                }
            })
            .collect();
        let results = futures::future::try_join_all(futs).await?;
        Ok(CountResult {
            count: results.iter().map(|r| r.count).sum(),
            pulled_log_bytes: results.iter().map(|r| r.pulled_log_bytes).sum(),
        })
    }

    async fn fan_out_get(
        &self,
        tenant_id: String,
        plan: Get,
        stale_read_token: Option<OccReadToken>,
    ) -> Result<GetResult, ExecutorError> {
        let num_shards = plan
            .scan
            .collection_and_segments
            .record_segment
            .num_shards()
            .map_err(|e| ExecutorError::Internal(Box::new(e)))? as u32;
        let collection_id = plan.scan.collection_and_segments.collection.collection_id;
        let database_name = DatabaseName::new(
            plan.scan
                .collection_and_segments
                .collection
                .database
                .clone(),
        );
        if num_shards <= 1 {
            let provider = self.collections_with_segments_provider.clone();
            let tenant_id = tenant_id.clone();
            return Box::pin(
                self.executor
                    .clone()
                    .get(plan.clone(), move |code: tonic::Code| {
                        let mut provider = provider.clone();
                        let mut replan = plan.clone();
                        let database_name = database_name.clone();
                        let stale_read_token = stale_read_token;
                        let tenant_id = tenant_id.clone();
                        async move {
                            if code == tonic::Code::NotFound {
                                if let Some(read_token) = stale_read_token {
                                    return Err(StaleReadError::version_purged(
                                        read_token.log_upper_bound_offset(),
                                        "log records needed for the read token were purged",
                                    )
                                    .boxed());
                                }
                            }
                            if code == tonic::Code::NotFound {
                                provider
                                    .collections_with_segments_cache
                                    .remove(&collection_id)
                                    .await;
                            }
                            let new_cas = Self::get_collection_with_segments_for_tenant(
                                &mut provider,
                                database_name,
                                collection_id,
                                &tenant_id,
                            )
                            .await?;
                            replan.scan.collection_and_segments = new_cas;
                            replan.scan.shard_index = 0;
                            replan.scan.num_shards = 1;
                            Ok(replan)
                        }
                    }),
            )
            .await;
        }
        // Each shard only sees a subset of records, so we can't push the
        // original offset to individual shards—a shard may hold fewer
        // matching records than the offset. Instead, ask every shard for
        // offset+limit results (offset=0) and apply the real offset/limit
        // after merging. When limit is None (unbounded) and offset is 0,
        // this is a no-op: None.map(..) stays None, and skip(0) is identity.
        let original_limit = plan.limit.clone();
        let futs: Vec<_> = (0..num_shards)
            .map(|shard_index| {
                let mut executor = self.executor.clone();
                let mut shard_plan = plan.clone();
                shard_plan.scan.shard_index = shard_index;
                shard_plan.scan.num_shards = num_shards;
                shard_plan.limit = Limit {
                    offset: 0,
                    limit: original_limit
                        .limit
                        .map(|l| l.saturating_add(original_limit.offset)),
                };
                let provider = self.collections_with_segments_provider.clone();
                let database_name = database_name.clone();
                let original_limit = original_limit.clone();
                let tenant_id = tenant_id.clone();
                async move {
                    Box::pin(executor.get(shard_plan.clone(), move |code: tonic::Code| {
                        let mut provider = provider.clone();
                        let mut replan = shard_plan.clone();
                        let database_name = database_name.clone();
                        let original_limit = original_limit.clone();
                        let stale_read_token = stale_read_token;
                        let tenant_id = tenant_id.clone();
                        async move {
                            if code == tonic::Code::NotFound {
                                if let Some(read_token) = stale_read_token {
                                    return Err(StaleReadError::version_purged(
                                        read_token.log_upper_bound_offset(),
                                        "log records needed for the read token were purged",
                                    )
                                    .boxed());
                                }
                            }
                            if code == tonic::Code::NotFound {
                                provider
                                    .collections_with_segments_cache
                                    .remove(&collection_id)
                                    .await;
                            }
                            let new_cas = Self::get_collection_with_segments_for_tenant(
                                &mut provider,
                                database_name,
                                collection_id,
                                &tenant_id,
                            )
                            .await?;
                            replan.scan.collection_and_segments = new_cas;
                            replan.scan.shard_index = shard_index;
                            replan.scan.num_shards = num_shards;
                            replan.limit = Limit {
                                offset: 0,
                                limit: original_limit
                                    .limit
                                    .map(|l| l.saturating_add(original_limit.offset)),
                            };
                            Ok(replan)
                        }
                    }))
                    .await
                }
            })
            .collect();
        let results = futures::future::try_join_all(futs).await?;
        let mut merged_records = Vec::new();
        let mut total_pulled_log_bytes = 0u64;
        for r in results {
            merged_records.extend(r.result.records);
            total_pulled_log_bytes += r.pulled_log_bytes;
        }
        let offset = original_limit.offset as usize;
        let limit = original_limit.limit.unwrap_or(u32::MAX) as usize;
        let merged_records: Vec<_> = merged_records
            .into_iter()
            .skip(offset)
            .take(limit)
            .collect();
        Ok(GetResult {
            pulled_log_bytes: total_pulled_log_bytes,
            applied_log_offset: None,
            result: ProjectionOutput {
                records: merged_records,
            },
        })
    }

    async fn fan_out_knn(
        &self,
        tenant_id: String,
        mut plan: Knn,
    ) -> Result<KnnBatchResult, ExecutorError> {
        let num_shards = plan
            .scan
            .collection_and_segments
            .record_segment
            .num_shards()
            .map_err(|e| ExecutorError::Internal(Box::new(e)))? as u32;
        let collection_id = plan.scan.collection_and_segments.collection.collection_id;
        let database_name = DatabaseName::new(
            plan.scan
                .collection_and_segments
                .collection
                .database
                .clone(),
        );
        if num_shards <= 1 {
            let provider = self.collections_with_segments_provider.clone();
            let tenant_id = tenant_id.clone();
            return Box::pin(
                self.executor
                    .clone()
                    .knn(plan.clone(), move |code: tonic::Code| {
                        let mut provider = provider.clone();
                        let mut replan = plan.clone();
                        let database_name = database_name.clone();
                        let tenant_id = tenant_id.clone();
                        async move {
                            if code == tonic::Code::NotFound {
                                provider
                                    .collections_with_segments_cache
                                    .remove(&collection_id)
                                    .await;
                            }
                            let new_cas = Self::get_collection_with_segments_for_tenant(
                                &mut provider,
                                database_name,
                                collection_id,
                                &tenant_id,
                            )
                            .await?;
                            replan.scan.collection_and_segments = new_cas;
                            replan.scan.shard_index = 0;
                            replan.scan.num_shards = 1;
                            Ok(replan)
                        }
                    }),
            )
            .await;
        }
        // Always request distances for correct cross-shard merge sorting.
        let strip_distance = !plan.proj.distance;
        plan.proj.distance = true;

        let futs: Vec<_> = (0..num_shards)
            .map(|shard_index| {
                let mut executor = self.executor.clone();
                let mut shard_plan = plan.clone();
                shard_plan.scan.shard_index = shard_index;
                shard_plan.scan.num_shards = num_shards;
                let provider = self.collections_with_segments_provider.clone();
                let database_name = database_name.clone();
                let tenant_id = tenant_id.clone();
                async move {
                    Box::pin(executor.knn(shard_plan.clone(), move |code: tonic::Code| {
                        let mut provider = provider.clone();
                        let mut replan = shard_plan.clone();
                        let database_name = database_name.clone();
                        let tenant_id = tenant_id.clone();
                        async move {
                            if code == tonic::Code::NotFound {
                                provider
                                    .collections_with_segments_cache
                                    .remove(&collection_id)
                                    .await;
                            }
                            let new_cas = Self::get_collection_with_segments_for_tenant(
                                &mut provider,
                                database_name,
                                collection_id,
                                &tenant_id,
                            )
                            .await?;
                            replan.scan.collection_and_segments = new_cas;
                            replan.scan.shard_index = shard_index;
                            replan.scan.num_shards = num_shards;
                            Ok(replan)
                        }
                    }))
                    .await
                }
            })
            .collect();
        let results = futures::future::try_join_all(futs).await?;
        let fetch = plan.knn.fetch as usize;
        let num_embeddings = results[0].results.len();
        let mut merged_results = vec![
            KnnProjectionOutput {
                records: Vec::new()
            };
            num_embeddings
        ];
        let mut total_pulled_log_bytes = 0u64;
        for r in results {
            total_pulled_log_bytes += r.pulled_log_bytes;
            for (i, knn_output) in r.results.into_iter().enumerate() {
                if i < merged_results.len() {
                    merged_results[i].records.extend(knn_output.records);
                }
            }
        }
        for output in &mut merged_results {
            output.records.sort_by(|a, b| {
                a.distance
                    .partial_cmp(&b.distance)
                    .unwrap_or(std::cmp::Ordering::Equal)
            });
            output.records.truncate(fetch);
            if strip_distance {
                for record in &mut output.records {
                    record.distance = None;
                }
            }
        }
        Ok(KnnBatchResult {
            pulled_log_bytes: total_pulled_log_bytes,
            results: merged_results,
        })
    }

    /// Applies group-by logic on already-merged `SearchRecord`s.
    ///
    /// This mirrors the worker-side `RankedGroupBy` operator but works on
    /// `SearchRecord` (which carries optional metadata + score) rather than
    /// on `RecordMeasure` + segment readers.
    fn apply_group_by(records: &mut Vec<SearchRecord>, group_by: &GroupBy) {
        let aggregate = match &group_by.aggregate {
            Some(agg) if group_by.is_active() && !records.is_empty() => agg,
            _ => return,
        };

        let extract_key =
            |r: &SearchRecord, keys: &[Key]| -> Vec<Option<chroma_types::MetadataValue>> {
                keys.iter()
                    .map(|k| match k {
                        Key::MetadataField(field) => {
                            r.metadata.as_ref().and_then(|m| m.get(field).cloned())
                        }
                        Key::Score => r
                            .score
                            .map(|s| chroma_types::MetadataValue::Float(s as f64)),
                        _ => None,
                    })
                    .collect()
            };

        let group_keys = &group_by.keys;
        records.sort_by_cached_key(|r| extract_key(r, group_keys));

        let grouped: Vec<Vec<SearchRecord>> = {
            let mut groups: Vec<Vec<SearchRecord>> = Vec::new();
            let mut current_key: Option<Vec<Option<chroma_types::MetadataValue>>> = None;
            for record in records.drain(..) {
                let key = extract_key(&record, group_keys);
                if current_key.as_ref() == Some(&key) {
                    debug_assert!(
                        !groups.is_empty(),
                        "groups cannot be empty when current_key is Some"
                    );
                    if let Some(last) = groups.last_mut() {
                        last.push(record);
                    }
                } else {
                    current_key = Some(key);
                    groups.push(vec![record]);
                }
            }
            groups
        };

        for mut group in grouped {
            match aggregate {
                Aggregate::MinK { keys, k } => {
                    group.sort_by_cached_key(|r| extract_key(r, keys));
                    records.extend(group.into_iter().take(*k as usize));
                }
                Aggregate::MaxK { keys, k } => {
                    group.sort_by_cached_key(|r| std::cmp::Reverse(extract_key(r, keys)));
                    records.extend(group.into_iter().take(*k as usize));
                }
            }
        }
    }

    /// Unified post-merge finalization for multi-shard search results.
    ///
    /// For each payload this method:
    ///  1. Re-applies group-by aggregation (if active).
    ///  2. Sorts by score (scores are always present due to injection).
    ///  3. Applies the original offset / limit.
    ///  4. Strips metadata and score fields that were injected for grouping
    ///     (only on the final result set, after limit, for performance).
    fn finalize_merged_payloads(
        payloads: &[SearchPayload],
        merged_payloads: &mut [SearchPayloadResult],
        original_selects: Option<&[Select]>,
        original_limits: &[Limit],
    ) {
        for (i, (payload_result, orig_limit)) in merged_payloads
            .iter_mut()
            .zip(original_limits.iter())
            .enumerate()
        {
            if payloads[i].group_by.is_active() {
                Self::apply_group_by(&mut payload_result.records, &payloads[i].group_by);
            }

            payload_result.records.sort_by(|a, b| {
                a.score
                    .partial_cmp(&b.score)
                    .unwrap_or(std::cmp::Ordering::Equal)
            });

            let offset = orig_limit.offset as usize;
            let limit = orig_limit.limit.unwrap_or(u32::MAX) as usize;
            let records = std::mem::take(&mut payload_result.records);
            payload_result.records = records.into_iter().skip(offset).take(limit).collect();

            if let Some(original_selects) = original_selects {
                let orig_select = &original_selects[i];
                let group_by = &payloads[i].group_by;

                if group_by.is_active() && !orig_select.keys.contains(&Key::Metadata) {
                    let group_meta_keys = group_by.metadata_keys();
                    for record in &mut payload_result.records {
                        if let Some(meta) = &mut record.metadata {
                            for k in &group_meta_keys {
                                if !orig_select.keys.contains(k) {
                                    if let Key::MetadataField(field) = k {
                                        meta.remove(field);
                                    }
                                }
                            }
                        }
                    }
                }

                if !orig_select.keys.contains(&Key::Score) {
                    for record in &mut payload_result.records {
                        record.score = None;
                    }
                }
            }
        }
    }

    async fn fan_out_search(
        &self,
        tenant_id: String,
        mut plan: Search,
    ) -> Result<SearchResult, ExecutorError> {
        let num_shards = plan
            .scan
            .collection_and_segments
            .record_segment
            .num_shards()
            .map_err(|e| ExecutorError::Internal(Box::new(e)))? as u32;
        let collection_id = plan.scan.collection_and_segments.collection.collection_id;
        let database_name = DatabaseName::new(
            plan.scan
                .collection_and_segments
                .collection
                .database
                .clone(),
        );
        if num_shards <= 1 {
            let provider = self.collections_with_segments_provider.clone();
            let tenant_id = tenant_id.clone();
            return Box::pin(self.executor.clone().search(
                plan.clone(),
                move |code: tonic::Code| {
                    let mut provider = provider.clone();
                    let mut replan = plan.clone();
                    let database_name = database_name.clone();
                    let tenant_id = tenant_id.clone();
                    async move {
                        if code == tonic::Code::NotFound {
                            provider
                                .collections_with_segments_cache
                                .remove(&collection_id)
                                .await;
                        }
                        let new_cas = Self::get_collection_with_segments_for_tenant(
                            &mut provider,
                            database_name,
                            collection_id,
                            &tenant_id,
                        )
                        .await?;
                        replan.scan.collection_and_segments = new_cas;
                        replan.scan.shard_index = 0;
                        replan.scan.num_shards = 1;
                        Ok(replan)
                    }
                },
            ))
            .await;
        }
        let any_group_by = plan.payloads.iter().any(|p| p.group_by.is_active());
        let any_missing_score = plan
            .payloads
            .iter()
            .any(|p| !p.select.keys.contains(&Key::Score));

        // Save original selects and inject fields needed for correct
        // cross-shard merge (score for sorting, metadata keys for re-grouping).
        // Skipped entirely when nothing needs augmentation.
        let original_selects = if any_group_by || any_missing_score {
            let selects: Vec<Select> = plan.payloads.iter().map(|p| p.select.clone()).collect();
            for payload in &mut plan.payloads {
                payload.select.keys.insert(Key::Score);
                if payload.group_by.is_active() {
                    for k in payload.group_by.metadata_keys() {
                        payload.select.keys.insert(k);
                    }
                }
            }
            Some(selects)
        } else {
            None
        };

        // Each shard only sees a subset of records, so we push
        // offset=0, limit=offset+limit per payload to every shard and
        // apply the real offset/limit after merging.
        let original_limits: Vec<Limit> = plan.payloads.iter().map(|p| p.limit.clone()).collect();
        let futs: Vec<_> = (0..num_shards)
            .map(|shard_index| {
                let mut executor = self.executor.clone();
                let mut shard_plan = plan.clone();
                shard_plan.scan.shard_index = shard_index;
                shard_plan.scan.num_shards = num_shards;
                for payload in &mut shard_plan.payloads {
                    payload.limit = Limit {
                        offset: 0,
                        limit: payload
                            .limit
                            .limit
                            .map(|l| l.saturating_add(payload.limit.offset)),
                    };
                }
                let provider = self.collections_with_segments_provider.clone();
                let database_name = database_name.clone();
                let original_limits = original_limits.clone();
                let tenant_id = tenant_id.clone();
                async move {
                    Box::pin(
                        executor.search(shard_plan.clone(), move |code: tonic::Code| {
                            let mut provider = provider.clone();
                            let mut replan = shard_plan.clone();
                            let database_name = database_name.clone();
                            let original_limits = original_limits.clone();
                            let tenant_id = tenant_id.clone();
                            async move {
                                if code == tonic::Code::NotFound {
                                    provider
                                        .collections_with_segments_cache
                                        .remove(&collection_id)
                                        .await;
                                }
                                let new_cas = Self::get_collection_with_segments_for_tenant(
                                    &mut provider,
                                    database_name,
                                    collection_id,
                                    &tenant_id,
                                )
                                .await?;
                                replan.scan.collection_and_segments = new_cas;
                                replan.scan.shard_index = shard_index;
                                replan.scan.num_shards = num_shards;
                                for (payload, orig) in
                                    replan.payloads.iter_mut().zip(original_limits.iter())
                                {
                                    payload.limit = Limit {
                                        offset: 0,
                                        limit: orig.limit.map(|l| l.saturating_add(orig.offset)),
                                    };
                                }
                                Ok(replan)
                            }
                        }),
                    )
                    .await
                }
            })
            .collect();
        let results = futures::future::try_join_all(futs).await?;
        let num_payloads = results[0].results.len();
        let mut merged_payloads = vec![
            SearchPayloadResult {
                records: Vec::new()
            };
            num_payloads
        ];
        let mut total_pulled_log_bytes = 0u64;
        for r in results {
            total_pulled_log_bytes += r.pulled_log_bytes;
            for (i, payload) in r.results.into_iter().enumerate() {
                if i < merged_payloads.len() {
                    merged_payloads[i].records.extend(payload.records);
                }
            }
        }
        Self::finalize_merged_payloads(
            &plan.payloads,
            &mut merged_payloads,
            original_selects.as_deref(),
            &original_limits,
        );
        Ok(SearchResult {
            results: merged_payloads,
            pulled_log_bytes: total_pulled_log_bytes,
        })
    }

    /// Check if quantization should be enabled for the given tenant
    /// Returns true if:
    /// - The list contains "*" (all tenants), OR
    /// - The tenant_id is in the list
    fn should_enable_quantization_for_tenant(&self, tenant_id: &str) -> bool {
        Self::tenant_list_contains(&self.tenants_with_quantization_enabled, tenant_id)
    }

    /// Check if MaxScore sparse index should be enabled for the given tenant.
    /// Returns true if the list contains "*" (all tenants) or the exact tenant_id.
    fn should_enable_maxscore_for_tenant(&self, tenant_id: &str) -> bool {
        Self::tenant_list_contains(&self.tenants_with_maxscore_enabled, tenant_id)
    }

    /// Check if TokenBitmap FTS index should be enabled for the given tenant.
    fn should_enable_token_bitmap_fts_for_tenant(&self, tenant_id: &str) -> bool {
        Self::tenant_list_contains(&self.tenants_with_token_bitmap_fts_enabled, tenant_id)
    }

    /// Check if conditional transactions should be enabled for the given tenant.
    fn should_enable_transactions_for_tenant(&self, tenant_id: &str) -> bool {
        self.enable_transactions
            || Self::tenant_list_contains(&self.tenants_with_transactions_enabled, tenant_id)
    }

    pub fn get_default_knn_index(&self) -> KnnIndex {
        self.default_knn_index
    }

    /// The index of a new collection: SPANN on a single node when the request asks for it and the executor supports
    /// SPANN collections, the default otherwise.
    pub fn knn_index_for(&self, spann_requested: bool) -> KnnIndex {
        match &self.executor {
            Executor::Local(_)
                if spann_requested
                    && self
                        .get_supported_segment_types()
                        .contains(&SegmentType::Spann) =>
            {
                KnnIndex::Spann
            }
            _ => self.default_knn_index,
        }
    }

    pub async fn heartbeat(&self) -> Result<HeartbeatResponse, HeartbeatError> {
        Ok(HeartbeatResponse {
            nanosecond_heartbeat: SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos(),
        })
    }

    pub fn get_max_batch_size(&mut self) -> u32 {
        self.max_batch_size
    }

    pub fn get_supported_segment_types(&self) -> Vec<SegmentType> {
        self.executor.get_supported_segment_types()
    }

    pub async fn get_cached_collection(
        &mut self,
        database_name: DatabaseName,
        collection_id: CollectionUuid,
    ) -> Result<Collection, GetCollectionError> {
        Ok(self
            .collections_with_segments_provider
            .get_collection_with_segments(Some(database_name), collection_id)
            .await
            .map_err(|err| Box::new(err) as Box<dyn ChromaError>)?
            .collection)
    }

    pub async fn get_cached_collection_for_tenant(
        &mut self,
        database_name: DatabaseName,
        collection_id: CollectionUuid,
        tenant_id: &str,
    ) -> Result<Collection, GetCollectionError> {
        let collection = self
            .get_cached_collection(database_name.clone(), collection_id)
            .await?;
        Self::validate_collection_scope(&collection, Some(&database_name), tenant_id)
            .map_err(|_| GetCollectionError::NotFound(collection_id.to_string()))?;
        Ok(collection)
    }

    async fn set_collection_dimension(
        &mut self,
        database_name: DatabaseName,
        collection_id: CollectionUuid,
        dimension: u32,
    ) -> Result<UpdateCollectionResponse, ValidationError> {
        self.sysdb_client
            .update_collection(
                Some(database_name),
                collection_id,
                None,
                None,
                Some(dimension),
                None,
            )
            .await
            .map_err(|err| match err {
                UpdateCollectionError::DimensionMismatch(expected, actual) => {
                    ValidationError::DimensionMismatch(expected, actual)
                }
                err => ValidationError::UpdateCollection(err),
            })?;
        // Invalidate the cache.
        self.collections_with_segments_provider
            .collections_with_segments_cache
            .remove(&collection_id)
            .await;
        Ok(UpdateCollectionResponse {})
    }

    async fn validate_embedding<Embedding, F>(
        &mut self,
        tenant_id: &str,
        database_name: DatabaseName,
        collection_id: CollectionUuid,
        option_embeddings: Option<&Vec<Embedding>>,
        update_if_not_present: bool,
        read_length: F,
    ) -> Result<Collection, ValidationError>
    where
        F: Fn(&Embedding) -> Option<usize>,
    {
        let mut collection = self
            .get_cached_collection_for_tenant(database_name.clone(), collection_id, tenant_id)
            .await?;
        if let Some(embeddings) = option_embeddings {
            let emb_dims = embeddings
                .iter()
                .filter_map(read_length)
                .collect::<Vec<_>>();
            let min_dim = emb_dims.iter().min().cloned();
            let max_dim = emb_dims.iter().max().cloned();
            let emb_dim = if let (Some(low), Some(high)) = (min_dim, max_dim) {
                if low != high {
                    return Err(ValidationError::DimensionInconsistent);
                }
                low as u32
            } else {
                // No embedding to check, return
                return Ok(collection);
            };
            match collection.dimension.map(|dim| dim as u32) {
                Some(expected_dim) => {
                    if expected_dim != emb_dim {
                        return Err(ValidationError::DimensionMismatch(expected_dim, emb_dim));
                    }
                }
                None => {
                    if update_if_not_present {
                        let database_name =
                            DatabaseName::new(&collection.database).ok_or_else(|| {
                                ValidationError::InvalidArgument(
                                    "database name must be at least 3 characters".to_string(),
                                )
                            })?;
                        self.set_collection_dimension(database_name, collection_id, emb_dim)
                            .await?;
                        collection.dimension = Some(emb_dim as i32);
                    }
                }
            };
        }
        Ok(collection)
    }

    pub async fn reset(&mut self) -> Result<ResetResponse, ResetError> {
        if !self.allow_reset {
            return Err(ResetError::NotAllowed);
        }
        self.collections_with_segments_provider
            .collections_with_segments_cache
            .clear()
            .await
            .map_err(|err| ResetError::Cache(Box::new(err)))?;
        self.executor.reset().await.map_err(|err| err.boxed())?;
        self.sysdb_client.reset().await?;
        self.log_client.reset().await?;
        Ok(ResetResponse {})
    }

    pub async fn create_tenant(
        &mut self,
        CreateTenantRequest { name, .. }: CreateTenantRequest,
    ) -> Result<CreateTenantResponse, CreateTenantError> {
        self.sysdb_client.create_tenant(name).await
    }

    pub async fn get_tenant(
        &mut self,
        GetTenantRequest { name, .. }: GetTenantRequest,
    ) -> Result<GetTenantResponse, GetTenantError> {
        self.sysdb_client.get_tenant(name).await
    }

    pub async fn update_tenant(
        &mut self,
        UpdateTenantRequest {
            tenant_id,
            resource_name,
            ..
        }: UpdateTenantRequest,
    ) -> Result<UpdateTenantResponse, UpdateTenantError> {
        self.sysdb_client
            .update_tenant(tenant_id, resource_name)
            .await
    }

    pub async fn create_database(
        &mut self,
        CreateDatabaseRequest {
            database_id,
            tenant_id,
            database_name,
            ..
        }: CreateDatabaseRequest,
    ) -> Result<CreateDatabaseResponse, CreateDatabaseError> {
        self.sysdb_client
            .create_database(database_id, database_name, tenant_id)
            .await
    }

    pub async fn count_databases(
        &mut self,
        tenant: String,
    ) -> Result<u64, chroma_types::CountDatabasesError> {
        self.sysdb_client.count_databases(tenant).await
    }

    pub async fn list_databases(
        &mut self,
        ListDatabasesRequest {
            tenant_id,
            limit,
            offset,
            ..
        }: ListDatabasesRequest,
    ) -> Result<ListDatabasesResponse, ListDatabasesError> {
        self.sysdb_client
            .list_databases(tenant_id, limit, offset)
            .await
    }

    pub async fn get_database(
        &mut self,
        GetDatabaseRequest {
            tenant_id,
            database_name,
            ..
        }: GetDatabaseRequest,
    ) -> Result<GetDatabaseResponse, GetDatabaseError> {
        self.sysdb_client
            .get_database(database_name, tenant_id)
            .await
    }

    pub async fn get_databases_by_ids(
        &mut self,
        tenant: String,
        ids: Vec<Uuid>,
    ) -> Result<Vec<chroma_types::Database>, GetDatabaseError> {
        self.sysdb_client.get_databases_by_ids(ids, tenant).await
    }

    pub async fn get_database_by_id(
        &mut self,
        tenant_id: String,
        database_id: Uuid,
    ) -> Result<GetDatabaseResponse, GetDatabaseError> {
        self.sysdb_client
            .get_database_by_id(database_id, tenant_id)
            .await
    }

    pub async fn delete_database(
        &mut self,
        DeleteDatabaseRequest {
            tenant_id,
            database_name,
            ..
        }: DeleteDatabaseRequest,
    ) -> Result<DeleteDatabaseResponse, DeleteDatabaseError> {
        if !matches!(self.executor, Executor::Local(_)) {
            return self
                .sysdb_client
                .delete_database(database_name, tenant_id)
                .await;
        }
        let db_name = DatabaseName::new(&database_name)
            .ok_or_else(|| DeleteDatabaseError::NotFound(database_name.clone()))?;
        let collections = self
            .sysdb_client
            .get_collections(GetCollectionsOptions {
                tenant: Some(tenant_id.clone()),
                database_or_topology: Some(DatabaseOrTopology::Database(db_name)),
                ..Default::default()
            })
            .await
            .map_err(|err| DeleteDatabaseError::Internal(err.boxed()))?;
        let mut segments = Vec::new();
        for collection in &collections {
            segments.extend(
                self.sysdb_client
                    .get_segments(None, None, None, collection.collection_id)
                    .await
                    .map_err(|err| DeleteDatabaseError::Internal(err.boxed()))?,
            );
        }
        let response = self
            .sysdb_client
            .delete_database(database_name, tenant_id)
            .await?;
        for collection in collections {
            self.collections_with_segments_provider
                .collections_with_segments_cache
                .remove(&collection.collection_id)
                .await;
        }
        if let Err(err) = self.executor.delete_segments(&segments).await {
            tracing::warn!(error = %err, "database deleted; index cleanup will retry");
        }
        // The deletion transaction queues all removed indexes, including any
        // created after our listing. Background cleanup handles those entries
        // without making this request process other databases' pending work.
        Ok(response)
    }

    pub async fn list_collections(
        &mut self,
        ListCollectionsRequest {
            tenant_id,
            database_name,
            limit,
            offset,
            ..
        }: ListCollectionsRequest,
    ) -> Result<ListCollectionsResponse, GetCollectionsError> {
        let mut collections = self
            .sysdb_client
            .get_collections(GetCollectionsOptions {
                tenant: Some(tenant_id.clone()),
                database_or_topology: Some(DatabaseOrTopology::Database(database_name.clone())),
                limit,
                offset,
                ..Default::default()
            })
            .await
            .map_err(|err| Box::new(err) as Box<dyn ChromaError>)?;
        if self.enable_schema {
            for collection in collections.iter_mut() {
                collection
                    .reconcile_schema_for_read()
                    .map_err(GetCollectionsError::InvalidSchema)?;
            }
        }
        Ok(collections)
    }

    pub async fn count_collections(
        &mut self,
        CountCollectionsRequest {
            tenant_id,
            database_name,
            ..
        }: CountCollectionsRequest,
    ) -> Result<CountCollectionsResponse, CountCollectionsError> {
        self.sysdb_client
            .count_collections(tenant_id, Some(database_name))
            .await
            .map(|count| count as u32)
    }

    pub async fn get_collection(
        &mut self,
        GetCollectionRequest {
            tenant_id,
            database_name,
            collection_name,
            ..
        }: GetCollectionRequest,
    ) -> Result<GetCollectionResponse, GetCollectionError> {
        let mut collections = self
            .sysdb_client
            .get_collections(GetCollectionsOptions {
                name: Some(collection_name.clone()),
                tenant: Some(tenant_id.clone()),
                database_or_topology: Some(DatabaseOrTopology::Database(database_name.clone())),
                limit: Some(1),
                ..Default::default()
            })
            .await
            .map_err(|err| Box::new(err) as Box<dyn ChromaError>)?;
        if self.enable_schema {
            for collection in &mut collections {
                collection
                    .reconcile_schema_for_read()
                    .map_err(GetCollectionError::InvalidSchema)?;
            }
        }
        collections
            .pop()
            .ok_or(GetCollectionError::NotFound(collection_name))
    }

    pub async fn get_collection_by_crn(
        &mut self,
        GetCollectionByCrnRequest { parsed_crn, .. }: GetCollectionByCrnRequest,
    ) -> Result<GetCollectionByCrnResponse, GetCollectionByCrnError> {
        let mut collection = self
            .sysdb_client
            .get_collection_by_crn(
                parsed_crn.tenant_resource_name.clone(),
                parsed_crn.database_name.clone(),
                parsed_crn.collection_name.clone(),
            )
            .await
            .map_err(|err| Box::new(err) as Box<dyn ChromaError>)?;

        if self.enable_schema {
            collection
                .reconcile_schema_for_read()
                .map_err(GetCollectionByCrnError::InvalidSchema)?;
        }
        Ok(collection)
    }

    pub async fn get_collection_by_id(
        &mut self,
        GetCollectionByIdRequest {
            collection_id,
            tenant_id,
            database_name,
            ..
        }: GetCollectionByIdRequest,
    ) -> Result<GetCollectionByIdResponse, GetCollectionByIdError> {
        let mut collections = self
            .sysdb_client
            .get_collections(GetCollectionsOptions {
                collection_id: Some(collection_id),
                tenant: Some(tenant_id),
                database_or_topology: Some(DatabaseOrTopology::Database(database_name)),
                limit: Some(1),
                ..Default::default()
            })
            .await
            .map_err(|err| Box::new(err) as Box<dyn ChromaError>)?;
        // Defensive: we should never have multiple collections with the same ID.
        if collections.len() > 1 {
            tracing::warn!(
                collection_id = %collection_id,
                count = collections.len(),
                "get_collection_by_id returned multiple collections for a single ID"
            );
        }
        if self.enable_schema {
            for collection in &mut collections {
                collection
                    .reconcile_schema_for_read()
                    .map_err(GetCollectionByIdError::InvalidSchema)?;
            }
        }
        collections
            .into_iter()
            .next()
            .ok_or(GetCollectionByIdError::NotFound(collection_id))
    }

    pub async fn create_collection(
        &mut self,
        CreateCollectionRequest {
            tenant_id,
            database_name,
            name,
            metadata,
            configuration,
            schema,
            get_or_create,
            ..
        }: CreateCollectionRequest,
    ) -> Result<CreateCollectionResponse, CreateCollectionError> {
        let spann_requested =
            frontend_core::collection_ops::asks_for_spann(configuration.as_ref(), schema.as_ref());
        let knn_index = self.knn_index_for(spann_requested);
        let plan = frontend_core::collection_ops::plan_create_collection(
            configuration,
            schema,
            executor_kind(&self.executor),
            &self.get_supported_segment_types(),
            self.enable_schema,
            knn_index,
            frontend_core::collection_ops::TenantFeatureFlags {
                enable_quantization: self.should_enable_quantization_for_tenant(&tenant_id),
                enable_maxscore: self.should_enable_maxscore_for_tenant(&tenant_id),
                enable_token_bitmap_fts: self.should_enable_token_bitmap_fts_for_tenant(&tenant_id),
            },
        )?;

        let mut collection = self
            .sysdb_client
            .create_collection(
                tenant_id.clone(),
                database_name,
                plan.collection_id,
                name,
                plan.segments,
                plan.configuration,
                plan.schema,
                metadata,
                None,
                get_or_create,
            )
            .await
            .map_err(|err| Box::new(err) as Box<dyn ChromaError>)?;
        self.collections_with_segments_provider
            .collections_with_segments_cache
            .remove(&plan.collection_id)
            .await;
        // this is done in the case that get_or_create was a get, in which
        // case we should reconcile the schema and config that was retrieved
        // from sysdb, rather than the one that was passed in.
        if self.enable_schema {
            collection
                .reconcile_schema_for_read()
                .map_err(CreateCollectionError::InvalidSchema)?;
        }

        Ok(collection)
    }

    pub async fn update_collection(
        &mut self,
        UpdateCollectionRequest {
            database_name,
            collection_id,
            new_name,
            new_metadata,
            new_configuration,
            ..
        }: UpdateCollectionRequest,
    ) -> Result<UpdateCollectionResponse, UpdateCollectionError> {
        self.sysdb_client
            .update_collection(
                database_name,
                collection_id,
                new_name,
                new_metadata,
                None,
                new_configuration,
            )
            .await
            .map_err(|err| Box::new(err) as Box<dyn ChromaError>)?;
        // Invalidate the cache.
        self.collections_with_segments_provider
            .collections_with_segments_cache
            .remove(&collection_id)
            .await;

        Ok(UpdateCollectionResponse {})
    }

    pub async fn delete_collection(
        &mut self,
        DeleteCollectionRequest {
            tenant_id,
            database_name,
            collection_name,
            ..
        }: DeleteCollectionRequest,
    ) -> Result<DeleteCollectionResponse, DeleteCollectionError> {
        let db_name = DatabaseName::new(&database_name).ok_or_else(|| {
            DeleteCollectionError::Internal(Box::new(ValidationError::InvalidArgument(
                "database name must be at least 3 characters".to_string(),
            )))
        })?;
        let collection = self
            .get_collection(
                GetCollectionRequest::try_new(tenant_id.clone(), db_name.clone(), collection_name)
                    .map_err(DeleteCollectionError::Validation)?,
            )
            .await?;

        let segments = self
            .sysdb_client
            .get_segments(None, None, None, collection.collection_id)
            .await
            .map_err(|e| e.boxed())?;

        self.sysdb_client
            .delete_collection(
                tenant_id,
                db_name,
                collection.collection_id,
                segments.iter().map(|s| s.id).collect(),
            )
            .await
            .map_err(|err| Box::new(err) as Box<dyn ChromaError>)?;
        // Invalidate the cache.
        self.collections_with_segments_provider
            .collections_with_segments_cache
            .remove(&collection.collection_id)
            .await;

        // The index files go before the answer. Their rows in index_cleanup wait for the sweep at startup and every
        // hour, which takes out the rows of the indexes whose files are gone together, one statement per 500.
        if let Err(err) = self.executor.delete_segment_files(&segments).await {
            tracing::warn!(error = %err, "collection deleted; index cleanup will retry");
        }
        Ok(DeleteCollectionResponse {})
    }

    pub async fn retryable_fork(
        &mut self,
        ForkCollectionRequest {
            tenant_id,
            database_name,
            source_collection_id,
            target_collection_name,
            ..
        }: ForkCollectionRequest,
    ) -> Result<ForkCollectionResponse, ForkCollectionError> {
        let target_collection_id = CollectionUuid::new();
        let database_name = DatabaseName::new(database_name).ok_or_else(|| {
            ForkCollectionError::InvalidArgument("database_name cannot be empty".to_string())
        })?;
        // Get source collection to extract CMEK for the forked log.
        let source_collection = self
            .get_cached_collection_for_tenant(
                database_name.clone(),
                source_collection_id,
                &tenant_id,
            )
            .await
            .map_err(|err| ForkCollectionError::Internal(err.boxed()))?;
        let cmek = source_collection
            .schema
            .as_ref()
            .and_then(|schema| schema.cmek.clone());
        let mut collection_and_segments = if matches!(self.executor, Executor::Local(_)) {
            self.fork_local(
                &tenant_id,
                database_name,
                source_collection_id,
                target_collection_id,
                target_collection_name,
                cmek,
            )
            .await?
        } else {
            let log_offsets = self
                .log_client
                .fork_logs(
                    &tenant_id,
                    database_name,
                    source_collection_id,
                    target_collection_id,
                    cmek,
                )
                .await?;
            self.sysdb_client
                .fork_collection(
                    source_collection_id,
                    log_offsets.compaction_offset,
                    log_offsets.enumeration_offset,
                    target_collection_id,
                    target_collection_name,
                )
                .await?
        };
        collection_and_segments
            .collection
            .reconcile_schema_for_read()
            .map_err(ForkCollectionError::InvalidSchema)?;
        let collection = collection_and_segments.collection.clone();
        let latest_collection_logical_size_bytes = collection_and_segments
            .collection
            .size_bytes_post_compaction;

        // Update the cache.
        self.collections_with_segments_provider
            .set_collection_with_segments(collection_and_segments)
            .await;

        // Attach metadata to the metering context
        chroma_metering::with_current(|context| {
            context.latest_collection_logical_size_bytes(latest_collection_logical_size_bytes);
        });

        // TODO: Submit event after the response is sent
        match chroma_metering::close::<CollectionForkContext>() {
            Ok(collection_fork_context) => {
                if let Ok(()) = MeterEvent::CollectionFork(collection_fork_context)
                    .submit()
                    .await
                {
                    self.metrics.metering_fork_counter.add(1, &[]);
                }
            }
            Err(e) => tracing::error!("Failed to submit metering event to receiver: {:?}", e),
        }

        Ok(collection)
    }

    /// The fork on a single node. Distributed Chroma forks the log and shares the segment files of the source (the
    /// other branch of retryable_fork); a single node shares no segment files, not even the blockfiles of a SPANN
    /// collection, and its log holds only the writes not yet applied. So the sysdb copies the collection and its
    /// segments without their files, then the records of the source are written again into the copy through the local
    /// write path, in storage order. If the copy fails, the new collection is
    /// removed and the fork fails as a whole. The copy runs in a task of its own, so that a client that goes away, which
    /// drops this request, does not stop it; until it ends, the reads of the users do not show the new collection, which
    /// they see whole or not at all, as a fork of distributed Chroma (sysdb migration 00019).
    async fn fork_local(
        &mut self,
        tenant_id: &str,
        database_name: DatabaseName,
        source_collection_id: CollectionUuid,
        target_collection_id: CollectionUuid,
        target_collection_name: String,
        cmek: Option<Cmek>,
    ) -> Result<CollectionAndSegments, ForkCollectionError> {
        let source = Self::get_collection_with_segments_for_tenant(
            &mut self.collections_with_segments_provider,
            Some(database_name.clone()),
            source_collection_id,
            tenant_id,
        )
        .await
        .map_err(ForkCollectionError::Internal)?;
        let target = self
            .sysdb_client
            .fork_collection(
                source_collection_id,
                0,
                0,
                target_collection_id,
                target_collection_name,
            )
            .await?;
        let mut copier = self.clone();
        let tenant_id = tenant_id.to_string();
        let copied = target.clone();
        let copy = tokio::spawn(async move {
            match copier
                .copy_records_for_fork(
                    &tenant_id,
                    database_name.clone(),
                    source,
                    target_collection_id,
                    cmek,
                )
                .await
            {
                Ok(()) => copier
                    .sysdb_client
                    .finish_fork(target_collection_id)
                    .await
                    .map_err(ForkCollectionError::Internal),
                Err(err) => {
                    copier
                        .remove_incomplete_fork(&tenant_id, database_name, &copied)
                        .await;
                    Err(err)
                }
            }
        });
        match copy.await {
            Ok(copied) => copied.map(|()| target),
            Err(err) if err.is_panic() => std::panic::resume_unwind(err.into_panic()),
            Err(err) => Err(ForkCollectionError::Internal(Box::new(
                std::io::Error::other(err),
            ))),
        }
    }

    // The target of a fork that never happened, as one whose copy failed or that a stop left halfway: removed with the
    // normal deletion, then its row of the lineage, so that the fork does not count among the forks of its lineage. A
    // target whose deletion fails stays hidden from the users, for the next start.
    async fn remove_incomplete_fork(
        &mut self,
        tenant_id: &str,
        database_name: DatabaseName,
        target: &CollectionAndSegments,
    ) {
        let target_collection_id = target.collection.collection_id;
        let segments = [
            target.metadata_segment.clone(),
            target.record_segment.clone(),
            target.vector_segment.clone(),
        ];
        match self
            .sysdb_client
            .delete_collection(
                tenant_id.to_string(),
                database_name,
                target_collection_id,
                segments.iter().map(|segment| segment.id).collect(),
            )
            .await
        {
            Ok(()) => {
                if let Err(cleanup) = self.sysdb_client.forget_fork(target_collection_id).await {
                    tracing::warn!(error = %cleanup, "the lineage row of an incomplete fork stays");
                }
            }
            Err(cleanup) => {
                tracing::error!(error = %cleanup, "Failed to remove an incomplete fork");
            }
        }
        self.collections_with_segments_provider
            .collections_with_segments_cache
            .remove(&target_collection_id)
            .await;
        if let Err(cleanup) = self.executor.delete_segments(&segments).await {
            tracing::warn!(error = %cleanup, "incomplete fork removed; index cleanup will retry");
        }
    }

    /// The targets of the forks that a stop left halfway, which no user saw: removed at the start, as a fork that failed
    /// (sysdb migration 00019).
    pub(crate) async fn remove_unfinished_forks(&mut self) -> Result<(), Box<dyn ChromaError>> {
        for target_collection_id in self.sysdb_client.unfinished_forks().await? {
            match self
                .sysdb_client
                .get_collection_with_segments(None, target_collection_id)
                .await
            {
                Ok(target) => {
                    let tenant_id = target.collection.tenant.clone();
                    let database_name = DatabaseName::new(target.collection.database.clone())
                        .ok_or_else(|| -> Box<dyn ChromaError> {
                            Box::new(GetCollectionWithSegmentsError::NotFound(
                                target_collection_id.to_string(),
                            ))
                        })?;
                    self.remove_incomplete_fork(&tenant_id, database_name, &target)
                        .await;
                }
                // A stop between the deletion of the target and the one of its row of the lineage.
                Err(GetCollectionWithSegmentsError::NotFound(_)) => {
                    self.sysdb_client.forget_fork(target_collection_id).await?
                }
                Err(err) => return Err(err.boxed()),
            }
            tracing::warn!(collection_id = %target_collection_id, "A fork that a stop left halfway is removed");
        }
        Ok(())
    }

    async fn copy_records_for_fork(
        &mut self,
        tenant_id: &str,
        database_name: DatabaseName,
        source: CollectionAndSegments,
        target_collection_id: CollectionUuid,
        cmek: Option<Cmek>,
    ) -> Result<(), ForkCollectionError> {
        const FORK_PAGE_SIZE: usize = 1000;
        let read = |filter: Filter, proj: Projection| Get {
            scan: Scan {
                collection_and_segments: source.clone(),
                shard_index: 0,
                num_shards: 1,
                log_upper_bound_offset: 0,
            },
            filter,
            limit: Limit {
                offset: 0,
                limit: None,
            },
            proj,
        };
        // The ids first, in one read: a write to the source while the pages are copied cannot make a page skip a record.
        let ids = Box::pin(self.fan_out_get(
            tenant_id.to_string(),
            read(Filter::default(), Projection::default()),
            None,
        ))
        .await
        .map_err(|err| ForkCollectionError::Internal(err.boxed()))?
        .result
        .records
        .into_iter()
        .map(|record| record.id)
        .collect::<Vec<_>>();
        for page in ids.chunks(FORK_PAGE_SIZE) {
            let records = Box::pin(self.fan_out_get(
                tenant_id.to_string(),
                read(
                    Filter {
                        query_ids: Some(page.to_vec()),
                        where_clause: None,
                    },
                    Projection {
                        document: true,
                        embedding: true,
                        metadata: true,
                    },
                ),
                None,
            ))
            .await
            .map_err(|err| ForkCollectionError::Internal(err.boxed()))?
            .result
            .records;
            let mut ids = Vec::with_capacity(records.len());
            let mut embeddings = Vec::with_capacity(records.len());
            let mut documents = Vec::with_capacity(records.len());
            let mut uris = Vec::with_capacity(records.len());
            let mut metadatas = Vec::with_capacity(records.len());
            for mut record in records {
                // The URI travels in the metadata, as the write path stores it.
                let uri = record
                    .metadata
                    .as_mut()
                    .and_then(|metadata| metadata.remove(CHROMA_URI_KEY))
                    .and_then(|value| match value {
                        MetadataValue::Str(uri) => Some(uri),
                        _ => None,
                    });
                ids.push(record.id);
                embeddings.push(record.embedding);
                documents.push(record.document);
                uris.push(uri);
                metadatas.push(record.metadata.filter(|metadata| !metadata.is_empty()));
            }
            let (records, _) = to_records(
                ids,
                Some(embeddings),
                Some(documents),
                Some(uris),
                Some(metadatas),
                Operation::Add,
            )
            .map_err(|err| ForkCollectionError::Internal(err.boxed()))?;
            self.retryable_push_logs(
                tenant_id,
                database_name.clone(),
                target_collection_id,
                records,
                cmek.clone(),
            )
            .await
            .map_err(|err| ForkCollectionError::Internal(err.boxed()))?;
        }
        Ok(())
    }

    pub async fn fork_collection(
        &mut self,
        request: ForkCollectionRequest,
    ) -> Result<ForkCollectionResponse, ForkCollectionError> {
        let retries = Arc::new(AtomicUsize::new(0));
        let fork_to_retry = || {
            let mut self_clone = self.clone();
            let request_clone = request.clone();
            async move { Box::pin(self_clone.retryable_fork(request_clone)).await }
        };

        let res = fork_to_retry
            .retry(self.collections_with_segments_provider.get_retry_backoff())
            // NOTE: Transport level errors will manifest as unknown errors, and they should also be retried
            .when(|e| {
                matches!(
                    e.code(),
                    ErrorCodes::FailedPrecondition | ErrorCodes::Unknown
                )
            })
            .notify(|_, _| {
                let retried = retries.fetch_add(1, Ordering::Relaxed);
                if retried > 0 {
                    tracing::info!(
                        "Retrying fork() request for collection {}",
                        request.source_collection_id
                    );
                }
            })
            .await;
        self.metrics
            .fork_retries_counter
            .add(retries.load(Ordering::Relaxed) as u64, &[]);
        res
    }

    pub async fn fork_count(
        &mut self,
        collection_id: CollectionUuid,
    ) -> Result<usize, chroma_types::CountForksError> {
        self.sysdb_client.count_forks(collection_id).await
    }

    pub async fn retryable_push_logs(
        &mut self,
        tenant_id: &str,
        database_name: DatabaseName,
        collection_id: CollectionUuid,
        records: Vec<OperationRecord>,
        cmek: Option<Cmek>,
    ) -> Result<(), PushLogsError> {
        if matches!(self.executor, Executor::Local(_)) {
            let collection = self
                .collections_with_segments_provider
                .get_collection_with_segments(Some(database_name.clone()), collection_id)
                .await
                .map_err(|err| PushLogsError::Other(err.boxed()))?;
            let owned_schema;
            let schema = match &collection.collection.schema {
                Some(schema) => schema,
                None => {
                    owned_schema = Schema::try_from(&collection.collection.config)
                        .map_err(|err| PushLogsError::Other(err.boxed()))?;
                    &owned_schema
                }
            };
            if collection.vector_segment.r#type == SegmentType::Spann {
                // A SPANN collection writes through its record and SPANN segments, which need the option.
                if !self
                    .get_supported_segment_types()
                    .contains(&SegmentType::Spann)
                {
                    return Err(PushLogsError::Other(Box::new(
                        ValidationError::InvalidArgument(
                            "SPANN collections need the executor option spann".to_string(),
                        ),
                    )));
                }
                // Reject SPANN files that cannot be read before committing more logs, as for HNSW below.
                self.executor
                    .validate_spann_index(&collection)
                    .await
                    .map_err(|err| PushLogsError::Other(err.boxed()))?;
            } else {
                schema
                    .get_internal_hnsw_config_with_legacy_fallback(&collection.vector_segment)
                    .map_err(|err| PushLogsError::Other(err.boxed()))?
                    .ok_or_else(|| PushLogsError::Other(chroma_segment::local_hnsw::LocalHnswSegmentWriterError::MissingHnswConfiguration.boxed()))?;
                // Reject an unreadable persisted index before committing more logs.
                self.executor
                    .validate_index(&collection)
                    .await
                    .map_err(|err| PushLogsError::Other(err.boxed()))?;
            }
        }
        self.log_client
            .push_logs(tenant_id, database_name, collection_id, records, cmek, None)
            .await
    }

    fn buffered_write_action(write: &ConditionalBufferedWrite) -> WriteAction {
        match write {
            ConditionalBufferedWrite::Add(_) => WriteAction::Add,
            ConditionalBufferedWrite::Update(_) => WriteAction::Update,
            ConditionalBufferedWrite::Upsert(_) => WriteAction::Upsert,
            ConditionalBufferedWrite::Delete(_) => WriteAction::Delete,
        }
    }

    async fn validate_buffered_write_for_commit(
        &mut self,
        tenant_id: &str,
        write: &ConditionalBufferedWrite,
        database_name: DatabaseName,
        collection_id: CollectionUuid,
    ) -> Result<(), ConditionalCommitError> {
        match write {
            ConditionalBufferedWrite::Add(request) => {
                self.validate_embedding(
                    tenant_id,
                    database_name,
                    collection_id,
                    Some(&request.embeddings),
                    true,
                    |embedding: &Vec<f32>| Some(embedding.len()),
                )
                .await
                .map_err(|err| ConditionalCommitError::Other(Box::new(err)))?;
            }
            ConditionalBufferedWrite::Update(request) => {
                self.validate_embedding(
                    tenant_id,
                    database_name,
                    collection_id,
                    request.embeddings.as_ref(),
                    true,
                    |embedding| embedding.as_ref().map(|emb| emb.len()),
                )
                .await
                .map_err(|err| ConditionalCommitError::Other(Box::new(err)))?;
            }
            ConditionalBufferedWrite::Upsert(request) => {
                self.validate_embedding(
                    tenant_id,
                    database_name,
                    collection_id,
                    Some(&request.embeddings),
                    true,
                    |embedding: &Vec<f32>| Some(embedding.len()),
                )
                .await
                .map_err(|err| ConditionalCommitError::Other(Box::new(err)))?;
            }
            ConditionalBufferedWrite::Delete(_) => {}
        }
        Ok(())
    }

    async fn conditional_commit_observed_offset(
        &mut self,
        tenant_id: &str,
        database_name: DatabaseName,
        collection_id: CollectionUuid,
        observed_log_offset: Option<i64>,
    ) -> Result<i64, ConditionalCommitError> {
        if let Some(observed_log_offset) = observed_log_offset {
            return Ok(observed_log_offset);
        }

        let scouted_offset = self
            .log_client
            .scout_logs(tenant_id, database_name, collection_id, 0)
            .await
            .map_err(ConditionalCommitError::Other)?;
        i64::try_from(scouted_offset).map_err(|_| {
            ConditionalCommitError::InvalidArgument(format!(
                "scouted log offset {scouted_offset} exceeds i64 range"
            ))
        })
    }

    async fn conditional_commit_append(
        &mut self,
        request: ConditionalCommitRequest,
        region: &str,
    ) -> Result<Option<i64>, ConditionalCommitError> {
        let metering_started_at = Instant::now();
        let expected_record_count = request.record_count();
        let (tenant_id, database_name, collection_id) =
            validate_conditional_commit_scope(&request)?;
        let database_name_for_metering = database_name.as_ref().to_string();
        let submit_read_metering = !request.read_ids.is_empty();
        let collection = self
            .get_cached_collection_for_tenant(database_name.clone(), collection_id, &tenant_id)
            .await
            .map_err(|err| ConditionalCommitError::Other(Box::new(err)))?;
        let latest_collection_logical_size_bytes = collection.size_bytes_post_compaction;

        for write in &request.buffered_writes {
            self.validate_buffered_write_for_commit(
                &tenant_id,
                write,
                database_name.clone(),
                collection_id,
            )
            .await?;
        }

        let mut records = Vec::with_capacity(expected_record_count);
        let mut write_metering = ConditionalCommitWriteMetering::default();
        for write in request.buffered_writes {
            let write_action = Self::buffered_write_action(&write);
            let (mut write_records, write_log_size_bytes) = buffered_write_to_records(write)?;
            write_metering.add_log_size_bytes(write_action, write_log_size_bytes);
            records.append(&mut write_records);
        }

        let observed_log_offset = self
            .conditional_commit_observed_offset(
                &tenant_id,
                database_name.clone(),
                collection_id,
                request.observed_log_offset,
            )
            .await?;
        let condition = PushLogsCondition {
            observed_log_offset,
            read_ids: request.read_ids,
        };
        let cmek = collection
            .schema
            .as_ref()
            .and_then(|schema| schema.cmek.clone());

        let retries = Arc::new(AtomicUsize::new(0));
        let commit_to_retry = || {
            let mut self_clone = self.clone();
            let tenant_id_clone = tenant_id.clone();
            let database_name_clone = database_name.clone();
            let records_clone = records.clone();
            let cmek_clone = cmek.clone();
            let condition_clone = condition.clone();
            async move {
                self_clone
                    .log_client
                    .push_logs_with_result(
                        &tenant_id_clone,
                        database_name_clone,
                        collection_id,
                        records_clone,
                        cmek_clone,
                        Some(condition_clone),
                    )
                    .await
            }
        };
        let res = commit_to_retry
            .retry(self.retries_builder)
            .when(|e| matches!(e, PushLogsError::Backoff))
            .notify(|_, _| {
                let retried = retries.fetch_add(1, Ordering::Relaxed);
                if retried > 0 {
                    tracing::info!(
                        "Retrying conditional commit request for collection {}",
                        collection_id
                    );
                }
            })
            .await;

        match res {
            Ok(push_result) => {
                if usize::try_from(push_result.record_count).ok() != Some(expected_record_count) {
                    tracing::warn!(
                        expected_record_count,
                        reported_record_count = push_result.record_count,
                        %tenant_id,
                        ?database_name,
                        %collection_id,
                        "Log service reported a different conditional commit record count than requested"
                    );
                }

                let metering_finished_at = Instant::now();
                if submit_read_metering {
                    let collection_read_context = CollectionReadContext::new(
                        tenant_id.clone(),
                        database_name_for_metering.clone(),
                        collection_id.0.to_string(),
                        ReadAction::Get,
                        region.to_string(),
                    );
                    if let Err(error) = collection_read_context
                        .request_received_at
                        .store(metering_started_at)
                    {
                        tracing::error!(
                            "Failed to set conditional commit read metering start time: {:?}",
                            error
                        );
                    }
                    collection_read_context.fts_query_length(0);
                    collection_read_context.metadata_predicate_count(0);
                    collection_read_context.query_embedding_count(0);
                    collection_read_context.pulled_log_size_bytes(0);
                    collection_read_context
                        .latest_collection_logical_size_bytes(latest_collection_logical_size_bytes);
                    collection_read_context.return_bytes(0);
                    collection_read_context.finish_request(metering_finished_at);
                    if let Ok(()) = MeterEvent::CollectionRead(collection_read_context)
                        .submit()
                        .await
                    {
                        self.metrics.metering_read_counter.add(1, &[]);
                    }
                }

                for (action, log_size_bytes) in write_metering.into_events() {
                    if log_size_bytes == 0 {
                        continue;
                    }
                    let collection_write_context = CollectionWriteContext::new(
                        tenant_id.clone(),
                        database_name_for_metering.clone(),
                        collection_id.0.to_string(),
                        action,
                        region.to_string(),
                    );
                    if let Err(error) = collection_write_context
                        .request_received_at
                        .store(metering_started_at)
                    {
                        tracing::error!(
                            "Failed to set conditional commit write metering start time: {:?}",
                            error
                        );
                    }
                    collection_write_context.log_size_bytes(log_size_bytes);
                    collection_write_context.finish_request(metering_finished_at);
                    if let Ok(()) = MeterEvent::CollectionWrite(collection_write_context)
                        .submit()
                        .await
                    {
                        self.metrics.metering_write_counter.add(1, &[]);
                    }
                }

                Ok(push_result.first_inserted_record_offset)
            }
            Err(PushLogsError::Backoff | PushLogsError::BackoffCompaction { .. }) => {
                Err(ConditionalCommitError::Backoff)
            }
            Err(PushLogsError::StaleRead(err)) => Err(ConditionalCommitError::StaleRead(err)),
            Err(other) => Err(ConditionalCommitError::Other(Box::new(other))),
        }
    }

    pub async fn conditional_commit(
        &mut self,
        request: ConditionalCommitRequest,
        region: String,
    ) -> Result<ConditionalCommitResult, ConditionalCommitError> {
        if request.buffered_writes.is_empty() {
            self.ensure_conditional_commit_supported()?;
            return Ok(ConditionalCommitResult {
                first_inserted_record_offset: None,
                record_count: 0,
            });
        }
        let (tenant_id, _, _) = validate_conditional_commit_scope(&request)?;
        self.ensure_conditional_commit_supported_for_tenant(&tenant_id)?;
        let record_count = request.record_count();
        let first_inserted_record_offset = self.conditional_commit_append(request, &region).await?;
        Ok(ConditionalCommitResult {
            first_inserted_record_offset,
            record_count,
        })
    }

    pub async fn add(
        &mut self,
        AddCollectionRecordsRequest {
            tenant_id,
            database_name,
            collection_id,
            ids,
            embeddings,
            documents,
            uris,
            metadatas,
            ..
        }: AddCollectionRecordsRequest,
    ) -> Result<AddCollectionRecordsResponse, AddCollectionRecordsError> {
        let database_name = DatabaseName::new(database_name)
            .ok_or(AddCollectionRecordsError::InvalidDatabaseName)?;
        let collection = self
            .validate_embedding(
                &tenant_id,
                database_name.clone(),
                collection_id,
                Some(&embeddings),
                true,
                |embedding: &Vec<f32>| Some(embedding.len()),
            )
            .await
            .map_err(|err| err.boxed())?;

        let embeddings = Some(embeddings.into_iter().map(Some).collect());

        let (records, log_size_bytes) =
            to_records(ids, embeddings, documents, uris, metadatas, Operation::Add)
                .map_err(|err| Box::new(err) as Box<dyn ChromaError>)?;

        let retries = Arc::new(AtomicUsize::new(0));
        let add_to_retry = || {
            let mut self_clone = self.clone();
            let records_clone = records.clone();
            let tenant_id_clone = tenant_id.clone();
            let database_name_clone = database_name.clone();
            let cmek_clone = collection
                .schema
                .as_ref()
                .and_then(|schema| schema.cmek.clone());
            async move {
                self_clone
                    .retryable_push_logs(
                        &tenant_id_clone,
                        database_name_clone,
                        collection_id,
                        records_clone,
                        cmek_clone,
                    )
                    .await
            }
        };
        let res = add_to_retry
            .retry(self.retries_builder)
            .when(|e| matches!(e, PushLogsError::Backoff))
            .notify(|_, _| {
                let retried = retries.fetch_add(1, Ordering::Relaxed);
                if retried > 0 {
                    tracing::info!("Retrying add() request for collection {}", collection_id);
                }
            })
            .await;
        self.metrics
            .add_retries_counter
            .add(retries.load(Ordering::Relaxed) as u64, &[]);

        // Attach metadata to the metering context
        chroma_metering::with_current(|context| {
            context.log_size_bytes(log_size_bytes);
            context.finish_request(Instant::now());
        });

        // TODO: Submit event after the response is sent
        match res {
            Ok(()) => {
                match chroma_metering::close::<CollectionWriteContext>() {
                    Ok(collection_write_context) => {
                        if let Ok(()) = MeterEvent::CollectionWrite(collection_write_context)
                            .submit()
                            .await
                        {
                            self.metrics.metering_write_counter.add(1, &[]);
                        }
                    }
                    Err(e) => {
                        tracing::error!("Failed to submit metering event to receiver: {:?}", e)
                    }
                }
                Ok(AddCollectionRecordsResponse {})
            }
            Err(e) => match e {
                PushLogsError::Backoff => Err(AddCollectionRecordsError::Backoff),
                other => Err(AddCollectionRecordsError::Other(Box::new(other) as _)),
            },
        }
    }

    pub async fn update(
        &mut self,
        UpdateCollectionRecordsRequest {
            tenant_id,
            database_name,
            collection_id,
            ids,
            embeddings,
            documents,
            uris,
            metadatas,
            ..
        }: UpdateCollectionRecordsRequest,
    ) -> Result<UpdateCollectionRecordsResponse, UpdateCollectionRecordsError> {
        let database_name = DatabaseName::new(database_name)
            .ok_or(UpdateCollectionRecordsError::InvalidDatabaseName)?;
        let collection = self
            .validate_embedding(
                &tenant_id,
                database_name.clone(),
                collection_id,
                embeddings.as_ref(),
                true,
                |embedding| embedding.as_ref().map(|emb| emb.len()),
            )
            .await
            .map_err(|err| err.boxed())?;

        let (records, log_size_bytes) = to_records(
            ids,
            embeddings,
            documents,
            uris,
            metadatas,
            Operation::Update,
        )
        .map_err(|err| Box::new(err) as Box<dyn ChromaError>)?;

        let retries = Arc::new(AtomicUsize::new(0));
        let add_to_retry = || {
            let mut self_clone = self.clone();
            let records_clone = records.clone();
            let tenant_id_clone = tenant_id.clone();
            let database_name_clone = database_name.clone();
            let cmek_clone = collection
                .schema
                .as_ref()
                .and_then(|schema| schema.cmek.clone());
            async move {
                self_clone
                    .retryable_push_logs(
                        &tenant_id_clone,
                        database_name_clone,
                        collection_id,
                        records_clone,
                        cmek_clone,
                    )
                    .await
            }
        };
        let res = add_to_retry
            .retry(self.retries_builder)
            .when(|e| matches!(e, PushLogsError::Backoff))
            .notify(|_, _| {
                let retried = retries.fetch_add(1, Ordering::Relaxed);
                if retried > 0 {
                    tracing::info!("Retrying update() request for collection {}", collection_id);
                }
            })
            .await;
        self.metrics
            .update_retries_counter
            .add(retries.load(Ordering::Relaxed) as u64, &[]);

        // Attach metadata to the metering context
        chroma_metering::with_current(|context| {
            context.log_size_bytes(log_size_bytes);
            context.finish_request(Instant::now());
        });

        // TODO: Submit event after the response is sent
        match res {
            Ok(()) => {
                match chroma_metering::close::<CollectionWriteContext>() {
                    Ok(collection_write_context) => {
                        if let Ok(()) = MeterEvent::CollectionWrite(collection_write_context)
                            .submit()
                            .await
                        {
                            self.metrics.metering_write_counter.add(1, &[]);
                        }
                    }
                    Err(e) => {
                        tracing::error!("Failed to submit metering event to receiver: {:?}", e)
                    }
                }
                Ok(UpdateCollectionRecordsResponse {})
            }
            Err(e) => match e {
                PushLogsError::Backoff => Err(UpdateCollectionRecordsError::Backoff),
                other => Err(UpdateCollectionRecordsError::Other(Box::new(other) as _)),
            },
        }
    }

    pub async fn upsert(
        &mut self,
        UpsertCollectionRecordsRequest {
            tenant_id,
            database_name,
            collection_id,
            ids,
            embeddings,
            documents,
            uris,
            metadatas,
            ..
        }: UpsertCollectionRecordsRequest,
    ) -> Result<UpsertCollectionRecordsResponse, UpsertCollectionRecordsError> {
        let database_name = DatabaseName::new(database_name)
            .ok_or(UpsertCollectionRecordsError::InvalidDatabaseName)?;
        let collection = self
            .validate_embedding(
                &tenant_id,
                database_name.clone(),
                collection_id,
                Some(&embeddings),
                true,
                |embedding: &Vec<f32>| Some(embedding.len()),
            )
            .await
            .map_err(|err| err.boxed())?;

        let embeddings = Some(embeddings.into_iter().map(Some).collect());

        let (records, log_size_bytes) = to_records(
            ids,
            embeddings,
            documents,
            uris,
            metadatas,
            Operation::Upsert,
        )
        .map_err(|err| Box::new(err) as Box<dyn ChromaError>)?;

        let retries = Arc::new(AtomicUsize::new(0));
        let add_to_retry = || {
            let mut self_clone = self.clone();
            let records_clone = records.clone();
            let tenant_id_clone = tenant_id.clone();
            let database_name_clone = database_name.clone();
            let cmek_clone = collection
                .schema
                .as_ref()
                .and_then(|schema| schema.cmek.clone());
            async move {
                self_clone
                    .retryable_push_logs(
                        &tenant_id_clone,
                        database_name_clone,
                        collection_id,
                        records_clone,
                        cmek_clone,
                    )
                    .await
            }
        };
        let res = add_to_retry
            .retry(self.retries_builder)
            .when(|e| matches!(e, PushLogsError::Backoff))
            .notify(|_, _| {
                let retried = retries.fetch_add(1, Ordering::Relaxed);
                if retried > 0 {
                    tracing::info!("Retrying upsert() request for collection {}", collection_id);
                }
            })
            .await;
        self.metrics
            .upsert_retries_counter
            .add(retries.load(Ordering::Relaxed) as u64, &[]);

        // Attach metadata to the metering context
        chroma_metering::with_current(|context| {
            context.log_size_bytes(log_size_bytes);
            context.finish_request(Instant::now());
        });

        // TODO: Submit event after the response is sent
        match res {
            Ok(()) => {
                match chroma_metering::close::<CollectionWriteContext>() {
                    Ok(collection_write_context) => {
                        if let Ok(()) = MeterEvent::CollectionWrite(collection_write_context)
                            .submit()
                            .await
                        {
                            self.metrics.metering_write_counter.add(1, &[]);
                        }
                    }
                    Err(e) => {
                        tracing::error!("Failed to submit metering event to receiver: {:?}", e)
                    }
                }
                Ok(UpsertCollectionRecordsResponse {})
            }
            Err(e) => match e {
                PushLogsError::Backoff => Err(UpsertCollectionRecordsError::Backoff),
                other => Err(UpsertCollectionRecordsError::Other(Box::new(other) as _)),
            },
        }
    }

    pub async fn retryable_delete(
        &mut self,
        DeleteCollectionRecordsRequest {
            tenant_id,
            database_name,
            collection_id,
            ids,
            r#where,
            limit,
            ..
        }: DeleteCollectionRecordsRequest,
        region: String,
    ) -> Result<DeleteCollectionRecordsResponse, DeleteCollectionRecordsError> {
        let database_name_typed = DatabaseName::new(database_name.clone())
            .ok_or(DeleteCollectionRecordsError::InvalidDatabaseName)?;
        let mut records = Vec::new();

        let read_event = if let Some(where_clause) = r#where {
            let collection_and_segments = Self::get_collection_with_segments_for_tenant(
                &mut self.collections_with_segments_provider,
                Some(database_name_typed.clone()),
                collection_id,
                &tenant_id,
            )
            .await
            .map_err(DeleteCollectionRecordsError::Internal)?;
            if self.enable_schema {
                if let Some(ref schema) = collection_and_segments.collection.schema {
                    schema
                        .is_metadata_where_indexing_enabled(&where_clause)
                        .map_err(|err| {
                            DeleteCollectionRecordsError::Internal(
                                Box::new(err) as Box<dyn ChromaError>
                            )
                        })?;
                }
            }
            let latest_collection_logical_size_bytes = collection_and_segments
                .collection
                .size_bytes_post_compaction;
            let fts_query_length = where_clause.fts_query_length();
            let metadata_predicate_count = where_clause.metadata_predicate_count();
            let log_upper_bound_offset = if self.scouts_every_read() {
                self.log_client
                    .scout_logs(
                        &collection_and_segments.collection.tenant,
                        database_name_typed.clone(),
                        collection_id,
                        0,
                    )
                    .await? as i64
            } else {
                0
            };

            let filter = Filter {
                query_ids: ids,
                where_clause: Some(where_clause),
            };

            let get_result = Box::pin(self.fan_out_get(
                tenant_id.clone(),
                Get {
                    scan: Scan {
                        collection_and_segments,
                        shard_index: 0,
                        num_shards: 1,
                        log_upper_bound_offset,
                    },
                    filter,
                    limit: Limit { offset: 0, limit },
                    proj: Projection {
                        document: false,
                        embedding: false,
                        metadata: false,
                    },
                },
                None,
            ))
            .await?;

            let return_bytes = get_result.size_bytes();

            for record in get_result.result.records {
                records.push(OperationRecord {
                    id: record.id,
                    operation: Operation::Delete,
                    document: None,
                    embedding: None,
                    encoding: None,
                    metadata: None,
                });
            }

            // Attach metadata to the read context
            chroma_metering::with_current(|context| {
                context.fts_query_length(fts_query_length);
                context.metadata_predicate_count(metadata_predicate_count);
                context.query_embedding_count(0);
                context.pulled_log_size_bytes(get_result.pulled_log_bytes);
                context.latest_collection_logical_size_bytes(latest_collection_logical_size_bytes);
                context.return_bytes(return_bytes);
            });

            match chroma_metering::close::<CollectionReadContext>() {
                Ok(collection_read_context) => {
                    Some(MeterEvent::CollectionRead(collection_read_context))
                }
                Err(e) => {
                    tracing::error!("Failed to submit metering event to receiver: {:?}", e);
                    None
                }
            }
        } else if let Some(user_ids) = ids {
            records.extend(user_ids.into_iter().map(|id| OperationRecord {
                id,
                operation: Operation::Delete,
                document: None,
                embedding: None,
                encoding: None,
                metadata: None,
            }));
            None
        } else {
            None
        };

        if let Some(event) = read_event {
            if let Ok(()) = event.submit().await {
                self.metrics.metering_read_counter.add(1, &[]);
            }
        }

        let collection_write_context_container =
            chroma_metering::create::<CollectionWriteContext>(CollectionWriteContext::new(
                tenant_id.clone(),
                database_name.clone(),
                collection_id.0.to_string(),
                WriteAction::Delete,
                region,
            ));

        let deleted = records.len() as u32;

        // Closure for write context operations
        (async {
            if records.is_empty() {
                tracing::debug!("Bailing because no records were found");
                return Ok::<_, DeleteCollectionRecordsError>(DeleteCollectionRecordsResponse {
                    deleted: 0,
                });
            }

            let log_size_bytes = records.iter().map(OperationRecord::size_bytes).sum();

            let cmek = self
                .get_cached_collection_for_tenant(
                    database_name_typed.clone(),
                    collection_id,
                    &tenant_id,
                )
                .await
                .map_err(|err| DeleteCollectionRecordsError::Internal(err.boxed()))?
                .schema
                .and_then(|schema| schema.cmek.clone());
            self.retryable_push_logs(
                &tenant_id,
                database_name_typed.clone(),
                collection_id,
                records,
                cmek,
            )
            .await
            .map_err(|err| match err {
                PushLogsError::Backoff => DeleteCollectionRecordsError::Backoff,
                other => DeleteCollectionRecordsError::Internal(Box::new(other)),
            })?;

            // Attach metadata to the write context
            chroma_metering::with_current(|context| {
                context.log_size_bytes(log_size_bytes);
            });

            Ok(DeleteCollectionRecordsResponse { deleted })
        })
        .meter(collection_write_context_container.clone())
        .await?;

        // Need to re-enter the write context before attempting to close
        collection_write_context_container.enter();

        // TODO: Submit event after the response is sent
        match chroma_metering::close::<CollectionWriteContext>() {
            Ok(collection_write_context) => {
                if let Ok(()) = MeterEvent::CollectionWrite(collection_write_context)
                    .submit()
                    .await
                {
                    self.metrics.metering_write_counter.add(1, &[]);
                }
            }
            Err(e) => {
                tracing::error!("Failed to submit metering event to receiver: {:?}", e)
            }
        }

        Ok(DeleteCollectionRecordsResponse { deleted })
    }

    pub async fn delete(
        &mut self,
        request: DeleteCollectionRecordsRequest,
        region: String,
    ) -> Result<DeleteCollectionRecordsResponse, DeleteCollectionRecordsError> {
        let retries = Arc::new(AtomicUsize::new(0));
        let delete_to_retry = || {
            let mut self_clone = self.clone();
            let request_clone = request.clone();
            let region_clone = region.clone();
            let cache_clone = self
                .collections_with_segments_provider
                .collections_with_segments_cache
                .clone();
            async move {
                let res = Box::pin(self_clone.retryable_delete(request_clone, region_clone)).await;
                match res {
                    Ok(res) => Ok(res),
                    Err(e) => {
                        if e.code() == ErrorCodes::NotFound {
                            tracing::info!(
                                "Invalidating cache for collection {}",
                                request.collection_id
                            );
                            cache_clone.remove(&request.collection_id).await;
                        }
                        Err(e)
                    }
                }
            }
        };
        let res = Box::pin(
            delete_to_retry
                .retry(self.collections_with_segments_provider.get_retry_backoff())
                .when(|e| matches!(e, DeleteCollectionRecordsError::Backoff))
                .notify(|_, _| {
                    let retried = retries.fetch_add(1, Ordering::Relaxed);
                    if retried > 0 {
                        tracing::info!(
                            "Retrying delete() request for collection {}",
                            request.collection_id
                        );
                    }
                }),
        )
        .await;
        self.metrics
            .delete_retries_counter
            .add(retries.load(Ordering::Relaxed) as u64, &[]);
        res
    }

    pub async fn count(
        &mut self,
        CountRequest {
            tenant_id,
            database_name,
            collection_id,
            read_level,
            ..
        }: CountRequest,
    ) -> Result<CountResponse, QueryError> {
        let database_name_typed = DatabaseName::new(&database_name).ok_or_else(|| {
            QueryError::Other(Box::new(ValidationError::InvalidArgument(
                "database name must be at least 3 characters".to_string(),
            )))
        })?;
        let collection_and_segments = Self::get_collection_with_segments_for_tenant(
            &mut self.collections_with_segments_provider,
            Some(database_name_typed.clone()),
            collection_id,
            &tenant_id,
        )
        .await?;
        let latest_collection_logical_size_bytes = collection_and_segments
            .collection
            .size_bytes_post_compaction;
        let log_upper_bound_offset = if self.scouts_every_read() {
            self.log_client
                .scout_logs(
                    &collection_and_segments.collection.tenant,
                    database_name_typed,
                    collection_id,
                    0,
                )
                .await? as i64
        } else {
            0
        };
        let count_result = Box::pin(self.fan_out_count(
            tenant_id,
            collection_and_segments,
            read_level,
            log_upper_bound_offset,
        ))
        .await?;
        let return_bytes = count_result.size_bytes();

        // Attach metadata to the metering context
        chroma_metering::with_current(|context| {
            context.fts_query_length(0);
            context.metadata_predicate_count(0);
            context.query_embedding_count(0);
            context.pulled_log_size_bytes(count_result.pulled_log_bytes);
            context.latest_collection_logical_size_bytes(latest_collection_logical_size_bytes);
            context.return_bytes(return_bytes);
        });

        // TODO: Submit event after the response is sent
        match chroma_metering::close::<CollectionReadContext>() {
            Ok(collection_read_context) => {
                if let Ok(()) = MeterEvent::CollectionRead(collection_read_context)
                    .submit()
                    .await
                {
                    self.metrics.metering_read_counter.add(1, &[]);
                }
            }
            Err(_) => match chroma_metering::close::<ExternalCollectionReadContext>() {
                Ok(external_collection_read_context) => {
                    if let Ok(()) =
                        MeterEvent::ExternalCollectionRead(external_collection_read_context)
                            .submit()
                            .await
                    {
                        self.metrics.metering_external_read_counter.add(1, &[]);
                    }
                }
                Err(e) => {
                    tracing::error!("Failed to submit metering event to receiver: {:?}", e)
                }
            },
        }

        Ok(count_result.count)
    }

    pub async fn indexing_status(
        &mut self,
        tenant_id: String,
        database_name: DatabaseName,
        collection_id: CollectionUuid,
    ) -> Result<IndexStatusResponse, IndexStatusError> {
        let collection = self
            .get_cached_collection_for_tenant(database_name.clone(), collection_id, &tenant_id)
            .await?;

        // The single node indexes every write to an HNSW collection before it answers: nothing waits. Its log does not
        // count the operations of a collection, so the operations it reports are the records. A SPANN collection waits for
        // its flush: the records of the files of its last flush are indexed, those of its log after that flush are not.
        if matches!(self.executor, Executor::Local(_)) {
            let collection_and_segments = Self::get_collection_with_segments_for_tenant(
                &mut self.collections_with_segments_provider,
                Some(database_name),
                collection_id,
                &tenant_id,
            )
            .await
            .map_err(IndexStatusError::Internal)?;
            let spann = if collection_and_segments.vector_segment.r#type == SegmentType::Spann {
                Box::pin(
                    self.executor
                        .spann_indexing_status(&collection_and_segments),
                )
                .await
                .map_err(|err| IndexStatusError::Internal(Box::new(err)))?
            } else {
                None
            };
            let (num_indexed_ops, num_unindexed_ops) = match spann {
                Some(status) => status,
                None => {
                    let records = Box::pin(self.fan_out_count(
                        tenant_id,
                        collection_and_segments,
                        chroma_types::plan::ReadLevel::default(),
                        0,
                    ))
                    .await
                    .map_err(|err| IndexStatusError::Internal(Box::new(err)))?
                    .count as u64;
                    (records, 0)
                }
            };
            let total_ops = num_indexed_ops + num_unindexed_ops;
            chroma_metering::with_current(|context| {
                context.latest_collection_logical_size_bytes(0);
                context.finish_request(Instant::now());
            });
            return Ok(IndexStatusResponse {
                op_indexing_progress: if total_ops == 0 {
                    1.0
                } else {
                    num_indexed_ops as f32 / total_ops as f32
                },
                num_unindexed_ops,
                num_indexed_ops,
                total_ops,
            });
        }

        let num_indexed_ops = collection.log_position.try_into().map_err(|_| {
            IndexStatusError::Internal(Box::new(chroma_error::TonicError(tonic::Status::internal(
                "Invalid log_position value: must be >= 0 and convertible to u64",
            ))))
        })?;

        // It is important that we do scout_logs AFTER we get the collection +
        // compaction offset in order to give a strictly conservative estimate
        // of the unindexed ops.

        // Saturating sub 1 to account for scout_logs returning the next log to be inserted
        // The same logic is used in get_enum_offset_on_server in log-service/src/lib.rs
        let enumeration_offset = self
            .log_client
            .scout_logs(&collection.tenant, database_name, collection_id, 0)
            .await?
            .saturating_sub(1);

        let total_ops = enumeration_offset;
        let num_unindexed_ops = total_ops.saturating_sub(num_indexed_ops);
        let op_indexing_progress = if total_ops == 0 {
            1.0
        } else {
            num_indexed_ops as f32 / total_ops as f32
        };

        chroma_metering::with_current(|context| {
            context.latest_collection_logical_size_bytes(0);
            context.finish_request(Instant::now());
        });

        Ok(IndexStatusResponse {
            op_indexing_progress,
            num_unindexed_ops,
            num_indexed_ops,
            total_ops,
        })
    }

    pub async fn get(&mut self, request: GetRequest) -> Result<GetResponse, QueryError> {
        let occ_read_mode = request.occ_read_mode();
        let GetRequest {
            tenant_id,
            database_name,
            collection_id,
            ids,
            r#where,
            limit,
            offset,
            include,
            ..
        } = request;
        let database_name_typed = DatabaseName::new(&database_name).ok_or_else(|| {
            QueryError::Other(Box::new(ValidationError::InvalidArgument(
                "database name must be at least 3 characters".to_string(),
            )))
        })?;
        let collection_and_segments = Self::get_collection_with_segments_for_tenant(
            &mut self.collections_with_segments_provider,
            Some(database_name_typed.clone()),
            collection_id,
            &tenant_id,
        )
        .await?;
        if self.enable_schema {
            if let Some(ref schema) = collection_and_segments.collection.schema {
                if let Some(ref where_clause) = r#where {
                    schema
                        .is_metadata_where_indexing_enabled(where_clause)
                        .map_err(|err| QueryError::Other(Box::new(err) as Box<dyn ChromaError>))?;
                }
            }
        }
        let latest_collection_logical_size_bytes = collection_and_segments
            .collection
            .size_bytes_post_compaction;
        let metadata_predicate_count = r#where
            .as_ref()
            .map(Where::metadata_predicate_count)
            .unwrap_or_default();
        let fts_query_length = r#where
            .as_ref()
            .map(Where::fts_query_length)
            .unwrap_or_default();
        // A conditional read asks the log to keep the records of the collection for its commit, before it reads.
        if !matches!(occ_read_mode, OccReadMode::None) {
            if let Log::Sqlite(log) = &self.log_client {
                log.note_conditional_use(collection_id)
                    .await
                    .map_err(|err| QueryError::Other(Box::new(err)))?;
            }
        }
        let log_scouting = match occ_read_mode {
            OccReadMode::None => self.scouts_every_read(),
            _ => self.enable_log_scouting,
        };
        let scouted_log_upper_bound_offset =
            if log_scouting && !matches!(occ_read_mode, OccReadMode::AtToken(_)) {
                Some(
                    self.log_client
                        .scout_logs(
                            &collection_and_segments.collection.tenant,
                            database_name_typed,
                            collection_id,
                            0,
                        )
                        .await?,
                )
            } else {
                None
            };
        let read_plan =
            Self::get_read_plan(log_scouting, occ_read_mode, scouted_log_upper_bound_offset)?;
        if let Some(read_token) = read_plan.stale_read_token {
            // The SQLite sysdb keeps no log position: on the single node the log gives it.
            let log_position = match &self.log_client {
                Log::Sqlite(log) => log
                    .log_position(collection_and_segments.collection.collection_id)
                    .await
                    .map_err(|err| QueryError::Other(Box::new(err)))?,
                _ => collection_and_segments.collection.log_position,
            };
            Self::validate_occ_read_snapshot(log_position, read_token)?;
        }
        let ids_at_token = match occ_read_mode {
            OccReadMode::AtToken(_) => ids.clone(),
            _ => None,
        };
        let get_result = Box::pin(self.fan_out_get(
            tenant_id,
            Get {
                scan: Scan {
                    collection_and_segments,
                    shard_index: 0,
                    num_shards: 1,
                    log_upper_bound_offset: read_plan.log_upper_bound_offset,
                },
                filter: Filter {
                    query_ids: ids,
                    where_clause: r#where,
                },
                limit: Limit { offset, limit },
                proj: Projection {
                    document: include.0.contains(&Include::Document),
                    embedding: include.0.contains(&Include::Embedding),
                    // If URI is requested, metadata is also requested so we can extract the URI.
                    metadata: (include.0.contains(&Include::Metadata)
                        || include.0.contains(&Include::Uri)),
                },
            },
            read_plan.stale_read_token,
        ))
        .await
        .map_err(|err| Self::map_occ_read_executor_error(err, read_plan.stale_read_token))?;
        // A later read of a transaction answers the state at its token in distributed Chroma, which reads a version and
        // the log up to the token. The segments of the single node hold only the current state: the read stands when what
        // it read did not change after the token, and otherwise it is stale, as a version that can no longer be read.
        if let (Log::Sqlite(log), OccReadMode::AtToken(read_token), Some(applied)) = (
            &mut self.log_client,
            occ_read_mode,
            get_result.applied_log_offset,
        ) {
            let read_ids = ids_at_token
                .iter()
                .flatten()
                .map(String::as_str)
                .chain(
                    get_result
                        .result
                        .records
                        .iter()
                        .map(|record| record.id.as_str()),
                )
                .collect();
            let stands = log
                .read_stands_at_token(
                    collection_id,
                    read_token.log_upper_bound_offset() as i64,
                    applied as i64,
                    &read_ids,
                )
                .await
                .map_err(|err| QueryError::Other(Box::new(err)))?;
            if !stands {
                return Err(StaleReadError::version_purged(
                    read_token.log_upper_bound_offset(),
                    "the log does not show that the records it reads are as they were at the read token",
                )
                .into());
            }
        }
        let return_bytes = get_result.size_bytes();
        let pulled_log_bytes = get_result.pulled_log_bytes;
        // On the single node a conditional read takes as its token the record after the last one that the metadata
        // segment had applied when the get read it, not the tail of the log, so a commit not yet applied falls after
        // the token and its conflict check sees it (from the read itself, as log_upper_bound_offset).
        let applied_log_offset = get_result.applied_log_offset;
        let mut get_response: GetResponse = (get_result, include).into();
        if let Some(read_token) = read_plan.response_read_token {
            let read_token = match (&self.log_client, occ_read_mode, applied_log_offset) {
                (Log::Sqlite(_), OccReadMode::Capture, Some(applied)) => {
                    OccReadToken::try_new(applied + 1)
                        .map_err(|err| QueryError::Other(Box::new(err)))?
                }
                _ => read_token,
            };
            get_response.set_occ_read_token(read_token);
        }

        // Attach metadata to the metering context
        chroma_metering::with_current(|context| {
            context.fts_query_length(fts_query_length);
            context.metadata_predicate_count(metadata_predicate_count);
            context.query_embedding_count(0);
            context.pulled_log_size_bytes(pulled_log_bytes);
            context.latest_collection_logical_size_bytes(latest_collection_logical_size_bytes);
            context.return_bytes(return_bytes);
            context.finish_request(Instant::now());
        });

        // TODO: Submit event after the response is sent
        match chroma_metering::close::<CollectionReadContext>() {
            Ok(collection_read_context) => {
                if let Ok(()) = MeterEvent::CollectionRead(collection_read_context)
                    .submit()
                    .await
                {
                    self.metrics.metering_read_counter.add(1, &[]);
                }
            }
            Err(_) => match chroma_metering::close::<ExternalCollectionReadContext>() {
                Ok(external_collection_read_context) => {
                    if let Ok(()) =
                        MeterEvent::ExternalCollectionRead(external_collection_read_context)
                            .submit()
                            .await
                    {
                        self.metrics.metering_external_read_counter.add(1, &[]);
                    }
                }
                Err(e) => {
                    tracing::error!("Failed to submit metering event to receiver: {:?}", e)
                }
            },
        }

        Ok(get_response)
    }

    pub async fn query(
        &mut self,
        QueryRequest {
            tenant_id,
            database_name,
            collection_id,
            ids,
            r#where,
            embeddings,
            n_results,
            include,
            ..
        }: QueryRequest,
    ) -> Result<QueryResponse, QueryError> {
        let database_name_typed = DatabaseName::new(&database_name).ok_or_else(|| {
            QueryError::Other(Box::new(ValidationError::InvalidArgument(
                "database name must be at least 3 characters".to_string(),
            )))
        })?;
        self.validate_embedding(
            &tenant_id,
            database_name_typed.clone(),
            collection_id,
            Some(&embeddings),
            false,
            |embedding| Some(embedding.len()),
        )
        .await
        .map_err(|err| err.boxed())?;

        let collection_and_segments = Self::get_collection_with_segments_for_tenant(
            &mut self.collections_with_segments_provider,
            Some(database_name_typed.clone()),
            collection_id,
            &tenant_id,
        )
        .await?;
        if self.enable_schema {
            if let Some(ref schema) = collection_and_segments.collection.schema {
                if let Some(ref where_clause) = r#where {
                    schema
                        .is_metadata_where_indexing_enabled(where_clause)
                        .map_err(|err| QueryError::Other(Box::new(err) as Box<dyn ChromaError>))?;
                }
            }
        }
        let latest_collection_logical_size_bytes = collection_and_segments
            .collection
            .size_bytes_post_compaction;
        let metadata_predicate_count = r#where
            .as_ref()
            .map(Where::metadata_predicate_count)
            .unwrap_or_default();
        let fts_query_length = r#where
            .as_ref()
            .map(Where::fts_query_length)
            .unwrap_or_default();
        let query_embedding_count = embeddings.len() as u64;
        let log_upper_bound_offset = if self.scouts_every_read() {
            self.log_client
                .scout_logs(
                    &collection_and_segments.collection.tenant,
                    database_name_typed,
                    collection_id,
                    0,
                )
                .await? as i64
        } else {
            0
        };
        let query_result = Box::pin(self.fan_out_knn(
            tenant_id,
            Knn {
                scan: Scan {
                    collection_and_segments,
                    shard_index: 0,
                    num_shards: 1,
                    log_upper_bound_offset,
                },
                filter: Filter {
                    query_ids: ids,
                    where_clause: r#where,
                },
                knn: KnnBatch {
                    embeddings,
                    fetch: n_results,
                },
                proj: KnnProjection {
                    projection: Projection {
                        document: include.0.contains(&Include::Document),
                        embedding: include.0.contains(&Include::Embedding),
                        // If URI is requested, metadata is also requested so we can extract the URI.
                        metadata: (include.0.contains(&Include::Metadata)
                            || include.0.contains(&Include::Uri)),
                    },
                    distance: include.0.contains(&Include::Distance),
                },
            },
        ))
        .await?;
        let return_bytes = query_result.size_bytes();

        // Attach metadata to the metering context
        chroma_metering::with_current(|context| {
            context.fts_query_length(fts_query_length);
            context.metadata_predicate_count(metadata_predicate_count);
            context.query_embedding_count(query_embedding_count);
            context.pulled_log_size_bytes(query_result.pulled_log_bytes);
            context.latest_collection_logical_size_bytes(latest_collection_logical_size_bytes);
            context.return_bytes(return_bytes);
            context.finish_request(Instant::now());
        });

        // TODO: Submit event after the response is sent
        match chroma_metering::close::<CollectionReadContext>() {
            Ok(collection_read_context) => {
                if let Ok(()) = MeterEvent::CollectionRead(collection_read_context)
                    .submit()
                    .await
                {
                    self.metrics.metering_read_counter.add(1, &[]);
                }
            }
            Err(_) => match chroma_metering::close::<ExternalCollectionReadContext>() {
                Ok(external_collection_read_context) => {
                    if let Ok(()) =
                        MeterEvent::ExternalCollectionRead(external_collection_read_context)
                            .submit()
                            .await
                    {
                        self.metrics.metering_external_read_counter.add(1, &[]);
                    }
                }
                Err(e) => {
                    tracing::error!("Failed to submit metering event to receiver: {:?}", e)
                }
            },
        }

        Ok((query_result, include).into())
    }

    pub async fn search(&mut self, request: SearchRequest) -> Result<SearchResponse, QueryError> {
        let database_name_typed = DatabaseName::new(&request.database_name).ok_or_else(|| {
            QueryError::Other(Box::new(ValidationError::InvalidArgument(
                "database name must be at least 3 characters".to_string(),
            )))
        })?;
        let collection_and_segments = Self::get_collection_with_segments_for_tenant(
            &mut self.collections_with_segments_provider,
            Some(database_name_typed.clone()),
            request.collection_id,
            &request.tenant_id,
        )
        .await
        .map_err(QueryError::Other)?;
        // As the query: a dense KNN on the embeddings has the dimension of the collection, or a 400.
        if let Some(expected) = collection_and_segments.collection.dimension {
            for payload in &request.searches {
                for knn in payload.rank.knn_queries() {
                    if let (
                        chroma_types::operator::Key::Embedding,
                        chroma_types::operator::QueryVector::Dense(vector),
                    ) = (&knn.key, &knn.query)
                    {
                        if vector.len() != expected as usize {
                            return Err(QueryError::Other(Box::new(
                                ValidationError::DimensionMismatch(
                                    expected as u32,
                                    vector.len() as u32,
                                ),
                            )));
                        }
                    }
                }
            }
        }
        if self.enable_schema {
            if let Some(ref schema) = collection_and_segments.collection.schema {
                for payload in &request.searches {
                    if let Some(ref where_clause) = payload.filter.where_clause {
                        schema
                            .is_metadata_where_indexing_enabled(where_clause)
                            .map_err(|err| {
                                QueryError::Other(Box::new(err) as Box<dyn ChromaError>)
                            })?;
                    }
                    // for rank expressions, if knn has a key, check if the key is enabled
                    if let Some(rank_expr) = &payload.rank.expr {
                        let knn_queries = rank_expr.knn_queries();
                        for knn_query in knn_queries {
                            schema
                                .is_knn_key_indexing_enabled(
                                    &knn_query.key.to_string(),
                                    &knn_query.query,
                                )
                                .map_err(|err| {
                                    QueryError::Other(Box::new(err) as Box<dyn ChromaError>)
                                })?;
                        }
                    }
                }
            }
        }

        let latest_collection_logical_size_bytes = collection_and_segments
            .collection
            .size_bytes_post_compaction;

        // Aggregate metrics across all search payloads
        let mut total_metadata_predicate_count = 0u64;
        let mut total_fts_query_length = 0u64;
        let mut total_search_embedding_count = 0u64;

        for payload in &request.searches {
            // Count metadata predicates and FTS query length from where clause
            if let Some(ref where_clause) = payload.filter.where_clause {
                total_metadata_predicate_count += where_clause.metadata_predicate_count();
                total_fts_query_length += where_clause.fts_query_length();
            }

            // Count embeddings from the score expression
            // Each rank in the score expression contains one embedding
            total_search_embedding_count += payload.rank.knn_queries().len() as u64;
        }

        // Create a single Search plan with one scan and the payloads from the request
        // Clone the searches to use them later for aggregating select keys
        let log_upper_bound_offset = if self.scouts_every_read() {
            self.log_client
                .scout_logs(
                    &collection_and_segments.collection.tenant,
                    database_name_typed,
                    request.collection_id,
                    0,
                )
                .await? as i64
        } else {
            0
        };

        let searches_for_select = request.searches.clone();
        let search_plan = Search {
            scan: Scan {
                collection_and_segments,
                shard_index: 0,
                num_shards: 1,
                log_upper_bound_offset,
            },
            payloads: request.searches,
            read_level: request.read_level,
        };

        let result = Box::pin(self.fan_out_search(request.tenant_id, search_plan)).await?;

        // Calculate return bytes (approximate size of the response)
        let return_bytes = result.size_bytes();

        // Attach metadata to the metering context
        chroma_metering::with_current(|context| {
            context.fts_query_length(total_fts_query_length);
            context.metadata_predicate_count(total_metadata_predicate_count);
            context.query_embedding_count(total_search_embedding_count);
            context.pulled_log_size_bytes(result.pulled_log_bytes);
            context.latest_collection_logical_size_bytes(latest_collection_logical_size_bytes);
            context.return_bytes(return_bytes);
            context.finish_request(Instant::now());
        });

        // TODO: Submit metering event after the response is sent
        match chroma_metering::close::<CollectionReadContext>() {
            Ok(collection_read_context) => {
                if let Ok(()) = MeterEvent::CollectionRead(collection_read_context)
                    .submit()
                    .await
                {
                    self.metrics.metering_read_counter.add(1, &[]);
                }
            }
            Err(_) => match chroma_metering::close::<ExternalCollectionReadContext>() {
                Ok(external_collection_read_context) => {
                    if let Ok(()) =
                        MeterEvent::ExternalCollectionRead(external_collection_read_context)
                            .submit()
                            .await
                    {
                        self.metrics.metering_external_read_counter.add(1, &[]);
                    }
                }
                Err(e) => {
                    tracing::error!("Failed to submit metering event to receiver: {:?}", e)
                }
            },
        }

        Ok((result, searches_for_select).into())
    }

    pub async fn attach_function(
        &mut self,
        tenant_name: String,
        database_name: DatabaseName,
        collection_id: String,
        AttachFunctionRequest {
            name,
            function_id,
            output_collection,
            params,
            ..
        }: AttachFunctionRequest,
    ) -> Result<AttachFunctionResponse, chroma_types::AttachFunctionError> {
        let input_collection_id =
            CollectionUuid(uuid::Uuid::parse_str(&collection_id).map_err(|e| {
                chroma_types::AttachFunctionError::Internal(Box::new(chroma_error::TonicError(
                    tonic::Status::invalid_argument(format!(
                        "Client validation error: Invalid collection_id UUID format: {}",
                        e
                    )),
                )))
            })?);

        let input_collection = self
            .get_cached_collection_for_tenant(
                database_name.clone(),
                input_collection_id,
                &tenant_name,
            )
            .await?;

        frontend_core::attached_function::ensure_function_attachment_allowed(
            &function_id,
            self.allow_reset,
        )?;

        // Must use HNSW: the Go coordinator's FinishCreateAttachedFunction
        // hardcodes hnsw-distributed vector segments for the output collection.
        let output_schema = Schema::new_default(KnnIndex::Hnsw);

        // TODO(tanujnay112): Make num_backfill_records configurable or
        // better yet a separate RPC to the logs service.
        let (attached_function_id, created) =
            frontend_core::attached_function_ops::create_attached_function_with_backfill(
                &mut self.sysdb_client,
                &mut self.log_client,
                name.clone(),
                function_id.clone(),
                input_collection_id,
                output_collection.clone(),
                params,
                tenant_name,
                database_name,
                self.min_records_for_invocation,
                output_schema,
                &input_collection,
                250,
            )
            .await
            .map_err(|e| Box::new(e) as Box<dyn ChromaError>)?;

        Ok(AttachFunctionResponse {
            attached_function: chroma_types::AttachedFunctionInfo {
                id: attached_function_id.to_string(),
                name,
                function_name: function_id,
            },
            created,
        })
    }

    fn map_get_attached_function_collection_error(
        err: GetCollectionError,
    ) -> chroma_sysdb::GetAttachedFunctionError {
        match err.code() {
            ErrorCodes::NotFound => chroma_sysdb::GetAttachedFunctionError::NotFound,
            ErrorCodes::InvalidArgument => {
                chroma_sysdb::GetAttachedFunctionError::InvalidArgument(err.to_string())
            }
            _ => chroma_sysdb::GetAttachedFunctionError::FailedToGetAttachedFunction(
                status_from_chroma_error(err),
            ),
        }
    }

    pub async fn get_attached_function(
        &mut self,
        tenant_name: String,
        database_name: DatabaseName,
        collection_id: String,
        function_name: String,
    ) -> Result<chroma_types::AttachedFunction, chroma_sysdb::GetAttachedFunctionError> {
        // Parse collection_id from path parameter - client-side validation
        let collection_uuid =
            CollectionUuid(uuid::Uuid::parse_str(&collection_id).map_err(|e| {
                chroma_sysdb::GetAttachedFunctionError::FailedToGetAttachedFunction(
                    tonic::Status::invalid_argument(format!(
                        "Client validation error: Invalid collection_id UUID format: {}",
                        e
                    )),
                )
            })?);

        self.get_cached_collection_for_tenant(database_name, collection_uuid, &tenant_name)
            .await
            .map_err(Self::map_get_attached_function_collection_error)?;

        // Get the attached function by name
        let attached_functions = self
            .sysdb_client
            .get_attached_functions(
                Some(function_name.clone()),
                Some(collection_uuid),
                vec![],
                true,
            )
            .await?;
        attached_functions
            .into_iter()
            .next()
            .ok_or_else(|| chroma_sysdb::GetAttachedFunctionError::NotFound)
    }

    pub async fn add_attached_function_input(
        &mut self,
        tenant_name: String,
        database_name: DatabaseName,
        collection_id: String,
        function_name: String,
        request: AddAttachedFunctionInputRequest,
    ) -> Result<AddAttachedFunctionInputResponse, chroma_types::AttachFunctionError> {
        let mut sysdb_client = self.sysdb_client.clone();
        let input_collection_id = request.input_collection_id;
        let collection_uuid =
            CollectionUuid(uuid::Uuid::parse_str(&collection_id).map_err(|e| {
                chroma_types::AttachFunctionError::Internal(Box::new(chroma_error::TonicError(
                    tonic::Status::invalid_argument(format!(
                        "Client validation error: Invalid collection_id UUID format: {}",
                        e
                    )),
                )))
            })?);

        frontend_core::attached_function::ensure_function_attachment_allowed(
            &function_name,
            self.allow_reset,
        )?;

        self.get_cached_collection_for_tenant(database_name.clone(), collection_uuid, &tenant_name)
            .await?;
        self.get_cached_collection_for_tenant(
            database_name.clone(),
            input_collection_id,
            &tenant_name,
        )
        .await?;

        let add_input_result =
            frontend_core::attached_function_ops::prepare_add_attached_function_input(
                &mut sysdb_client,
                function_name,
                collection_uuid,
                input_collection_id,
                database_name.clone(),
            )
            .await?;

        if add_input_result.created {
            self.start_backfill(
                tenant_name,
                database_name.clone(),
                input_collection_id,
                add_input_result.attached_function_id,
            )
            .await?;
        }

        let _finish_created = self
            .sysdb_client
            .finish_create_attached_function(
                add_input_result.attached_function_id,
                add_input_result.output_schema_str,
            )
            .await
            .map_err(chroma_types::AttachFunctionError::from)?;

        Ok(AddAttachedFunctionInputResponse {
            attached_function: AttachedFunctionApiResponse::from_attached_function(
                chroma_types::AttachedFunction {
                    input_collection_id,
                    ..add_input_result.attached_function
                },
            )
            .map_err(|e| chroma_types::AttachFunctionError::Internal(Box::new(e)))?,
            created: add_input_result.created,
        })
    }

    async fn start_backfill(
        &mut self,
        tenant_name: String,
        database_name: DatabaseName,
        input_collection_id: CollectionUuid,
        _attached_function_id: chroma_types::AttachedFunctionUuid,
    ) -> Result<(), chroma_types::AttachFunctionError> {
        let input_collection = self
            .get_cached_collection_for_tenant(
                database_name.clone(),
                input_collection_id,
                &tenant_name,
            )
            .await
            .map_err(|e| chroma_types::AttachFunctionError::Internal(Box::new(e)))?;

        let dim = input_collection.dimension.unwrap_or(1) as usize;
        let fake_embedding = vec![0.0; dim];
        let cmek: Option<Cmek> = input_collection
            .schema
            .as_ref()
            .and_then(|schema| schema.cmek.clone());

        // Match the existing attach flow and push enough dummy records to
        // trigger compaction for the newly added input collection.
        let records = vec![
            OperationRecord {
                id: "backfill_id".to_string(),
                embedding: Some(fake_embedding),
                encoding: None,
                metadata: None,
                document: None,
                operation: Operation::BackfillFn,
            };
            250
        ];

        self.log_client
            .push_logs(
                &tenant_name,
                database_name,
                input_collection_id,
                records,
                cmek,
                None,
            )
            .await
            .map_err(|e| chroma_types::AttachFunctionError::Internal(Box::new(e)))?;

        Ok(())
    }

    pub async fn detach_function(
        &mut self,
        tenant_id: String,
        database_name: DatabaseName,
        collection_id: String,
        name: String,
        DetachFunctionRequest { delete_output, .. }: DetachFunctionRequest,
    ) -> Result<DetachFunctionResponse, DetachFunctionError> {
        // Parse collection_id from path parameter - client-side validation
        let collection_uuid =
            chroma_types::CollectionUuid(uuid::Uuid::parse_str(&collection_id).map_err(|e| {
                DetachFunctionError::Internal(Box::new(chroma_error::TonicError(
                    tonic::Status::invalid_argument(format!(
                        "Client validation error: Invalid collection_id UUID format: {}",
                        e
                    )),
                )))
            })?);

        self.get_cached_collection_for_tenant(database_name, collection_uuid, &tenant_id)
            .await
            .map_err(|err| match err.code() {
                ErrorCodes::NotFound => DetachFunctionError::NotFound(collection_id.clone()),
                _ => DetachFunctionError::Internal(err.boxed()),
            })?;

        // Detach function - soft delete it to prevent further runs
        // If delete_output is true, also delete the output collection
        self.sysdb_client
            .soft_delete_attached_function(name.clone(), collection_uuid, delete_output)
            .await
            .map_err(|e| match e {
                chroma_sysdb::DeleteAttachedFunctionError::NotFound => {
                    DetachFunctionError::NotFound(name.clone())
                }
                chroma_sysdb::DeleteAttachedFunctionError::FailedToDeleteAttachedFunction(s) => {
                    DetachFunctionError::Internal(Box::new(chroma_error::TonicError(s)))
                }
                chroma_sysdb::DeleteAttachedFunctionError::NotImplemented => {
                    DetachFunctionError::Internal(Box::new(chroma_error::TonicError(
                        tonic::Status::unimplemented("Not implemented"),
                    )))
                }
            })?;

        Ok(DetachFunctionResponse { success: true })
    }

    pub async fn healthcheck(&self) -> HealthCheckResponse {
        HealthCheckResponse {
            is_executor_ready: self.executor.is_ready().await,
            is_log_client_ready: self.log_client.is_ready(),
        }
    }
}

/// Map the heavyweight `Executor` enum to the lightweight discriminant the
/// shared collection-ops planner consumes.
fn executor_kind(executor: &Executor) -> frontend_core::collection_ops::ExecutorKind {
    match executor {
        Executor::Distributed(_) => frontend_core::collection_ops::ExecutorKind::Distributed,
        Executor::Local(_) => frontend_core::collection_ops::ExecutorKind::Local,
    }
}

#[async_trait::async_trait]
impl Configurable<(FrontendConfig, System)> for ServiceBasedFrontend {
    async fn try_from_config(
        (config, system): &(FrontendConfig, System),
        registry: &registry::Registry,
    ) -> Result<Self, Box<dyn ChromaError>> {
        // Create sqlitedb if configured
        if let Some(sqlite_conf) = &config.sqlitedb {
            SqliteDb::try_from_config(sqlite_conf, registry)
                .await
                .map_err(|e| e.boxed())?;
        };

        // Create segment manager if configured
        if let Some(segment_manager_conf) = &config.segment_manager {
            LocalSegmentManager::try_from_config(segment_manager_conf, registry).await?;
        };

        let sysdb =
            SysDb::try_from_config(&(config.sysdb.clone(), config.mcmr_sysdb.clone()), registry)
                .await?;
        let mut log = Log::try_from_config(&(config.log.clone(), system.clone()), registry).await?;
        let max_batch_size = log.get_max_batch_size().await?;

        // Create compation manager and pass handle to log service if configured
        if let Log::Sqlite(sqlite_log) = &log {
            let compaction_manager =
                LocalCompactionManager::try_from_config(&config.local_compaction_manager, registry)
                    .await?;
            // TODO: Move this inside LocalCompactionManager::try_from_config, when system is stored in registry
            let handle = system.start_component(compaction_manager);
            sqlite_log
                .init_compactor_handle(handle.clone())
                .map_err(|e| e.boxed())?;
            sqlite_log
                .init_max_batch_size(max_batch_size)
                .map_err(|e| e.boxed())?;
            registry.register(handle);
        }

        let collections_with_segments_provider = CollectionsWithSegmentsProvider::try_from_config(
            &config.collections_with_segments_provider.clone(),
            registry,
        )
        .await?;

        let executor =
            Executor::try_from_config(&(config.executor.clone(), system.clone()), registry).await?;

        let mut frontend = ServiceBasedFrontend::new(
            config.allow_reset,
            sysdb,
            collections_with_segments_provider,
            log,
            executor,
            max_batch_size,
            config.default_knn_index,
            config.enable_schema,
            config.min_records_for_invocation,
            config.tenants_with_quantization_enabled.clone(),
            config.tenants_with_maxscore_enabled.clone(),
            config.tenants_with_token_bitmap_fts_enabled.clone(),
            config.tenants_with_transactions_enabled.clone(),
            config.enable_log_scouting,
            config.enable_transactions,
        );
        if let Err(err) = frontend.remove_unfinished_forks().await {
            tracing::warn!(error = %err, "the forks that a stop left halfway could not be removed; they stay hidden");
        }
        Ok(frontend)
    }
}

#[cfg(test)]
mod tests {
    use chroma_config::registry::Registry;
    use chroma_sysdb::GrpcSysDbConfig;
    use chroma_types::{
        Collection, InternalCollectionConfiguration, MetadataComparison, MetadataExpression,
        MetadataValue, PrimitiveOperator, SegmentScope,
    };
    use uuid::Uuid;

    use chroma_types::CreateCollectionPayload;

    use super::*;

    fn conditional_commit_request_for_tenant(tenant_id: &str) -> ConditionalCommitRequest {
        let add = AddCollectionRecordsRequest::try_new(
            tenant_id.to_string(),
            "database".to_string(),
            CollectionUuid::default(),
            vec!["id".to_string()],
            vec![vec![1.0]],
            None,
            None,
            None,
        )
        .unwrap();

        ConditionalCommitRequest {
            buffered_writes: vec![ConditionalBufferedWrite::Add(add)],
            observed_log_offset: None,
            read_ids: Vec::new(),
        }
    }

    #[test]
    fn conditional_commit_record_conversion_preserves_order_and_delete_shape() {
        let collection_id = CollectionUuid::default();
        let add = AddCollectionRecordsRequest::try_new(
            "tenant".to_string(),
            "database".to_string(),
            collection_id,
            vec!["add-a".to_string(), "add-b".to_string()],
            vec![vec![1.0], vec![2.0]],
            None,
            None,
            None,
        )
        .unwrap();
        let update = UpdateCollectionRecordsRequest::try_new(
            "tenant".to_string(),
            "database".to_string(),
            collection_id,
            vec!["update".to_string()],
            Some(vec![Some(vec![3.0])]),
            None,
            None,
            None,
        )
        .unwrap();
        let delete = DeleteCollectionRecordsRequest::try_new(
            "tenant".to_string(),
            "database".to_string(),
            collection_id,
            Some(vec!["delete".to_string()]),
            None,
            None,
        )
        .unwrap();

        let mut records = Vec::new();
        for write in [
            ConditionalBufferedWrite::Add(add),
            ConditionalBufferedWrite::Update(update),
            ConditionalBufferedWrite::Delete(delete),
        ] {
            records.extend(buffered_write_to_records(write).unwrap().0);
        }
        let got = records
            .into_iter()
            .map(|record| {
                (
                    record.id,
                    record.embedding,
                    record.encoding,
                    record.metadata,
                    record.document,
                    record.operation,
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            got,
            vec![
                (
                    "add-a".to_string(),
                    Some(vec![1.0]),
                    Some(chroma_types::ScalarEncoding::FLOAT32),
                    Some(chroma_types::UpdateMetadata::new()),
                    None,
                    Operation::Add,
                ),
                (
                    "add-b".to_string(),
                    Some(vec![2.0]),
                    Some(chroma_types::ScalarEncoding::FLOAT32),
                    Some(chroma_types::UpdateMetadata::new()),
                    None,
                    Operation::Add,
                ),
                (
                    "update".to_string(),
                    Some(vec![3.0]),
                    Some(chroma_types::ScalarEncoding::FLOAT32),
                    Some(chroma_types::UpdateMetadata::new()),
                    None,
                    Operation::Update,
                ),
                (
                    "delete".to_string(),
                    None,
                    None,
                    None,
                    None,
                    Operation::Delete,
                ),
            ]
        );
    }

    #[tokio::test]
    async fn invalid_persisted_hnsw_config_does_not_grow_log() {
        let registry = Registry::new();
        let mut frontend = ServiceBasedFrontend::try_from_config(
            &(FrontendConfig::sqlite_in_memory(), System::new()),
            &registry,
        )
        .await
        .unwrap();
        let database = DatabaseName::new("default_database").unwrap();
        let collection = frontend
            .create_collection(
                CreateCollectionRequest::try_new(
                    "default_tenant".into(),
                    database.clone(),
                    "invalid_hnsw".into(),
                    None,
                    None,
                    None,
                    false,
                )
                .unwrap(),
            )
            .await
            .unwrap();
        // Bypass API validation to model a configuration persisted that Chroma 1.5.9 refused too: a configuration outside
        // the bounds of a request, which Chroma 1.5.9 accepted, is read as stored.
        frontend
            .sysdb_client
            .update_collection(
                Some(database.clone()),
                collection.collection_id,
                None,
                None,
                None,
                Some(chroma_types::InternalUpdateCollectionConfiguration {
                    vector_index: Some(chroma_types::UpdateVectorIndexConfiguration::Hnsw(Some(
                        chroma_types::UpdateHnswConfiguration {
                            sync_threshold: Some(1),
                            ..Default::default()
                        },
                    ))),
                    embedding_function: None,
                }),
            )
            .await
            .unwrap();
        let error = frontend
            .retryable_push_logs(
                "default_tenant",
                database.clone(),
                collection.collection_id,
                vec![OperationRecord {
                    id: "id".into(),
                    embedding: Some(vec![1.0, 2.0, 3.0]),
                    encoding: None,
                    metadata: None,
                    document: None,
                    operation: Operation::Add,
                }],
                None,
            )
            .await
            .unwrap_err();
        assert_eq!(error.code(), ErrorCodes::InvalidArgument);
        assert!(frontend
            .log_client
            .read(
                "default_tenant",
                database,
                collection.collection_id,
                0,
                -1,
                None,
            )
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn concurrent_dimension_initialization_rejects_loser_dimension() {
        let registry = Registry::new();
        let system = System::new();
        let config = FrontendConfig::sqlite_in_memory();
        let mut frontend = ServiceBasedFrontend::try_from_config(&(config, system), &registry)
            .await
            .unwrap();

        let database_name =
            DatabaseName::new("default_database").expect("database name should be valid");
        let collection = frontend
            .create_collection(
                CreateCollectionRequest::try_new(
                    "default_tenant".to_string(),
                    database_name.clone(),
                    "concurrent_dimension".to_string(),
                    None,
                    None,
                    None,
                    false,
                )
                .unwrap(),
            )
            .await
            .unwrap();

        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let mut first_frontend = frontend.clone();
        let mut second_frontend = frontend.clone();
        let first_barrier = barrier.clone();
        let second_barrier = barrier.clone();
        let collection_id = collection.collection_id;

        let first = tokio::spawn(async move {
            let embeddings = vec![vec![1.0, 2.0]];
            first_barrier.wait().await;
            first_frontend
                .validate_embedding(
                    "default_tenant",
                    database_name,
                    collection_id,
                    Some(&embeddings),
                    true,
                    |embedding: &Vec<f32>| Some(embedding.len()),
                )
                .await
        });
        let second = tokio::spawn(async move {
            let embeddings = vec![vec![1.0, 2.0, 3.0]];
            second_barrier.wait().await;
            second_frontend
                .validate_embedding(
                    "default_tenant",
                    DatabaseName::new("default_database").expect("database name should be valid"),
                    collection_id,
                    Some(&embeddings),
                    true,
                    |embedding: &Vec<f32>| Some(embedding.len()),
                )
                .await
        });

        let first = first.await.unwrap();
        let second = second.await.unwrap();
        let results = [&first, &second];

        assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
        assert_eq!(
            results
                .iter()
                .filter(|result| matches!(result, Err(ValidationError::DimensionMismatch(_, _))))
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn conditional_commit_disabled_returns_transactions_disabled() {
        let registry = Registry::new();
        let system = System::new();
        let mut config = FrontendConfig::sqlite_in_memory();
        // Off, as the configuration of distributed Chroma that these tests copy.
        config.enable_transactions = false;
        let mut frontend = ServiceBasedFrontend::try_from_config(&(config, system), &registry)
            .await
            .unwrap();

        let err = frontend
            .conditional_commit(
                ConditionalCommitRequest {
                    buffered_writes: Vec::new(),
                    observed_log_offset: None,
                    read_ids: Vec::new(),
                },
                String::new(),
            )
            .await
            .unwrap_err();

        assert!(matches!(err, ConditionalCommitError::TransactionsDisabled));
        assert_eq!(ErrorCodes::Unimplemented, err.code());
    }

    // The SQLite log of the single node takes conditional writes: with transactions on, an empty commit is answered as
    // by distributed Chroma, with no record.
    #[tokio::test]
    async fn conditional_commit_on_the_sqlite_log_is_supported() {
        let registry = Registry::new();
        let system = System::new();
        let mut config = FrontendConfig::sqlite_in_memory();
        config.enable_transactions = true;
        let mut frontend = ServiceBasedFrontend::try_from_config(&(config, system), &registry)
            .await
            .unwrap();

        let result = frontend
            .conditional_commit(
                ConditionalCommitRequest {
                    buffered_writes: Vec::new(),
                    observed_log_offset: None,
                    read_ids: Vec::new(),
                },
                String::new(),
            )
            .await
            .unwrap();

        assert_eq!(result.record_count, 0);
        assert_eq!(result.first_inserted_record_offset, None);
    }

    #[tokio::test]
    async fn conditional_commit_non_allowlisted_tenant_returns_transactions_disabled() {
        let registry = Registry::new();
        let system = System::new();
        let mut config = FrontendConfig::sqlite_in_memory();
        // Off, as the configuration of distributed Chroma that these tests copy.
        config.enable_transactions = false;
        config.tenants_with_transactions_enabled = vec!["enabled_tenant".to_string()];
        let mut frontend = ServiceBasedFrontend::try_from_config(&(config, system), &registry)
            .await
            .unwrap();

        let err = frontend
            .conditional_commit(
                conditional_commit_request_for_tenant("disabled_tenant"),
                String::new(),
            )
            .await
            .unwrap_err();

        assert!(matches!(err, ConditionalCommitError::TransactionsDisabled));
        assert_eq!(ErrorCodes::Unimplemented, err.code());
    }

    #[tokio::test]
    async fn conditional_commit_allowlisted_tenant_checks_log_support() {
        let registry = Registry::new();
        let system = System::new();
        let mut config = FrontendConfig::sqlite_in_memory();
        // Off, as the configuration of distributed Chroma that these tests copy.
        config.enable_transactions = false;
        config.tenants_with_transactions_enabled = vec!["enabled_tenant".to_string()];
        let frontend = ServiceBasedFrontend::try_from_config(&(config, system), &registry)
            .await
            .unwrap();

        // The SQLite log of the single node takes conditional writes.
        frontend
            .ensure_conditional_commit_supported_for_tenant("enabled_tenant")
            .unwrap();
    }

    #[test]
    fn occ_read_capture_plan_uses_exact_scouted_offset() {
        let plan = ServiceBasedFrontend::get_read_plan(true, OccReadMode::Capture, Some(42))
            .expect("capture should succeed with scouting enabled");
        let token = OccReadToken::try_new(42).unwrap();
        assert_eq!(plan.log_upper_bound_offset, 42);
        assert_eq!(plan.response_read_token, Some(token));
        assert_eq!(plan.stale_read_token, Some(token));
    }

    #[test]
    fn occ_read_at_token_plan_uses_token_offset() {
        let token = OccReadToken::try_new(42).unwrap();
        let plan = ServiceBasedFrontend::get_read_plan(true, OccReadMode::AtToken(token), Some(99))
            .expect("read at token should use the supplied token");
        assert_eq!(plan.log_upper_bound_offset, 42);
        assert_eq!(plan.response_read_token, None);
        assert_eq!(plan.stale_read_token, Some(token));
    }

    #[test]
    fn occ_read_capture_fails_when_scouting_disabled() {
        let err = ServiceBasedFrontend::get_read_plan(false, OccReadMode::Capture, None)
            .expect_err("capture should fail without scouting");
        assert!(matches!(
            err,
            QueryError::StaleRead(StaleReadError::ReadTokenGenerationDisabled)
        ));
    }

    #[test]
    fn occ_read_snapshot_stale_when_compaction_reaches_token() {
        let token = OccReadToken::try_new(42).unwrap();
        let err = ServiceBasedFrontend::validate_occ_read_snapshot(42, token)
            .expect_err("snapshot compacted through the token is stale");
        assert!(matches!(
            err,
            QueryError::StaleRead(StaleReadError::VersionTooOld {
                log_upper_bound_offset: 42,
                collection_log_position: 42,
            })
        ));
    }

    #[test]
    fn occ_read_purged_log_maps_to_stale_read_error() {
        let token = OccReadToken::try_new(42).unwrap();
        let err = ServiceBasedFrontend::map_occ_read_executor_error(
            ExecutorError::Grpc(tonic::Status::not_found("Some entries have been purged")),
            Some(token),
        );
        assert!(matches!(
            err,
            QueryError::StaleRead(StaleReadError::VersionPurged {
                log_upper_bound_offset: 42,
                ..
            })
        ));
    }

    const TENANT: &str = "default_tenant";
    const OTHER_TENANT: &str = "other_tenant";
    const DATABASE: &str = "default_database";
    const OTHER_DATABASE: &str = "other_database";

    async fn sqlite_frontend() -> ServiceBasedFrontend {
        let registry = Registry::new();
        let system = System::new();
        let config = FrontendConfig::sqlite_in_memory();
        ServiceBasedFrontend::try_from_config(&(config, system), &registry)
            .await
            .unwrap()
    }

    // A timer that flushes no SPANN collection while a test runs: the tests flush with flush_spann, where they need it.
    fn no_timer_flush() -> chroma_log::LocalCompactionManagerConfig {
        chroma_log::LocalCompactionManagerConfig {
            compaction_interval_sec: 3600,
            // Small partitions, so that the small logs of the tests flush in several of them, at once.
            max_partition_size: 7,
            ..Default::default()
        }
    }

    // A single node on a data path, with SPANN collections when spann is on.
    async fn frontend_with_spann(root: &std::path::Path, spann: bool) -> ServiceBasedFrontend {
        frontend_with_spann_registry(root, spann, &Registry::new()).await
    }

    // A SPANN frontend that keeps the files of a replaced version for the grace given.
    async fn frontend_with_spann_grace(
        root: &std::path::Path,
        grace: std::time::Duration,
    ) -> ServiceBasedFrontend {
        let registry = Registry::new();
        registry.register(chroma_log::SpannVersionGrace(grace));
        frontend_with_spann_registry(root, true, &registry).await
    }

    async fn frontend_with_spann_registry(
        root: &std::path::Path,
        spann: bool,
        registry: &Registry,
    ) -> ServiceBasedFrontend {
        let executor = crate::executor::config::LocalExecutorConfig {
            spann,
            ..Default::default()
        };
        frontend_with_local_executor(root, executor, registry).await
    }

    // A single node on a data path, with the config of its executor given.
    async fn frontend_with_local_executor(
        root: &std::path::Path,
        executor: crate::executor::config::LocalExecutorConfig,
        registry: &Registry,
    ) -> ServiceBasedFrontend {
        frontend_with_flushes(root, executor, no_timer_flush(), registry).await
    }

    // The same, with the timer of the flushes of SPANN collections given.
    async fn frontend_with_flushes(
        root: &std::path::Path,
        executor: crate::executor::config::LocalExecutorConfig,
        flushes: chroma_log::LocalCompactionManagerConfig,
        registry: &Registry,
    ) -> ServiceBasedFrontend {
        let system = System::new();
        let mut config = FrontendConfig::sqlite_in_memory();
        config.sqlitedb.as_mut().unwrap().url =
            Some(root.join("chroma.sqlite3").to_str().unwrap().into());
        config.segment_manager.as_mut().unwrap().persist_path = Some(root.to_str().unwrap().into());
        config.executor = crate::executor::config::ExecutorConfig::Local(executor);
        config.local_compaction_manager = flushes;
        ServiceBasedFrontend::try_from_config(&(config, system), registry)
            .await
            .unwrap()
    }

    // With the option off, a request for SPANN, in the configuration or in the schema, gets HNSW as before; with it on,
    // and without it, as the option is on by default, the segments of distributed Chroma. A request without SPANN gets
    // HNSW either way.
    #[tokio::test]
    async fn a_spann_request_gets_hnsw_unless_the_option_asks_for_spann() {
        for (option, spann) in [(Some(false), false), (Some(true), true), (None, true)] {
            let root = tempfile::tempdir().unwrap();
            let mut frontend = match option {
                Some(option) => frontend_with_spann(root.path(), option).await,
                None => {
                    frontend_with_local_executor(root.path(), Default::default(), &Registry::new())
                        .await
                }
            };
            let request = |name: &str, configuration, schema| {
                CreateCollectionRequest::try_new(
                    TENANT.to_string(),
                    DatabaseName::new(DATABASE).unwrap(),
                    name.to_string(),
                    None,
                    configuration,
                    schema,
                    false,
                )
                .unwrap()
            };
            // As the HTTP server: a configuration with SPANN, converted with the index the frontend gives a SPANN
            // request.
            let spann_configuration = InternalCollectionConfiguration::try_from_config(
                chroma_types::CollectionConfiguration {
                    hnsw: None,
                    spann: Some(chroma_types::SpannConfiguration::default()),
                    embedding_function: None,
                },
                frontend.knn_index_for(true),
                None,
            )
            .unwrap();
            let created = [
                (
                    frontend
                        .create_collection(request(
                            "by-configuration",
                            Some(spann_configuration),
                            None,
                        ))
                        .await
                        .unwrap(),
                    spann,
                ),
                (
                    frontend
                        .create_collection(request(
                            "by-schema",
                            None,
                            Some(Schema::new_default(KnnIndex::Spann)),
                        ))
                        .await
                        .unwrap(),
                    spann,
                ),
                (
                    frontend
                        .create_collection(request("plain", None, None))
                        .await
                        .unwrap(),
                    false,
                ),
            ];
            for (collection, gets_spann) in created {
                let segments = frontend
                    .sysdb_client
                    .get_collection_with_segments(None, collection.collection_id)
                    .await
                    .unwrap();
                let (vector, record) = if gets_spann {
                    (SegmentType::Spann, SegmentType::BlockfileRecord)
                } else {
                    (SegmentType::HnswLocalPersisted, SegmentType::Sqlite)
                };
                assert_eq!(
                    segments.vector_segment.r#type, vector,
                    "{} spann={spann}",
                    collection.name
                );
                assert_eq!(
                    segments.record_segment.r#type, record,
                    "{} spann={spann}",
                    collection.name
                );
                assert_eq!(segments.metadata_segment.r#type, SegmentType::Sqlite);
                let schema = segments.collection.schema.unwrap();
                assert_eq!(schema.get_internal_spann_config().is_some(), gets_spann);
                assert_eq!(schema.get_internal_hnsw_config().is_some(), !gets_spann);
            }
        }
    }

    // The ids of the k nearest of a query among the records, by squared L2 distance.
    fn exact_nearest(records: &[(String, Vec<f32>)], query: &[f32], k: usize) -> Vec<String> {
        let mut by_distance = records
            .iter()
            .map(|(id, vector)| {
                let distance: f32 = vector
                    .iter()
                    .zip(query)
                    .map(|(a, b)| (a - b) * (a - b))
                    .sum();
                (distance, id.clone())
            })
            .collect::<Vec<_>>();
        by_distance.sort_by(|a, b| a.0.total_cmp(&b.0));
        by_distance.into_iter().take(k).map(|(_, id)| id).collect()
    }

    async fn query_ids(
        frontend: &mut ServiceBasedFrontend,
        collection_id: CollectionUuid,
        query: Vec<f32>,
        k: u32,
    ) -> Vec<String> {
        frontend
            .query(
                QueryRequest::try_new(
                    TENANT.to_string(),
                    DATABASE.to_string(),
                    collection_id,
                    None,
                    None,
                    vec![query],
                    k,
                    chroma_types::IncludeList::default_query(),
                )
                .unwrap(),
            )
            .await
            .unwrap()
            .ids
            .remove(0)
    }

    // A SPANN collection on a single node reads back what is written to it, by id and by KNN, after deletes and after
    // a restart.
    #[tokio::test]
    async fn a_spann_collection_reads_back_its_records() {
        let root = tempfile::tempdir().unwrap();
        let mut records = (0..300)
            .map(|i| {
                let x = i as f32;
                (
                    format!("r{i}"),
                    vec![
                        (x * 0.37).sin(),
                        (x * 0.11).cos(),
                        (x * 0.05).sin(),
                        x / 300.0,
                    ],
                )
            })
            .collect::<Vec<_>>();
        let queries = [0usize, 77, 150, 299]
            .iter()
            .map(|&i| records[i].1.iter().map(|v| v + 0.01).collect::<Vec<f32>>())
            .collect::<Vec<_>>();
        let mut frontend = frontend_with_spann(root.path(), true).await;
        let collection = frontend
            .create_collection(
                CreateCollectionRequest::try_new(
                    TENANT.to_string(),
                    DatabaseName::new(DATABASE).unwrap(),
                    "spann-records".to_string(),
                    None,
                    None,
                    Some(Schema::new_default(KnnIndex::Spann)),
                    false,
                )
                .unwrap(),
            )
            .await
            .unwrap();
        let collection_id = collection.collection_id;
        for chunk in records.chunks(100) {
            frontend
                .add(
                    AddCollectionRecordsRequest::try_new(
                        TENANT.to_string(),
                        DATABASE.to_string(),
                        collection_id,
                        chunk.iter().map(|(id, _)| id.clone()).collect(),
                        chunk.iter().map(|(_, vector)| vector.clone()).collect(),
                        None,
                        None,
                        None,
                    )
                    .unwrap(),
                )
                .await
                .unwrap();
        }
        // The deletes below stay in the log: the reads take them from there, before and after the restart.
        flush_spann(&frontend, collection_id).await;
        let segments = frontend
            .sysdb_client
            .get_collection_with_segments(None, collection_id)
            .await
            .unwrap();
        assert_eq!(segments.vector_segment.r#type, SegmentType::Spann);
        assert!(!segments.vector_segment.file_path.is_empty());
        assert!(!segments.record_segment.file_path.is_empty());
        for query in &queries {
            assert_eq!(
                query_ids(&mut frontend, collection_id, query.clone(), 5).await,
                exact_nearest(&records, query, 5)
            );
        }
        let got = frontend
            .get(
                GetRequest::try_new(
                    TENANT.to_string(),
                    DATABASE.to_string(),
                    collection_id,
                    Some(vec!["r7".to_string(), "r250".to_string()]),
                    None,
                    None,
                    0,
                    chroma_types::IncludeList(vec![chroma_types::Include::Embedding]),
                )
                .unwrap(),
            )
            .await
            .unwrap();
        let mut got = got
            .ids
            .into_iter()
            .zip(got.embeddings.unwrap())
            .collect::<Vec<_>>();
        got.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(
            got,
            vec![
                ("r250".to_string(), records[250].1.clone()),
                ("r7".to_string(), records[7].1.clone()),
            ]
        );

        frontend
            .delete(
                DeleteCollectionRecordsRequest::try_new(
                    TENANT.to_string(),
                    DATABASE.to_string(),
                    collection_id,
                    Some((0..10).map(|i| format!("r{i}")).collect()),
                    None,
                    None,
                )
                .unwrap(),
                String::new(),
            )
            .await
            .unwrap();
        records.drain(0..10);
        let count = |frontend: &mut ServiceBasedFrontend| {
            let mut frontend = frontend.clone();
            async move {
                frontend
                    .count(
                        CountRequest::try_new(
                            TENANT.to_string(),
                            DATABASE.to_string(),
                            collection_id,
                            chroma_types::plan::ReadLevel::default(),
                        )
                        .unwrap(),
                    )
                    .await
                    .unwrap()
            }
        };
        assert_eq!(count(&mut frontend).await, 290);
        for query in &queries {
            assert_eq!(
                query_ids(&mut frontend, collection_id, query.clone(), 5).await,
                exact_nearest(&records, query, 5)
            );
        }
        drop(frontend);

        let mut reopened = frontend_with_spann(root.path(), true).await;
        assert_eq!(count(&mut reopened).await, 290);
        for query in &queries {
            assert_eq!(
                query_ids(&mut reopened, collection_id, query.clone(), 5).await,
                exact_nearest(&records, query, 5)
            );
        }
    }

    // A cache of collections in memory keeps the segments of a collection for a while, with the files of an older
    // flush; a query right after a write still reads the files of the last flush.
    #[tokio::test]
    async fn a_spann_query_reads_the_last_flush_through_the_cache() {
        let root = tempfile::tempdir().unwrap();
        let registry = Registry::new();
        let system = System::new();
        let mut config = FrontendConfig::sqlite_in_memory();
        config.sqlitedb.as_mut().unwrap().url =
            Some(root.path().join("chroma.sqlite3").to_str().unwrap().into());
        config.segment_manager.as_mut().unwrap().persist_path =
            Some(root.path().to_str().unwrap().into());
        config.executor = crate::executor::config::ExecutorConfig::Local(
            crate::executor::config::LocalExecutorConfig {
                spann: true,
                ..Default::default()
            },
        );
        config.collections_with_segments_provider.cache =
            chroma_cache::CacheConfig::Memory(chroma_cache::FoyerCacheConfig {
                capacity: 100,
                ..Default::default()
            });
        config.local_compaction_manager = no_timer_flush();
        let records = (0..200)
            .map(|i| {
                let x = i as f32;
                (format!("r{i}"), vec![x, (x * 0.3).sin(), (x * 0.7).cos()])
            })
            .collect::<Vec<_>>();
        let mut frontend = ServiceBasedFrontend::try_from_config(&(config, system), &registry)
            .await
            .unwrap();
        let collection_id = frontend
            .create_collection(
                CreateCollectionRequest::try_new(
                    TENANT.to_string(),
                    DatabaseName::new(DATABASE).unwrap(),
                    "spann-cache".to_string(),
                    None,
                    None,
                    Some(Schema::new_default(KnnIndex::Spann)),
                    false,
                )
                .unwrap(),
            )
            .await
            .unwrap()
            .collection_id;
        for (round, chunk) in records.chunks(100).enumerate() {
            frontend
                .add(
                    AddCollectionRecordsRequest::try_new(
                        TENANT.to_string(),
                        DATABASE.to_string(),
                        collection_id,
                        chunk.iter().map(|(id, _)| id.clone()).collect(),
                        chunk.iter().map(|(_, vector)| vector.clone()).collect(),
                        None,
                        None,
                        None,
                    )
                    .unwrap(),
                )
                .await
                .unwrap();
            flush_spann(&frontend, collection_id).await;
            // Each query reads the records of every add so far.
            let written = &records[..100 * (round + 1)];
            let query = written.last().unwrap().1.clone();
            assert_eq!(
                query_ids(&mut frontend, collection_id, query.clone(), 3).await,
                exact_nearest(written, &query, 3),
                "after add {round}"
            );
        }
    }

    #[tokio::test]
    async fn database_deletion_leaves_unrelated_cleanup_to_background() {
        let registry = Registry::new();
        let system = System::new();
        let mut frontend = ServiceBasedFrontend::try_from_config(
            &(FrontendConfig::sqlite_in_memory(), system),
            &registry,
        )
        .await
        .unwrap();
        let db = registry.get::<SqliteDb>().unwrap();
        create_collection_for(&mut frontend, TENANT, DATABASE, "bounded_cleanup").await;
        let unrelated = Uuid::new_v4().to_string();
        sqlx::query("INSERT INTO index_cleanup (segment_id) VALUES (?)")
            .bind(&unrelated)
            .execute(db.get_conn())
            .await
            .unwrap();
        frontend
            .delete_database(
                DeleteDatabaseRequest::try_new(TENANT.into(), DATABASE.into()).unwrap(),
            )
            .await
            .unwrap();
        let pending: Vec<String> = sqlx::query_scalar("SELECT segment_id FROM index_cleanup")
            .fetch_all(db.get_conn())
            .await
            .unwrap();
        assert_eq!(pending, vec![unrelated]);
        frontend.executor.cleanup_deleted_indexes().await.unwrap();
        let pending: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM index_cleanup")
            .fetch_one(db.get_conn())
            .await
            .unwrap();
        assert_eq!(pending, 0);
    }

    // A conditional get of the record "c" with its metadata.
    async fn conditional_get_of_c(
        frontend: &mut ServiceBasedFrontend,
        collection_id: CollectionUuid,
    ) -> GetResponse {
        let request = GetRequest::try_new(
            TENANT.to_string(),
            DATABASE.to_string(),
            collection_id,
            Some(vec!["c".to_string()]),
            None,
            None,
            0,
            chroma_types::IncludeList(vec![chroma_types::Include::Metadata]),
        )
        .unwrap()
        .with_occ_read_token_generation();
        frontend.get(request).await.unwrap()
    }

    // The record "c" with n = 0.
    async fn add_c(frontend: &mut ServiceBasedFrontend, collection_id: CollectionUuid) {
        frontend
            .add(
                AddCollectionRecordsRequest::try_new(
                    TENANT.to_string(),
                    DATABASE.to_string(),
                    collection_id,
                    vec!["c".to_string()],
                    vec![vec![1.0, 2.0]],
                    None,
                    None,
                    Some(vec![Some(chroma_types::Metadata::from([(
                        "n".to_string(),
                        MetadataValue::Int(0),
                    )]))]),
                )
                .unwrap(),
            )
            .await
            .unwrap();
    }

    // In the log, a commit of n = 1 on the record "c" that the segments have not applied, as between push_logs and its
    // backfill.
    async fn commit_of_c_not_applied(db: &SqliteDb) {
        sqlx::query(
            "INSERT INTO embeddings_queue (operation, topic, id, vector, encoding, metadata) \
             SELECT 1, topic, id, vector, encoding, '{\"n\": 1}' FROM embeddings_queue WHERE id = 'c'",
        )
        .execute(db.get_conn())
        .await
        .unwrap();
    }

    // A commit at the token of a read, which read the record "c" and adds the record "d": whether it was refused, and how.
    async fn commit_after_reading_c(
        frontend: &mut ServiceBasedFrontend,
        collection_id: CollectionUuid,
        token: u64,
    ) -> Result<(), String> {
        frontend
            .conditional_commit(
                ConditionalCommitRequest {
                    buffered_writes: vec![ConditionalBufferedWrite::Add(
                        AddCollectionRecordsRequest::try_new(
                            TENANT.to_string(),
                            DATABASE.to_string(),
                            collection_id,
                            vec!["d".to_string()],
                            vec![vec![1.0, 2.0]],
                            None,
                            None,
                            None,
                        )
                        .unwrap(),
                    )],
                    observed_log_offset: Some(token as i64),
                    read_ids: vec!["c".to_string()],
                },
                String::new(),
            )
            .await
            .map(|_| ())
            .map_err(|err| err.to_string())
    }

    // A conditional read sees every record before its token, or a commit at that token conflicts with the records it
    // missed: as the log service of distributed Chroma (the lost update of the oracle of 01/11).
    async fn a_commit_not_applied_is_seen_or_conflicts(
        frontend: &mut ServiceBasedFrontend,
        db: &SqliteDb,
        collection_id: CollectionUuid,
    ) {
        add_c(frontend, collection_id).await;
        conditional_get_of_c(frontend, collection_id).await;
        commit_of_c_not_applied(db).await;
        let read = conditional_get_of_c(frontend, collection_id).await;
        let seen = read.metadatas.unwrap()[0].as_ref().unwrap()["n"].clone();
        let token = read.occ_read_token.unwrap().log_upper_bound_offset();
        let commit = commit_after_reading_c(frontend, collection_id, token).await;
        assert!(
            seen == MetadataValue::Int(1)
                || commit
                    .as_ref()
                    .is_err_and(|err| err.contains("conditional write conflict")),
            "the read saw n = {seen:?} at token {token} and its commit gave {commit:?}"
        );
    }

    // Only a conditional read, whose plan has a position of the log, takes the position that it read from a snapshot of
    // SQLite. The plan of a get outside a transaction has none on the single node, and that get goes straight to SQLite.
    async fn only_a_conditional_read_takes_the_position_that_it_read(spann: bool) {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_spann(root.path(), spann).await;
        let collection_id = if spann {
            spann_tail_tests::empty_spann_collection(&mut frontend, "position").await
        } else {
            create_collection_for(&mut frontend, TENANT, DATABASE, "position")
                .await
                .collection_id
        };
        add_c(&mut frontend, collection_id).await;
        assert!(!frontend.scouts_every_read());
        let plain_plan =
            ServiceBasedFrontend::get_read_plan(false, OccReadMode::None, None).unwrap();
        assert_eq!(plain_plan.log_upper_bound_offset, 0);
        let collection_and_segments =
            ServiceBasedFrontend::get_collection_with_segments_for_tenant(
                &mut frontend.collections_with_segments_provider,
                Some(DatabaseName::new(DATABASE).unwrap()),
                collection_id,
                TENANT,
            )
            .await
            .unwrap();
        let get = |log_upper_bound_offset| Get {
            scan: Scan {
                collection_and_segments: collection_and_segments.clone(),
                shard_index: 0,
                num_shards: 1,
                log_upper_bound_offset,
            },
            filter: Filter {
                query_ids: Some(vec!["c".to_string()]),
                where_clause: None,
            },
            limit: Limit {
                offset: 0,
                limit: None,
            },
            proj: Projection {
                document: false,
                embedding: false,
                metadata: true,
            },
        };
        let mut executor = frontend.executor.clone();
        let plain = Box::pin(
            executor.get(get(plain_plan.log_upper_bound_offset), |_| async {
                unreachable!()
            }),
        )
        .await
        .unwrap();
        assert_eq!(plain.result.records.len(), 1);
        assert_eq!(plain.applied_log_offset, None);
        let conditional = Box::pin(executor.get(get(1), |_| async { unreachable!() }))
            .await
            .unwrap();
        assert_eq!(conditional.result.records.len(), 1);
        assert!(conditional.applied_log_offset.is_some());
    }

    #[tokio::test]
    async fn only_a_conditional_read_of_hnsw_takes_the_position_that_it_read() {
        only_a_conditional_read_takes_the_position_that_it_read(false).await;
    }

    #[test]
    fn only_a_conditional_read_of_spann_takes_the_position_that_it_read() {
        on_a_large_stack(TestRuntime::CurrentThread, || {
            only_a_conditional_read_takes_the_position_that_it_read(true)
        })
    }

    // Only a conditional read asks the log to keep the records of a collection.
    #[tokio::test]
    async fn only_a_conditional_read_asks_the_log_to_keep_the_records() {
        let registry = Registry::new();
        let system = System::new();
        let mut frontend = ServiceBasedFrontend::try_from_config(
            &(FrontendConfig::sqlite_in_memory(), system),
            &registry,
        )
        .await
        .unwrap();
        let collection_id = create_collection_for(&mut frontend, TENANT, DATABASE, "in_use")
            .await
            .collection_id;
        add_c(&mut frontend, collection_id).await;
        let in_use = |frontend: &ServiceBasedFrontend| match &frontend.log_client {
            Log::Sqlite(log) => log.used_by_conditional_transactions(collection_id),
            _ => panic!("not the log of the single node"),
        };
        let plain_get = GetRequest::try_new(
            TENANT.to_string(),
            DATABASE.to_string(),
            collection_id,
            Some(vec!["c".to_string()]),
            None,
            None,
            0,
            chroma_types::IncludeList(vec![chroma_types::Include::Metadata]),
        )
        .unwrap();
        frontend.get(plain_get.clone()).await.unwrap();
        assert!(!in_use(&frontend));
        // Once the index has replayed the log, a plain read does not look at it.
        let db = registry.get::<SqliteDb>().unwrap();
        for (from, to) in [
            ("embeddings_queue", "hidden_embeddings_queue"),
            ("hidden_embeddings_queue", "embeddings_queue"),
        ] {
            let read = frontend.get(plain_get.clone()).await;
            sqlx::query(&format!("ALTER TABLE {from} RENAME TO {to}"))
                .execute(db.get_conn())
                .await
                .unwrap();
            assert!(read.is_ok(), "{:?}", read.err());
        }
        frontend.get(plain_get.clone()).await.unwrap();
        conditional_get_of_c(&mut frontend, collection_id).await;
        assert!(in_use(&frontend));
    }

    // The log of a collection in use follows the configuration: with no cutoff and an interval of 1 s, the purge of the
    // timer removes what a flush applied, instead of keeping it for 12 hours until a purge in 2.
    #[test]
    fn the_purge_of_a_conditional_collection_follows_the_configuration() {
        on_a_large_stack(TestRuntime::FourWorkers, || async {
            let root = tempfile::tempdir().unwrap();
            let registry = Registry::new();
            let system = System::new();
            let mut config = FrontendConfig::sqlite_in_memory();
            config.sqlitedb.as_mut().unwrap().url =
                Some(root.path().join("chroma.sqlite3").to_str().unwrap().into());
            config.segment_manager.as_mut().unwrap().persist_path =
                Some(root.path().to_str().unwrap().into());
            config.executor = crate::executor::config::ExecutorConfig::Local(
                crate::executor::config::LocalExecutorConfig {
                    spann: true,
                    ..Default::default()
                },
            );
            config.local_compaction_manager = chroma_log::LocalCompactionManagerConfig {
                compaction_interval_sec: 1,
                min_compaction_size: 1,
                purge_interval_sec: 1,
                ..Default::default()
            };
            config.log =
                chroma_log::config::LogConfig::Sqlite(chroma_log::config::SqliteLogConfig {
                    purge_cutoff_time_seconds: 0,
                    ..Default::default()
                });
            let mut frontend = ServiceBasedFrontend::try_from_config(&(config, system), &registry)
                .await
                .unwrap();
            let db = registry.get::<SqliteDb>().unwrap();
            let collection_id =
                spann_tail_tests::empty_spann_collection(&mut frontend, "in_use").await;
            add_c(&mut frontend, collection_id).await;
            conditional_get_of_c(&mut frontend, collection_id).await;
            let mut written = 1;
            let mut rows = 1;
            for _ in 0..300 {
                frontend
                    .add(
                        AddCollectionRecordsRequest::try_new(
                            TENANT.to_string(),
                            DATABASE.to_string(),
                            collection_id,
                            vec![format!("x{written}")],
                            vec![vec![1.0, 2.0]],
                            None,
                            None,
                            None,
                        )
                        .unwrap(),
                    )
                    .await
                    .unwrap();
                written += 1;
                rows = sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM embeddings_queue")
                    .fetch_one(db.get_conn())
                    .await
                    .unwrap();
                if rows < written {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
            assert!(rows < written, "{rows} records of {written} in the log");
        })
    }

    #[tokio::test]
    async fn a_conditional_read_sees_the_log_before_its_token_or_its_commit_conflicts() {
        let registry = Registry::new();
        let system = System::new();
        let mut config = FrontendConfig::sqlite_in_memory();
        config.enable_transactions = true;
        config.enable_log_scouting = true;
        let mut frontend = ServiceBasedFrontend::try_from_config(&(config, system), &registry)
            .await
            .unwrap();
        let db = registry.get::<SqliteDb>().unwrap();
        let collection_id = create_collection_for(&mut frontend, TENANT, DATABASE, "lost_update")
            .await
            .collection_id;
        a_commit_not_applied_is_seen_or_conflicts(&mut frontend, &db, collection_id).await;
    }

    #[test]
    fn a_conditional_read_of_spann_sees_the_log_before_its_token_or_its_commit_conflicts() {
        on_a_large_stack(TestRuntime::CurrentThread, || async {
            let root = tempfile::tempdir().unwrap();
            let registry = Registry::new();
            let mut frontend = frontend_with_spann_registry(root.path(), true, &registry).await;
            let db = registry.get::<SqliteDb>().unwrap();
            let collection_id =
                spann_tail_tests::empty_spann_collection(&mut frontend, "lost_update").await;
            a_commit_not_applied_is_seen_or_conflicts(&mut frontend, &db, collection_id).await;
        })
    }

    // A conditional read whose own get applies the log takes a token past what it applied, so that its commit does not
    // conflict with the records it read: as log_upper_bound_offset in distributed Chroma, the token of a read is the
    // position it read at (the false conflicts of the oracle of 01/11). A new frontend on the data replays the log in its
    // first get, which applies the row inserted by hand after the first frontend stopped.
    async fn a_read_that_applies_the_log_commits_without_a_conflict(spann: bool) {
        let root = tempfile::tempdir().unwrap();
        let collection_id = {
            let mut frontend = frontend_with_spann(root.path(), spann).await;
            let collection_id = if spann {
                spann_tail_tests::empty_spann_collection(&mut frontend, "own_backfill").await
            } else {
                create_collection_for(&mut frontend, TENANT, DATABASE, "own_backfill")
                    .await
                    .collection_id
            };
            add_c(&mut frontend, collection_id).await;
            collection_id
        };
        let registry = Registry::new();
        let mut frontend = frontend_with_spann_registry(root.path(), spann, &registry).await;
        commit_of_c_not_applied(&registry.get::<SqliteDb>().unwrap()).await;
        let read = conditional_get_of_c(&mut frontend, collection_id).await;
        assert_eq!(
            read.metadatas.unwrap()[0].as_ref().unwrap()["n"],
            MetadataValue::Int(1)
        );
        let token = read.occ_read_token.unwrap().log_upper_bound_offset();
        let commit = commit_after_reading_c(&mut frontend, collection_id, token).await;
        assert!(
            commit.is_ok(),
            "the read saw n = 1 at token {token} and its commit gave {commit:?}"
        );
    }

    #[tokio::test]
    async fn a_conditional_read_that_applies_the_log_commits_without_a_conflict() {
        a_read_that_applies_the_log_commits_without_a_conflict(false).await;
    }

    #[test]
    fn a_conditional_read_of_spann_that_applies_the_log_commits_without_a_conflict() {
        on_a_large_stack(TestRuntime::CurrentThread, || {
            a_read_that_applies_the_log_commits_without_a_conflict(true)
        })
    }

    // As Chroma Cloud: a commit answers the position of its first record, here the token of its read, and the next read
    // goes on after its records.
    #[tokio::test]
    async fn a_conditional_commit_answers_the_position_of_its_first_record() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_spann(root.path(), false).await;
        let collection_id = create_collection_for(&mut frontend, TENANT, DATABASE, "first_record")
            .await
            .collection_id;
        add_c(&mut frontend, collection_id).await;
        let token = conditional_get_of_c(&mut frontend, collection_id)
            .await
            .occ_read_token
            .unwrap()
            .log_upper_bound_offset();
        let committed = frontend
            .conditional_commit(
                ConditionalCommitRequest {
                    buffered_writes: vec![ConditionalBufferedWrite::Add(
                        AddCollectionRecordsRequest::try_new(
                            TENANT.to_string(),
                            DATABASE.to_string(),
                            collection_id,
                            vec!["d".to_string(), "e".to_string()],
                            vec![vec![1.0, 2.0], vec![3.0, 4.0]],
                            None,
                            None,
                            None,
                        )
                        .unwrap(),
                    )],
                    observed_log_offset: Some(token as i64),
                    read_ids: vec!["c".to_string()],
                },
                String::new(),
            )
            .await
            .unwrap();
        assert_eq!(committed.record_count, 2);
        assert_eq!(committed.first_inserted_record_offset, Some(token as i64));
        let next = conditional_get_of_c(&mut frontend, collection_id)
            .await
            .occ_read_token
            .unwrap()
            .log_upper_bound_offset();
        assert_eq!(next, token + 2);
    }

    // A commit that the log can no longer check is stale, as a read at its token: the clients start it again on that name.
    #[tokio::test]
    async fn a_conditional_commit_below_the_readable_log_is_stale() {
        let root = tempfile::tempdir().unwrap();
        let registry = Registry::new();
        let mut frontend = frontend_with_spann_registry(root.path(), false, &registry).await;
        let collection_id = create_collection_for(&mut frontend, TENANT, DATABASE, "stale_commit")
            .await
            .collection_id;
        add_c(&mut frontend, collection_id).await;
        // The first use of the collection, past its first record: as after a restart.
        sqlx::query(
            "INSERT OR REPLACE INTO max_seq_id (segment_id, seq_id) \
             SELECT id, 1 FROM segments WHERE collection = ?",
        )
        .bind(collection_id.0.to_string())
        .execute(registry.get::<SqliteDb>().unwrap().get_conn())
        .await
        .unwrap();
        let err = frontend
            .conditional_commit(
                ConditionalCommitRequest {
                    buffered_writes: vec![ConditionalBufferedWrite::Add(
                        AddCollectionRecordsRequest::try_new(
                            TENANT.to_string(),
                            DATABASE.to_string(),
                            collection_id,
                            vec!["d".to_string()],
                            vec![vec![1.0, 2.0]],
                            None,
                            None,
                            None,
                        )
                        .unwrap(),
                    )],
                    observed_log_offset: Some(0),
                    read_ids: vec!["c".to_string()],
                },
                String::new(),
            )
            .await
            .unwrap_err();
        assert_eq!(err.code(), chroma_error::ErrorCodes::FailedPrecondition);
        assert!(
            chroma_error::source_chain_contains(&err, |source| source.is::<StaleReadError>()),
            "{err}"
        );
        assert!(
            err.to_string().contains("readable log lower bound"),
            "{err}"
        );
    }

    // A conditional read of the record "c", or of a filter on n when `ids` is off, at a token.
    async fn read_at_token(
        frontend: &mut ServiceBasedFrontend,
        collection_id: CollectionUuid,
        token: u64,
        ids: bool,
    ) -> Result<GetResponse, QueryError> {
        let request = GetRequest::try_new(
            TENANT.to_string(),
            DATABASE.to_string(),
            collection_id,
            ids.then(|| vec!["c".to_string()]),
            (!ids).then(|| {
                chroma_types::Where::Metadata(chroma_types::MetadataExpression {
                    key: "n".to_string(),
                    comparison: chroma_types::MetadataComparison::Primitive(
                        chroma_types::PrimitiveOperator::GreaterThanOrEqual,
                        MetadataValue::Int(0),
                    ),
                })
            }),
            None,
            0,
            chroma_types::IncludeList(vec![chroma_types::Include::Metadata]),
        )
        .unwrap()
        .with_occ_read_token(OccReadToken::try_new(token).unwrap());
        frontend.get(request).await
    }

    // A record written with the frontend, with n given when there is one.
    async fn write_record(
        frontend: &mut ServiceBasedFrontend,
        collection_id: CollectionUuid,
        id: &str,
        n: Option<i64>,
    ) {
        frontend
            .upsert(
                chroma_types::UpsertCollectionRecordsRequest::try_new(
                    TENANT.to_string(),
                    DATABASE.to_string(),
                    collection_id,
                    vec![id.to_string()],
                    vec![vec![1.0, 2.0]],
                    None,
                    None,
                    Some(vec![n.map(|n| {
                        chroma_types::UpdateMetadata::from([(
                            "n".to_string(),
                            chroma_types::UpdateMetadataValue::Int(n),
                        )])
                    })]),
                )
                .unwrap(),
            )
            .await
            .unwrap();
    }

    fn assert_stale(read: Result<GetResponse, QueryError>) {
        assert!(
            matches!(
                read,
                Err(QueryError::StaleRead(StaleReadError::VersionPurged { .. }))
            ),
            "{read:?}"
        );
        // The clients start a transaction again on the name of the error, which goes by its chain of sources.
        assert!(chroma_error::source_chain_contains(
            &read.unwrap_err(),
            |source| source.is::<StaleReadError>()
        ));
    }

    // A later read of a transaction: the records it reads as they were at the token, or stale when one changed after it.
    async fn a_later_read_answers_the_state_at_its_token_or_is_stale(spann: bool) {
        let root = tempfile::tempdir().unwrap();
        let registry = Registry::new();
        let mut frontend = frontend_with_spann_registry(root.path(), spann, &registry).await;
        let collection_id = if spann {
            spann_tail_tests::empty_spann_collection(&mut frontend, "later_read").await
        } else {
            create_collection_for(&mut frontend, TENANT, DATABASE, "later_read")
                .await
                .collection_id
        };
        add_c(&mut frontend, collection_id).await;
        let token = conditional_get_of_c(&mut frontend, collection_id)
            .await
            .occ_read_token
            .unwrap()
            .log_upper_bound_offset();
        // Nothing changed: both reads stand.
        for ids in [true, false] {
            let read = read_at_token(&mut frontend, collection_id, token, ids)
                .await
                .unwrap();
            assert_eq!(read.ids, vec!["c".to_string()]);
        }
        // A record without n changes neither: it is not read.
        write_record(&mut frontend, collection_id, "other", None).await;
        for ids in [true, false] {
            let read = read_at_token(&mut frontend, collection_id, token, ids)
                .await
                .unwrap();
            assert_eq!(read.ids, vec!["c".to_string()]);
        }
        // A token past what the segments applied cannot be read.
        assert_stale(read_at_token(&mut frontend, collection_id, token + 100, true).await);
        // A record that the filter finds now was written after the token: only the read of the filter is stale.
        write_record(&mut frontend, collection_id, "new", Some(1)).await;
        assert_stale(read_at_token(&mut frontend, collection_id, token, false).await);
        read_at_token(&mut frontend, collection_id, token, true)
            .await
            .unwrap();
        // The record read changed after the token: both are stale, and a new read goes on from a new token.
        write_record(&mut frontend, collection_id, "c", Some(5)).await;
        assert_stale(read_at_token(&mut frontend, collection_id, token, true).await);
        assert_stale(read_at_token(&mut frontend, collection_id, token, false).await);
        let next = conditional_get_of_c(&mut frontend, collection_id).await;
        assert_eq!(
            next.metadatas.unwrap()[0].as_ref().unwrap()["n"],
            MetadataValue::Int(5)
        );
        let token = next.occ_read_token.unwrap().log_upper_bound_offset();
        read_at_token(&mut frontend, collection_id, token, true)
            .await
            .unwrap();
        // A commit in the log that the segments have not applied changes nothing the read sees.
        commit_of_c_not_applied(&registry.get::<SqliteDb>().unwrap()).await;
        let read = read_at_token(&mut frontend, collection_id, token, true)
            .await
            .unwrap();
        assert_eq!(
            read.metadatas.unwrap()[0].as_ref().unwrap()["n"],
            MetadataValue::Int(5)
        );
        // The record read went after the token: the read finds nothing, and is stale.
        frontend
            .delete(
                DeleteCollectionRecordsRequest::try_new(
                    TENANT.to_string(),
                    DATABASE.to_string(),
                    collection_id,
                    Some(vec!["c".to_string()]),
                    None,
                    None,
                )
                .unwrap(),
                String::new(),
            )
            .await
            .unwrap();
        assert_stale(read_at_token(&mut frontend, collection_id, token, true).await);
    }

    #[tokio::test]
    async fn a_later_conditional_read_answers_the_state_at_its_token_or_is_stale() {
        a_later_read_answers_the_state_at_its_token_or_is_stale(false).await;
    }

    #[test]
    fn a_later_conditional_read_of_spann_answers_the_state_at_its_token_or_is_stale() {
        on_a_large_stack(TestRuntime::CurrentThread, || {
            a_later_read_answers_the_state_at_its_token_or_is_stale(true)
        })
    }

    // As distributed Chroma, a read at a token that the position of the collection has passed is too old.
    #[tokio::test]
    async fn a_later_conditional_read_past_the_position_of_the_collection_is_too_old() {
        let root = tempfile::tempdir().unwrap();
        let registry = Registry::new();
        let mut frontend = frontend_with_spann_registry(root.path(), false, &registry).await;
        let collection_id = create_collection_for(&mut frontend, TENANT, DATABASE, "too_old")
            .await
            .collection_id;
        add_c(&mut frontend, collection_id).await;
        let token = conditional_get_of_c(&mut frontend, collection_id)
            .await
            .occ_read_token
            .unwrap()
            .log_upper_bound_offset();
        read_at_token(&mut frontend, collection_id, token, true)
            .await
            .unwrap();
        sqlx::query(
            "INSERT OR REPLACE INTO max_seq_id (segment_id, seq_id) \
             SELECT id, ? FROM segments WHERE collection = ?",
        )
        .bind(token as i64)
        .bind(collection_id.0.to_string())
        .execute(registry.get::<SqliteDb>().unwrap().get_conn())
        .await
        .unwrap();
        let read = read_at_token(&mut frontend, collection_id, token, true).await;
        assert!(
            matches!(
                read,
                Err(QueryError::StaleRead(StaleReadError::VersionTooOld { .. }))
            ),
            "{read:?}"
        );
    }

    #[tokio::test]
    async fn committed_deletion_succeeds_when_cleanup_fails() {
        for delete_database in [false, true] {
            let registry = Registry::new();
            let system = System::new();
            let mut frontend = ServiceBasedFrontend::try_from_config(
                &(FrontendConfig::sqlite_in_memory(), system),
                &registry,
            )
            .await
            .unwrap();
            let db = registry.get::<SqliteDb>().unwrap();
            let collection =
                create_collection_for(&mut frontend, TENANT, DATABASE, "cleanup_failure").await;
            // Fail cleanup acknowledgment after catalog deletion has committed.
            sqlx::query("CREATE TRIGGER fail_cleanup BEFORE DELETE ON index_cleanup BEGIN SELECT RAISE(FAIL, 'cleanup failure'); END")
                .execute(db.get_conn()).await.unwrap();
            if delete_database {
                frontend
                    .delete_database(
                        DeleteDatabaseRequest::try_new(TENANT.into(), DATABASE.into()).unwrap(),
                    )
                    .await
                    .unwrap();
            } else {
                frontend
                    .delete_collection(
                        DeleteCollectionRequest::try_new(
                            TENANT.into(),
                            DATABASE.into(),
                            collection.name.clone(),
                        )
                        .unwrap(),
                    )
                    .await
                    .unwrap();
            }
            assert!(frontend
                .sysdb_client
                .get_collections(GetCollectionsOptions {
                    collection_id: Some(collection.collection_id),
                    ..Default::default()
                })
                .await
                .unwrap()
                .is_empty());
            let pending: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM index_cleanup")
                .fetch_one(db.get_conn())
                .await
                .unwrap();
            assert!(pending > 0);
            // A sweep that cannot take the rows out keeps them for the next one.
            assert!(frontend.executor.cleanup_deleted_indexes().await.is_err());
            let still: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM index_cleanup")
                .fetch_one(db.get_conn())
                .await
                .unwrap();
            assert_eq!(still, pending);
            sqlx::query("DROP TRIGGER fail_cleanup")
                .execute(db.get_conn())
                .await
                .unwrap();
            frontend.executor.cleanup_deleted_indexes().await.unwrap();
            let pending: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM index_cleanup")
                .fetch_one(db.get_conn())
                .await
                .unwrap();
            assert_eq!(pending, 0);
        }
    }

    // A frontend with its HNSW indexes in files under `root`, and its SQLite database there too, as `chroma run`.
    async fn persistent_frontend(root: &std::path::Path) -> ServiceBasedFrontend {
        persistent_frontend_with(root, false).await
    }

    // With allow_reset, which count_to_file_async, a function of the tests of distributed Chroma, asks for.
    async fn persistent_frontend_with(
        root: &std::path::Path,
        allow_reset: bool,
    ) -> ServiceBasedFrontend {
        ServiceBasedFrontend::try_from_config(
            &(persistent_config(root, allow_reset), System::new()),
            &Registry::new(),
        )
        .await
        .unwrap()
    }

    fn persistent_config(root: &std::path::Path, allow_reset: bool) -> FrontendConfig {
        let mut config = FrontendConfig::sqlite_in_memory();
        config.allow_reset = allow_reset;
        config.sqlitedb = Some(chroma_sqlite::config::SqliteDBConfig {
            url: Some(root.join("chroma.sqlite3").to_str().unwrap().to_string()),
            ..Default::default()
        });
        if let Some(segment_manager) = config.segment_manager.as_mut() {
            segment_manager.persist_path = Some(root.to_str().unwrap().to_string());
        }
        config
    }

    async fn add_record(frontend: &mut ServiceBasedFrontend, collection: &Collection, id: &str) {
        frontend
            .add(
                AddCollectionRecordsRequest::try_new(
                    TENANT.to_string(),
                    DATABASE.to_string(),
                    collection.collection_id,
                    vec![id.to_string()],
                    vec![vec![1.0, 2.0]],
                    None,
                    None,
                    None,
                )
                .unwrap(),
            )
            .await
            .unwrap();
    }

    async fn count_records(frontend: &mut ServiceBasedFrontend, collection: &Collection) -> u32 {
        frontend
            .count(
                CountRequest::try_new(
                    TENANT.to_string(),
                    DATABASE.to_string(),
                    collection.collection_id,
                    chroma_types::plan::ReadLevel::default(),
                )
                .unwrap(),
            )
            .await
            .unwrap()
    }

    async fn collection_version(
        frontend: &mut ServiceBasedFrontend,
        collection: &Collection,
    ) -> i32 {
        frontend
            .sysdb_client
            .get_collections(GetCollectionsOptions {
                collection_id: Some(collection.collection_id),
                ..Default::default()
            })
            .await
            .unwrap()[0]
            .version
    }

    // As a compaction of distributed Chroma, each apply of records to an HNSW collection is one more version, and a read
    // that applies nothing again leaves it.
    #[tokio::test]
    async fn an_hnsw_collection_has_one_more_version_for_each_apply_of_records() {
        let (mut frontend, collection) = seeded_collection().await;
        assert_eq!(count_records(&mut frontend, &collection).await, 1);
        let applied = collection_version(&mut frontend, &collection).await;
        assert!(applied >= 1, "version {applied} after the first apply");
        assert_eq!(count_records(&mut frontend, &collection).await, 1);
        assert_eq!(
            collection_version(&mut frontend, &collection).await,
            applied
        );
        frontend
            .add(
                AddCollectionRecordsRequest::try_new(
                    TENANT.to_string(),
                    DATABASE.to_string(),
                    collection.collection_id,
                    vec!["id2".to_string()],
                    vec![vec![3.0, 4.0]],
                    None,
                    None,
                    None,
                )
                .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(count_records(&mut frontend, &collection).await, 2);
        assert_eq!(
            collection_version(&mut frontend, &collection).await,
            applied + 1
        );
        // A write of deletes only is one more version too, as a compaction of deletes in distributed Chroma.
        frontend
            .delete(
                DeleteCollectionRecordsRequest::try_new(
                    TENANT.to_string(),
                    DATABASE.to_string(),
                    collection.collection_id,
                    Some(vec!["id2".to_string()]),
                    None,
                    None,
                )
                .unwrap(),
                String::new(),
            )
            .await
            .unwrap();
        assert_eq!(count_records(&mut frontend, &collection).await, 1);
        assert_eq!(
            collection_version(&mut frontend, &collection).await,
            applied + 2
        );
    }

    // The total of record_counter in the output collection of an attached function, once it reaches the one expected.
    async fn wait_for_total_count(
        frontend: &mut ServiceBasedFrontend,
        input: &Collection,
        expected: i64,
    ) -> i64 {
        let mut total = -1;
        for _ in 0..100 {
            total = total_count(frontend, input).await;
            if total == expected {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        total
    }

    // The total_count of the output of the function "counter" of an input collection, -1 without it.
    async fn total_count(frontend: &mut ServiceBasedFrontend, input: &Collection) -> i64 {
        let attached_function = frontend
            .get_attached_function(
                TENANT.to_string(),
                DatabaseName::new(DATABASE).unwrap(),
                input.collection_id.to_string(),
                "counter".to_string(),
            )
            .await
            .unwrap();
        let output = attached_function.output_collection_id.unwrap();
        frontend
            .get(
                GetRequest::try_new(
                    TENANT.to_string(),
                    DATABASE.to_string(),
                    output,
                    Some(vec!["function_output".to_string()]),
                    None,
                    None,
                    0,
                    chroma_types::IncludeList(vec![chroma_types::Include::Metadata]),
                )
                .unwrap(),
            )
            .await
            .unwrap()
            .metadatas
            .and_then(|metadatas| metadatas.into_iter().next().flatten())
            .and_then(|metadata| match metadata.get("total_count") {
                Some(MetadataValue::Int(total)) => Some(*total),
                _ => None,
            })
            .unwrap_or(-1)
    }

    // A synchronous attached function runs on the single node as in distributed Chroma: attached to a collection that
    // has records, it counts them (its backfill); then each write is counted against the records as they were before it,
    // so that adding an id again does not count it twice, and a delete takes it off.
    #[tokio::test]
    async fn record_counter_counts_the_records_of_its_input_collection() {
        let (mut frontend, collection) = seeded_collection().await;
        let add = |ids: &[&str]| {
            AddCollectionRecordsRequest::try_new(
                TENANT.to_string(),
                DATABASE.to_string(),
                collection.collection_id,
                ids.iter().map(|id| id.to_string()).collect(),
                ids.iter().map(|_| vec![1.0, 2.0]).collect(),
                None,
                None,
                None,
            )
            .unwrap()
        };
        frontend.add(add(&["id2", "id3"])).await.unwrap();
        frontend
            .attach_function(
                TENANT.to_string(),
                DatabaseName::new(DATABASE).unwrap(),
                collection.collection_id.to_string(),
                AttachFunctionRequest::try_new(
                    "counter".to_string(),
                    chroma_types::FUNCTION_RECORD_COUNTER_NAME.to_string(),
                    "counts".to_string(),
                    serde_json::json!({}),
                )
                .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(wait_for_total_count(&mut frontend, &collection, 3).await, 3);

        frontend.add(add(&["id4", "id2"])).await.unwrap();
        assert_eq!(wait_for_total_count(&mut frontend, &collection, 4).await, 4);
        frontend
            .delete(
                DeleteCollectionRecordsRequest::try_new(
                    TENANT.to_string(),
                    DATABASE.to_string(),
                    collection.collection_id,
                    Some(vec!["id3".to_string()]),
                    None,
                    None,
                )
                .unwrap(),
                String::new(),
            )
            .await
            .unwrap();
        assert_eq!(wait_for_total_count(&mut frontend, &collection, 3).await, 3);
        // Its completion offset follows the log, so that the next write runs on its own records, not as a backfill.
        let mut completion_offset = 0;
        for _ in 0..100 {
            completion_offset = frontend
                .get_attached_function(
                    TENANT.to_string(),
                    DatabaseName::new(DATABASE).unwrap(),
                    collection.collection_id.to_string(),
                    "counter".to_string(),
                )
                .await
                .unwrap()
                .completion_offset;
            if completion_offset > 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        assert!(
            completion_offset > 0,
            "completion offset {completion_offset}"
        );
    }

    async fn attach_count_to_file(
        frontend: &mut ServiceBasedFrontend,
        collection: &Collection,
        path: &str,
    ) {
        frontend
            .attach_function(
                TENANT.to_string(),
                DatabaseName::new(DATABASE).unwrap(),
                collection.collection_id.to_string(),
                AttachFunctionRequest::try_new(
                    "file_counter".to_string(),
                    chroma_types::FUNCTION_COUNT_TO_FILE_ASYNC_NAME.to_string(),
                    "file_counts".to_string(),
                    serde_json::json!({ "s3_path": path }),
                )
                .unwrap(),
            )
            .await
            .unwrap();
    }

    // The count that count_to_file_async writes to the storage of the single node, once it reaches the one expected.
    async fn wait_for_file_count(file: &std::path::Path, expected: i64) -> Option<i64> {
        let mut count = None;
        for _ in 0..150 {
            count = std::fs::read_to_string(file)
                .ok()
                .and_then(|body| serde_json::from_str::<serde_json::Value>(&body).ok())
                .and_then(|state| state["count"].as_i64());
            if count == Some(expected) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        count
    }

    // An asynchronous function runs on the single node as from the queue of distributed Chroma: attached to a collection
    // that has records, it counts them (its backfill); then the writes after, against the state of the records kept
    // before each apply: first a delete of a record from before the attach, then an id added again once.
    #[tokio::test]
    async fn count_to_file_async_counts_the_records_of_its_input_collection() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = persistent_frontend_with(root.path(), true).await;
        let collection = create_collection_for(&mut frontend, TENANT, DATABASE, "file_input").await;
        add_record(&mut frontend, &collection, "a").await;
        add_record(&mut frontend, &collection, "b").await;
        attach_count_to_file(&mut frontend, &collection, "s3://any-bucket/counts/a.json").await;
        let file = root.path().join("counts/a.json");
        assert_eq!(wait_for_file_count(&file, 2).await, Some(2));
        frontend
            .delete(
                DeleteCollectionRecordsRequest::try_new(
                    TENANT.to_string(),
                    DATABASE.to_string(),
                    collection.collection_id,
                    Some(vec!["b".to_string()]),
                    None,
                    None,
                )
                .unwrap(),
                String::new(),
            )
            .await
            .unwrap();
        assert_eq!(wait_for_file_count(&file, 1).await, Some(1));
        add_record(&mut frontend, &collection, "c").await;
        add_record(&mut frontend, &collection, "a").await;
        assert_eq!(wait_for_file_count(&file, 2).await, Some(2));
        // The state kept before the applies goes once the function has run past it.
        let db = sqlx::SqlitePool::connect(root.path().join("chroma.sqlite3").to_str().unwrap())
            .await
            .unwrap();
        let mut kept = -1;
        for _ in 0..100 {
            kept = sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM attached_function_prior")
                .fetch_one(&db)
                .await
                .unwrap();
            if kept == 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        assert_eq!(kept, 0);
    }

    // With local_compaction_manager: storage, in the format of the storage of distributed Chroma, the attached functions
    // write their files there, not in the data path.
    #[tokio::test]
    async fn count_to_file_async_writes_to_the_storage_of_the_configuration() {
        let root = tempfile::tempdir().unwrap();
        let storage = tempfile::tempdir().unwrap();
        let mut config = persistent_config(root.path(), true);
        config.local_compaction_manager = serde_json::from_value(serde_json::json!({
            "storage": { "local": { "root": storage.path().to_str().unwrap() } }
        }))
        .unwrap();
        let mut frontend =
            ServiceBasedFrontend::try_from_config(&(config, System::new()), &Registry::new())
                .await
                .unwrap();
        let collection =
            create_collection_for(&mut frontend, TENANT, DATABASE, "stored_input").await;
        add_record(&mut frontend, &collection, "a").await;
        attach_count_to_file(&mut frontend, &collection, "s3://any-bucket/counts/a.json").await;
        assert_eq!(
            wait_for_file_count(&storage.path().join("counts/a.json"), 1).await,
            Some(1)
        );
        assert!(!root.path().join("counts").exists());
    }

    // An asynchronous function that keeps failing is dead-lettered after 5 failures, as the consumer of distributed
    // Chroma does: here a path the storage cannot take. Ten writes, each with its window, so that windows wait for the
    // function after its fifth failure.
    #[tokio::test]
    async fn an_asynchronous_function_that_keeps_failing_is_dead_lettered() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = persistent_frontend_with(root.path(), true).await;
        let collection = create_collection_for(&mut frontend, TENANT, DATABASE, "dlq_input").await;
        attach_count_to_file(&mut frontend, &collection, "s3://bucket-without-key/").await;
        for id in 0..10 {
            add_record(&mut frontend, &collection, &format!("r{id}")).await;
        }
        let db = sqlx::SqlitePool::connect(root.path().join("chroma.sqlite3").to_str().unwrap())
            .await
            .unwrap();
        let mut failures = 0;
        for _ in 0..600 {
            failures = sqlx::query_scalar::<_, i32>(
                "SELECT failure_count FROM attached_functions WHERE input_collection_id = $1",
            )
            .bind(collection.collection_id.to_string())
            .fetch_one(&db)
            .await
            .unwrap();
            if failures >= 5 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        assert_eq!(failures, 5);
        // Dead-lettered: no more runs, and no more state kept for it.
        tokio::time::sleep(std::time::Duration::from_secs(3)).await;
        let failures: i32 = sqlx::query_scalar(
            "SELECT failure_count FROM attached_functions WHERE input_collection_id = $1",
        )
        .bind(collection.collection_id.to_string())
        .fetch_one(&db)
        .await
        .unwrap();
        assert_eq!(failures, 5);
        let mut kept = -1;
        for _ in 0..150 {
            kept = sqlx::query_scalar::<_, i64>(
                "SELECT (SELECT COUNT(*) FROM attached_function_prior)                  + (SELECT COUNT(*) FROM attached_function_prior_since)",
            )
            .fetch_one(&db)
            .await
            .unwrap();
            if kept == 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        assert_eq!(kept, 0);
    }

    // An asynchronous function attached to a collection whose log is already purged runs as its backfill, on every
    // current record, as distributed Chroma runs a function behind what its log keeps. The log of an HNSW collection is
    // purged up to the last save of its index, every 1,000 records (sync_threshold): one write of 1,000 records, of
    // which the purge keeps the last, as Chroma 1.5.9 does.
    #[tokio::test]
    async fn an_asynchronous_function_attached_after_the_purge_counts_the_records() {
        let root = tempfile::tempdir().unwrap();
        let mut config = persistent_config(root.path(), true);
        config.local_compaction_manager = chroma_log::LocalCompactionManagerConfig {
            compaction_interval_sec: 1,
            purge_interval_sec: 1,
            ..Default::default()
        };
        config.log = chroma_log::config::LogConfig::Sqlite(chroma_log::config::SqliteLogConfig {
            purge_cutoff_time_seconds: 0,
            ..Default::default()
        });
        let mut frontend =
            ServiceBasedFrontend::try_from_config(&(config, System::new()), &Registry::new())
                .await
                .unwrap();
        let collection =
            create_collection_for(&mut frontend, TENANT, DATABASE, "purged_input").await;
        frontend
            .add(
                AddCollectionRecordsRequest::try_new(
                    TENANT.to_string(),
                    DATABASE.to_string(),
                    collection.collection_id,
                    (0..1_000).map(|id| format!("r{id}")).collect(),
                    vec![vec![1.0, 2.0]; 1_000],
                    None,
                    None,
                    None,
                )
                .unwrap(),
            )
            .await
            .unwrap();
        let db = sqlx::SqlitePool::connect(root.path().join("chroma.sqlite3").to_str().unwrap())
            .await
            .unwrap();
        let mut rows = -1;
        for _ in 0..150 {
            rows = sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM embeddings_queue")
                .fetch_one(&db)
                .await
                .unwrap();
            if rows <= 1 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        assert_eq!(rows, 1);
        attach_count_to_file(
            &mut frontend,
            &collection,
            "s3://any-bucket/counts/purged.json",
        )
        .await;
        assert_eq!(
            wait_for_file_count(&root.path().join("counts/purged.json"), 1_000).await,
            Some(1_000)
        );
    }

    // The windows queued for an asynchronous function before its fifth failure do not run it again once it is
    // dead-lettered. The queue of the collection is held by the window of an attach that waits for a synchronous
    // function not yet ready, as after an attach of record_counter that did not finish (its row, not ready), so that the
    // windows of ten writes wait behind it and run after.
    #[tokio::test]
    async fn the_windows_queued_before_a_dead_letter_do_not_run_the_function() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = persistent_frontend_with(root.path(), true).await;
        let collection = create_collection_for(&mut frontend, TENANT, DATABASE, "held_input").await;
        let db = sqlx::SqlitePool::connect(root.path().join("chroma.sqlite3").to_str().unwrap())
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO attached_functions (id, name, tenant_id, database_id, input_collection_id, \
             output_collection_name, function_id, function_params, is_ready) \
             SELECT $1, 'held_counter', databases.tenant_id, collections.database_id, collections.id, \
             'held_counts', functions.id, '{}', FALSE FROM collections \
             JOIN databases ON databases.id = collections.database_id \
             JOIN functions ON functions.name = 'record_counter' WHERE collections.id = $2",
        )
        .bind(uuid::Uuid::new_v4().to_string())
        .bind(collection.collection_id.to_string())
        .execute(&db)
        .await
        .unwrap();
        attach_count_to_file(&mut frontend, &collection, "s3://bucket-without-key/").await;
        for id in 0..10 {
            add_record(&mut frontend, &collection, &format!("r{id}")).await;
        }
        let failures = || async {
            sqlx::query_scalar::<_, i32>(
                "SELECT failure_count FROM attached_functions WHERE input_collection_id = $1 \
                 AND name = 'file_counter'",
            )
            .bind(collection.collection_id.to_string())
            .fetch_one(&db)
            .await
            .unwrap()
        };
        let mut failed = 0;
        for _ in 0..600 {
            failed = failures().await;
            if failed >= 5 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        assert_eq!(failed, 5);
        tokio::time::sleep(std::time::Duration::from_secs(3)).await;
        assert_eq!(failures().await, 5);
    }

    // The records of the log of a collection.
    async fn log_rows_of(db: &sqlx::SqlitePool, collection: &Collection) -> i64 {
        sqlx::query_scalar("SELECT COUNT(*) FROM embeddings_queue WHERE topic LIKE '%' || $1")
            .bind(collection.collection_id.to_string())
            .fetch_one(db)
            .await
            .unwrap()
    }

    // An attach that did not finish leaves its row with no output collection, at the completion offset 0, as in
    // the_windows_queued_before_a_dead_letter_do_not_run_the_function, and that offset keeps the log of its input whole.
    // After an hour it goes, as CleanupExpiredPartialAttachedFunctions of distributed Chroma removes it: here at the start
    // of the server. The log of its input is purged and its name is free; one left for a minute stays, and so does a
    // function that is ready.
    #[tokio::test]
    async fn an_attach_left_half_way_for_an_hour_goes_and_the_log_of_its_input_is_purged() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = persistent_frontend_with(root.path(), true).await;
        let old = create_collection_for(&mut frontend, TENANT, DATABASE, "held_for_hours").await;
        let young =
            create_collection_for(&mut frontend, TENANT, DATABASE, "held_for_a_minute").await;
        let free =
            create_collection_for(&mut frontend, TENANT, DATABASE, "free_of_functions").await;
        let ready = create_collection_for(&mut frontend, TENANT, DATABASE, "ready_and_old").await;
        let db = sqlx::SqlitePool::connect(root.path().join("chroma.sqlite3").to_str().unwrap())
            .await
            .unwrap();
        for (collection, output, is_ready, age) in [
            (&old, None, false, "-2 hours"),
            (&young, None, false, "-1 minutes"),
            (
                &ready,
                Some("11111111-1111-1111-1111-111111111111"),
                true,
                "-2 hours",
            ),
        ] {
            sqlx::query(
                "INSERT INTO attached_functions (id, name, tenant_id, database_id, input_collection_id, \
                 output_collection_name, output_collection_id, function_id, function_params, is_ready, updated_at) \
                 SELECT $1, 'unfinished_counter', databases.tenant_id, collections.database_id, collections.id, \
                 'unfinished_counts', $2, functions.id, '{}', $3, datetime('now', $4) FROM collections \
                 JOIN databases ON databases.id = collections.database_id \
                 JOIN functions ON functions.name = 'record_counter' WHERE collections.id = $5",
            )
            .bind(uuid::Uuid::new_v4().to_string())
            .bind(output)
            .bind(is_ready)
            .bind(age)
            .bind(collection.collection_id.to_string())
            .execute(&db)
            .await
            .unwrap();
        }
        // 1500 records in one write each: past the threshold of 1000, so that the index saves and the log may go.
        for collection in [&old, &young, &free] {
            frontend
                .add(
                    AddCollectionRecordsRequest::try_new(
                        TENANT.to_string(),
                        DATABASE.to_string(),
                        collection.collection_id,
                        (0..1500).map(|id| format!("r{id}")).collect(),
                        vec![vec![1.0, 2.0]; 1500],
                        None,
                        None,
                        None,
                    )
                    .unwrap(),
                )
                .await
                .unwrap();
        }
        // The purges may come after the write: a limit of 30 s each.
        let mut free_rows = log_rows_of(&db, &free).await;
        for _ in 0..300 {
            if free_rows < 1500 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            free_rows = log_rows_of(&db, &free).await;
        }
        assert!(
            free_rows < 1500,
            "the log of a collection with no function is purged: {free_rows} rows"
        );

        // The start of the server cleans up. The manager of the first start may have done it already: that round has
        // no order with the writes above.
        let mut reopened = persistent_frontend_with(root.path(), true).await;
        let mut old_rows = log_rows_of(&db, &old).await;
        for _ in 0..300 {
            if old_rows <= free_rows {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            old_rows = log_rows_of(&db, &old).await;
        }
        assert!(
            old_rows <= free_rows,
            "the log of its input is purged: {old_rows} rows against {free_rows}"
        );
        let row_of = |collection: &Collection| {
            sqlx::query_as::<_, (String, bool)>(
                "SELECT name, is_deleted FROM attached_functions WHERE input_collection_id = $1",
            )
            .bind(collection.collection_id.to_string())
            .fetch_one(&db)
        };
        let (name, deleted) = row_of(&old).await.unwrap();
        assert!(
            deleted && name.starts_with("_deleted_unfinished_counter_"),
            "{name} {deleted}"
        );
        for collection in [&young, &ready] {
            assert_eq!(
                row_of(collection).await.unwrap(),
                ("unfinished_counter".to_string(), false)
            );
        }
        assert!(
            log_rows_of(&db, &young).await >= 1500,
            "the one left for a minute still holds the log"
        );

        // The name is free: the same function can be attached again.
        reopened
            .attach_function(
                TENANT.to_string(),
                DatabaseName::new(DATABASE).unwrap(),
                old.collection_id.to_string(),
                AttachFunctionRequest::try_new(
                    "unfinished_counter".to_string(),
                    "record_counter".to_string(),
                    "unfinished_counts".to_string(),
                    serde_json::json!({}),
                )
                .unwrap(),
            )
            .await
            .unwrap();
    }

    // An asynchronous function runs after each apply of its input, not only at the round of the timer: here a timer of
    // an hour. The state kept before the applies starts at the first of them, and stays there while the function has
    // not run past it.
    #[tokio::test]
    async fn an_asynchronous_function_runs_after_each_apply() {
        let root = tempfile::tempdir().unwrap();
        let mut config = persistent_config(root.path(), true);
        config.local_compaction_manager.compaction_interval_sec = 3_600;
        let mut frontend =
            ServiceBasedFrontend::try_from_config(&(config, System::new()), &Registry::new())
                .await
                .unwrap();
        let collection =
            create_collection_for(&mut frontend, TENANT, DATABASE, "apply_input").await;
        attach_count_to_file(
            &mut frontend,
            &collection,
            "s3://any-bucket/counts/apply.json",
        )
        .await;
        let db = sqlx::SqlitePool::connect(root.path().join("chroma.sqlite3").to_str().unwrap())
            .await
            .unwrap();
        let since = || async {
            sqlx::query_scalar::<_, i64>("SELECT since FROM attached_function_prior_since")
                .fetch_optional(&db)
                .await
                .unwrap()
        };
        let file = root.path().join("counts/apply.json");
        add_record(&mut frontend, &collection, "a").await;
        assert_eq!(wait_for_file_count(&file, 1).await, Some(1));
        let first = since().await;
        assert!(first.is_some());
        add_record(&mut frontend, &collection, "b").await;
        assert_eq!(wait_for_file_count(&file, 2).await, Some(2));
        assert_eq!(since().await, first);
    }

    // An attach to a collection with no record yet, then writes: they are counted.
    #[tokio::test]
    async fn record_counter_attached_to_an_empty_collection_counts_the_writes_after() {
        let mut frontend = sqlite_frontend().await;
        let collection =
            create_collection_for(&mut frontend, TENANT, DATABASE, "empty_input").await;
        frontend
            .attach_function(
                TENANT.to_string(),
                DatabaseName::new(DATABASE).unwrap(),
                collection.collection_id.to_string(),
                AttachFunctionRequest::try_new(
                    "counter".to_string(),
                    chroma_types::FUNCTION_RECORD_COUNTER_NAME.to_string(),
                    "counts".to_string(),
                    serde_json::json!({}),
                )
                .unwrap(),
            )
            .await
            .unwrap();
        for round in 1..=3 {
            frontend
                .add(
                    AddCollectionRecordsRequest::try_new(
                        TENANT.to_string(),
                        DATABASE.to_string(),
                        collection.collection_id,
                        vec![format!("id{round}")],
                        vec![vec![1.0, 2.0]],
                        None,
                        None,
                        None,
                    )
                    .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                wait_for_total_count(&mut frontend, &collection, round).await,
                round
            );
        }
    }

    // A frontend on a data path whose compaction manager has the timer given.
    async fn frontend_with_timer(
        root: &std::path::Path,
        interval_sec: u64,
    ) -> ServiceBasedFrontend {
        let mut config = persistent_config(root, false);
        config.local_compaction_manager.compaction_interval_sec = interval_sec;
        ServiceBasedFrontend::try_from_config(&(config, System::new()), &Registry::new())
            .await
            .unwrap()
    }

    async fn attach_record_counter(frontend: &mut ServiceBasedFrontend, collection: &Collection) {
        frontend
            .attach_function(
                TENANT.to_string(),
                DatabaseName::new(DATABASE).unwrap(),
                collection.collection_id.to_string(),
                AttachFunctionRequest::try_new(
                    "counter".to_string(),
                    chroma_types::FUNCTION_RECORD_COUNTER_NAME.to_string(),
                    "counts".to_string(),
                    serde_json::json!({}),
                )
                .unwrap(),
            )
            .await
            .unwrap();
    }

    // The window of an attach waits for its function: here the steps of create_attached_function_with_backfill, with
    // two seconds between the records of the attach and its ready, and a timer of an hour, so that only the window of
    // the attach counts the records from before it.
    #[tokio::test]
    async fn the_window_of_an_attach_waits_for_its_function() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_timer(root.path(), 3_600).await;
        let collection =
            create_collection_for(&mut frontend, TENANT, DATABASE, "waiting_input").await;
        add_record(&mut frontend, &collection, "a").await;
        add_record(&mut frontend, &collection, "b").await;
        let (id, created) = frontend
            .sysdb_client
            .create_attached_function(
                "counter".to_string(),
                chroma_types::FUNCTION_RECORD_COUNTER_NAME.to_string(),
                collection.collection_id,
                "counts".to_string(),
                serde_json::json!({}),
                TENANT.to_string(),
                DATABASE.to_string(),
                100,
            )
            .await
            .unwrap();
        assert!(created);
        frontend
            .log_client
            .push_logs(
                TENANT,
                DatabaseName::new(DATABASE).unwrap(),
                collection.collection_id,
                vec![chroma_types::OperationRecord {
                    id: "backfill_id".to_string(),
                    embedding: Some(vec![0.0, 0.0]),
                    encoding: None,
                    metadata: None,
                    document: None,
                    operation: chroma_types::Operation::BackfillFn,
                }],
                None,
                None,
            )
            .await
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        frontend
            .sysdb_client
            .finish_create_attached_function(
                id,
                serde_json::to_string(&Schema::new_default(KnnIndex::Hnsw)).unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(wait_for_total_count(&mut frontend, &collection, 2).await, 2);
    }

    // A synchronous function behind the records applied to its input with no window left for them, as after a kill that
    // lost the queue of its windows, runs as its backfill at the round of the timer. The window is lost here by a write
    // while the function is marked deleted.
    #[tokio::test]
    async fn a_synchronous_function_behind_its_input_catches_up_at_the_timer() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_timer(root.path(), 1).await;
        let collection =
            create_collection_for(&mut frontend, TENANT, DATABASE, "behind_input").await;
        add_record(&mut frontend, &collection, "a").await;
        attach_record_counter(&mut frontend, &collection).await;
        assert_eq!(wait_for_total_count(&mut frontend, &collection, 1).await, 1);
        let db = sqlx::SqlitePool::connect(root.path().join("chroma.sqlite3").to_str().unwrap())
            .await
            .unwrap();
        let deleted = |deleted: bool| {
            sqlx::query(
                "UPDATE attached_functions SET is_deleted = $1 WHERE input_collection_id = $2",
            )
            .bind(deleted)
            .bind(collection.collection_id.to_string())
            .execute(&db)
        };
        deleted(true).await.unwrap();
        add_record(&mut frontend, &collection, "b").await;
        deleted(false).await.unwrap();
        assert_eq!(wait_for_total_count(&mut frontend, &collection, 2).await, 2);
    }

    // The version of a collection in its SQLite database.
    async fn version_of(db: &sqlx::SqlitePool, collection: &Collection) -> i64 {
        sqlx::query_scalar("SELECT version FROM collections WHERE id = $1")
            .bind(collection.collection_id.to_string())
            .fetch_one(db)
            .await
            .unwrap()
    }

    // The version of a collection that has the version given, within ten seconds, or its last.
    async fn wait_for_version(
        db: &sqlx::SqlitePool,
        collection: &Collection,
        expected: i64,
    ) -> i64 {
        let mut version = -1;
        for _ in 0..100 {
            version = version_of(db, collection).await;
            if version == expected {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        version
    }

    // As the register of distributed Chroma flushes the input collection with the output of its synchronous functions,
    // the apply of the records of an attach is one more version of the input only once the output is there: the window
    // waits here for the function, two seconds, with the version as before, and a reader that sees the version reads
    // the whole output at once.
    #[tokio::test]
    async fn the_version_of_an_input_counts_an_apply_after_the_output_of_its_functions() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_timer(root.path(), 3_600).await;
        let collection =
            create_collection_for(&mut frontend, TENANT, DATABASE, "versioned_input").await;
        add_record(&mut frontend, &collection, "a").await;
        add_record(&mut frontend, &collection, "b").await;
        add_record(&mut frontend, &collection, "c").await;
        let db = sqlx::SqlitePool::connect(root.path().join("chroma.sqlite3").to_str().unwrap())
            .await
            .unwrap();
        let before = version_of(&db, &collection).await;
        let (id, created) = frontend
            .sysdb_client
            .create_attached_function(
                "counter".to_string(),
                chroma_types::FUNCTION_RECORD_COUNTER_NAME.to_string(),
                collection.collection_id,
                "counts".to_string(),
                serde_json::json!({}),
                TENANT.to_string(),
                DATABASE.to_string(),
                100,
            )
            .await
            .unwrap();
        assert!(created);
        frontend
            .log_client
            .push_logs(
                TENANT,
                DatabaseName::new(DATABASE).unwrap(),
                collection.collection_id,
                vec![chroma_types::OperationRecord {
                    id: "backfill_id".to_string(),
                    embedding: Some(vec![0.0, 0.0]),
                    encoding: None,
                    metadata: None,
                    document: None,
                    operation: chroma_types::Operation::BackfillFn,
                }],
                None,
                None,
            )
            .await
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        assert_eq!(version_of(&db, &collection).await, before);
        frontend
            .sysdb_client
            .finish_create_attached_function(
                id,
                serde_json::to_string(&Schema::new_default(KnnIndex::Hnsw)).unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            wait_for_version(&db, &collection, before + 1).await,
            before + 1
        );
        assert_eq!(total_count(&mut frontend, &collection).await, 3);
        add_record(&mut frontend, &collection, "d").await;
        assert_eq!(
            wait_for_version(&db, &collection, before + 2).await,
            before + 2
        );
        assert_eq!(total_count(&mut frontend, &collection).await, 4);
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        assert_eq!(version_of(&db, &collection).await, before + 2);
        // A client reads the same version.
        let read = frontend
            .get_collection(
                chroma_types::GetCollectionRequest::try_new(
                    TENANT.to_string(),
                    DatabaseName::new(DATABASE).unwrap(),
                    "versioned_input".to_string(),
                )
                .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(read.version as i64, before + 2);
    }

    // A run of the synchronous functions that fails counts no version, as a compaction of distributed Chroma that
    // fails; the run of the timer that then succeeds, on the function behind, counts one. The run fails here while the
    // segments of the output collection are not its own.
    #[tokio::test]
    async fn a_failed_run_of_a_synchronous_function_counts_its_version_when_it_succeeds() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_timer(root.path(), 1).await;
        let collection =
            create_collection_for(&mut frontend, TENANT, DATABASE, "failing_input").await;
        add_record(&mut frontend, &collection, "a").await;
        attach_record_counter(&mut frontend, &collection).await;
        assert_eq!(wait_for_total_count(&mut frontend, &collection, 1).await, 1);
        // As the server: the reference of segments to a table "collection" that does not exist (00009) holds with
        // foreign keys off.
        let db = sqlx::SqlitePool::connect_with(
            sqlx::sqlite::SqliteConnectOptions::new()
                .filename(root.path().join("chroma.sqlite3"))
                .foreign_keys(false),
        )
        .await
        .unwrap();
        let output = frontend
            .get_attached_function(
                TENANT.to_string(),
                DatabaseName::new(DATABASE).unwrap(),
                collection.collection_id.to_string(),
                "counter".to_string(),
            )
            .await
            .unwrap()
            .output_collection_id
            .unwrap()
            .to_string();
        let segments_of = |from: String, to: String| {
            sqlx::query("UPDATE segments SET collection = $1 WHERE collection = $2")
                .bind(to)
                .bind(from)
                .execute(&db)
        };
        // The run of the attach counts its version right after its output.
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        let before = version_of(&db, &collection).await;
        segments_of(output.clone(), "elsewhere".to_string())
            .await
            .unwrap();
        add_record(&mut frontend, &collection, "b").await;
        tokio::time::sleep(std::time::Duration::from_secs(3)).await;
        assert_eq!(version_of(&db, &collection).await, before);
        segments_of("elsewhere".to_string(), output).await.unwrap();
        assert_eq!(
            wait_for_version(&db, &collection, before + 1).await,
            before + 1
        );
        assert_eq!(total_count(&mut frontend, &collection).await, 2);
        tokio::time::sleep(std::time::Duration::from_secs(3)).await;
        assert_eq!(version_of(&db, &collection).await, before + 1);
        assert_eq!(failures_of(&db, &collection).await, 0);
    }

    // The failures in a row of the synchronous function of a collection, in its SQLite database.
    async fn failures_of(db: &sqlx::SqlitePool, collection: &Collection) -> i32 {
        sqlx::query_scalar(
            "SELECT failure_count FROM attached_functions WHERE input_collection_id = $1 AND is_deleted = FALSE",
        )
        .bind(collection.collection_id.to_string())
        .fetch_one(db)
        .await
        .unwrap()
    }

    // A synchronous function whose runs keep failing is tried again after waits that double, from the timer, here one
    // second, and stops at its fifth failure in a row, as distributed Chroma stops compacting a collection: then the
    // version of its input stays and no output comes, also once the run could succeed again. Detached and attached
    // again, it starts again with its backfill. The runs fail here while the segments of the output collection are not
    // its own.
    #[tokio::test]
    async fn a_synchronous_function_that_keeps_failing_stops_after_five_failures() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_timer(root.path(), 1).await;
        let collection =
            create_collection_for(&mut frontend, TENANT, DATABASE, "stopped_input").await;
        add_record(&mut frontend, &collection, "a").await;
        attach_record_counter(&mut frontend, &collection).await;
        assert_eq!(wait_for_total_count(&mut frontend, &collection, 1).await, 1);
        // As the server: the reference of segments to a table "collection" that does not exist (00009) holds with
        // foreign keys off.
        let db = sqlx::SqlitePool::connect_with(
            sqlx::sqlite::SqliteConnectOptions::new()
                .filename(root.path().join("chroma.sqlite3"))
                .foreign_keys(false),
        )
        .await
        .unwrap();
        let output = frontend
            .get_attached_function(
                TENANT.to_string(),
                DatabaseName::new(DATABASE).unwrap(),
                collection.collection_id.to_string(),
                "counter".to_string(),
            )
            .await
            .unwrap()
            .output_collection_id
            .unwrap()
            .to_string();
        let segments_of = |from: String, to: String| {
            sqlx::query("UPDATE segments SET collection = $1 WHERE collection = $2")
                .bind(to)
                .bind(from)
                .execute(&db)
        };
        // The run of the attach counts its version right after its output.
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        let before = version_of(&db, &collection).await;
        segments_of(output.clone(), "elsewhere".to_string())
            .await
            .unwrap();
        let first = std::time::Instant::now();
        add_record(&mut frontend, &collection, "b").await;
        // The waits of 1, 2, 4 and 8 seconds, each with a jitter of up to as much again.
        let mut failures = 0;
        for _ in 0..600 {
            failures = failures_of(&db, &collection).await;
            if failures >= 5 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        assert_eq!(failures, 5);
        assert!(first.elapsed() >= std::time::Duration::from_secs(15));
        segments_of("elsewhere".to_string(), output).await.unwrap();
        add_record(&mut frontend, &collection, "c").await;
        tokio::time::sleep(std::time::Duration::from_secs(3)).await;
        assert_eq!(failures_of(&db, &collection).await, 5);
        assert_eq!(version_of(&db, &collection).await, before);
        assert_eq!(total_count(&mut frontend, &collection).await, 1);
        frontend
            .detach_function(
                TENANT.to_string(),
                DatabaseName::new(DATABASE).unwrap(),
                collection.collection_id.to_string(),
                "counter".to_string(),
                chroma_types::DetachFunctionRequest::try_new(true).unwrap(),
            )
            .await
            .unwrap();
        attach_record_counter(&mut frontend, &collection).await;
        assert_eq!(wait_for_total_count(&mut frontend, &collection, 3).await, 3);
        assert_eq!(
            wait_for_version(&db, &collection, before + 1).await,
            before + 1
        );
        assert_eq!(failures_of(&db, &collection).await, 0);
    }

    // A window where no function runs, here a function behind without an output collection, which a run skips: the
    // window of an apply counts its apply, and the runs of the timer on the function behind, each second, count
    // nothing.
    #[tokio::test]
    async fn a_window_where_no_function_runs_counts_its_apply_only() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_timer(root.path(), 1).await;
        let collection =
            create_collection_for(&mut frontend, TENANT, DATABASE, "skipped_input").await;
        add_record(&mut frontend, &collection, "a").await;
        attach_record_counter(&mut frontend, &collection).await;
        assert_eq!(wait_for_total_count(&mut frontend, &collection, 1).await, 1);
        let db = sqlx::SqlitePool::connect(root.path().join("chroma.sqlite3").to_str().unwrap())
            .await
            .unwrap();
        // The run of the attach counts its version right after its output.
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        let before = version_of(&db, &collection).await;
        sqlx::query(
            "UPDATE attached_functions SET output_collection_id = NULL WHERE input_collection_id = $1",
        )
        .bind(collection.collection_id.to_string())
        .execute(&db)
        .await
        .unwrap();
        add_record(&mut frontend, &collection, "b").await;
        assert_eq!(
            wait_for_version(&db, &collection, before + 1).await,
            before + 1
        );
        tokio::time::sleep(std::time::Duration::from_secs(3)).await;
        assert_eq!(version_of(&db, &collection).await, before + 1);
    }

    // revision_history runs on the records of each window, not on the current records as a backfill: a delete is a
    // revision of its own, its tombstone, which no current record shows.
    #[tokio::test]
    async fn revision_history_archives_a_delete() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_timer(root.path(), 3_600).await;
        let collection =
            create_collection_for(&mut frontend, TENANT, DATABASE, "revised_input").await;
        frontend
            .attach_function(
                TENANT.to_string(),
                DatabaseName::new(DATABASE).unwrap(),
                collection.collection_id.to_string(),
                AttachFunctionRequest::try_new(
                    "history".to_string(),
                    chroma_types::FUNCTION_REVISION_HISTORY_NAME.to_string(),
                    "revisions".to_string(),
                    serde_json::json!({}),
                )
                .unwrap(),
            )
            .await
            .unwrap();
        frontend
            .add(
                AddCollectionRecordsRequest::try_new(
                    TENANT.to_string(),
                    DATABASE.to_string(),
                    collection.collection_id,
                    vec!["a".to_string()],
                    vec![vec![1.0, 2.0]],
                    None,
                    None,
                    Some(vec![Some(chroma_types::Metadata::from([(
                        "version".to_string(),
                        MetadataValue::Int(1),
                    )]))]),
                )
                .unwrap(),
            )
            .await
            .unwrap();
        frontend
            .delete(
                DeleteCollectionRecordsRequest::try_new(
                    TENANT.to_string(),
                    DATABASE.to_string(),
                    collection.collection_id,
                    Some(vec!["a".to_string()]),
                    None,
                    None,
                )
                .unwrap(),
                String::new(),
            )
            .await
            .unwrap();
        let output = frontend
            .get_attached_function(
                TENANT.to_string(),
                DatabaseName::new(DATABASE).unwrap(),
                collection.collection_id.to_string(),
                "history".to_string(),
            )
            .await
            .unwrap()
            .output_collection_id
            .unwrap();
        let mut tombstones = 0;
        for _ in 0..100 {
            let got = frontend
                .get(
                    GetRequest::try_new(
                        TENANT.to_string(),
                        DATABASE.to_string(),
                        output,
                        None,
                        None,
                        None,
                        0,
                        chroma_types::IncludeList(vec![chroma_types::Include::Metadata]),
                    )
                    .unwrap(),
                )
                .await
                .unwrap();
            tombstones = got
                .metadatas
                .iter()
                .flatten()
                .flatten()
                .filter(|metadata| metadata.get("is_delete") == Some(&MetadataValue::Bool(true)))
                .count();
            if tombstones > 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        assert_eq!(tombstones, 1);
    }

    // The upsert of one record with the metadata given.
    async fn upsert_with(
        frontend: &mut ServiceBasedFrontend,
        collection: &Collection,
        id: &str,
        metadata: &[(&str, chroma_types::UpdateMetadataValue)],
    ) {
        frontend
            .upsert(
                chroma_types::UpsertCollectionRecordsRequest::try_new(
                    TENANT.to_string(),
                    DATABASE.to_string(),
                    collection.collection_id,
                    vec![id.to_string()],
                    vec![vec![1.0, 2.0]],
                    None,
                    None,
                    Some(vec![Some(chroma_types::UpdateMetadata::from_iter(
                        metadata
                            .iter()
                            .map(|(key, value)| (key.to_string(), value.clone())),
                    ))]),
                )
                .unwrap(),
            )
            .await
            .unwrap();
    }

    // The attached function of the name given, made with the function given, and the id of its output collection.
    async fn attach_named(
        frontend: &mut ServiceBasedFrontend,
        collection: &Collection,
        name: &str,
        function: &str,
        output: &str,
    ) -> CollectionUuid {
        frontend
            .attach_function(
                TENANT.to_string(),
                DatabaseName::new(DATABASE).unwrap(),
                collection.collection_id.to_string(),
                AttachFunctionRequest::try_new(
                    name.to_string(),
                    function.to_string(),
                    output.to_string(),
                    serde_json::json!({}),
                )
                .unwrap(),
            )
            .await
            .unwrap();
        frontend
            .get_attached_function(
                TENANT.to_string(),
                DatabaseName::new(DATABASE).unwrap(),
                collection.collection_id.to_string(),
                name.to_string(),
            )
            .await
            .unwrap()
            .output_collection_id
            .unwrap()
    }

    // The ids and metadatas of every record of an output collection.
    async fn output_records(
        frontend: &mut ServiceBasedFrontend,
        output: CollectionUuid,
    ) -> Vec<(String, chroma_types::Metadata)> {
        let got = frontend
            .get(
                GetRequest::try_new(
                    TENANT.to_string(),
                    DATABASE.to_string(),
                    output,
                    None,
                    None,
                    None,
                    0,
                    chroma_types::IncludeList(vec![chroma_types::Include::Metadata]),
                )
                .unwrap(),
            )
            .await
            .unwrap();
        got.ids
            .into_iter()
            .zip(
                got.metadatas
                    .into_iter()
                    .flatten()
                    .map(Option::unwrap_or_default),
            )
            .collect()
    }

    // The records of an output collection once the test given holds of them, within 10 seconds, or as they are then.
    async fn wait_for_output(
        frontend: &mut ServiceBasedFrontend,
        output: CollectionUuid,
        done: impl Fn(&[(String, chroma_types::Metadata)]) -> bool,
    ) -> Vec<(String, chroma_types::Metadata)> {
        let mut records = Vec::new();
        for _ in 0..100 {
            records = output_records(frontend, output).await;
            if done(&records) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        records
    }

    // The state that a kill of the server leaves between the apply of a window and the run of its synchronous
    // functions, the window applied and the functions behind it: the window of the write given runs while the functions
    // of the collection have no output collection, which a run skips (as in a_window_where_no_function_runs_counts_its_
    // apply_only), and their output collection comes back after it. The write makes the number of windows given.
    async fn miss_the_window_of<F: std::future::Future<Output = ()>>(
        db: &sqlx::SqlitePool,
        collection: &Collection,
        windows: i64,
        write: F,
    ) {
        let outputs: Vec<(String, Option<String>)> = sqlx::query_as(
            "SELECT id, output_collection_id FROM attached_functions WHERE input_collection_id = $1",
        )
        .bind(collection.collection_id.to_string())
        .fetch_all(db)
        .await
        .unwrap();
        sqlx::query(
            "UPDATE attached_functions SET output_collection_id = NULL WHERE input_collection_id = $1",
        )
        .bind(collection.collection_id.to_string())
        .execute(db)
        .await
        .unwrap();
        let before = version_of(db, collection).await;
        write.await;
        assert_eq!(
            wait_for_version(db, collection, before + windows).await,
            before + windows,
            "the windows of the write were applied"
        );
        for (id, output) in outputs {
            sqlx::query("UPDATE attached_functions SET output_collection_id = $1 WHERE id = $2")
                .bind(output)
                .bind(id)
                .execute(db)
                .await
                .unwrap();
        }
    }

    fn int_of(metadata: &chroma_types::Metadata, key: &str) -> Option<i64> {
        match metadata.get(key) {
            Some(MetadataValue::Int(value)) => Some(*value),
            _ => None,
        }
    }

    // A synchronous function behind its input, as after a kill between the apply of a window and its run, reads what it
    // has missed from the log at the next window. revision_history keeps the revisions it archived before it: a::v1 and
    // a::v2 still hold the versions 1 and 2 of the record.
    #[tokio::test]
    async fn revision_history_keeps_its_revisions_after_a_missed_window() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_timer(root.path(), 3_600).await;
        let collection =
            create_collection_for(&mut frontend, TENANT, DATABASE, "revised_after_a_miss").await;
        let output = attach_named(
            &mut frontend,
            &collection,
            "history",
            chroma_types::FUNCTION_REVISION_HISTORY_NAME,
            "revisions_after_a_miss",
        )
        .await;
        let version = |n| [("version", chroma_types::UpdateMetadataValue::Int(n))];
        upsert_with(&mut frontend, &collection, "a", &version(1)).await;
        upsert_with(&mut frontend, &collection, "a", &version(2)).await;
        let archived = wait_for_output(&mut frontend, output, |records| {
            records.iter().any(|(id, _)| id == "a::v2")
        })
        .await;
        assert!(archived.iter().any(|(id, _)| id == "a::v2"), "{archived:?}");
        let db = sqlx::SqlitePool::connect(root.path().join("chroma.sqlite3").to_str().unwrap())
            .await
            .unwrap();
        let mut missed = frontend.clone();
        miss_the_window_of(&db, &collection, 1, async {
            upsert_with(&mut missed, &collection, "a", &version(3)).await
        })
        .await;
        upsert_with(&mut frontend, &collection, "a", &version(4)).await;
        let records = wait_for_output(&mut frontend, output, |records| {
            records.iter().any(|(id, _)| id == "a::v4")
        })
        .await;
        let source_version = |id: &str| {
            records
                .iter()
                .find(|(record, _)| record == id)
                .and_then(|(_, metadata)| int_of(metadata, "source_version"))
        };
        assert_eq!(source_version("a::v1"), Some(1), "{records:?}");
        assert_eq!(source_version("a::v2"), Some(2), "{records:?}");
        assert_eq!(source_version("a::v3"), Some(3), "{records:?}");
        assert_eq!(source_version("a::v4"), Some(4), "{records:?}");
    }

    // The same for statistics: after the run of a function behind, a value that no current record holds any more counts
    // nothing.
    #[tokio::test]
    async fn statistics_count_nothing_stale_after_a_missed_window() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_timer(root.path(), 3_600).await;
        let collection =
            create_collection_for(&mut frontend, TENANT, DATABASE, "counted_after_a_miss").await;
        let output = attach_named(
            &mut frontend,
            &collection,
            "statistics",
            chroma_types::FUNCTION_STATISTICS_NAME,
            "statistics_after_a_miss",
        )
        .await;
        let color = |value: &str| {
            [(
                "color",
                chroma_types::UpdateMetadataValue::Str(value.to_string()),
            )]
        };
        let count_of = |records: &[(String, chroma_types::Metadata)], value: &str| {
            records
                .iter()
                .find(|(_, metadata)| {
                    metadata.get("key") == Some(&MetadataValue::Str("color".to_string()))
                        && metadata.get("value") == Some(&MetadataValue::Str(value.to_string()))
                })
                .and_then(|(_, metadata)| int_of(metadata, "count"))
        };
        upsert_with(&mut frontend, &collection, "a", &color("red")).await;
        upsert_with(&mut frontend, &collection, "b", &color("red")).await;
        let counted = wait_for_output(&mut frontend, output, |records| {
            count_of(records, "red") == Some(2)
        })
        .await;
        assert_eq!(count_of(&counted, "red"), Some(2), "{counted:?}");
        let db = sqlx::SqlitePool::connect(root.path().join("chroma.sqlite3").to_str().unwrap())
            .await
            .unwrap();
        let mut missed = frontend.clone();
        miss_the_window_of(&db, &collection, 2, async {
            upsert_with(&mut missed, &collection, "a", &color("green")).await;
            upsert_with(&mut missed, &collection, "b", &color("green")).await;
        })
        .await;
        upsert_with(&mut frontend, &collection, "c", &color("green")).await;
        let records = wait_for_output(&mut frontend, output, |records| {
            count_of(records, "green") == Some(3)
        })
        .await;
        assert_eq!(count_of(&records, "green"), Some(3), "{records:?}");
        assert!(
            matches!(count_of(&records, "red"), None | Some(0)),
            "no record is red: {records:?}"
        );
    }

    // A record that changes takes its old value out of the statistics, with no kill: a function reads the record as it was
    // before the write.
    #[tokio::test]
    async fn statistics_take_out_the_old_value_of_a_record_that_changes() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_timer(root.path(), 3_600).await;
        let collection =
            create_collection_for(&mut frontend, TENANT, DATABASE, "counted_as_it_changes").await;
        let output = attach_named(
            &mut frontend,
            &collection,
            "statistics",
            chroma_types::FUNCTION_STATISTICS_NAME,
            "statistics_as_it_changes",
        )
        .await;
        let color = |value: &str| {
            [(
                "color",
                chroma_types::UpdateMetadataValue::Str(value.to_string()),
            )]
        };
        let count_of = |records: &[(String, chroma_types::Metadata)], value: &str| {
            records
                .iter()
                .find(|(_, metadata)| {
                    metadata.get("key") == Some(&MetadataValue::Str("color".to_string()))
                        && metadata.get("value") == Some(&MetadataValue::Str(value.to_string()))
                })
                .and_then(|(_, metadata)| int_of(metadata, "count"))
        };
        upsert_with(&mut frontend, &collection, "a", &color("red")).await;
        let counted = wait_for_output(&mut frontend, output, |records| {
            count_of(records, "red") == Some(1)
        })
        .await;
        assert_eq!(count_of(&counted, "red"), Some(1), "{counted:?}");
        upsert_with(&mut frontend, &collection, "a", &color("green")).await;
        let records = wait_for_output(&mut frontend, output, |records| {
            count_of(records, "green") == Some(1)
        })
        .await;
        assert_eq!(count_of(&records, "green"), Some(1), "{records:?}");
        assert!(
            matches!(count_of(&records, "red"), None | Some(0)),
            "no record is red: {records:?}"
        );
    }

    // A kill between the output of a run and its apply leaves that output in the log of the output collection, with the
    // function already past it: the next run reads it, so a write into that log with no apply stands for it. The count of
    // red there is 5; the next red record makes it 6.
    #[tokio::test]
    async fn a_run_reads_the_output_a_kill_left_in_the_log() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_timer(root.path(), 3_600).await;
        let collection =
            create_collection_for(&mut frontend, TENANT, DATABASE, "output_left_in_the_log").await;
        let output = attach_named(
            &mut frontend,
            &collection,
            "statistics",
            chroma_types::FUNCTION_STATISTICS_NAME,
            "statistics_left_in_the_log",
        )
        .await;
        let red = [(
            "color",
            chroma_types::UpdateMetadataValue::Str("red".to_string()),
        )];
        let is_red = |metadata: &chroma_types::Metadata| {
            metadata.get("key") == Some(&MetadataValue::Str("color".to_string()))
                && metadata.get("value") == Some(&MetadataValue::Str("red".to_string()))
        };
        let count_of_red = |records: &[(String, chroma_types::Metadata)]| {
            records
                .iter()
                .find(|(_, metadata)| is_red(metadata))
                .and_then(|(_, metadata)| int_of(metadata, "count"))
        };
        upsert_with(&mut frontend, &collection, "a", &red).await;
        let counted = wait_for_output(&mut frontend, output, |records| {
            count_of_red(records) == Some(1)
        })
        .await;
        assert_eq!(count_of_red(&counted), Some(1), "{counted:?}");
        let (id, mut metadata) = counted
            .into_iter()
            .find(|(_, metadata)| is_red(metadata))
            .unwrap();
        metadata.insert("count".to_string(), MetadataValue::Int(5));
        let db = sqlx::SqlitePool::connect(root.path().join("chroma.sqlite3").to_str().unwrap())
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO embeddings_queue (topic, id, operation, vector, encoding, metadata) \
             VALUES ($1, $2, 2, $3, 'FLOAT32', $4)",
        )
        .bind(chroma_sqlite::helpers::get_embeddings_queue_topic_name(
            "default", "default", output,
        ))
        .bind(id)
        .bind(vec![0u8; 4])
        .bind(serde_json::to_string(&metadata).unwrap())
        .execute(&db)
        .await
        .unwrap();
        upsert_with(&mut frontend, &collection, "b", &red).await;
        let records = wait_for_output(&mut frontend, output, |records| {
            count_of_red(records) == Some(6)
        })
        .await;
        assert_eq!(count_of_red(&records), Some(6), "{records:?}");
    }

    // The output of a run and the position of its function are written in one step: a run that cannot move the position
    // leaves no output, and the run that follows writes it once.
    #[tokio::test]
    async fn a_run_that_cannot_move_its_position_leaves_no_output() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_timer(root.path(), 1).await;
        let collection =
            create_collection_for(&mut frontend, TENANT, DATABASE, "position_refused").await;
        let output = attach_named(
            &mut frontend,
            &collection,
            "history",
            chroma_types::FUNCTION_REVISION_HISTORY_NAME,
            "revisions_position_refused",
        )
        .await;
        let version = |n| [("version", chroma_types::UpdateMetadataValue::Int(n))];
        upsert_with(&mut frontend, &collection, "a", &version(1)).await;
        upsert_with(&mut frontend, &collection, "a", &version(2)).await;
        let archived = wait_for_output(&mut frontend, output, |records| {
            records.iter().any(|(id, _)| id == "a::v2")
        })
        .await;
        assert!(archived.iter().any(|(id, _)| id == "a::v2"), "{archived:?}");
        let db = sqlx::SqlitePool::connect(root.path().join("chroma.sqlite3").to_str().unwrap())
            .await
            .unwrap();
        sqlx::query(
            "CREATE TRIGGER refuse_the_position BEFORE UPDATE OF completion_offset ON attached_functions \
             BEGIN SELECT RAISE(ABORT, 'refused'); END",
        )
        .execute(&db)
        .await
        .unwrap();
        upsert_with(&mut frontend, &collection, "a", &version(3)).await;
        let mut failures = 0i64;
        for _ in 0..100 {
            failures = sqlx::query_scalar(
                "SELECT COALESCE(MAX(failure_count), 0) FROM attached_functions WHERE input_collection_id = $1",
            )
            .bind(collection.collection_id.to_string())
            .fetch_one(&db)
            .await
            .unwrap();
            if failures > 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        assert!(failures > 0, "the run was refused");
        let records = output_records(&mut frontend, output).await;
        assert!(records.iter().all(|(id, _)| id != "a::v3"), "{records:?}");
        sqlx::query("DROP TRIGGER refuse_the_position")
            .execute(&db)
            .await
            .unwrap();
        let records = wait_for_output(&mut frontend, output, |records| {
            records.iter().any(|(id, _)| id == "a::v3")
        })
        .await;
        assert!(records.iter().any(|(id, _)| id == "a::v3"), "{records:?}");
        assert!(records.iter().all(|(id, _)| id != "a::v4"), "{records:?}");
    }

    // Each run reads the output of the run before it once applied: fifty writes at once, each with its window queued
    // before the output of the first run reaches the compaction manager, are all counted.
    #[tokio::test]
    async fn record_counter_counts_fifty_writes_at_once() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_timer(root.path(), 3_600).await;
        let collection =
            create_collection_for(&mut frontend, TENANT, DATABASE, "rapid_input").await;
        attach_record_counter(&mut frontend, &collection).await;
        futures::future::join_all((0..50).map(|id| {
            let mut frontend = frontend.clone();
            let collection = collection.clone();
            async move { add_record(&mut frontend, &collection, &format!("r{id}")).await }
        }))
        .await;
        assert_eq!(
            wait_for_total_count(&mut frontend, &collection, 50).await,
            50
        );
    }

    fn index_folders(root: &std::path::Path) -> Vec<std::path::PathBuf> {
        let mut folders: Vec<_> = std::fs::read_dir(root)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.is_dir())
            .collect();
        folders.sort();
        folders
    }

    // The rows of index_cleanup, read with a connection of its own to the database file of the test.
    fn pending_cleanups(root: &std::path::Path) -> i64 {
        let path = root.join("chroma.sqlite3");
        std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async move {
                    use sqlx::Connection;
                    let options = sqlx::sqlite::SqliteConnectOptions::new()
                        .filename(path)
                        .busy_timeout(std::time::Duration::from_secs(5));
                    let mut connection = sqlx::SqliteConnection::connect_with(&options)
                        .await
                        .unwrap();
                    sqlx::query_scalar("SELECT COUNT(*) FROM index_cleanup")
                        .fetch_one(&mut connection)
                        .await
                        .unwrap()
                })
        })
        .join()
        .unwrap()
    }

    fn delete_collection_request(name: &str) -> DeleteCollectionRequest {
        DeleteCollectionRequest::try_new(TENANT.into(), DATABASE.into(), name.to_string()).unwrap()
    }

    #[tokio::test]
    async fn collection_deletion_removes_files_and_leaves_its_row_to_the_sweep() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = persistent_frontend(root.path()).await;
        let collection = create_collection_for(&mut frontend, TENANT, DATABASE, "answers").await;
        add_record(&mut frontend, &collection, "a").await;
        let folders = index_folders(root.path());
        assert_eq!(folders.len(), 1);
        frontend
            .delete_collection(delete_collection_request("answers"))
            .await
            .unwrap();
        // The files are gone before the answer, the row that queued them is not: no write of its own.
        assert!(!folders[0].exists());
        assert_eq!(pending_cleanups(root.path()), 1);
        frontend.executor.cleanup_deleted_indexes().await.unwrap();
        assert_eq!(pending_cleanups(root.path()), 0);
    }

    #[tokio::test]
    async fn a_restart_sweeps_the_rows_of_deleted_collections() {
        let root = tempfile::tempdir().unwrap();
        {
            let mut frontend = persistent_frontend(root.path()).await;
            let collection =
                create_collection_for(&mut frontend, TENANT, DATABASE, "restarted").await;
            add_record(&mut frontend, &collection, "a").await;
            assert_eq!(index_folders(root.path()).len(), 1);
            frontend
                .delete_collection(delete_collection_request("restarted"))
                .await
                .unwrap();
        }
        assert!(index_folders(root.path()).is_empty());
        assert_eq!(pending_cleanups(root.path()), 1);
        let _frontend = persistent_frontend(root.path()).await;
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while pending_cleanups(root.path()) > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the sweep at startup must take the row out");
    }

    // The files under a folder and its subfolders.
    fn files_under(folder: &std::path::Path) -> Vec<std::path::PathBuf> {
        let mut files = Vec::new();
        let mut folders = vec![folder.to_path_buf()];
        while let Some(folder) = folders.pop() {
            let Ok(entries) = std::fs::read_dir(&folder) else {
                continue;
            };
            for entry in entries {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    folders.push(path);
                } else {
                    files.push(path);
                }
            }
        }
        files
    }

    fn copy_folder(from: &std::path::Path, to: &std::path::Path) {
        std::fs::create_dir_all(to).unwrap();
        for entry in std::fs::read_dir(from).unwrap() {
            let path = entry.unwrap().path();
            let target = to.join(path.file_name().unwrap());
            if path.is_dir() {
                copy_folder(&path, &target);
            } else {
                std::fs::copy(&path, &target).unwrap();
            }
        }
    }

    async fn spann_collection_with_records(
        frontend: &mut ServiceBasedFrontend,
        name: &str,
    ) -> CollectionUuid {
        let collection_id = frontend
            .create_collection(
                CreateCollectionRequest::try_new(
                    TENANT.to_string(),
                    DatabaseName::new(DATABASE).unwrap(),
                    name.to_string(),
                    None,
                    None,
                    Some(Schema::new_default(KnnIndex::Spann)),
                    false,
                )
                .unwrap(),
            )
            .await
            .unwrap()
            .collection_id;
        frontend
            .add(
                AddCollectionRecordsRequest::try_new(
                    TENANT.to_string(),
                    DATABASE.to_string(),
                    collection_id,
                    (0..100).map(|i| format!("r{i}")).collect(),
                    (0..100).map(|i| vec![i as f32, (i as f32).sin()]).collect(),
                    None,
                    None,
                    None,
                )
                .unwrap(),
            )
            .await
            .unwrap();
        flush_spann(frontend, collection_id).await;
        collection_id
    }

    // The files of a SPANN collection, its record segment and its SPANN index, go with the collection; their rows
    // wait for the sweep, as those of an HNSW index. Another collection keeps its files.
    #[tokio::test]
    async fn a_spann_collection_deletion_removes_its_files() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_spann(root.path(), true).await;
        let kept = spann_collection_with_records(&mut frontend, "spann-kept").await;
        let kept_files = files_under(root.path().join("tenant").as_path()).len();
        assert!(kept_files > 0);
        spann_collection_with_records(&mut frontend, "spann-deleted").await;
        assert!(files_under(root.path().join("tenant").as_path()).len() > kept_files);
        frontend
            .delete_collection(delete_collection_request("spann-deleted"))
            .await
            .unwrap();
        let left = files_under(root.path().join("tenant").as_path());
        assert_eq!(left.len(), kept_files);
        assert!(left
            .iter()
            .all(|file| file.to_string_lossy().contains(&kept.to_string())));
        assert_eq!(pending_cleanups(root.path()), 2);
        frontend.executor.cleanup_deleted_indexes().await.unwrap();
        assert_eq!(pending_cleanups(root.path()), 0);
        assert_eq!(
            query_ids(&mut frontend, kept, vec![3.0, 3f32.sin()], 1).await,
            vec!["r3".to_string()]
        );
    }

    // Files left by a deletion that stopped before removing them go with the sweep.
    #[tokio::test]
    async fn the_sweep_removes_the_files_of_a_deleted_spann_collection() {
        let root = tempfile::tempdir().unwrap();
        let saved = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_spann(root.path(), true).await;
        spann_collection_with_records(&mut frontend, "spann-swept").await;
        copy_folder(&root.path().join("tenant"), &saved.path().join("tenant"));
        frontend
            .delete_collection(delete_collection_request("spann-swept"))
            .await
            .unwrap();
        // As after a stop between the deletion in the catalog and the removal of the files.
        copy_folder(&saved.path().join("tenant"), &root.path().join("tenant"));
        assert!(!files_under(root.path().join("tenant").as_path()).is_empty());
        frontend.executor.cleanup_deleted_indexes().await.unwrap();
        assert!(files_under(root.path().join("tenant").as_path()).is_empty());
        assert_eq!(pending_cleanups(root.path()), 0);
    }

    // The prefix of the files of a segment, from one of its paths.
    fn segment_prefix(files: &std::collections::HashMap<String, Vec<String>>) -> String {
        let path = files.values().flatten().next().unwrap();
        chroma_types::Segment::extract_prefix_and_id(path)
            .unwrap()
            .0
            .to_string()
    }

    type FileHooks = std::sync::Mutex<Vec<chroma_segment::local_segment_manager::FileHook>>;

    // A hook of the cleanup of the SPANN files under a prefix, on its reads of roots or its removals of files, taken
    // out when dropped, with the count of those operations and, when asked, the meeting of the first two.
    struct CleanupHook(&'static FileHooks, String);

    impl Drop for CleanupHook {
        fn drop(&mut self) {
            self.0.lock().unwrap().retain(|hook| hook.prefix != self.1);
        }
    }

    fn cleanup_hook(
        hooks: &'static FileHooks,
        prefix: &str,
        meeting: bool,
    ) -> (
        CleanupHook,
        Arc<std::sync::atomic::AtomicUsize>,
        Option<Arc<chroma_segment::local_segment_manager::Meeting>>,
    ) {
        let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let meeting =
            meeting.then(|| Arc::new(chroma_segment::local_segment_manager::Meeting::default()));
        hooks
            .lock()
            .unwrap()
            .push(chroma_segment::local_segment_manager::FileHook {
                prefix: prefix.to_string(),
                count: count.clone(),
                meeting: meeting.clone(),
            });
        (CleanupHook(hooks, prefix.to_string()), count, meeting)
    }

    // The cleanup of the files of the replaced versions of a SPANN collection reads the roots of their blockfiles
    // together, as distributed Chroma lists the files of a version: one after the other, on a folder mounted from
    // another system, the reads of the roots of the versions of a minute held the compactor for 2.2 to 3.4 s. Here the
    // first two reads of roots of the record segment meet where they read the files, which reads one after the other
    // never do.
    #[test]
    fn a_spann_cleanup_reads_its_roots_together() {
        on_a_large_stack(
            TestRuntime::FourWorkers,
            a_spann_cleanup_reads_its_roots_together_impl,
        )
    }

    async fn a_spann_cleanup_reads_its_roots_together_impl() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_spann_grace(root.path(), std::time::Duration::ZERO).await;
        let collection_id = spann_collection_with_records(&mut frontend, "spann-cleanup").await;
        let (files, _) = record_roots(&mut frontend, root.path(), collection_id).await;
        let (_hook, count, meeting) = cleanup_hook(
            &chroma_segment::local_segment_manager::ROOT_READS,
            &segment_prefix(&files),
            true,
        );
        tokio::time::timeout(STOP_WAIT, async {
            add_and_flush(&mut frontend, collection_id, 10..11, "r").await;
            flush_spann(&frontend, collection_id).await;
        })
        .await
        .unwrap();
        assert!(count.load(std::sync::atomic::Ordering::SeqCst) >= 2);
        assert!(meeting
            .unwrap()
            .met
            .load(std::sync::atomic::Ordering::SeqCst));
    }

    // The cleanup removes the files that no version names together, as distributed Chroma deletes them: one after the
    // other, on a folder mounted from another system, the removals after the versions of a minute held the compactor
    // for up to 5.6 s. Here two block files that no version names meet where they are removed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_spann_cleanup_removes_its_files_together() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_spann(root.path(), true).await;
        let collection_id = spann_collection_with_records(&mut frontend, "spann-removals").await;
        let (files, _) = record_roots(&mut frontend, root.path(), collection_id).await;
        let prefix = segment_prefix(&files);
        let unused: Vec<_> = (0..2)
            .map(|_| {
                root.path()
                    .join(&prefix)
                    .join("block")
                    .join(Uuid::new_v4().to_string())
            })
            .collect();
        for file in &unused {
            std::fs::write(file, b"").unwrap();
        }
        let (_hook, count, meeting) = cleanup_hook(
            &chroma_segment::local_segment_manager::FILE_REMOVALS,
            &prefix,
            true,
        );
        local_executor(&frontend)
            .segment_manager()
            .remove_unused_spann_files(&prefix, &[&files])
            .await
            .unwrap();
        assert!(unused.iter().all(|file| !file.exists()));
        assert!(count.load(std::sync::atomic::Ordering::SeqCst) >= 2);
        assert!(meeting
            .unwrap()
            .met
            .load(std::sync::atomic::Ordering::SeqCst));
    }

    // A root that is there but cannot be read stops the cleanup, and the files stay: only a root that is not there went
    // with its version, and taking any error for that would remove the blocks of a version that is kept.
    #[tokio::test]
    async fn a_spann_cleanup_stops_on_a_root_it_cannot_read() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_spann(root.path(), true).await;
        let collection_id = spann_collection_with_records(&mut frontend, "spann-bad-root").await;
        let (files, roots) = record_roots(&mut frontend, root.path(), collection_id).await;
        let prefix = segment_prefix(&files);
        std::fs::write(&roots[0], b"not a root").unwrap();
        let unused = root
            .path()
            .join(&prefix)
            .join("block")
            .join(Uuid::new_v4().to_string());
        std::fs::write(&unused, b"").unwrap();
        assert!(local_executor(&frontend)
            .segment_manager()
            .remove_unused_spann_files(&prefix, &[&files])
            .await
            .is_err());
        assert!(unused.exists());
    }

    // The cleanup lists the folders of the HNSW indexes of the centers together, as it reads the roots and removes the
    // files: one for each index that a flush wrote, each listing a round trip on a folder mounted from another system.
    // Here two folders of indexes that no version names meet where they are listed, and go with their files.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_spann_cleanup_lists_its_index_folders_together() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_spann(root.path(), true).await;
        let collection_id = spann_collection_with_records(&mut frontend, "spann-folders").await;
        let files = frontend
            .sysdb_client
            .get_collection_with_segments(None, collection_id)
            .await
            .unwrap()
            .vector_segment
            .file_path;
        let prefix = segment_prefix(&files);
        let unused: Vec<_> = (0..2)
            .map(|_| {
                root.path()
                    .join(&prefix)
                    .join("hnsw")
                    .join(Uuid::new_v4().to_string())
            })
            .collect();
        for folder in &unused {
            std::fs::create_dir_all(folder).unwrap();
            std::fs::write(folder.join("header.bin"), b"").unwrap();
        }
        let (_hook, count, meeting) = cleanup_hook(
            &chroma_segment::local_segment_manager::FOLDER_LISTINGS,
            &prefix,
            true,
        );
        local_executor(&frontend)
            .segment_manager()
            .remove_unused_spann_files(&prefix, &[&files])
            .await
            .unwrap();
        assert!(unused.iter().all(|folder| !folder.exists()));
        assert!(count.load(std::sync::atomic::Ordering::SeqCst) >= 2);
        assert!(meeting
            .unwrap()
            .met
            .load(std::sync::atomic::Ordering::SeqCst));
    }

    // The cleanup reads each root once, even when two versions name it, as distributed Chroma.
    #[tokio::test]
    async fn a_spann_cleanup_reads_each_root_once() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_spann(root.path(), true).await;
        let collection_id = spann_collection_with_records(&mut frontend, "spann-once").await;
        let (files, _) = record_roots(&mut frontend, root.path(), collection_id).await;
        let prefix = segment_prefix(&files);
        let (_hook, count, _) = cleanup_hook(
            &chroma_segment::local_segment_manager::ROOT_READS,
            &prefix,
            false,
        );
        local_executor(&frontend)
            .segment_manager()
            .remove_unused_spann_files(&prefix, &[&files, &files])
            .await
            .unwrap();
        assert_eq!(
            count.load(std::sync::atomic::Ordering::SeqCst),
            files.values().map(Vec::len).sum::<usize>()
        );
    }

    // A version whose root is not there, as one whose files went with it, does not stop the cleanup, as distributed
    // Chroma: a file that no version names still goes.
    #[tokio::test]
    async fn a_spann_cleanup_goes_on_without_a_root() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_spann(root.path(), true).await;
        let collection_id = spann_collection_with_records(&mut frontend, "spann-no-root").await;
        let (files, _) = record_roots(&mut frontend, root.path(), collection_id).await;
        let prefix = segment_prefix(&files);
        let gone = std::collections::HashMap::from([(
            "offset_id_to_data".to_string(),
            vec![format!("{prefix}/{}", Uuid::new_v4())],
        )]);
        let unused = root
            .path()
            .join(&prefix)
            .join("block")
            .join(Uuid::new_v4().to_string());
        std::fs::write(&unused, b"").unwrap();
        local_executor(&frontend)
            .segment_manager()
            .remove_unused_spann_files(&prefix, &[&files, &gone])
            .await
            .unwrap();
        assert!(!unused.exists());
    }

    // On a single node a fork copies the records of a SPANN collection into files of its own, as it copies those of an
    // HNSW collection: the fork answers after the source and its files are gone.
    #[tokio::test]
    async fn a_spann_fork_keeps_files_of_its_own() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_spann(root.path(), true).await;
        let source = spann_collection_with_records(&mut frontend, "spann-source").await;
        let fork = frontend
            .fork_collection(
                ForkCollectionRequest::try_new(
                    TENANT.to_string(),
                    DATABASE.to_string(),
                    source,
                    "spann-fork".to_string(),
                )
                .unwrap(),
            )
            .await
            .unwrap()
            .collection_id;
        flush_spann(&frontend, fork).await;
        let files = |segments: &CollectionAndSegments| {
            segments
                .record_segment
                .file_path
                .values()
                .chain(segments.vector_segment.file_path.values())
                .flatten()
                .cloned()
                .collect::<std::collections::HashSet<_>>()
        };
        let source_files = files(
            &frontend
                .sysdb_client
                .get_collection_with_segments(None, source)
                .await
                .unwrap(),
        );
        let forked = frontend
            .sysdb_client
            .get_collection_with_segments(None, fork)
            .await
            .unwrap();
        assert_eq!(forked.vector_segment.r#type, SegmentType::Spann);
        let fork_files = files(&forked);
        assert!(!fork_files.is_empty());
        assert!(fork_files.is_disjoint(&source_files));

        frontend
            .delete_collection(delete_collection_request("spann-source"))
            .await
            .unwrap();
        frontend.executor.cleanup_deleted_indexes().await.unwrap();
        let records = (0..100)
            .map(|i| (format!("r{i}"), vec![i as f32, (i as f32).sin()]))
            .collect::<Vec<_>>();
        for query in [vec![3.2, 0.0], vec![70.0, 1.0]] {
            assert_eq!(
                query_ids(&mut frontend, fork, query.clone(), 4).await,
                exact_nearest(&records, &query, 4)
            );
        }
    }

    // The versions of a SPANN collection on disk, from the files of its segments: a flush writes a root for each
    // blockfile of a segment and a folder for the HNSW index of the centers.
    fn spann_versions_on_disk(
        root: &std::path::Path,
        segments: &CollectionAndSegments,
    ) -> (usize, usize, usize) {
        let files = files_under(root.join("tenant").as_path());
        let in_folder = |segment: chroma_types::SegmentUuid, folder: &str| {
            files
                .iter()
                .filter(|file| {
                    file.to_string_lossy().contains(&segment.to_string())
                        && file.parent().and_then(|parent| parent.file_name())
                            == Some(std::ffi::OsStr::new(folder))
                })
                .count()
        };
        let hnsw_indexes = files
            .iter()
            .filter(|file| {
                file.to_string_lossy()
                    .contains(&segments.vector_segment.id.to_string())
            })
            .filter_map(|file| {
                let index = file.parent()?;
                (index.parent()?.file_name()? == "hnsw").then(|| index.to_path_buf())
            })
            .collect::<std::collections::HashSet<_>>()
            .len();
        (
            in_folder(segments.record_segment.id, "root"),
            in_folder(segments.vector_segment.id, "root"),
            hnsw_indexes,
        )
    }

    // A flush removes the files of the versions of a SPANN collection that it replaced longer than the grace ago, and
    // keeps the version before the current one, as the garbage collector of distributed Chroma with its
    // min_versions_to_keep of 2. The records still read back, after a restart too.
    #[test]
    fn a_spann_flush_removes_the_versions_it_replaced() {
        on_a_large_stack(
            TestRuntime::CurrentThread,
            a_spann_flush_removes_the_versions_it_replaced_impl,
        )
    }

    async fn a_spann_flush_removes_the_versions_it_replaced_impl() {
        let records = (0..2000)
            .map(|i| {
                let x = i as f32;
                (
                    format!("r{i}"),
                    vec![(x * 0.37).sin(), (x * 0.11).cos(), x / 2000.0],
                )
            })
            .collect::<Vec<_>>();
        // A write and a flush of it, one version each.
        let write =
            |frontend: &mut ServiceBasedFrontend, collection_id, chunk: &[(String, Vec<f32>)]| {
                let mut frontend = frontend.clone();
                let request = AddCollectionRecordsRequest::try_new(
                    TENANT.to_string(),
                    DATABASE.to_string(),
                    collection_id,
                    chunk.iter().map(|(id, _)| id.clone()).collect(),
                    chunk.iter().map(|(_, vector)| vector.clone()).collect(),
                    None,
                    None,
                    None,
                )
                .unwrap();
                async move {
                    frontend.add(request).await.unwrap();
                    flush_spann(&frontend, collection_id).await;
                }
            };
        let create = |frontend: &mut ServiceBasedFrontend| {
            let mut frontend = frontend.clone();
            async move {
                frontend
                    .create_collection(
                        CreateCollectionRequest::try_new(
                            TENANT.to_string(),
                            DatabaseName::new(DATABASE).unwrap(),
                            "spann-versions".to_string(),
                            None,
                            None,
                            Some(Schema::new_default(KnnIndex::Spann)),
                            false,
                        )
                        .unwrap(),
                    )
                    .await
                    .unwrap()
                    .collection_id
            }
        };

        // Within the grace every version stays, for the reads that opened it.
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_spann(root.path(), true).await;
        let collection_id = create(&mut frontend).await;
        for chunk in records[..300].chunks(100) {
            write(&mut frontend, collection_id, chunk).await;
        }
        let segments = frontend
            .sysdb_client
            .get_collection_with_segments(None, collection_id)
            .await
            .unwrap();
        assert_eq!(spann_versions_on_disk(root.path(), &segments), (12, 9, 3));
        drop(frontend);

        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_spann_grace(root.path(), std::time::Duration::ZERO).await;
        let collection_id = create(&mut frontend).await;
        for chunk in records.chunks(100) {
            write(&mut frontend, collection_id, chunk).await;
        }
        let segments = frontend
            .sysdb_client
            .get_collection_with_segments(None, collection_id)
            .await
            .unwrap();
        // The current version and the one before it.
        assert_eq!(spann_versions_on_disk(root.path(), &segments), (8, 6, 2));
        let queries = [0usize, 777, 1999]
            .iter()
            .map(|&i| records[i].1.iter().map(|v| v + 0.01).collect::<Vec<f32>>())
            .collect::<Vec<_>>();
        for query in &queries {
            assert_eq!(
                query_ids(&mut frontend, collection_id, query.clone(), 5).await,
                exact_nearest(&records, query, 5)
            );
        }
        drop(frontend);
        let mut reopened = frontend_with_spann(root.path(), true).await;
        for query in &queries {
            assert_eq!(
                query_ids(&mut reopened, collection_id, query.clone(), 5).await,
                exact_nearest(&records, query, 5)
            );
        }
    }

    // The Search API on a SPANN collection: a dense KNN rank answers as on the same records in an HNSW collection, and
    // as the exact nearest, with their distance and embedding, with and without a filter.
    #[test]
    fn a_spann_collection_answers_search_as_an_hnsw_collection() {
        on_a_large_stack(
            TestRuntime::CurrentThread,
            a_spann_collection_answers_search_as_an_hnsw_collection_impl,
        )
    }

    async fn a_spann_collection_answers_search_as_an_hnsw_collection_impl() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_spann(root.path(), true).await;
        let records = (0..300)
            .map(|i| {
                let x = i as f32;
                (
                    format!("r{i}"),
                    vec![(x * 0.37).sin(), (x * 0.11).cos(), x / 300.0],
                )
            })
            .collect::<Vec<_>>();
        let mut collections = Vec::new();
        for (name, index) in [
            ("search-spann", KnnIndex::Spann),
            ("search-hnsw", KnnIndex::Hnsw),
        ] {
            let collection_id = frontend
                .create_collection(
                    CreateCollectionRequest::try_new(
                        TENANT.to_string(),
                        DatabaseName::new(DATABASE).unwrap(),
                        name.to_string(),
                        None,
                        None,
                        Some(Schema::new_default(index)),
                        false,
                    )
                    .unwrap(),
                )
                .await
                .unwrap()
                .collection_id;
            frontend
                .add(
                    AddCollectionRecordsRequest::try_new(
                        TENANT.to_string(),
                        DATABASE.to_string(),
                        collection_id,
                        records.iter().map(|(id, _)| id.clone()).collect(),
                        records.iter().map(|(_, vector)| vector.clone()).collect(),
                        None,
                        None,
                        None,
                    )
                    .unwrap(),
                )
                .await
                .unwrap();
            collections.push(collection_id);
        }
        let segments = frontend
            .sysdb_client
            .get_collection_with_segments(None, collections[0])
            .await
            .unwrap();
        assert_eq!(segments.vector_segment.r#type, SegmentType::Spann);

        let even = records.iter().step_by(2).cloned().collect::<Vec<_>>();
        let query = vec![0.3, -0.2, 0.5];
        let payload = |query_ids: Option<Vec<String>>| SearchPayload {
            filter: Filter {
                query_ids,
                where_clause: None,
            },
            rank: chroma_types::operator::Rank {
                expr: Some(chroma_types::operator::RankExpr::Knn {
                    query: chroma_types::operator::QueryVector::Dense(query.clone()),
                    key: chroma_types::operator::Key::Embedding,
                    limit: 5,
                    default: None,
                    return_rank: false,
                }),
            },
            limit: Limit {
                offset: 0,
                limit: Some(5),
            },
            select: chroma_types::operator::Select {
                keys: [
                    chroma_types::operator::Key::Score,
                    chroma_types::operator::Key::Embedding,
                ]
                .into_iter()
                .collect(),
            },
            ..Default::default()
        };
        let mut answers = Vec::new();
        for &collection_id in &collections {
            let response = frontend
                .search(
                    SearchRequest::try_new(
                        TENANT.to_string(),
                        DATABASE.to_string(),
                        collection_id,
                        vec![
                            payload(None),
                            payload(Some(even.iter().map(|(id, _)| id.clone()).collect())),
                        ],
                        chroma_types::plan::ReadLevel::default(),
                    )
                    .unwrap(),
                )
                .await
                .unwrap();
            answers.push(response);
        }
        let distance = |vector: &[f32]| -> f32 {
            vector
                .iter()
                .zip(&query)
                .map(|(a, b)| (a - b) * (a - b))
                .sum()
        };
        for (payload, candidates) in [(0, &records), (1, &even)] {
            let expected = exact_nearest(candidates, &query, 5);
            for answer in &answers {
                assert_eq!(answer.ids[payload], expected);
                let scores = answer.scores[payload].as_ref().unwrap();
                let embeddings = answer.embeddings[payload].as_ref().unwrap();
                for (position, id) in expected.iter().enumerate() {
                    let vector = &records.iter().find(|(record, _)| record == id).unwrap().1;
                    assert_eq!(embeddings[position].as_ref(), Some(vector));
                    assert!((scores[position].unwrap() - distance(vector)).abs() < 1e-4);
                }
            }
        }
    }

    // The statements given, run on the database file of the test with a connection of its own, as another server on the
    // same folder runs them: without foreign keys, as the servers open the database (sqlite/src/config.rs).
    fn run_on_the_database_file(root: &std::path::Path, statements: Vec<String>) {
        let path = root.join("chroma.sqlite3");
        std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async move {
                    use sqlx::Connection;
                    let options = sqlx::sqlite::SqliteConnectOptions::new()
                        .filename(path)
                        .foreign_keys(false)
                        .busy_timeout(std::time::Duration::from_secs(5));
                    let mut connection = sqlx::SqliteConnection::connect_with(&options)
                        .await
                        .unwrap();
                    for statement in statements {
                        sqlx::query(&statement)
                            .execute(&mut connection)
                            .await
                            .unwrap();
                    }
                })
        })
        .join()
        .unwrap();
    }

    // Whether the catalog in a database file has a collection of that name; not when the file has no catalog yet.
    fn catalog_has(path: &std::path::Path, name: &str) -> bool {
        let (path, name) = (path.to_path_buf(), name.to_string());
        std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async move {
                    use sqlx::Connection;
                    let options = sqlx::sqlite::SqliteConnectOptions::new().filename(path);
                    let mut connection = sqlx::SqliteConnection::connect_with(&options)
                        .await
                        .unwrap();
                    sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM collections WHERE name = ?")
                        .bind(name)
                        .fetch_one(&mut connection)
                        .await
                        .is_ok_and(|count| count > 0)
                })
        })
        .join()
        .unwrap()
    }

    // The database of a frontend closed, as at a stop: the log written back, and the database file alone.
    async fn close_the_database(registry: &Registry) {
        registry.get::<SqliteDb>().unwrap().close().await;
    }

    // A database file put in place of the one of the folder, as a restore puts back a copy: without the log of the file
    // that it replaces.
    fn put_back(root: &std::path::Path, copy: &std::path::Path) {
        for suffix in ["-wal", "-shm"] {
            let _ = std::fs::remove_file(root.join(format!("chroma.sqlite3{suffix}")));
        }
        std::fs::copy(copy, root.join("chroma.sqlite3")).unwrap();
    }

    // The files of the SPANN segments of a collection, under the data path.
    fn spann_files_of(
        root: &std::path::Path,
        collection: CollectionUuid,
    ) -> Vec<std::path::PathBuf> {
        let mut files: Vec<_> = files_under(&root.join("tenant"))
            .into_iter()
            .filter(|file| file.to_string_lossy().contains(&collection.to_string()))
            .collect();
        files.sort();
        files
    }

    // Chroma 1.5.9 and the single-node releases before SPANN delete a SPANN collection from the catalog and leave its
    // files, with nothing that records the deletion: absence from the catalog alone never authorizes deleting files, as
    // index_cleanup says of the indexes (sqlite/migrations/sysdb/00011), so the sweep leaves them, and those of the others.
    #[tokio::test]
    async fn the_sweep_keeps_the_files_of_spann_segments_the_catalog_no_longer_has() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_spann(root.path(), true).await;
        let kept = spann_collection_with_records(&mut frontend, "spann-kept").await;
        let elsewhere =
            spann_collection_with_records(&mut frontend, "spann-deleted-elsewhere").await;
        let (kept_files, elsewhere_files) = (
            spann_files_of(root.path(), kept),
            spann_files_of(root.path(), elsewhere),
        );
        assert!(!elsewhere_files.is_empty());
        // As a deletion by a server that knows nothing of these files: the rows of the catalog, and nothing else.
        run_on_the_database_file(
            root.path(),
            vec![
                format!("DELETE FROM segments WHERE collection = '{elsewhere}'"),
                format!("DELETE FROM collections WHERE id = '{elsewhere}'"),
            ],
        );
        frontend.executor.cleanup_deleted_indexes().await.unwrap();
        assert_eq!(spann_files_of(root.path(), elsewhere), elsewhere_files);
        assert_eq!(spann_files_of(root.path(), kept), kept_files);
        assert_eq!(
            query_ids(&mut frontend, kept, vec![3.0, 3f32.sin()], 1).await,
            vec!["r3".to_string()]
        );
    }

    // A database file put back from a copy taken before a SPANN collection was made, as a restore of a backup: that
    // catalog does not have the collection, and nothing says that it was deleted, so its files stay; with the database
    // file of after put back, the collection reads again.
    #[tokio::test]
    async fn a_catalog_put_back_from_before_a_spann_collection_keeps_its_files() {
        let root = tempfile::tempdir().unwrap();
        let copies = tempfile::tempdir().unwrap();
        let (before, after) = (copies.path().join("before"), copies.path().join("after"));
        let registry = Registry::new();
        let mut frontend = frontend_with_spann_registry(root.path(), true, &registry).await;
        spann_collection_with_records(&mut frontend, "spann-before").await;
        close_the_database(&registry).await;
        drop(frontend);
        std::fs::copy(root.path().join("chroma.sqlite3"), &before).unwrap();

        let registry = Registry::new();
        let mut frontend = frontend_with_spann_registry(root.path(), true, &registry).await;
        let made = spann_collection_with_records(&mut frontend, "spann-after").await;
        let files = spann_files_of(root.path(), made);
        assert!(!files.is_empty());
        close_the_database(&registry).await;
        drop(frontend);
        std::fs::copy(root.path().join("chroma.sqlite3"), &after).unwrap();

        put_back(root.path(), &before);
        let registry = Registry::new();
        let frontend = frontend_with_spann_registry(root.path(), true, &registry).await;
        frontend.executor.cleanup_deleted_indexes().await.unwrap();
        assert_eq!(spann_files_of(root.path(), made), files);
        close_the_database(&registry).await;
        drop(frontend);

        put_back(root.path(), &after);
        let mut frontend = frontend_with_spann(root.path(), true).await;
        assert_eq!(
            query_ids(&mut frontend, made, vec![3.0, 3f32.sin()], 1).await,
            vec!["r3".to_string()]
        );
    }

    // The database file copied while the server runs, without its log, as a copy of the files of a folder taken at the
    // wrong moment: the collections whose rows are still only in the log are not in the copy, and their files stay; with
    // the whole database put back, they read again.
    #[tokio::test]
    async fn a_database_file_copied_without_its_log_keeps_the_spann_files() {
        let root = tempfile::tempdir().unwrap();
        let copies = tempfile::tempdir().unwrap();
        let (hot, whole) = (copies.path().join("hot"), copies.path().join("whole"));
        let registry = Registry::new();
        let mut frontend = frontend_with_spann_registry(root.path(), true, &registry).await;
        let first = spann_collection_with_records(&mut frontend, "spann-first").await;
        let second = spann_collection_with_records(&mut frontend, "spann-second").await;
        let files = (
            spann_files_of(root.path(), first),
            spann_files_of(root.path(), second),
        );
        assert!(!files.0.is_empty() && !files.1.is_empty());
        std::fs::copy(root.path().join("chroma.sqlite3"), &hot).unwrap();
        assert!(
            !catalog_has(&hot, "spann-first"),
            "the copy without the log has the collection: the test needs its rows only in the log"
        );
        close_the_database(&registry).await;
        drop(frontend);
        std::fs::copy(root.path().join("chroma.sqlite3"), &whole).unwrap();

        put_back(root.path(), &hot);
        let registry = Registry::new();
        let frontend = frontend_with_spann_registry(root.path(), true, &registry).await;
        frontend.executor.cleanup_deleted_indexes().await.unwrap();
        assert_eq!(
            (
                spann_files_of(root.path(), first),
                spann_files_of(root.path(), second)
            ),
            files
        );
        close_the_database(&registry).await;
        drop(frontend);

        put_back(root.path(), &whole);
        let mut frontend = frontend_with_spann(root.path(), true).await;
        assert_eq!(
            query_ids(&mut frontend, first, vec![3.0, 3f32.sin()], 1).await,
            vec!["r3".to_string()]
        );
    }

    // As Chroma Cloud (go/pkg/sysdb/coordinator/model/collection_configuration.go): an HNSW update of a SPANN collection
    // fails, with its message, as a bad request where Chroma Cloud answers 500; a SPANN update applies, and an HNSW
    // collection takes an HNSW update as before.
    #[tokio::test]
    async fn an_hnsw_update_of_a_spann_collection_fails() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_spann(root.path(), true).await;
        let spann = spann_collection_with_records(&mut frontend, "spann-update").await;
        let hnsw = create_collection_for(&mut frontend, TENANT, DATABASE, "hnsw-update").await;
        let update = |collection_id, vector_index| {
            UpdateCollectionRequest::try_new(
                Some(DatabaseName::new(DATABASE).unwrap()),
                collection_id,
                None,
                None,
                Some(chroma_types::InternalUpdateCollectionConfiguration {
                    vector_index: Some(vector_index),
                    embedding_function: None,
                }),
            )
            .unwrap()
        };
        let hnsw_update = || {
            chroma_types::UpdateVectorIndexConfiguration::Hnsw(Some(
                chroma_types::UpdateHnswConfiguration {
                    ef_search: Some(50),
                    ..Default::default()
                },
            ))
        };
        let err = frontend
            .update_collection(update(spann, hnsw_update()))
            .await
            .err()
            .unwrap();
        assert_eq!(err.code(), ErrorCodes::InvalidArgument);
        assert!(err
            .to_string()
            .contains("trying to update hnsw config but schema has spann"));
        frontend
            .update_collection(update(
                spann,
                chroma_types::UpdateVectorIndexConfiguration::Spann(Some(
                    chroma_types::UpdateSpannConfiguration {
                        search_nprobe: Some(32),
                        ef_search: None,
                    },
                )),
            ))
            .await
            .unwrap();
        let config = frontend
            .sysdb_client
            .get_collection_with_segments(None, spann)
            .await
            .unwrap()
            .collection
            .schema
            .unwrap()
            .get_internal_spann_config()
            .unwrap();
        assert_eq!(config.search_nprobe, 32);
        frontend
            .update_collection(update(hnsw.collection_id, hnsw_update()))
            .await
            .unwrap();
    }

    // Records with a document each, under the prefix, with the vectors of their numbers, then flushed to the files of a
    // SPANN collection; an HNSW collection has no flush.
    async fn add_and_flush(
        frontend: &mut ServiceBasedFrontend,
        collection_id: CollectionUuid,
        numbers: std::ops::Range<usize>,
        prefix: &str,
    ) {
        let numbers = numbers.collect::<Vec<_>>();
        frontend
            .add(
                AddCollectionRecordsRequest::try_new(
                    TENANT.to_string(),
                    DATABASE.to_string(),
                    collection_id,
                    numbers.iter().map(|i| format!("{prefix}{i}")).collect(),
                    numbers
                        .iter()
                        .map(|&i| vec![i as f32, (i as f32).sin()])
                        .collect(),
                    Some(
                        numbers
                            .iter()
                            .map(|i| Some(format!("document {prefix}{i}")))
                            .collect(),
                    ),
                    None,
                    None,
                )
                .unwrap(),
            )
            .await
            .unwrap();
        flush_spann(frontend, collection_id).await;
    }

    // What reads see while one writer adds and deletes records of the same collection: every record that a query, a
    // search or a get returns should come with its document and its embedding, and no read should fail. Returns what
    // went otherwise.
    async fn reads_during_writes(index: KnnIndex, rounds: usize) -> Vec<String> {
        use std::sync::atomic::{AtomicBool, Ordering};
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_spann(root.path(), true).await;
        let collection_id = frontend
            .create_collection(
                CreateCollectionRequest::try_new(
                    TENANT.to_string(),
                    DatabaseName::new(DATABASE).unwrap(),
                    "moments".to_string(),
                    None,
                    None,
                    Some(Schema::new_default(index)),
                    false,
                )
                .unwrap(),
            )
            .await
            .unwrap()
            .collection_id;
        add_and_flush(&mut frontend, collection_id, 0..200, "r").await;
        let done = std::sync::Arc::new(AtomicBool::new(false));
        let writer = {
            let mut frontend = frontend.clone();
            let done = done.clone();
            async move {
                for round in 0..rounds {
                    add_and_flush(&mut frontend, collection_id, round..round + 1, "w").await;
                    frontend
                        .delete(
                            DeleteCollectionRecordsRequest::try_new(
                                TENANT.to_string(),
                                DATABASE.to_string(),
                                collection_id,
                                Some(vec![format!("w{round}")]),
                                None,
                                None,
                            )
                            .unwrap(),
                            String::new(),
                        )
                        .await
                        .unwrap();
                    flush_spann(&frontend, collection_id).await;
                }
                done.store(true, Ordering::SeqCst);
            }
        };
        let queries = {
            let mut frontend = frontend.clone();
            let done = done.clone();
            async move {
                let mut wrong = Vec::new();
                while !done.load(Ordering::SeqCst) {
                    let response = frontend
                        .query(
                            QueryRequest::try_new(
                                TENANT.to_string(),
                                DATABASE.to_string(),
                                collection_id,
                                None,
                                None,
                                vec![vec![0.0, 0.0]],
                                500,
                                chroma_types::IncludeList(vec![
                                    chroma_types::Include::Document,
                                    chroma_types::Include::Embedding,
                                ]),
                            )
                            .unwrap(),
                        )
                        .await;
                    match response {
                        Ok(response) => {
                            let documents = response.documents.unwrap_or_default();
                            let embeddings = response.embeddings.unwrap_or_default();
                            fn at<T>(lists: &[Vec<Option<T>>], position: usize) -> bool {
                                lists
                                    .first()
                                    .and_then(|list| list.get(position))
                                    .is_some_and(Option::is_some)
                            }
                            for (position, id) in response.ids[0].iter().enumerate() {
                                if !at(&documents, position) {
                                    wrong.push(format!("query: {id} without its document"));
                                }
                                if !at(&embeddings, position) {
                                    wrong.push(format!("query: {id} without its embedding"));
                                }
                            }
                        }
                        Err(err) => wrong.push(format!("query: {err}")),
                    }
                }
                wrong
            }
        };
        let searches = {
            let mut frontend = frontend.clone();
            let done = done.clone();
            async move {
                let payload = SearchPayload {
                    filter: Filter {
                        query_ids: None,
                        where_clause: None,
                    },
                    rank: chroma_types::operator::Rank {
                        expr: Some(chroma_types::operator::RankExpr::Knn {
                            query: chroma_types::operator::QueryVector::Dense(vec![0.0, 0.0]),
                            key: chroma_types::operator::Key::Embedding,
                            limit: 500,
                            default: None,
                            return_rank: false,
                        }),
                    },
                    limit: Limit {
                        offset: 0,
                        limit: Some(500),
                    },
                    select: chroma_types::operator::Select {
                        keys: [
                            chroma_types::operator::Key::Document,
                            chroma_types::operator::Key::Embedding,
                        ]
                        .into_iter()
                        .collect(),
                    },
                    ..Default::default()
                };
                // Without a rank the records come from SQLite, and their embeddings from the vectors.
                let listed = SearchPayload {
                    rank: chroma_types::operator::Rank { expr: None },
                    ..payload.clone()
                };
                let mut wrong = Vec::new();
                while !done.load(Ordering::SeqCst) {
                    let response = frontend
                        .search(
                            SearchRequest::try_new(
                                TENANT.to_string(),
                                DATABASE.to_string(),
                                collection_id,
                                vec![payload.clone(), listed.clone()],
                                chroma_types::plan::ReadLevel::default(),
                            )
                            .unwrap(),
                        )
                        .await;
                    match response {
                        Ok(response) => {
                            for (search, ids) in response.ids.iter().enumerate() {
                                let documents =
                                    response.documents[search].clone().unwrap_or_default();
                                let embeddings =
                                    response.embeddings[search].clone().unwrap_or_default();
                                for (position, id) in ids.iter().enumerate() {
                                    if documents.get(position).cloned().flatten().is_none() {
                                        wrong.push(format!(
                                            "search {search}: {id} without its document"
                                        ));
                                    }
                                    if embeddings.get(position).cloned().flatten().is_none() {
                                        wrong.push(format!(
                                            "search {search}: {id} without its embedding"
                                        ));
                                    }
                                }
                            }
                        }
                        Err(err) => wrong.push(format!("search: {err}")),
                    }
                }
                wrong
            }
        };
        let gets = {
            let mut frontend = frontend.clone();
            let done = done.clone();
            async move {
                let mut wrong = Vec::new();
                while !done.load(Ordering::SeqCst) {
                    let response = frontend
                        .get(
                            GetRequest::try_new(
                                TENANT.to_string(),
                                DATABASE.to_string(),
                                collection_id,
                                None,
                                None,
                                None,
                                0,
                                chroma_types::IncludeList(vec![
                                    chroma_types::Include::Document,
                                    chroma_types::Include::Embedding,
                                ]),
                            )
                            .unwrap(),
                        )
                        .await;
                    match response {
                        Ok(response) => {
                            let embeddings = response.embeddings.map_or(0, |e| e.len());
                            if embeddings != response.ids.len() {
                                wrong.push(format!(
                                    "get: {} ids and {embeddings} embeddings",
                                    response.ids.len()
                                ));
                            }
                            if response
                                .documents
                                .unwrap_or_default()
                                .iter()
                                .any(Option::is_none)
                            {
                                wrong.push("get: a record without its document".to_string());
                            }
                        }
                        Err(err) => wrong.push(format!("get: {err}")),
                    }
                }
                wrong
            }
        };
        // A read that waits for a write that waits for it stops both until the busy timeout of SQLite, 1000 s: the test
        // fails long before.
        let Ok(((), mut wrong, searched, got)) =
            tokio::time::timeout(READS_DURING_WRITES_WAIT, async {
                tokio::join!(writer, queries, searches, gets)
            })
            .await
        else {
            return vec![format!(
                "the reads and the writes did not end within {READS_DURING_WRITES_WAIT:?}"
            )];
        };
        wrong.extend(searched);
        wrong.extend(got);
        wrong
    }

    // How long the reads during writes may take: many times what they take, far below the busy timeout of SQLite.
    const READS_DURING_WRITES_WAIT: std::time::Duration = std::time::Duration::from_secs(300);

    // Reads of a SPANN collection see one moment of it, while another request writes it: the records of SQLite and the
    // SPANN files of the same flush. A write commits SQLite first and then flushes SPANN, hundreds of ms later.
    #[test]
    fn spann_reads_during_writes_see_one_moment() {
        let wrong = on_a_large_stack(TestRuntime::FourWorkers, || {
            reads_during_writes(KnnIndex::Spann, 30)
        });
        let kinds = ["query", "search", "get"].map(|kind| {
            let of_kind = wrong
                .iter()
                .filter(|answer| answer.starts_with(kind))
                .collect::<Vec<_>>();
            format!("{kind} {}, as {:?}", of_kind.len(), of_kind.first())
        });
        assert!(
            wrong.is_empty(),
            "{} answers mixed two moments: {kinds:?}",
            wrong.len()
        );
    }

    // The same on an HNSW collection, for the attribution: run by hand, it prints what went otherwise.
    #[test]
    #[ignore = "a probe for the attribution, run by hand"]
    fn hnsw_reads_during_writes_see_one_moment() {
        let wrong = on_a_large_stack(TestRuntime::FourWorkers, || {
            reads_during_writes(KnnIndex::Hnsw, 30)
        });
        println!(
            "HNSW: {} answers mixed two moments, for example {:?}",
            wrong.len(),
            &wrong[..wrong.len().min(8)]
        );
    }

    // The runtime of a test on a large stack, that of the attribute it had: #[tokio::test], one thread, or
    // #[tokio::test(flavor = "multi_thread", worker_threads = 4)].
    enum TestRuntime {
        CurrentThread,
        FourWorkers,
    }

    // The tests whose futures come near the 2 MiB of the thread of a test in debug, or go past them, run as the tests of
    // the compactor and of SPANN of Chroma do: on a thread of 8 MiB, with the runtime of their attribute, its threads of
    // 8 MiB too. With Rust 1.99.1 the tests of reads during writes need 2.5 to 2.75 MiB there, the others 1.5 to
    // 1.75 MiB; a_spann_flush_removes_the_versions_it_replaced, whose deepest point depends on the timing, went past the
    // 2 MiB in the CI.
    fn on_a_large_stack<F, Fut, T>(runtime: TestRuntime, test: F) -> T
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: std::future::Future<Output = T>,
        T: Send + 'static,
    {
        std::thread::Builder::new()
            .stack_size(8 * 1024 * 1024)
            .spawn(move || {
                let mut builder = match runtime {
                    TestRuntime::CurrentThread => tokio::runtime::Builder::new_current_thread(),
                    TestRuntime::FourWorkers => {
                        let mut four_workers = tokio::runtime::Builder::new_multi_thread();
                        four_workers.worker_threads(4);
                        four_workers
                    }
                };
                builder
                    .thread_stack_size(8 * 1024 * 1024)
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(test())
            })
            .unwrap()
            .join()
            .unwrap()
    }

    // The reads of a SPANN collection that the executor stops between their snapshot of SQLite and their files.
    #[derive(Clone, Copy, Debug)]
    enum SpannRead {
        Get,
        Query,
        Search,
        Count,
    }

    // A record as a read answers it: its id, its document and its embedding.
    type ReadRecord = (String, Option<String>, Option<Vec<f32>>);

    // What a read of a SPANN collection answers: its lists of records, each list by id, one for a get or a query and
    // two for a search, ranked by a KNN and listed without a rank; or the number of records, for a count.
    #[derive(Debug)]
    enum ReadAnswer {
        Records(Vec<Vec<ReadRecord>>),
        Count(u32),
    }

    // What a read of a SPANN collection answers.
    async fn spann_read(
        frontend: &mut ServiceBasedFrontend,
        collection_id: CollectionUuid,
        read: SpannRead,
    ) -> Result<ReadAnswer, String> {
        let include = || {
            chroma_types::IncludeList(vec![
                chroma_types::Include::Document,
                chroma_types::Include::Embedding,
            ])
        };
        let mut answers: Vec<Vec<ReadRecord>> = match read {
            SpannRead::Get => {
                let response = frontend
                    .get(
                        GetRequest::try_new(
                            TENANT.to_string(),
                            DATABASE.to_string(),
                            collection_id,
                            None,
                            None,
                            None,
                            0,
                            include(),
                        )
                        .unwrap(),
                    )
                    .await
                    .map_err(|err| format!("get: {err}"))?;
                let documents = response.documents.unwrap_or_default();
                let embeddings = response.embeddings.unwrap_or_default();
                vec![response
                    .ids
                    .into_iter()
                    .enumerate()
                    .map(|(at, id)| {
                        (
                            id,
                            documents.get(at).cloned().flatten(),
                            embeddings.get(at).cloned(),
                        )
                    })
                    .collect()]
            }
            SpannRead::Query => {
                let response = frontend
                    .query(
                        QueryRequest::try_new(
                            TENANT.to_string(),
                            DATABASE.to_string(),
                            collection_id,
                            None,
                            None,
                            vec![vec![0.0, 0.0]],
                            500,
                            include(),
                        )
                        .unwrap(),
                    )
                    .await
                    .map_err(|err| format!("query: {err}"))?;
                let documents = response.documents.unwrap_or_default();
                let embeddings = response.embeddings.unwrap_or_default();
                vec![response
                    .ids
                    .into_iter()
                    .next()
                    .unwrap_or_default()
                    .into_iter()
                    .enumerate()
                    .map(|(at, id)| {
                        (
                            id,
                            documents
                                .first()
                                .and_then(|list| list.get(at))
                                .cloned()
                                .flatten(),
                            embeddings
                                .first()
                                .and_then(|list| list.get(at))
                                .cloned()
                                .flatten(),
                        )
                    })
                    .collect()]
            }
            SpannRead::Search => {
                let ranked = SearchPayload {
                    filter: Filter {
                        query_ids: None,
                        where_clause: None,
                    },
                    rank: chroma_types::operator::Rank {
                        expr: Some(chroma_types::operator::RankExpr::Knn {
                            query: chroma_types::operator::QueryVector::Dense(vec![0.0, 0.0]),
                            key: chroma_types::operator::Key::Embedding,
                            limit: 500,
                            default: None,
                            return_rank: false,
                        }),
                    },
                    limit: Limit {
                        offset: 0,
                        limit: Some(500),
                    },
                    select: chroma_types::operator::Select {
                        keys: [
                            chroma_types::operator::Key::Document,
                            chroma_types::operator::Key::Embedding,
                        ]
                        .into_iter()
                        .collect(),
                    },
                    ..Default::default()
                };
                let listed = SearchPayload {
                    rank: chroma_types::operator::Rank { expr: None },
                    ..ranked.clone()
                };
                let response = frontend
                    .search(
                        SearchRequest::try_new(
                            TENANT.to_string(),
                            DATABASE.to_string(),
                            collection_id,
                            vec![ranked, listed],
                            chroma_types::plan::ReadLevel::default(),
                        )
                        .unwrap(),
                    )
                    .await
                    .map_err(|err| format!("search: {err}"))?;
                response
                    .ids
                    .iter()
                    .enumerate()
                    .map(|(search, ids)| {
                        let documents = response.documents[search].clone().unwrap_or_default();
                        let embeddings = response.embeddings[search].clone().unwrap_or_default();
                        ids.iter()
                            .enumerate()
                            .map(|(at, id)| {
                                (
                                    id.clone(),
                                    documents.get(at).cloned().flatten(),
                                    embeddings.get(at).cloned().flatten(),
                                )
                            })
                            .collect()
                    })
                    .collect()
            }
            SpannRead::Count => {
                return frontend
                    .count(
                        CountRequest::try_new(
                            TENANT.to_string(),
                            DATABASE.to_string(),
                            collection_id,
                            chroma_types::plan::ReadLevel::default(),
                        )
                        .unwrap(),
                    )
                    .await
                    .map(ReadAnswer::Count)
                    .map_err(|err| format!("count: {err}"));
            }
        };
        for answer in &mut answers {
            answer.sort_by(|a, b| a.0.cmp(&b.0));
        }
        Ok(ReadAnswer::Records(answers))
    }

    // How long a stopped read and the writes around it may take, far below the busy timeout of SQLite: a write waits for
    // the syncs of its files, and on the disk of Docker, with other tests syncing theirs, one took more than 10 s.
    const STOP_WAIT: std::time::Duration = std::time::Duration::from_secs(60);

    // The records of the collection of the stopped reads after the writes given: the ten of the add and one more for
    // each write, with r0 changed by each write, its document and its embedding.
    fn records_after(writes: usize) -> Vec<ReadRecord> {
        (0..10 + writes)
            .map(|i| match (i, writes) {
                (0, 1..) => (
                    "r0".to_string(),
                    Some(format!("document r0 {writes}")),
                    Some(vec![100.0 * writes as f32; 2]),
                ),
                _ => (
                    format!("r{i}"),
                    Some(format!("document r{i}")),
                    Some(vec![i as f32, (i as f32).sin()]),
                ),
            })
            .collect()
    }

    // The records of each list of an answer that differ from the records after the writes given, and those missing: a
    // record of one moment with the document or the embedding of another is of none. A count answers their number.
    fn differences_from(answer: &ReadAnswer, writes: usize) -> Vec<String> {
        let expected = records_after(writes);
        let lists = match answer {
            ReadAnswer::Records(lists) => lists,
            ReadAnswer::Count(count) if *count as usize == expected.len() => return Vec::new(),
            ReadAnswer::Count(count) => {
                return vec![format!(
                    "the count answered {count}, not {}",
                    expected.len()
                )]
            }
        };
        let mut wrong = Vec::new();
        for (list, records) in lists.iter().enumerate() {
            wrong.extend(
                records
                    .iter()
                    .filter(|record| !expected.contains(record))
                    .map(|record| format!("list {list}: {record:?}")),
            );
            wrong.extend(
                expected
                    .iter()
                    .filter(|record| records.iter().all(|answered| answered.0 != record.0))
                    .map(|record| format!("list {list}: {} missing", record.0)),
            );
        }
        wrong
    }

    // The task of a read of a SPANN collection.
    type ReadTask = tokio::task::JoinHandle<Result<ReadAnswer, String>>;

    // A read of the collection, started and stopped by the executor between its snapshot of SQLite and its files: the
    // sender that lets it go on and the task of the read, or None when it did not stop.
    async fn stopped_read(
        frontend: &ServiceBasedFrontend,
        collection_id: CollectionUuid,
        read: SpannRead,
    ) -> Option<(tokio::sync::oneshot::Sender<()>, ReadTask)> {
        use crate::executor::local::{StopBeforeFiles, STOP_BEFORE_FILES};
        let (stopped, at_stop) = tokio::sync::oneshot::channel();
        let (go_on, waiting) = tokio::sync::oneshot::channel();
        STOP_BEFORE_FILES.lock().unwrap().push(StopBeforeFiles {
            collection_id,
            stopped,
            go_on: waiting,
        });
        let reading = tokio::spawn({
            let mut frontend = frontend.clone();
            async move { spann_read(&mut frontend, collection_id, read).await }
        });
        tokio::time::timeout(STOP_WAIT, at_stop).await.ok()?.ok()?;
        Some((go_on, reading))
    }

    // What went otherwise than an answer with the records after the writes given, for a stopped read that went on.
    async fn answer_differences(reading: ReadTask, writes: usize) -> Vec<String> {
        match tokio::time::timeout(STOP_WAIT, reading).await {
            Err(_) => vec![format!(
                "the read did not end within {STOP_WAIT:?} once it went on"
            )],
            Ok(Err(err)) => vec![format!("the read failed: {err}")],
            Ok(Ok(Err(err))) => vec![err],
            Ok(Ok(Ok(answer))) => differences_from(&answer, writes),
        }
    }

    // A collection of ten records with a document each, for the stopped reads.
    async fn collection_to_stop(frontend: &mut ServiceBasedFrontend) -> CollectionUuid {
        let collection_id = frontend
            .create_collection(
                CreateCollectionRequest::try_new(
                    TENANT.to_string(),
                    DatabaseName::new(DATABASE).unwrap(),
                    "stops".to_string(),
                    None,
                    None,
                    Some(Schema::new_default(KnnIndex::Spann)),
                    false,
                )
                .unwrap(),
            )
            .await
            .unwrap()
            .collection_id;
        add_and_flush(frontend, collection_id, 0..10, "r").await;
        collection_id
    }

    // The write given of the collection of the stopped reads, from 1: it changes the document and the embedding of r0, and
    // adds a record, as records_after counts them.
    async fn write_to_stop(
        frontend: &mut ServiceBasedFrontend,
        collection_id: CollectionUuid,
        write: usize,
    ) {
        let added = 9 + write;
        frontend
            .upsert(
                UpsertCollectionRecordsRequest::try_new(
                    TENANT.to_string(),
                    DATABASE.to_string(),
                    collection_id,
                    vec!["r0".to_string(), format!("r{added}")],
                    vec![
                        vec![100.0 * write as f32; 2],
                        vec![added as f32, (added as f32).sin()],
                    ],
                    Some(vec![
                        Some(format!("document r0 {write}")),
                        Some(format!("document r{added}")),
                    ]),
                    None,
                    None,
                )
                .unwrap(),
            )
            .await
            .unwrap();
    }

    // A read of a SPANN collection of ten records, stopped by the executor between its snapshot of SQLite and its files
    // while writes run, each with its flush: each changes the document and the embedding of r0, and adds a record, so
    // that a read that takes its records, or their documents or embeddings, at another moment than its files answers a
    // record of none, or a record more or less. The files of a replaced version stay for the grace given. The caches of
    // the blockfiles are emptied once the writes end, so that the read takes its files from disk. A read that holds
    // SQLite through its stop makes the writes wait: it fails at once, not after the busy timeout of SQLite. Returns
    // what went otherwise than an answer with the records after the writes given.
    async fn read_across_flushes(
        read: SpannRead,
        writes: usize,
        grace: std::time::Duration,
        answer_after: usize,
    ) -> Vec<String> {
        let root = tempfile::tempdir().unwrap();
        let registry = Registry::new();
        registry.register(chroma_log::SpannVersionGrace(grace));
        let mut frontend = frontend_with_spann_registry(root.path(), true, &registry).await;
        let collection_id = collection_to_stop(&mut frontend).await;
        let Some((go_on, reading)) = stopped_read(&frontend, collection_id, read).await else {
            return vec!["the read did not stop before its files".to_string()];
        };
        let mut writing = tokio::spawn(async move {
            for write in 1..=writes {
                write_to_stop(&mut frontend, collection_id, write).await;
                flush_spann(&frontend, collection_id).await;
            }
        });
        let written = tokio::time::timeout(STOP_WAIT, &mut writing).await;
        if written.is_ok() {
            registry
                .get::<chroma_segment::local_segment_manager::LocalSegmentManager>()
                .unwrap()
                .spann_provider()
                .unwrap()
                .blockfile_provider
                .clear()
                .await
                .unwrap();
        }
        let _ = go_on.send(());
        let mut wrong = answer_differences(reading, answer_after).await;
        match written {
            Ok(Ok(())) => {}
            Ok(Err(err)) => wrong.push(format!("the writes failed: {err}")),
            Err(_) => {
                let ended = tokio::time::timeout(STOP_WAIT, writing).await.is_ok();
                wrong.push(format!(
                    "the writes did not end within {STOP_WAIT:?} while the read stopped{}",
                    if ended {
                        ", and ended once it went on"
                    } else {
                        ""
                    }
                ));
            }
        }
        wrong
    }

    // A get of a SPANN collection answers for the moment of its snapshot of SQLite while a write and its flush come
    // between that snapshot and its files, as distributed Chroma reads one version of every segment: the files of a flush
    // never change, and the version before the current one stays. The stop of the executor puts the write there without
    // timing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_spann_get_across_a_flush_answers_for_its_snapshot() {
        let grace = chroma_log::SpannVersionGrace::default().0;
        let wrong = read_across_flushes(SpannRead::Get, 1, grace, 0).await;
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    // The same for a query, whose nearest records come with their documents.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_spann_query_across_a_flush_answers_for_its_snapshot() {
        let grace = chroma_log::SpannVersionGrace::default().0;
        let wrong = read_across_flushes(SpannRead::Query, 1, grace, 0).await;
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    // Two flushes between the snapshot of a get and its files: the version of its moment is then neither the current
    // one nor the one before it, and stays for the grace.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_spann_get_across_two_flushes_answers_for_its_snapshot() {
        let grace = chroma_log::SpannVersionGrace::default().0;
        let wrong = read_across_flushes(SpannRead::Get, 2, grace, 0).await;
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    // Without a grace, the second of two flushes between the snapshot of a get and its files removes the files of its
    // moment. The get finds them gone and reads again from a new snapshot, as distributed Chroma does: it answers for the
    // last flush, without an error.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_spann_get_whose_files_two_flushes_removed_answers_for_the_last_flush() {
        let wrong = read_across_flushes(SpannRead::Get, 2, std::time::Duration::ZERO, 2).await;
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    // The same for a query, which reads again as a get does.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_spann_query_whose_files_two_flushes_removed_answers_for_the_last_flush() {
        let wrong = read_across_flushes(SpannRead::Query, 2, std::time::Duration::ZERO, 2).await;
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    // The same for a count.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_spann_count_whose_files_two_flushes_removed_answers_for_the_last_flush() {
        let wrong = read_across_flushes(SpannRead::Count, 2, std::time::Duration::ZERO, 2).await;
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    // A search of a SPANN collection reads SQLite in its snapshot, closes it, then reads its files, as a get does: it
    // answers for the moment of its snapshot while a write and its flush come between that snapshot and its files, and
    // holds nothing of SQLite meanwhile, so the write does not wait for it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_spann_search_across_a_flush_answers_for_its_snapshot() {
        let grace = chroma_log::SpannVersionGrace::default().0;
        let wrong = read_across_flushes(SpannRead::Search, 1, grace, 0).await;
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    // The same for a search whose files the second of two flushes removed, without a grace: it reads again from a new
    // snapshot, as a get does, and answers for the last flush.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_spann_search_whose_files_two_flushes_removed_answers_for_the_last_flush() {
        let wrong = read_across_flushes(SpannRead::Search, 2, std::time::Duration::ZERO, 2).await;
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    // The searches in two moments against the search in one snapshot, on the same collection.
    mod spann_search_tests;

    // The records of the log after the last flush of a SPANN collection, in its reads, its count and its indexing status,
    // and the timer that flushes them.
    mod spann_tail_tests;

    // The reads of a SPANN collection by the default path of its tail against the reference path, under random writes
    // and flushes: the oracle of a faster tail.
    mod spann_oracle_tests;

    // The index of the recent records of a SPANN collection: its tail read once across reads, and dropped by a flush.
    mod spann_recent_tests;

    // A count of a SPANN collection counts the records of the record segment, as distributed Chroma does, at the flush of
    // its snapshot of SQLite: an add and its flush between that snapshot and its files leave its answer as it was.
    #[test]
    fn a_spann_count_across_a_flush_answers_for_its_snapshot() {
        on_a_large_stack(
            TestRuntime::FourWorkers,
            a_spann_count_across_a_flush_answers_for_its_snapshot_impl,
        )
    }

    async fn a_spann_count_across_a_flush_answers_for_its_snapshot_impl() {
        use crate::executor::local::{StopBeforeFiles, STOP_BEFORE_FILES};
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_spann(root.path(), true).await;
        let collection_id = collection_to_stop(&mut frontend).await;
        let (stopped, at_stop) = tokio::sync::oneshot::channel();
        let (go_on, waiting) = tokio::sync::oneshot::channel();
        STOP_BEFORE_FILES.lock().unwrap().push(StopBeforeFiles {
            collection_id,
            stopped,
            go_on: waiting,
        });
        let counting = tokio::spawn({
            let mut frontend = frontend.clone();
            async move {
                frontend
                    .count(
                        CountRequest::try_new(
                            TENANT.to_string(),
                            DATABASE.to_string(),
                            collection_id,
                            chroma_types::plan::ReadLevel::default(),
                        )
                        .unwrap(),
                    )
                    .await
            }
        });
        let mut wrong = Vec::new();
        if tokio::time::timeout(STOP_WAIT, at_stop).await.is_err() {
            wrong.push("the count did not stop before its files".to_string());
        }
        if tokio::time::timeout(
            STOP_WAIT,
            add_and_flush(&mut frontend, collection_id, 10..11, "r"),
        )
        .await
        .is_err()
        {
            wrong.push(format!(
                "the add did not end within {STOP_WAIT:?} while the count stopped"
            ));
        }
        let _ = go_on.send(());
        match tokio::time::timeout(STOP_WAIT, counting).await {
            Ok(Ok(Ok(10))) => {}
            other => wrong.push(format!("the count answered {other:?}, not 10")),
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    // A read of a SPANN collection that reads again ends with the error of its new plan when that plan fails, and asks for
    // it once: distributed Chroma retries a new plan that fails, so that a read of a collection deleted meanwhile, whose
    // new plan answers NotFound, reads again there without end.
    #[tokio::test]
    async fn a_spann_read_ends_with_the_error_of_a_new_plan_that_fails() {
        use crate::executor::local::FAIL_BEFORE_FILES;
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_spann(root.path(), true).await;
        let collection_id = collection_to_stop(&mut frontend).await;
        let scan = Scan {
            collection_and_segments: frontend
                .sysdb_client
                .get_collection_with_segments(None, collection_id)
                .await
                .unwrap(),
            shard_index: 0,
            num_shards: 1,
            log_upper_bound_offset: 0,
        };
        let projection = Projection {
            document: true,
            embedding: false,
            metadata: false,
        };
        let ranked = SearchPayload {
            rank: chroma_types::operator::Rank {
                expr: Some(chroma_types::operator::RankExpr::Knn {
                    query: chroma_types::operator::QueryVector::Dense(vec![0.0, 0.0]),
                    key: chroma_types::operator::Key::Embedding,
                    limit: 10,
                    default: None,
                    return_rank: false,
                }),
            },
            limit: Limit {
                offset: 0,
                limit: Some(10),
            },
            ..Default::default()
        };
        let plans = AtomicUsize::new(0);
        let mut wrong = Vec::new();
        for read in [
            SpannRead::Get,
            SpannRead::Query,
            SpannRead::Search,
            SpannRead::Count,
        ] {
            for code in [ErrorCodes::NotFound, ErrorCodes::Unavailable] {
                FAIL_BEFORE_FILES
                    .lock()
                    .unwrap()
                    .push((collection_id, code));
                plans.store(0, Ordering::Relaxed);
                let executor = &mut frontend.executor;
                let answer = tokio::time::timeout(Duration::from_secs(60), async {
                    match read {
                        SpannRead::Get => executor
                            .get(
                                Get {
                                    scan: scan.clone(),
                                    filter: Filter::default(),
                                    limit: Limit {
                                        offset: 0,
                                        limit: None,
                                    },
                                    proj: projection.clone(),
                                },
                                plan_that_fails(&plans, collection_id),
                            )
                            .await
                            .map(|_| ()),
                        SpannRead::Query => executor
                            .knn(
                                Knn {
                                    scan: scan.clone(),
                                    filter: Filter::default(),
                                    knn: KnnBatch {
                                        embeddings: vec![vec![0.0, 0.0]],
                                        fetch: 10,
                                    },
                                    proj: KnnProjection {
                                        projection: projection.clone(),
                                        distance: true,
                                    },
                                },
                                plan_that_fails(&plans, collection_id),
                            )
                            .await
                            .map(|_| ()),
                        SpannRead::Search => executor
                            .search(
                                Search {
                                    scan: scan.clone(),
                                    payloads: vec![ranked.clone()],
                                    read_level: Default::default(),
                                },
                                plan_that_fails(&plans, collection_id),
                            )
                            .await
                            .map(|_| ()),
                        SpannRead::Count => executor
                            .count(
                                Count {
                                    scan: scan.clone(),
                                    read_level: Default::default(),
                                },
                                plan_that_fails(&plans, collection_id),
                            )
                            .await
                            .map(|_| ()),
                    }
                })
                .await;
                match answer {
                    Ok(Err(err)) if err.code() == ErrorCodes::NotFound => {}
                    other => wrong.push(format!(
                        "{read:?}, {code:?}: {other:?}, not the NotFound of the new plan"
                    )),
                }
                let asked = plans.load(Ordering::Relaxed);
                if asked != 1 {
                    wrong.push(format!(
                        "{read:?}, {code:?}: the new plan asked for {asked} times"
                    ));
                }
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    // A new plan that fails as that of a collection deleted meanwhile, which counts the times it is asked for.
    fn plan_that_fails<P>(
        plans: &AtomicUsize,
        collection_id: CollectionUuid,
    ) -> impl Fn(tonic::Code) -> std::future::Ready<Result<P, Box<dyn ChromaError>>> + '_ {
        move |_| {
            plans.fetch_add(1, Ordering::Relaxed);
            std::future::ready(Err(GetCollectionWithSegmentsError::NotFound(
                collection_id.to_string(),
            )
            .boxed()))
        }
    }

    // A get, a query, a search and a count of a SPANN collection that fail with an error that the executor of distributed
    // Chroma retries read again, as many times as its retry config allows by default, 5; they answer any other error at
    // once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_spann_read_reads_again_on_the_errors_distributed_chroma_retries() {
        use crate::executor::local::FAIL_BEFORE_FILES;
        use chroma_error::ErrorCodes;
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_spann(root.path(), true).await;
        let collection_id = collection_to_stop(&mut frontend).await;
        let fail = |codes: &[ErrorCodes]| {
            FAIL_BEFORE_FILES
                .lock()
                .unwrap()
                .extend(codes.iter().map(|code| (collection_id, *code)));
        };
        let mut wrong = Vec::new();
        for read in [
            SpannRead::Get,
            SpannRead::Query,
            SpannRead::Search,
            SpannRead::Count,
        ] {
            for code in [
                ErrorCodes::Unavailable,
                ErrorCodes::DeadlineExceeded,
                ErrorCodes::Aborted,
                ErrorCodes::ResourceExhausted,
                ErrorCodes::Unknown,
                ErrorCodes::NotFound,
            ] {
                fail(&[code]);
                match spann_read(&mut frontend, collection_id, read).await {
                    Ok(answer) => wrong.extend(
                        differences_from(&answer, 0)
                            .into_iter()
                            .map(|difference| format!("{read:?}, {code:?}: {difference}")),
                    ),
                    Err(err) => wrong.push(format!("{read:?}, {code:?}: {err}")),
                }
            }
            fail(&[ErrorCodes::NotFound; 5]);
            if let Err(err) = spann_read(&mut frontend, collection_id, read).await {
                wrong.push(format!("{read:?}, five NotFound in a row: {err}"));
            }
            fail(&[ErrorCodes::NotFound; 6]);
            if spann_read(&mut frontend, collection_id, read).await.is_ok() {
                wrong.push(format!(
                    "{read:?}, six NotFound in a row: the read answered"
                ));
            }
            fail(&[ErrorCodes::Internal]);
            if spann_read(&mut frontend, collection_id, read).await.is_ok() {
                wrong.push(format!("{read:?}, Internal: the read read again"));
            }
        }
        if FAIL_BEFORE_FILES
            .lock()
            .unwrap()
            .iter()
            .any(|(id, _)| *id == collection_id)
        {
            wrong.push("failures left that no read took".to_string());
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    // The local executor of a frontend of the single node.
    fn local_executor(frontend: &ServiceBasedFrontend) -> &crate::executor::local::LocalExecutor {
        match &frontend.executor {
            crate::executor::Executor::Local(local) => local,
            _ => unreachable!("a frontend of the single node"),
        }
    }

    // The flush of a SPANN collection that the timer runs, at once: the files take the records of its log.
    async fn flush_spann(frontend: &ServiceBasedFrontend, collection_id: CollectionUuid) {
        local_executor(frontend)
            .flush_spann(collection_id)
            .await
            .unwrap();
    }

    // The openings after a flush that ended for the collection: the files of each, and whether it opened them.
    fn warm_ups(
        collection_id: CollectionUuid,
    ) -> Vec<(std::collections::HashMap<String, Vec<String>>, bool)> {
        crate::executor::local::WARMED
            .lock()
            .unwrap()
            .iter()
            .filter(|(id, _, _)| *id == collection_id)
            .map(|(_, files, opened)| (files.clone(), *opened))
            .collect()
    }

    // Whether an opening after a flush ran or runs for the collection.
    fn warm_up_seen(frontend: &ServiceBasedFrontend, collection_id: CollectionUuid) -> bool {
        local_executor(frontend).spann_warm_up_runs(collection_id)
            || !warm_ups(collection_id).is_empty()
    }

    // The end of the openings after a flush of the collection.
    fn warm_up_end(collection_id: CollectionUuid) -> tokio::sync::oneshot::Receiver<()> {
        let (end, ended) = tokio::sync::oneshot::channel();
        crate::executor::local::WARM_UP_ENDS
            .lock()
            .unwrap()
            .push((collection_id, end));
        ended
    }

    // A stop of the next opening after a flush of the collection, before its files: the signal of its stop, and the way
    // to let it go on.
    fn stop_warm_up(
        collection_id: CollectionUuid,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (stopped_tx, stopped) = tokio::sync::oneshot::channel();
        let (go_on, waiting) = tokio::sync::oneshot::channel();
        crate::executor::local::STOP_WARM_UP.lock().unwrap().push(
            crate::executor::local::StopBeforeFiles {
                collection_id,
                stopped: stopped_tx,
                go_on: waiting,
            },
        );
        (stopped, go_on)
    }

    // The files of the record segment of a collection at its last flush, and the files of the roots of its blockfiles
    // under the data path.
    async fn record_roots(
        frontend: &mut ServiceBasedFrontend,
        root: &std::path::Path,
        collection_id: CollectionUuid,
    ) -> (
        std::collections::HashMap<String, Vec<String>>,
        Vec<std::path::PathBuf>,
    ) {
        let files = frontend
            .sysdb_client
            .get_collection_with_segments(None, collection_id)
            .await
            .unwrap()
            .record_segment
            .file_path;
        let roots = files
            .values()
            .flatten()
            .map(|path| {
                let (prefix, id) = chroma_types::Segment::extract_prefix_and_id(path).unwrap();
                root.join(prefix).join("root").join(id.to_string())
            })
            .collect();
        (files, roots)
    }

    // A read of a SPANN collection after a write finds the roots of the files of the write in memory: the flush opened
    // them in the background, as the collection was read since its previous flush. With those files gone, the read
    // still answers.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_spann_read_after_a_write_finds_the_new_files_open() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_spann(root.path(), true).await;
        let collection_id = collection_to_stop(&mut frontend).await;
        spann_read(&mut frontend, collection_id, SpannRead::Get)
            .await
            .unwrap();
        let ended = warm_up_end(collection_id);
        add_and_flush(&mut frontend, collection_id, 10..11, "r").await;
        tokio::time::timeout(STOP_WAIT, ended)
            .await
            .unwrap()
            .unwrap();
        let (files, roots) = record_roots(&mut frontend, root.path(), collection_id).await;
        assert_eq!(warm_ups(collection_id), vec![(files, true)]);
        for path in roots {
            std::fs::remove_file(path).unwrap();
        }
        match spann_read(&mut frontend, collection_id, SpannRead::Get).await {
            Ok(ReadAnswer::Records(records)) => assert_eq!(records[0].len(), 11),
            other => panic!("the read after the write answered {other:?}"),
        }
    }

    // An opening after a write whose files a deletion removed meanwhile fails, which only goes to the log, and leaves
    // nothing behind: a new collection writes and reads as before.
    #[test]
    fn an_opening_after_a_write_whose_files_went_fails_and_leaves_nothing() {
        on_a_large_stack(
            TestRuntime::FourWorkers,
            an_opening_after_a_write_whose_files_went_fails_and_leaves_nothing_impl,
        )
    }

    async fn an_opening_after_a_write_whose_files_went_fails_and_leaves_nothing_impl() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_spann(root.path(), true).await;
        let collection_id = collection_to_stop(&mut frontend).await;
        spann_read(&mut frontend, collection_id, SpannRead::Get)
            .await
            .unwrap();
        let (stopped, go_on) = stop_warm_up(collection_id);
        let ended = warm_up_end(collection_id);
        tokio::time::timeout(
            STOP_WAIT,
            add_and_flush(&mut frontend, collection_id, 10..11, "r"),
        )
        .await
        .unwrap();
        tokio::time::timeout(STOP_WAIT, stopped)
            .await
            .unwrap()
            .unwrap();
        frontend
            .delete_collection(
                DeleteCollectionRequest::try_new(TENANT.into(), DATABASE.into(), "stops".into())
                    .unwrap(),
            )
            .await
            .unwrap();
        let _ = go_on.send(());
        tokio::time::timeout(STOP_WAIT, ended)
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(warm_ups(collection_id).as_slice(), [(_, false)]),
            "{:?}",
            warm_ups(collection_id)
        );
        assert!(!local_executor(&frontend).spann_warm_up_runs(collection_id));
        let other = collection_to_stop(&mut frontend).await;
        spann_read(&mut frontend, other, SpannRead::Get)
            .await
            .unwrap();
        add_and_flush(&mut frontend, other, 10..11, "r").await;
        match spann_read(&mut frontend, other, SpannRead::Get).await {
            Ok(ReadAnswer::Records(records)) => assert_eq!(records[0].len(), 11),
            answer => panic!("the new collection answered {answer:?}"),
        }
    }

    // Writes in a row open one version at a time: while an opening waits, each flush replaces the version to open after
    // it, so that the next opening is of the last write, whose roots the next read finds in memory.
    #[test]
    fn spann_writes_in_a_row_open_the_last_version_only() {
        on_a_large_stack(
            TestRuntime::FourWorkers,
            spann_writes_in_a_row_open_the_last_version_only_impl,
        )
    }

    async fn spann_writes_in_a_row_open_the_last_version_only_impl() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_spann(root.path(), true).await;
        let collection_id = collection_to_stop(&mut frontend).await;
        spann_read(&mut frontend, collection_id, SpannRead::Get)
            .await
            .unwrap();
        let (stopped, go_on) = stop_warm_up(collection_id);
        let ended = warm_up_end(collection_id);
        tokio::time::timeout(
            STOP_WAIT,
            add_and_flush(&mut frontend, collection_id, 10..11, "r"),
        )
        .await
        .unwrap();
        tokio::time::timeout(STOP_WAIT, stopped)
            .await
            .unwrap()
            .unwrap();
        let (first, _) = record_roots(&mut frontend, root.path(), collection_id).await;
        for i in 11..31 {
            tokio::time::timeout(
                STOP_WAIT,
                spann_read(&mut frontend, collection_id, SpannRead::Get),
            )
            .await
            .unwrap()
            .unwrap();
            tokio::time::timeout(
                STOP_WAIT,
                add_and_flush(&mut frontend, collection_id, i..i + 1, "r"),
            )
            .await
            .unwrap();
        }
        assert!(local_executor(&frontend).spann_warm_up_runs(collection_id));
        let (last, roots) = record_roots(&mut frontend, root.path(), collection_id).await;
        let _ = go_on.send(());
        tokio::time::timeout(STOP_WAIT, ended)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(warm_ups(collection_id), vec![(first, true), (last, true)]);
        for path in roots {
            std::fs::remove_file(path).unwrap();
        }
        match spann_read(&mut frontend, collection_id, SpannRead::Get).await {
            Ok(ReadAnswer::Records(records)) => assert_eq!(records[0].len(), 31),
            other => panic!("the read after the writes answered {other:?}"),
        }
    }

    // A read does not wait for the opening after a write: with the opening stopped, the read answers.
    #[test]
    fn a_spann_read_does_not_wait_for_the_opening_after_a_write() {
        on_a_large_stack(
            TestRuntime::FourWorkers,
            a_spann_read_does_not_wait_for_the_opening_after_a_write_impl,
        )
    }

    async fn a_spann_read_does_not_wait_for_the_opening_after_a_write_impl() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_spann(root.path(), true).await;
        let collection_id = collection_to_stop(&mut frontend).await;
        spann_read(&mut frontend, collection_id, SpannRead::Get)
            .await
            .unwrap();
        let (stopped, go_on) = stop_warm_up(collection_id);
        let ended = warm_up_end(collection_id);
        tokio::time::timeout(
            STOP_WAIT,
            add_and_flush(&mut frontend, collection_id, 10..11, "r"),
        )
        .await
        .unwrap();
        tokio::time::timeout(STOP_WAIT, stopped)
            .await
            .unwrap()
            .unwrap();
        match tokio::time::timeout(
            STOP_WAIT,
            spann_read(&mut frontend, collection_id, SpannRead::Get),
        )
        .await
        {
            Ok(Ok(ReadAnswer::Records(records))) => assert_eq!(records[0].len(), 11),
            other => panic!("the read during the opening answered {other:?}"),
        }
        let _ = go_on.send(());
        tokio::time::timeout(STOP_WAIT, ended)
            .await
            .unwrap()
            .unwrap();
    }

    // A write does not wait for the opening after a previous write: with the opening stopped, the write answers.
    #[test]
    fn a_spann_write_does_not_wait_for_the_opening_after_a_write() {
        on_a_large_stack(
            TestRuntime::FourWorkers,
            a_spann_write_does_not_wait_for_the_opening_after_a_write_impl,
        )
    }

    async fn a_spann_write_does_not_wait_for_the_opening_after_a_write_impl() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_spann(root.path(), true).await;
        let collection_id = collection_to_stop(&mut frontend).await;
        spann_read(&mut frontend, collection_id, SpannRead::Get)
            .await
            .unwrap();
        let (stopped, go_on) = stop_warm_up(collection_id);
        let ended = warm_up_end(collection_id);
        tokio::time::timeout(
            STOP_WAIT,
            add_and_flush(&mut frontend, collection_id, 10..11, "r"),
        )
        .await
        .unwrap();
        tokio::time::timeout(STOP_WAIT, stopped)
            .await
            .unwrap()
            .unwrap();
        tokio::time::timeout(
            STOP_WAIT,
            add_and_flush(&mut frontend, collection_id, 11..12, "r"),
        )
        .await
        .unwrap();
        let _ = go_on.send(());
        tokio::time::timeout(STOP_WAIT, ended)
            .await
            .unwrap()
            .unwrap();
    }

    // Only a SPANN collection read since its previous flush opens the files of its next one: a collection that is only
    // written opens nothing, so that it never pushes out of the cache the roots of the collections that are read.
    #[test]
    fn only_a_spann_collection_read_since_its_last_write_opens_the_next() {
        on_a_large_stack(
            TestRuntime::FourWorkers,
            only_a_spann_collection_read_since_its_last_write_opens_the_next_impl,
        )
    }

    async fn only_a_spann_collection_read_since_its_last_write_opens_the_next_impl() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_spann(root.path(), true).await;
        let collection_id = collection_to_stop(&mut frontend).await;
        add_and_flush(&mut frontend, collection_id, 10..11, "r").await;
        assert!(!warm_up_seen(&frontend, collection_id));
        spann_read(&mut frontend, collection_id, SpannRead::Get)
            .await
            .unwrap();
        let ended = warm_up_end(collection_id);
        add_and_flush(&mut frontend, collection_id, 11..12, "r").await;
        tokio::time::timeout(STOP_WAIT, ended)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(warm_ups(collection_id).len(), 1);
        add_and_flush(&mut frontend, collection_id, 12..13, "r").await;
        assert!(!local_executor(&frontend).spann_warm_up_runs(collection_id));
        assert_eq!(warm_ups(collection_id).len(), 1);
    }

    // A write to an HNSW collection opens nothing after it, with the option of SPANN on or off.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_write_to_an_hnsw_collection_opens_nothing_after_it() {
        for spann in [true, false] {
            let root = tempfile::tempdir().unwrap();
            let mut frontend = frontend_with_spann(root.path(), spann).await;
            let collection_id = frontend
                .create_collection(
                    CreateCollectionRequest::try_new(
                        TENANT.to_string(),
                        DatabaseName::new(DATABASE).unwrap(),
                        "hnsw".to_string(),
                        None,
                        None,
                        Some(Schema::new_default(KnnIndex::Hnsw)),
                        false,
                    )
                    .unwrap(),
                )
                .await
                .unwrap()
                .collection_id;
            add_and_flush(&mut frontend, collection_id, 0..10, "r").await;
            spann_read(&mut frontend, collection_id, SpannRead::Get)
                .await
                .unwrap();
            add_and_flush(&mut frontend, collection_id, 10..11, "r").await;
            assert!(!warm_up_seen(&frontend, collection_id), "spann {spann}");
        }
    }

    // An opening after a write on a damaged root fails, which only goes to the log, and the read answers an error, as it
    // did without the opening.
    #[test]
    fn an_opening_after_a_write_on_a_damaged_root_fails_and_the_read_errs() {
        on_a_large_stack(
            TestRuntime::FourWorkers,
            an_opening_after_a_write_on_a_damaged_root_fails_and_the_read_errs_impl,
        )
    }

    async fn an_opening_after_a_write_on_a_damaged_root_fails_and_the_read_errs_impl() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_spann(root.path(), true).await;
        let collection_id = collection_to_stop(&mut frontend).await;
        spann_read(&mut frontend, collection_id, SpannRead::Get)
            .await
            .unwrap();
        let (stopped, go_on) = stop_warm_up(collection_id);
        let ended = warm_up_end(collection_id);
        tokio::time::timeout(
            STOP_WAIT,
            add_and_flush(&mut frontend, collection_id, 10..11, "r"),
        )
        .await
        .unwrap();
        tokio::time::timeout(STOP_WAIT, stopped)
            .await
            .unwrap()
            .unwrap();
        let (_, roots) = record_roots(&mut frontend, root.path(), collection_id).await;
        std::fs::write(&roots[0], b"not a root").unwrap();
        let _ = go_on.send(());
        tokio::time::timeout(STOP_WAIT, ended)
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(warm_ups(collection_id).as_slice(), [(_, false)]),
            "{:?}",
            warm_ups(collection_id)
        );
        assert!(spann_read(&mut frontend, collection_id, SpannRead::Get)
            .await
            .is_err());
    }

    // The deletion of a SPANN collection forgets that it was read since its last flush, as it forgets that its log is
    // applied: the mark of a collection deleted after a read does not stay until a restart.
    #[tokio::test]
    async fn the_deletion_of_a_spann_collection_forgets_its_read() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_spann(root.path(), true).await;
        let collection_id = collection_to_stop(&mut frontend).await;
        spann_read(&mut frontend, collection_id, SpannRead::Get)
            .await
            .unwrap();
        assert!(local_executor(&frontend).spann_marked_read(collection_id));
        frontend
            .delete_collection(
                DeleteCollectionRequest::try_new(TENANT.into(), DATABASE.into(), "stops".into())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert!(!local_executor(&frontend).spann_marked_read(collection_id));
    }

    // The adaptive number of probes of a SPANN query takes the records of the record segment, as distributed Chroma takes
    // those of its last compaction, not the offsets that deleted records leave behind; without adaptive probes, the count
    // is not read.
    #[tokio::test]
    async fn the_adaptive_probes_of_spann_take_the_records_of_the_record_segment() {
        let root = tempfile::tempdir().unwrap();
        let registry = Registry::new();
        let mut frontend = frontend_with_spann_registry(root.path(), true, &registry).await;
        let collection_id = collection_to_stop(&mut frontend).await;
        frontend
            .delete(
                DeleteCollectionRecordsRequest::try_new(
                    TENANT.to_string(),
                    DATABASE.to_string(),
                    collection_id,
                    Some((5..10).map(|i| format!("r{i}")).collect()),
                    None,
                    None,
                )
                .unwrap(),
                String::new(),
            )
            .await
            .unwrap();
        flush_spann(&frontend, collection_id).await;
        let segments = frontend
            .sysdb_client
            .get_collection_with_segments(None, collection_id)
            .await
            .unwrap();
        let manager = registry
            .get::<chroma_segment::local_segment_manager::LocalSegmentManager>()
            .unwrap();
        let provider = manager.spann_provider().unwrap();
        let shard = chroma_types::SegmentShard::try_from((&segments.record_segment, 0)).unwrap();
        let records = chroma_segment::blockfile_record::RecordSegmentReaderShard::from_segment(
            &shard,
            &provider.blockfile_provider,
            None,
        )
        .await
        .unwrap();
        let adaptive = crate::executor::local::spann_probe_records(true, &records)
            .await
            .unwrap();
        let fixed = crate::executor::local::spann_probe_records(false, &records)
            .await
            .unwrap();
        assert_eq!((adaptive, fixed), (5, 0));
    }

    // A get and a query of a SPANN collection load the blocks of their records and read them at once, as the projection
    // of distributed Chroma does: each record keeps its document, metadata and embedding, and the records keep the order
    // of the get, by row, and of the query, by distance.
    #[tokio::test]
    async fn spann_reads_answer_each_record_with_its_data_in_order() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_spann(root.path(), true).await;
        let collection_id = frontend
            .create_collection(
                CreateCollectionRequest::try_new(
                    TENANT.to_string(),
                    DatabaseName::new(DATABASE).unwrap(),
                    "projection".to_string(),
                    None,
                    None,
                    Some(Schema::new_default(KnnIndex::Spann)),
                    false,
                )
                .unwrap(),
            )
            .await
            .unwrap()
            .collection_id;
        let embedding = |i: usize| vec![i as f32, (i as f32).sin()];
        let metadata = |i: usize| {
            chroma_types::Metadata::from([
                ("i".to_string(), MetadataValue::Int(i as i64)),
                ("s".to_string(), MetadataValue::Str(format!("v{i}"))),
            ])
        };
        frontend
            .add(
                AddCollectionRecordsRequest::try_new(
                    TENANT.to_string(),
                    DATABASE.to_string(),
                    collection_id,
                    (0..300).map(|i| format!("r{i}")).collect(),
                    (0..300).map(embedding).collect(),
                    Some((0..300).map(|i| Some(format!("document r{i}"))).collect()),
                    None,
                    Some((0..300).map(|i| Some(metadata(i))).collect()),
                )
                .unwrap(),
            )
            .await
            .unwrap();
        flush_spann(&frontend, collection_id).await;
        let number = |id: &str| id[1..].parse::<usize>().unwrap();
        let get = frontend
            .get(
                GetRequest::try_new(
                    TENANT.to_string(),
                    DATABASE.to_string(),
                    collection_id,
                    None,
                    None,
                    None,
                    0,
                    chroma_types::IncludeList(vec![
                        chroma_types::Include::Document,
                        chroma_types::Include::Metadata,
                        chroma_types::Include::Embedding,
                    ]),
                )
                .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            get.ids,
            (0..300).map(|i| format!("r{i}")).collect::<Vec<_>>()
        );
        let documents = get.documents.unwrap();
        let metadatas = get.metadatas.unwrap();
        let embeddings = get.embeddings.unwrap();
        for (at, id) in get.ids.iter().enumerate() {
            let i = number(id);
            assert_eq!(documents[at], Some(format!("document r{i}")), "{id}");
            assert_eq!(metadatas[at], Some(metadata(i)), "{id}");
            assert_eq!(embeddings[at], embedding(i), "{id}");
        }
        for include in [
            vec![
                chroma_types::Include::Document,
                chroma_types::Include::Metadata,
                chroma_types::Include::Embedding,
                chroma_types::Include::Distance,
            ],
            vec![chroma_types::Include::Distance],
        ] {
            let query = frontend
                .query(
                    QueryRequest::try_new(
                        TENANT.to_string(),
                        DATABASE.to_string(),
                        collection_id,
                        None,
                        None,
                        vec![embedding(150)],
                        20,
                        chroma_types::IncludeList(include.clone()),
                    )
                    .unwrap(),
                )
                .await
                .unwrap();
            let ids = &query.ids[0];
            assert_eq!(ids.len(), 20, "{include:?}");
            assert_eq!(ids[0], "r150", "{include:?}");
            let distances = query.distances.unwrap()[0]
                .iter()
                .map(|distance| distance.unwrap())
                .collect::<Vec<_>>();
            assert!(
                distances.windows(2).all(|pair| pair[0] <= pair[1]),
                "{include:?}: {distances:?}"
            );
            // Each record comes with its own distance, the squared distance of its embedding to the query in the space
            // l2 of the collection: a record in the place of another has the distance of the other.
            for (at, id) in ids.iter().enumerate() {
                let (record, target) = (embedding(number(id)), embedding(150));
                let expected = (record[0] - target[0]).powi(2) + (record[1] - target[1]).powi(2);
                assert!(
                    (distances[at] - expected).abs() <= 1e-3 * expected.max(1.0),
                    "{include:?}: {id} at {at} has the distance {}, not {expected}",
                    distances[at]
                );
            }
            if let (Some(documents), Some(metadatas), Some(embeddings)) =
                (query.documents, query.metadatas, query.embeddings)
            {
                for (at, id) in ids.iter().enumerate() {
                    let i = number(id);
                    assert_eq!(documents[0][at], Some(format!("document r{i}")), "{id}");
                    assert_eq!(metadatas[0][at], Some(metadata(i)), "{id}");
                    assert_eq!(embeddings[0][at], Some(embedding(i)), "{id}");
                }
            }
        }
    }

    // A SPANN read reads again as the retry of the config of its executor says, as a read of distributed Chroma does:
    // with one attempt more at most, a second NotFound in a row is the answer.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_spann_read_reads_again_as_the_config_of_its_executor_says() {
        use crate::executor::local::FAIL_BEFORE_FILES;
        use chroma_error::ErrorCodes;
        let root = tempfile::tempdir().unwrap();
        let executor = crate::executor::config::LocalExecutorConfig {
            spann: true,
            retry: crate::executor::config::RetryConfig {
                factor: 1.0,
                min_delay_ms: 1,
                max_delay_ms: 1,
                max_attempts: 1,
                jitter: false,
            },
            ..Default::default()
        };
        let mut frontend =
            frontend_with_local_executor(root.path(), executor, &Registry::new()).await;
        let collection_id = collection_to_stop(&mut frontend).await;
        let fail = |count: usize| {
            FAIL_BEFORE_FILES
                .lock()
                .unwrap()
                .extend(std::iter::repeat_n(
                    (collection_id, ErrorCodes::NotFound),
                    count,
                ));
        };
        fail(1);
        let once = spann_read(&mut frontend, collection_id, SpannRead::Get).await;
        fail(2);
        let twice = spann_read(&mut frontend, collection_id, SpannRead::Get).await;
        assert!(once.is_ok(), "{once:?}");
        assert!(twice.is_err(), "{twice:?}");
    }

    // A write to a SPANN collection whose last flush cannot be read is rejected before it reaches the log, as a write to
    // an HNSW collection whose index cannot be read: once the files are back, nothing of it is there.
    #[tokio::test]
    async fn a_spann_write_on_unreadable_files_leaves_nothing() {
        let root = tempfile::tempdir().unwrap();
        let saved = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_spann(root.path(), true).await;
        let collection_id = spann_collection_with_records(&mut frontend, "spann-unreadable").await;
        let record_segment = frontend
            .sysdb_client
            .get_collection_with_segments(None, collection_id)
            .await
            .unwrap()
            .record_segment
            .id
            .to_string();
        drop(frontend);
        // The roots of the blockfiles of the record segment, moved away while no server runs, so that no cache holds
        // them.
        let roots = files_under(&root.path().join("tenant"))
            .into_iter()
            .filter_map(|file| file.parent().map(|folder| folder.to_path_buf()))
            .find(|folder| {
                folder.ends_with("root")
                    && folder
                        .parent()
                        .is_some_and(|segment| segment.ends_with(&record_segment))
            })
            .unwrap();
        copy_folder(&roots, &saved.path().join("root"));
        std::fs::remove_dir_all(&roots).unwrap();
        let mut frontend = frontend_with_spann(root.path(), true).await;
        let written = frontend
            .add(
                AddCollectionRecordsRequest::try_new(
                    TENANT.to_string(),
                    DATABASE.to_string(),
                    collection_id,
                    vec!["x".to_string()],
                    vec![vec![0.5, 0.5]],
                    None,
                    None,
                    None,
                )
                .unwrap(),
            )
            .await;
        assert!(written.is_err());
        copy_folder(&saved.path().join("root"), &roots);
        let got = frontend
            .get(
                GetRequest::try_new(
                    TENANT.to_string(),
                    DATABASE.to_string(),
                    collection_id,
                    Some(vec!["x".to_string()]),
                    None,
                    None,
                    0,
                    chroma_types::IncludeList(vec![]),
                )
                .unwrap(),
            )
            .await
            .unwrap();
        assert!(
            got.ids.is_empty(),
            "the write that failed is in the collection: {:?}",
            got.ids
        );
    }

    // The deletion of an HNSW collection does not look into the folders of SPANN segments: what one of them holds does
    // not keep the deletion of the HNSW index pending. Here a SPANN segment folder holds a file with the name of the
    // HNSW segment, which a walk of every SPANN folder for that name trips on.
    #[tokio::test]
    async fn an_hnsw_deletion_does_not_walk_the_spann_folders() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_spann(root.path(), true).await;
        let spann = spann_collection_with_records(&mut frontend, "spann-near").await;
        let hnsw = create_collection_for(&mut frontend, TENANT, DATABASE, "hnsw-deleted").await;
        add_record(&mut frontend, &hnsw, "a").await;
        let hnsw_segment = frontend
            .sysdb_client
            .get_collection_with_segments(None, hnsw.collection_id)
            .await
            .unwrap()
            .vector_segment
            .id
            .to_string();
        let spann_segments = files_under(&root.path().join("tenant"))
            .into_iter()
            .find(|file| file.to_string_lossy().contains(&spann.to_string()))
            .and_then(|file| {
                file.ancestors()
                    .find(|folder| folder.ends_with("segment"))
                    .map(|folder| folder.to_path_buf())
            })
            .unwrap();
        std::fs::write(spann_segments.join(&hnsw_segment), b"").unwrap();
        frontend
            .delete_collection(delete_collection_request("hnsw-deleted"))
            .await
            .unwrap();
        frontend.executor.cleanup_deleted_indexes().await.unwrap();
        assert_eq!(pending_cleanups(root.path()), 0);
    }

    // The deletion of a SPANN collection looks for its segments in the folder of that collection only: a walk of the
    // folders of every collection for each segment made a deletion of a database go over them once for each segment.
    // Here the folder of another SPANN collection holds a folder with the name of a segment of the deleted one, which
    // such a walk removes.
    #[tokio::test]
    async fn a_spann_deletion_looks_only_in_the_folder_of_its_collection() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = frontend_with_spann(root.path(), true).await;
        let other = spann_collection_with_records(&mut frontend, "spann-other").await;
        let deleted = spann_collection_with_records(&mut frontend, "spann-deleted").await;
        let deleted_segment = frontend
            .sysdb_client
            .get_collection_with_segments(None, deleted)
            .await
            .unwrap()
            .vector_segment
            .id
            .to_string();
        let other_segments = files_under(&root.path().join("tenant"))
            .into_iter()
            .find(|file| file.to_string_lossy().contains(&other.to_string()))
            .and_then(|file| {
                file.ancestors()
                    .find(|folder| folder.ends_with("segment"))
                    .map(|folder| folder.to_path_buf())
            })
            .unwrap();
        let marker = other_segments.join(&deleted_segment).join("marker");
        std::fs::create_dir(marker.parent().unwrap()).unwrap();
        std::fs::write(&marker, b"").unwrap();
        frontend
            .delete_collection(delete_collection_request("spann-deleted"))
            .await
            .unwrap();
        assert!(marker.exists());
        assert!(files_under(&root.path().join("tenant"))
            .iter()
            .all(|file| !file.to_string_lossy().contains(&deleted.to_string())));
    }

    #[tokio::test]
    async fn a_collection_created_again_before_the_sweep_is_new_and_works() {
        let root = tempfile::tempdir().unwrap();
        let mut frontend = persistent_frontend(root.path()).await;
        let old = create_collection_for(&mut frontend, TENANT, DATABASE, "again").await;
        add_record(&mut frontend, &old, "old").await;
        assert_eq!(index_folders(root.path()).len(), 1);
        frontend
            .delete_collection(delete_collection_request("again"))
            .await
            .unwrap();
        assert_eq!(pending_cleanups(root.path()), 1);
        let new = create_collection_for(&mut frontend, TENANT, DATABASE, "again").await;
        assert_ne!(new.collection_id, old.collection_id);
        assert_eq!(count_records(&mut frontend, &new).await, 0);
        add_record(&mut frontend, &new, "new").await;
        // The sweep takes out the row of the old collection and leaves the files of the new one.
        frontend.executor.cleanup_deleted_indexes().await.unwrap();
        assert_eq!(pending_cleanups(root.path()), 0);
        assert_eq!(index_folders(root.path()).len(), 1);
        add_record(&mut frontend, &new, "newer").await;
        assert_eq!(count_records(&mut frontend, &new).await, 2);
    }

    // The records of a collection, added a thousand at a time, with embeddings of two dimensions.
    async fn add_records(
        frontend: &mut ServiceBasedFrontend,
        collection: CollectionUuid,
        n: usize,
    ) {
        for start in (0..n).step_by(1000) {
            let ids: Vec<usize> = (start..n.min(start + 1000)).collect();
            frontend
                .add(
                    AddCollectionRecordsRequest::try_new(
                        TENANT.to_string(),
                        DATABASE.to_string(),
                        collection,
                        ids.iter().map(|i| format!("r{i}")).collect(),
                        ids.iter()
                            .map(|i| vec![*i as f32, (*i as f32).sin()])
                            .collect(),
                        None,
                        None,
                        None,
                    )
                    .unwrap(),
                )
                .await
                .unwrap();
        }
    }

    // The collection of that name as a user reads it, by its name.
    async fn collection_named(
        frontend: &mut ServiceBasedFrontend,
        name: &str,
    ) -> Option<Collection> {
        frontend
            .sysdb_client
            .get_collections(GetCollectionsOptions {
                name: Some(name.to_string()),
                tenant: Some(TENANT.to_string()),
                database_or_topology: Some(DatabaseOrTopology::Database(
                    DatabaseName::new(DATABASE).unwrap(),
                )),
                ..Default::default()
            })
            .await
            .unwrap()
            .pop()
    }

    fn fork_request(source: CollectionUuid, name: &str) -> ForkCollectionRequest {
        ForkCollectionRequest::try_new(
            TENANT.to_string(),
            DATABASE.to_string(),
            source,
            name.to_string(),
        )
        .unwrap()
    }

    // A fork stopped halfway, as by a kill of the server: the database closes under the copy once the catalog has the
    // target. After the restart the fork is not there, and the same fork can be done again, whole.
    #[tokio::test]
    async fn a_fork_stopped_halfway_is_not_there_after_the_restart() {
        let root = tempfile::tempdir().unwrap();
        let registry = Registry::new();
        let mut frontend = ServiceBasedFrontend::try_from_config(
            &(persistent_config(root.path(), false), System::new()),
            &registry,
        )
        .await
        .unwrap();
        let source = create_collection_for(&mut frontend, TENANT, DATABASE, "fork_source").await;
        add_records(&mut frontend, source.collection_id, 5000).await;
        let mut forking = frontend.clone();
        let source_id = source.collection_id;
        let fork = tokio::spawn(async move {
            forking
                .fork_collection(fork_request(source_id, "halfway"))
                .await
        });
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            while !catalog_has(&root.path().join("chroma.sqlite3"), "halfway") {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the fork wrote no target in the catalog");
        close_the_database(&registry).await;
        assert!(
            !fork.is_finished() || fork.await.unwrap().is_err(),
            "the fork ended before the stop: the test needs a longer copy"
        );
        drop(frontend);

        let mut frontend = persistent_frontend(root.path()).await;
        assert!(collection_named(&mut frontend, "halfway").await.is_none());
        let fork = frontend
            .fork_collection(fork_request(source.collection_id, "halfway"))
            .await
            .unwrap();
        assert_eq!(count_records(&mut frontend, &fork).await, 5000);
    }

    // A fork whose client goes away during the copy, as one that times out: the copy goes on, and the fork, once a user
    // sees it, has every record of the source.
    #[tokio::test]
    async fn a_fork_whose_client_goes_away_has_every_record_afterwards() {
        let mut frontend = sqlite_frontend().await;
        let source = create_collection_for(&mut frontend, TENANT, DATABASE, "fork_source").await;
        add_records(&mut frontend, source.collection_id, 5000).await;
        let given_up = tokio::time::timeout(
            std::time::Duration::from_millis(100),
            frontend.fork_collection(fork_request(source.collection_id, "given_up")),
        )
        .await;
        assert!(
            given_up.is_err(),
            "the fork answered before the client went away: the test needs a longer copy"
        );
        let forked = tokio::time::timeout(std::time::Duration::from_secs(120), async {
            loop {
                if let Some(forked) = collection_named(&mut frontend, "given_up").await {
                    return forked;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the fork never showed");
        assert_eq!(count_records(&mut frontend, &forked).await, 5000);
    }

    async fn create_collection_for(
        frontend: &mut ServiceBasedFrontend,
        tenant: &str,
        database: &str,
        name: &str,
    ) -> Collection {
        frontend
            .create_collection(
                CreateCollectionRequest::try_new(
                    tenant.to_string(),
                    DatabaseName::new(database).unwrap(),
                    name.to_string(),
                    None,
                    None,
                    None,
                    false,
                )
                .unwrap(),
            )
            .await
            .unwrap()
    }

    async fn seeded_collection() -> (ServiceBasedFrontend, Collection) {
        let mut frontend = sqlite_frontend().await;
        let collection =
            create_collection_for(&mut frontend, TENANT, DATABASE, "tenant_guard").await;

        frontend
            .add(
                AddCollectionRecordsRequest::try_new(
                    TENANT.to_string(),
                    DATABASE.to_string(),
                    collection.collection_id,
                    vec!["id1".to_string()],
                    vec![vec![1.0, 2.0]],
                    None,
                    None,
                    None,
                )
                .unwrap(),
            )
            .await
            .unwrap();

        (frontend, collection)
    }

    fn where_id_equals(id: &str) -> Where {
        Where::Metadata(MetadataExpression {
            key: "id".to_string(),
            comparison: MetadataComparison::Primitive(
                PrimitiveOperator::Equal,
                MetadataValue::Str(id.to_string()),
            ),
        })
    }

    #[tokio::test]
    async fn test_default_sqlite_segments() {
        // Creating a collection in SQLite should result in two segments.
        let registry = Registry::new();
        let system = System::new();
        let config = FrontendConfig::sqlite_in_memory();
        let mut frontend = ServiceBasedFrontend::try_from_config(&(config, system), &registry)
            .await
            .unwrap();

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

        let mut sysdb: SysDb = registry.get().unwrap();
        let segments = sysdb
            .get_segments(None, None, None, collection.collection_id)
            .await
            .unwrap();

        assert_eq!(segments.len(), 2);
        assert!(segments
            .iter()
            .any(|s| s.r#type == SegmentType::Sqlite && s.scope == SegmentScope::METADATA));
        assert!(segments.iter().any(
            |s| s.r#type == SegmentType::HnswLocalPersisted && s.scope == SegmentScope::VECTOR
        ));
    }

    #[tokio::test]
    async fn read_paths_reject_collection_from_other_tenant() {
        let (mut frontend, collection) = seeded_collection().await;

        let get_err = frontend
            .get(
                GetRequest::try_new(
                    OTHER_TENANT.to_string(),
                    DATABASE.to_string(),
                    collection.collection_id,
                    Some(vec!["id1".to_string()]),
                    None,
                    Some(10),
                    0,
                    chroma_types::IncludeList::default_get(),
                )
                .unwrap(),
            )
            .await
            .err()
            .unwrap();
        assert_eq!(get_err.code(), ErrorCodes::NotFound);

        let query_err = frontend
            .query(
                QueryRequest::try_new(
                    OTHER_TENANT.to_string(),
                    DATABASE.to_string(),
                    collection.collection_id,
                    None,
                    None,
                    vec![vec![1.0, 2.0, 3.0]],
                    10,
                    chroma_types::IncludeList::default_query(),
                )
                .unwrap(),
            )
            .await
            .err()
            .unwrap();
        assert_eq!(query_err.code(), ErrorCodes::NotFound);

        let search_err = frontend
            .search(
                SearchRequest::try_new(
                    OTHER_TENANT.to_string(),
                    DATABASE.to_string(),
                    collection.collection_id,
                    vec![SearchPayload::default()],
                    chroma_types::plan::ReadLevel::default(),
                )
                .unwrap(),
            )
            .await
            .err()
            .unwrap();
        assert_eq!(search_err.code(), ErrorCodes::NotFound);

        let count_err = frontend
            .count(
                CountRequest::try_new(
                    OTHER_TENANT.to_string(),
                    DATABASE.to_string(),
                    collection.collection_id,
                    chroma_types::plan::ReadLevel::default(),
                )
                .unwrap(),
            )
            .await
            .err()
            .unwrap();
        assert_eq!(count_err.code(), ErrorCodes::NotFound);
    }

    #[tokio::test]
    async fn search_with_a_dense_query_of_another_dimension_answers_as_the_query() {
        let (mut frontend, collection) = seeded_collection().await;
        let query_err = frontend
            .query(
                QueryRequest::try_new(
                    TENANT.to_string(),
                    DATABASE.to_string(),
                    collection.collection_id,
                    None,
                    None,
                    vec![vec![1.0, 2.0, 3.0]],
                    10,
                    chroma_types::IncludeList::default_query(),
                )
                .unwrap(),
            )
            .await
            .err()
            .unwrap();
        let search_err = frontend
            .search(
                SearchRequest::try_new(
                    TENANT.to_string(),
                    DATABASE.to_string(),
                    collection.collection_id,
                    vec![SearchPayload {
                        rank: chroma_types::operator::Rank {
                            expr: Some(chroma_types::operator::RankExpr::Knn {
                                query: chroma_types::operator::QueryVector::Dense(vec![
                                    1.0, 2.0, 3.0,
                                ]),
                                key: chroma_types::operator::Key::Embedding,
                                limit: 10,
                                default: None,
                                return_rank: false,
                            }),
                        },
                        ..Default::default()
                    }],
                    chroma_types::plan::ReadLevel::default(),
                )
                .unwrap(),
            )
            .await
            .err()
            .unwrap();
        assert_eq!(search_err.code(), ErrorCodes::InvalidArgument);
        assert_eq!(search_err.to_string(), query_err.to_string());
    }

    #[tokio::test]
    async fn indexing_status_on_a_single_node_has_nothing_waiting() {
        async fn status(
            frontend: &mut ServiceBasedFrontend,
            collection_id: CollectionUuid,
        ) -> Result<IndexStatusResponse, IndexStatusError> {
            frontend
                .indexing_status(
                    TENANT.to_string(),
                    DatabaseName::new(DATABASE).unwrap(),
                    collection_id,
                )
                .await
        }
        let (mut frontend, collection) = seeded_collection().await;
        let seeded = status(&mut frontend, collection.collection_id)
            .await
            .unwrap();
        assert_eq!(
            (
                seeded.op_indexing_progress,
                seeded.num_unindexed_ops,
                seeded.num_indexed_ops,
                seeded.total_ops
            ),
            (1.0, 0, 1, 1)
        );
        // An empty collection answers as on Chroma Cloud.
        let empty = create_collection_for(&mut frontend, TENANT, DATABASE, "nothing_yet").await;
        let empty = status(&mut frontend, empty.collection_id).await.unwrap();
        assert_eq!(
            (
                empty.op_indexing_progress,
                empty.num_unindexed_ops,
                empty.num_indexed_ops,
                empty.total_ops
            ),
            (1.0, 0, 0, 0)
        );
        let missing = status(&mut frontend, CollectionUuid::new())
            .await
            .err()
            .unwrap();
        assert_eq!(missing.code(), ErrorCodes::NotFound);
    }

    #[tokio::test]
    async fn write_paths_reject_collection_from_other_tenant() {
        let (mut frontend, collection) = seeded_collection().await;

        let add_err = frontend
            .add(
                AddCollectionRecordsRequest::try_new(
                    OTHER_TENANT.to_string(),
                    DATABASE.to_string(),
                    collection.collection_id,
                    vec!["id2".to_string()],
                    vec![vec![3.0, 4.0]],
                    None,
                    None,
                    None,
                )
                .unwrap(),
            )
            .await
            .err()
            .unwrap();
        assert_eq!(add_err.code(), ErrorCodes::NotFound);

        let update_err = frontend
            .update(
                UpdateCollectionRecordsRequest::try_new(
                    OTHER_TENANT.to_string(),
                    DATABASE.to_string(),
                    collection.collection_id,
                    vec!["id1".to_string()],
                    Some(vec![Some(vec![3.0, 4.0])]),
                    None,
                    None,
                    None,
                )
                .unwrap(),
            )
            .await
            .err()
            .unwrap();
        assert_eq!(update_err.code(), ErrorCodes::NotFound);

        let upsert_err = frontend
            .upsert(
                UpsertCollectionRecordsRequest::try_new(
                    OTHER_TENANT.to_string(),
                    DATABASE.to_string(),
                    collection.collection_id,
                    vec!["id1".to_string()],
                    vec![vec![3.0, 4.0]],
                    None,
                    None,
                    None,
                )
                .unwrap(),
            )
            .await
            .err()
            .unwrap();
        assert_eq!(upsert_err.code(), ErrorCodes::NotFound);

        let delete_by_id_err = frontend
            .delete(
                DeleteCollectionRecordsRequest::try_new(
                    OTHER_TENANT.to_string(),
                    DATABASE.to_string(),
                    collection.collection_id,
                    Some(vec!["id1".to_string()]),
                    None,
                    None,
                )
                .unwrap(),
                "test-region".to_string(),
            )
            .await
            .err()
            .unwrap();
        assert_eq!(delete_by_id_err.code(), ErrorCodes::NotFound);

        let delete_by_where_err = frontend
            .delete(
                DeleteCollectionRecordsRequest::try_new(
                    OTHER_TENANT.to_string(),
                    DATABASE.to_string(),
                    collection.collection_id,
                    None,
                    Some(where_id_equals("id1")),
                    Some(1),
                )
                .unwrap(),
                "test-region".to_string(),
            )
            .await
            .err()
            .unwrap();
        assert_eq!(delete_by_where_err.code(), ErrorCodes::NotFound);
    }

    #[tokio::test]
    async fn collection_id_paths_reject_collection_from_other_database() {
        let (mut frontend, collection) = seeded_collection().await;

        let get_err = frontend
            .get(
                GetRequest::try_new(
                    TENANT.to_string(),
                    OTHER_DATABASE.to_string(),
                    collection.collection_id,
                    Some(vec!["id1".to_string()]),
                    None,
                    Some(10),
                    0,
                    chroma_types::IncludeList::default_get(),
                )
                .unwrap(),
            )
            .await
            .err()
            .unwrap();
        assert_eq!(get_err.code(), ErrorCodes::NotFound);

        let cached_err = frontend
            .get_cached_collection_for_tenant(
                DatabaseName::new(OTHER_DATABASE).unwrap(),
                collection.collection_id,
                TENANT,
            )
            .await
            .err()
            .unwrap();
        assert_eq!(cached_err.code(), ErrorCodes::NotFound);
    }

    #[tokio::test]
    async fn collection_metadata_paths_reject_collection_from_other_tenant() {
        let (mut frontend, collection) = seeded_collection().await;

        let index_err = frontend
            .indexing_status(
                OTHER_TENANT.to_string(),
                DatabaseName::new(DATABASE).unwrap(),
                collection.collection_id,
            )
            .await
            .err()
            .unwrap();
        assert_eq!(index_err.code(), ErrorCodes::NotFound);

        let fork_err = frontend
            .fork_collection(
                ForkCollectionRequest::try_new(
                    OTHER_TENANT.to_string(),
                    DATABASE.to_string(),
                    collection.collection_id,
                    "forked_tenant_guard".to_string(),
                )
                .unwrap(),
            )
            .await
            .err()
            .unwrap();
        assert_eq!(fork_err.code(), ErrorCodes::NotFound);
    }

    // The fork on a single node, as measured on Chroma Cloud: the records with all their fields, the configuration and
    // the metadata of the collection, writes that stay on their side, one lineage for the fork count, and the errors.
    #[tokio::test]
    async fn local_fork_copies_records_and_stays_independent() {
        let mut frontend = sqlite_frontend().await;
        let source = create_collection_for(&mut frontend, TENANT, DATABASE, "fork_source").await;
        let mut metadata = chroma_types::Metadata::new();
        metadata.insert(
            "topic".to_string(),
            MetadataValue::Str("animals".to_string()),
        );
        metadata.insert(
            "tags".to_string(),
            MetadataValue::StringArray(vec!["a".to_string()]),
        );
        frontend
            .add(
                AddCollectionRecordsRequest::try_new(
                    TENANT.to_string(),
                    DATABASE.to_string(),
                    source.collection_id,
                    vec!["a".to_string(), "b".to_string()],
                    vec![vec![1.0, 0.0], vec![0.0, 1.0]],
                    Some(vec![Some("first".to_string()), None]),
                    Some(vec![Some("s3://bucket/a".to_string()), None]),
                    Some(vec![Some(metadata), None]),
                )
                .unwrap(),
            )
            .await
            .unwrap();
        let fork = |source: CollectionUuid, name: &str| {
            ForkCollectionRequest::try_new(
                TENANT.to_string(),
                DATABASE.to_string(),
                source,
                name.to_string(),
            )
            .unwrap()
        };
        let forked = frontend
            .fork_collection(fork(source.collection_id, "fork_target"))
            .await
            .unwrap();
        assert_ne!(forked.collection_id, source.collection_id);
        assert_eq!(forked.name, "fork_target");
        assert_eq!(forked.metadata, source.metadata);
        assert_eq!(forked.dimension, Some(2));

        let all = |collection_id: CollectionUuid| {
            GetRequest::try_new(
                TENANT.to_string(),
                DATABASE.to_string(),
                collection_id,
                None,
                None,
                None,
                0,
                chroma_types::IncludeList(vec![
                    Include::Document,
                    Include::Embedding,
                    Include::Metadata,
                    Include::Uri,
                ]),
            )
            .unwrap()
        };
        let source_records = frontend.get(all(source.collection_id)).await.unwrap();
        let forked_records = frontend.get(all(forked.collection_id)).await.unwrap();
        assert_eq!(forked_records.ids, vec!["a".to_string(), "b".to_string()]);
        assert_eq!(
            serde_json::to_value(&forked_records).unwrap(),
            serde_json::to_value(&source_records).unwrap()
        );

        // Writes after the fork stay on their side.
        frontend
            .delete(
                DeleteCollectionRecordsRequest::try_new(
                    TENANT.to_string(),
                    DATABASE.to_string(),
                    forked.collection_id,
                    Some(vec!["b".to_string()]),
                    None,
                    None,
                )
                .unwrap(),
                "test-region".to_string(),
            )
            .await
            .unwrap();
        assert_eq!(
            frontend.get(all(source.collection_id)).await.unwrap().ids,
            vec!["a".to_string(), "b".to_string()]
        );
        assert_eq!(
            frontend.get(all(forked.collection_id)).await.unwrap().ids,
            vec!["a".to_string()]
        );

        // A fork of the fork belongs to the same lineage, which keeps counting after a deletion.
        let second = frontend
            .fork_collection(fork(forked.collection_id, "fork_of_fork"))
            .await
            .unwrap();
        for collection_id in [
            source.collection_id,
            forked.collection_id,
            second.collection_id,
        ] {
            assert_eq!(frontend.fork_count(collection_id).await.unwrap(), 2);
        }

        let exists = frontend
            .fork_collection(fork(source.collection_id, "fork_target"))
            .await
            .err()
            .unwrap();
        assert_eq!(exists.code(), ErrorCodes::AlreadyExists);
        assert_eq!(
            exists.to_string(),
            "Collection [fork_target] already exists"
        );
        let missing = CollectionUuid::new();
        let not_found = frontend
            .fork_collection(fork(missing, "fork_of_missing"))
            .await
            .err()
            .unwrap();
        assert_eq!(not_found.code(), ErrorCodes::NotFound);
        let count_not_found = frontend.fork_count(missing).await.err().unwrap();
        assert_eq!(
            count_not_found.to_string(),
            format!("Collection [{missing}] does not exist")
        );
    }

    #[tokio::test]
    async fn attached_function_paths_reject_collection_from_other_tenant() {
        let (mut frontend, collection) = seeded_collection().await;
        let collection_id = collection.collection_id.to_string();

        let attach_err = frontend
            .attach_function(
                OTHER_TENANT.to_string(),
                DatabaseName::new(DATABASE).unwrap(),
                collection_id.clone(),
                AttachFunctionRequest::try_new(
                    "fn1".to_string(),
                    "record_counter".to_string(),
                    "fn1_output".to_string(),
                    serde_json::json!({}),
                )
                .unwrap(),
            )
            .await
            .err()
            .unwrap();
        assert_eq!(attach_err.code(), ErrorCodes::NotFound);

        let get_err = frontend
            .get_attached_function(
                OTHER_TENANT.to_string(),
                DatabaseName::new(DATABASE).unwrap(),
                collection_id.clone(),
                "fn1".to_string(),
            )
            .await
            .err()
            .unwrap();
        assert_eq!(get_err.code(), ErrorCodes::NotFound);

        let add_input_err = frontend
            .add_attached_function_input(
                OTHER_TENANT.to_string(),
                DatabaseName::new(DATABASE).unwrap(),
                collection_id.clone(),
                "dummy_async".to_string(),
                AddAttachedFunctionInputRequest::try_new(collection.collection_id).unwrap(),
            )
            .await
            .err()
            .unwrap();
        assert_eq!(add_input_err.code(), ErrorCodes::NotFound);

        let detach_err = frontend
            .detach_function(
                OTHER_TENANT.to_string(),
                DatabaseName::new(DATABASE).unwrap(),
                collection_id,
                "fn1".to_string(),
                DetachFunctionRequest::try_new(false).unwrap(),
            )
            .await
            .err()
            .unwrap();
        assert_eq!(detach_err.code(), ErrorCodes::NotFound);
    }

    #[test]
    fn attached_function_collection_lookup_preserves_transient_error_code() {
        let lookup_error = GetCollectionError::Internal(Box::new(chroma_error::TonicError(
            tonic::Status::unavailable("sysdb unavailable"),
        )));

        let mapped = ServiceBasedFrontend::map_get_attached_function_collection_error(lookup_error);

        assert_eq!(mapped.code(), ErrorCodes::Unavailable);
    }

    #[tokio::test]
    async fn test_k8s_integration_default_distributed_segments() {
        // Creating a collection in distributed should result in three segments.
        // TODO: this should use our official Rust HTTP client, once we have one
        let client = reqwest::Client::new();
        let create_response = client
            .post("http://localhost:8000/api/v2/tenants/default_tenant/databases/default_database/collections")
            .json(
                &CreateCollectionPayload { name: Uuid::new_v4().to_string(), configuration: None, schema: None, metadata: None, get_or_create: false },
            )
            .send()
            .await
            .unwrap();

        assert_eq!(create_response.status(), 200);
        let collection: Collection = create_response.json().await.unwrap();

        let registry = Registry::new();
        let sysdb_config = chroma_sysdb::SysDbConfig::Grpc(GrpcSysDbConfig {
            host: "localhost".to_string(),
            port: 50051,
            ..Default::default()
        });
        let mut sysdb = SysDb::try_from_config(&(sysdb_config, None), &registry)
            .await
            .unwrap();
        let segments = sysdb
            .get_segments(None, None, None, collection.collection_id)
            .await
            .unwrap();

        assert_eq!(segments.len(), 3);
        assert!(segments.iter().any(
            |s| s.r#type == SegmentType::BlockfileMetadata && s.scope == SegmentScope::METADATA
        ));
        assert!(
            segments.iter().any(
                |s| s.r#type == SegmentType::HnswDistributed && s.scope == SegmentScope::VECTOR
            ) || segments
                .iter()
                .any(|s| s.r#type == SegmentType::Spann && s.scope == SegmentScope::VECTOR)
        );
        assert!(segments
            .iter()
            .any(|s| s.r#type == SegmentType::BlockfileRecord && s.scope == SegmentScope::RECORD));
    }

    #[tokio::test]
    async fn test_k8s_integration_function_constants() {
        // Validate that hardcoded Rust function constants match the live database.
        // This prevents drift between constants and database migrations.
        use chroma_types::{
            FUNCTION_COUNT_TO_FILE_ASYNC_ID, FUNCTION_COUNT_TO_FILE_ASYNC_NAME,
            FUNCTION_DUMMY_ASYNC_ID, FUNCTION_DUMMY_ASYNC_NAME, FUNCTION_HTTP_CURRENTS_ID,
            FUNCTION_HTTP_CURRENTS_NAME, FUNCTION_HTTP_GENERATE_ID, FUNCTION_HTTP_GENERATE_NAME,
            FUNCTION_RECORD_COUNTER_ID, FUNCTION_RECORD_COUNTER_NAME, FUNCTION_REVISION_HISTORY_ID,
            FUNCTION_REVISION_HISTORY_NAME, FUNCTION_STATISTICS_ID, FUNCTION_STATISTICS_NAME,
        };
        use std::collections::HashMap;

        // Map of function names to their expected UUID constants
        // Add new functions here as they are added to rust/types/src/functions.rs
        let expected_functions: HashMap<&str, uuid::Uuid> = [
            (FUNCTION_RECORD_COUNTER_NAME, FUNCTION_RECORD_COUNTER_ID),
            (FUNCTION_STATISTICS_NAME, FUNCTION_STATISTICS_ID),
            (FUNCTION_DUMMY_ASYNC_NAME, FUNCTION_DUMMY_ASYNC_ID),
            (
                FUNCTION_COUNT_TO_FILE_ASYNC_NAME,
                FUNCTION_COUNT_TO_FILE_ASYNC_ID,
            ),
            (FUNCTION_HTTP_GENERATE_NAME, FUNCTION_HTTP_GENERATE_ID),
            (FUNCTION_HTTP_CURRENTS_NAME, FUNCTION_HTTP_CURRENTS_ID),
            (FUNCTION_REVISION_HISTORY_NAME, FUNCTION_REVISION_HISTORY_ID),
        ]
        .iter()
        .cloned()
        .collect();

        // Connect to sysdb via gRPC
        let registry = Registry::new();
        let sysdb_config = chroma_sysdb::SysDbConfig::Grpc(GrpcSysDbConfig {
            host: "localhost".to_string(),
            port: 50051,
            ..Default::default()
        });
        let mut sysdb = SysDb::try_from_config(&(sysdb_config, None), &registry)
            .await
            .unwrap();

        // Get all functions from the database via gRPC
        let functions = sysdb.get_all_functions().await.unwrap();

        // Verify count matches expectations
        assert_eq!(
            functions.len(),
            expected_functions.len(),
            "Function count mismatch. If you added a new function to migrations, \
             rebuild Rust (cargo build -p chroma-types) to auto-generate constants and update this test. \
             Expected: {}, Actual: {}",
            expected_functions.len(),
            functions.len()
        );

        // Verify each function constant matches the database
        for (function_name, expected_uuid) in &expected_functions {
            let db_function = functions
                .iter()
                .find(|(name, _)| name == function_name)
                .unwrap_or_else(|| panic!("Function '{}' not found in database", function_name));

            assert_eq!(
                *expected_uuid, db_function.1,
                "Function '{}' UUID mismatch. Code: {}, DB: {}",
                function_name, expected_uuid, db_function.1
            );
        }

        println!(
            "Verified {} function(s) match database",
            expected_functions.len()
        );
    }

    #[test]
    fn test_crn_parsing() {
        use chroma_types::GetCollectionByCrnRequest;

        let result = GetCollectionByCrnRequest::try_new("tenant1:db1:coll1".to_string());
        assert!(result.is_ok());
        let request = result.unwrap();
        assert_eq!(request.parsed_crn.tenant_resource_name, "tenant1");
        assert_eq!(request.parsed_crn.database_name, "db1");
        assert_eq!(request.parsed_crn.collection_name, "coll1");

        assert!(GetCollectionByCrnRequest::try_new("tenant1:coll1".to_string()).is_err());
        assert!(GetCollectionByCrnRequest::try_new("tenant1".to_string()).is_err());
        assert!(GetCollectionByCrnRequest::try_new("tenant1:db1:coll1:extra".to_string()).is_err());
        assert!(GetCollectionByCrnRequest::try_new("".to_string()).is_err());
        assert!(GetCollectionByCrnRequest::try_new("tenant1:db1:".to_string()).is_err());
        assert!(GetCollectionByCrnRequest::try_new("tenant1:db1:coll1:".to_string()).is_err());
        assert!(GetCollectionByCrnRequest::try_new(":db1:coll1".to_string()).is_err());
        assert!(GetCollectionByCrnRequest::try_new(":db1:coll1:".to_string()).is_err());
        assert!(GetCollectionByCrnRequest::try_new(":db1::".to_string()).is_err());
    }

    #[tokio::test]
    async fn test_k8s_integration_indexing_status_basic() {
        // Test the indexing status endpoint for a newly created collection
        let client = reqwest::Client::new();
        let create_response = client
            .post("http://localhost:8000/api/v2/tenants/default_tenant/databases/default_database/collections")
            .json(
                &CreateCollectionPayload {
                    name: Uuid::new_v4().to_string(),
                    configuration: None,
                    schema: None,
                    metadata: None,
                    get_or_create: false
                },
            )
            .send()
            .await
            .unwrap();

        assert_eq!(create_response.status(), 200);
        let collection: Collection = create_response.json().await.unwrap();

        let status_url = format!(
            "http://localhost:8000/api/v2/tenants/default_tenant/databases/default_database/collections/{}/indexing_status",
            collection.collection_id
        );
        let status_response = client.get(&status_url).send().await.unwrap();

        let status_code = status_response.status();
        if status_code != 200 {
            let body = status_response.text().await.unwrap();
            panic!(
                "Expected 200, got {}. URL: {}. Response: {}",
                status_code, status_url, body
            );
        }
        let status: IndexStatusResponse = status_response.json().await.unwrap();

        assert_eq!(status.num_indexed_ops, 0);
        assert_eq!(status.num_unindexed_ops, 0);
        assert_eq!(status.total_ops, 0);
        assert_eq!(status.op_indexing_progress, 1.0);
    }

    mod group_by_tests {
        use super::*;
        use chroma_types::MetadataValue;

        fn make_record(
            id: &str,
            score: Option<f32>,
            meta: Vec<(&str, MetadataValue)>,
        ) -> SearchRecord {
            let metadata = if meta.is_empty() {
                None
            } else {
                Some(meta.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
            };
            SearchRecord {
                id: id.to_string(),
                document: None,
                embedding: None,
                metadata,
                score,
            }
        }

        fn make_payload_with_group_by(
            group_key: &str,
            agg: Aggregate,
            limit: Option<u32>,
            select_keys: Vec<Key>,
        ) -> SearchPayload {
            SearchPayload {
                filter: Filter::default(),
                rank: Default::default(),
                group_by: GroupBy {
                    keys: vec![Key::MetadataField(group_key.into())],
                    aggregate: Some(agg),
                },
                limit: Limit { offset: 0, limit },
                select: Select {
                    keys: select_keys.into_iter().collect(),
                },
            }
        }

        // ---- Tests for GroupBy::metadata_keys() ----

        #[test]
        fn test_metadata_keys_includes_group_and_aggregate() {
            let gb = GroupBy {
                keys: vec![Key::MetadataField("category".into()), Key::Score],
                aggregate: Some(Aggregate::MinK {
                    keys: vec![Key::Score, Key::MetadataField("priority".into())],
                    k: 2,
                }),
            };
            let keys = gb.metadata_keys();
            assert_eq!(keys.len(), 2);
            assert!(keys.contains(&Key::MetadataField("category".into())));
            assert!(keys.contains(&Key::MetadataField("priority".into())));
        }

        #[test]
        fn test_metadata_keys_deduplicates() {
            let gb = GroupBy {
                keys: vec![Key::MetadataField("color".into())],
                aggregate: Some(Aggregate::MinK {
                    keys: vec![Key::MetadataField("color".into())],
                    k: 1,
                }),
            };
            assert_eq!(gb.metadata_keys().len(), 1);
        }

        // ---- Tests for finalize_merged_payloads ----

        #[test]
        fn test_post_merge_applies_group_by_on_cross_shard_records() {
            let payloads = vec![make_payload_with_group_by(
                "color",
                Aggregate::MinK {
                    keys: vec![Key::Score],
                    k: 1,
                },
                Some(10),
                vec![Key::Score],
            )];
            let mut merged = vec![SearchPayloadResult {
                records: vec![
                    make_record(
                        "s0_red",
                        Some(0.5),
                        vec![("color", MetadataValue::Str("red".into()))],
                    ),
                    make_record(
                        "s0_blue",
                        Some(0.3),
                        vec![("color", MetadataValue::Str("blue".into()))],
                    ),
                    make_record(
                        "s1_red",
                        Some(0.2),
                        vec![("color", MetadataValue::Str("red".into()))],
                    ),
                    make_record(
                        "s1_blue",
                        Some(0.8),
                        vec![("color", MetadataValue::Str("blue".into()))],
                    ),
                ],
            }];
            let orig_selects = vec![Select {
                keys: [Key::Score].into_iter().collect(),
            }];
            let orig_limits = vec![Limit {
                offset: 0,
                limit: Some(10),
            }];

            ServiceBasedFrontend::finalize_merged_payloads(
                &payloads,
                &mut merged,
                Some(&orig_selects),
                &orig_limits,
            );

            assert_eq!(
                merged[0].records.len(),
                2,
                "should keep exactly 1 per group"
            );
            assert_eq!(merged[0].records[0].id, "s1_red"); // 0.2
            assert_eq!(merged[0].records[1].id, "s0_blue"); // 0.3
        }

        #[test]
        fn test_post_merge_strips_extra_metadata_and_score() {
            let payloads = vec![make_payload_with_group_by(
                "color",
                Aggregate::MinK {
                    keys: vec![Key::Score],
                    k: 1,
                },
                Some(10),
                vec![Key::Document],
            )];
            let mut merged = vec![SearchPayloadResult {
                records: vec![make_record(
                    "a",
                    Some(0.1),
                    vec![("color", MetadataValue::Str("red".into()))],
                )],
            }];
            let orig_selects = vec![Select {
                keys: [Key::Document].into_iter().collect(),
            }];
            let orig_limits = vec![Limit {
                offset: 0,
                limit: Some(10),
            }];

            ServiceBasedFrontend::finalize_merged_payloads(
                &payloads,
                &mut merged,
                Some(&orig_selects),
                &orig_limits,
            );

            assert_eq!(merged[0].records.len(), 1);
            assert!(merged[0].records[0].score.is_none());
            let meta = merged[0].records[0].metadata.as_ref();
            assert!(
                meta.is_none() || !meta.unwrap().contains_key("color"),
                "extra group-by metadata key should be stripped"
            );
        }

        #[test]
        fn test_post_merge_preserves_score_if_originally_selected() {
            let payloads = vec![make_payload_with_group_by(
                "color",
                Aggregate::MinK {
                    keys: vec![Key::Score],
                    k: 1,
                },
                Some(10),
                vec![Key::Score, Key::Document],
            )];
            let mut merged = vec![SearchPayloadResult {
                records: vec![make_record(
                    "a",
                    Some(0.1),
                    vec![("color", MetadataValue::Str("red".into()))],
                )],
            }];
            let orig_selects = vec![Select {
                keys: [Key::Score, Key::Document].into_iter().collect(),
            }];
            let orig_limits = vec![Limit {
                offset: 0,
                limit: Some(10),
            }];

            ServiceBasedFrontend::finalize_merged_payloads(
                &payloads,
                &mut merged,
                Some(&orig_selects),
                &orig_limits,
            );

            assert!(merged[0].records[0].score.is_some());
        }

        #[test]
        fn test_post_merge_applies_original_offset_limit() {
            let payloads = vec![make_payload_with_group_by(
                "cat",
                Aggregate::MinK {
                    keys: vec![Key::Score],
                    k: 1,
                },
                Some(1),
                vec![Key::Score],
            )];
            let mut merged = vec![SearchPayloadResult {
                records: vec![
                    make_record(
                        "a",
                        Some(0.1),
                        vec![("cat", MetadataValue::Str("x".into()))],
                    ),
                    make_record(
                        "b",
                        Some(0.2),
                        vec![("cat", MetadataValue::Str("y".into()))],
                    ),
                    make_record(
                        "c",
                        Some(0.3),
                        vec![("cat", MetadataValue::Str("z".into()))],
                    ),
                ],
            }];
            let orig_selects = vec![Select {
                keys: [Key::Score].into_iter().collect(),
            }];
            let orig_limits = vec![Limit {
                offset: 1,
                limit: Some(1),
            }];

            ServiceBasedFrontend::finalize_merged_payloads(
                &payloads,
                &mut merged,
                Some(&orig_selects),
                &orig_limits,
            );

            assert_eq!(merged[0].records.len(), 1);
            assert_eq!(merged[0].records[0].id, "b");
        }

        #[test]
        fn test_post_merge_no_group_by_payload_unchanged() {
            let payloads = vec![SearchPayload {
                filter: Filter::default(),
                rank: Default::default(),
                group_by: GroupBy::default(),
                limit: Limit {
                    offset: 0,
                    limit: Some(2),
                },
                select: Select {
                    keys: [Key::Score].into_iter().collect(),
                },
            }];
            let mut merged = vec![SearchPayloadResult {
                records: vec![
                    make_record("c", Some(0.3), vec![]),
                    make_record("a", Some(0.1), vec![]),
                    make_record("b", Some(0.2), vec![]),
                ],
            }];
            let orig_selects = vec![Select {
                keys: [Key::Score].into_iter().collect(),
            }];
            let orig_limits = vec![Limit {
                offset: 0,
                limit: Some(2),
            }];

            ServiceBasedFrontend::finalize_merged_payloads(
                &payloads,
                &mut merged,
                Some(&orig_selects),
                &orig_limits,
            );

            assert_eq!(merged[0].records.len(), 2);
            assert_eq!(merged[0].records[0].id, "a");
            assert_eq!(merged[0].records[1].id, "b");
        }

        #[test]
        fn test_post_merge_max_k_keeps_highest() {
            let payloads = vec![make_payload_with_group_by(
                "cat",
                Aggregate::MaxK {
                    keys: vec![Key::Score],
                    k: 1,
                },
                Some(10),
                vec![Key::Score],
            )];
            let mut merged = vec![SearchPayloadResult {
                records: vec![
                    make_record(
                        "lo",
                        Some(0.1),
                        vec![("cat", MetadataValue::Str("g".into()))],
                    ),
                    make_record(
                        "hi",
                        Some(0.9),
                        vec![("cat", MetadataValue::Str("g".into()))],
                    ),
                ],
            }];
            let orig_selects = vec![Select {
                keys: [Key::Score].into_iter().collect(),
            }];
            let orig_limits = vec![Limit {
                offset: 0,
                limit: Some(10),
            }];

            ServiceBasedFrontend::finalize_merged_payloads(
                &payloads,
                &mut merged,
                Some(&orig_selects),
                &orig_limits,
            );

            assert_eq!(merged[0].records.len(), 1);
            assert_eq!(merged[0].records[0].id, "hi");
        }

        #[test]
        fn test_post_merge_missing_metadata_null_group() {
            let payloads = vec![make_payload_with_group_by(
                "color",
                Aggregate::MinK {
                    keys: vec![Key::Score],
                    k: 1,
                },
                Some(10),
                vec![Key::Score],
            )];
            let mut merged = vec![SearchPayloadResult {
                records: vec![
                    make_record(
                        "red1",
                        Some(0.5),
                        vec![("color", MetadataValue::Str("red".into()))],
                    ),
                    make_record(
                        "red2",
                        Some(0.1),
                        vec![("color", MetadataValue::Str("red".into()))],
                    ),
                    make_record("no_color1", Some(0.3), vec![]),
                    make_record("no_color2", Some(0.2), vec![]),
                ],
            }];
            let orig_selects = vec![Select {
                keys: [Key::Score].into_iter().collect(),
            }];
            let orig_limits = vec![Limit {
                offset: 0,
                limit: Some(10),
            }];

            ServiceBasedFrontend::finalize_merged_payloads(
                &payloads,
                &mut merged,
                Some(&orig_selects),
                &orig_limits,
            );

            assert_eq!(merged[0].records.len(), 2, "one per group: red + null");
            let ids: Vec<&str> = merged[0].records.iter().map(|r| r.id.as_str()).collect();
            assert!(ids.contains(&"red2"), "red group: lowest score 0.1");
            assert!(ids.contains(&"no_color2"), "null group: lowest score 0.2");
        }

        #[test]
        fn test_post_merge_multiple_group_keys() {
            let payloads = vec![SearchPayload {
                filter: Filter::default(),
                rank: Default::default(),
                group_by: GroupBy {
                    keys: vec![
                        Key::MetadataField("color".into()),
                        Key::MetadataField("size".into()),
                    ],
                    aggregate: Some(Aggregate::MinK {
                        keys: vec![Key::Score],
                        k: 1,
                    }),
                },
                limit: Limit {
                    offset: 0,
                    limit: Some(10),
                },
                select: Select {
                    keys: [Key::Score].into_iter().collect(),
                },
            }];
            let mut merged = vec![SearchPayloadResult {
                records: vec![
                    make_record(
                        "rs",
                        Some(0.1),
                        vec![
                            ("color", MetadataValue::Str("red".into())),
                            ("size", MetadataValue::Str("S".into())),
                        ],
                    ),
                    make_record(
                        "rs2",
                        Some(0.5),
                        vec![
                            ("color", MetadataValue::Str("red".into())),
                            ("size", MetadataValue::Str("S".into())),
                        ],
                    ),
                    make_record(
                        "rl",
                        Some(0.2),
                        vec![
                            ("color", MetadataValue::Str("red".into())),
                            ("size", MetadataValue::Str("L".into())),
                        ],
                    ),
                    make_record(
                        "bs",
                        Some(0.3),
                        vec![
                            ("color", MetadataValue::Str("blue".into())),
                            ("size", MetadataValue::Str("S".into())),
                        ],
                    ),
                ],
            }];
            let orig_selects = vec![Select {
                keys: [Key::Score].into_iter().collect(),
            }];
            let orig_limits = vec![Limit {
                offset: 0,
                limit: Some(10),
            }];

            ServiceBasedFrontend::finalize_merged_payloads(
                &payloads,
                &mut merged,
                Some(&orig_selects),
                &orig_limits,
            );

            assert_eq!(
                merged[0].records.len(),
                3,
                "groups: (red,S), (red,L), (blue,S)"
            );
            let ids: Vec<&str> = merged[0].records.iter().map(|r| r.id.as_str()).collect();
            assert!(ids.contains(&"rs"), "(red,S) min score -> rs at 0.1");
            assert!(ids.contains(&"rl"), "(red,L) only entry");
            assert!(ids.contains(&"bs"), "(blue,S) only entry");
            assert!(!ids.contains(&"rs2"), "rs2 dropped by MinK k=1");
        }

        #[test]
        fn test_post_merge_mixed_payloads() {
            let payloads = vec![
                make_payload_with_group_by(
                    "color",
                    Aggregate::MinK {
                        keys: vec![Key::Score],
                        k: 1,
                    },
                    Some(10),
                    vec![Key::Score],
                ),
                SearchPayload {
                    filter: Filter::default(),
                    rank: Default::default(),
                    group_by: GroupBy::default(),
                    limit: Limit {
                        offset: 0,
                        limit: Some(10),
                    },
                    select: Select {
                        keys: [Key::Score].into_iter().collect(),
                    },
                },
            ];
            let mut merged = vec![
                SearchPayloadResult {
                    records: vec![
                        make_record(
                            "r1",
                            Some(0.5),
                            vec![("color", MetadataValue::Str("red".into()))],
                        ),
                        make_record(
                            "r2",
                            Some(0.1),
                            vec![("color", MetadataValue::Str("red".into()))],
                        ),
                    ],
                },
                SearchPayloadResult {
                    records: vec![
                        make_record("b", Some(0.9), vec![]),
                        make_record("a", Some(0.1), vec![]),
                    ],
                },
            ];
            let orig_selects = vec![
                Select {
                    keys: [Key::Score].into_iter().collect(),
                },
                Select {
                    keys: [Key::Score].into_iter().collect(),
                },
            ];
            let orig_limits = vec![
                Limit {
                    offset: 0,
                    limit: Some(10),
                },
                Limit {
                    offset: 0,
                    limit: Some(10),
                },
            ];

            ServiceBasedFrontend::finalize_merged_payloads(
                &payloads,
                &mut merged,
                Some(&orig_selects),
                &orig_limits,
            );

            assert_eq!(merged[0].records.len(), 1, "group-by payload: 1 per group");
            assert_eq!(merged[0].records[0].id, "r2");

            assert_eq!(merged[1].records.len(), 2, "non-group-by payload: all kept");
            assert_eq!(merged[1].records[0].id, "a", "sorted by score");
            assert_eq!(merged[1].records[1].id, "b");
        }

        #[test]
        fn test_post_merge_aggregate_by_metadata_field() {
            let payloads = vec![make_payload_with_group_by(
                "color",
                Aggregate::MinK {
                    keys: vec![Key::MetadataField("priority".into())],
                    k: 1,
                },
                Some(10),
                vec![Key::Score],
            )];
            let mut merged = vec![SearchPayloadResult {
                records: vec![
                    make_record(
                        "r_hi",
                        Some(0.1),
                        vec![
                            ("color", MetadataValue::Str("red".into())),
                            ("priority", MetadataValue::Int(10)),
                        ],
                    ),
                    make_record(
                        "r_lo",
                        Some(0.9),
                        vec![
                            ("color", MetadataValue::Str("red".into())),
                            ("priority", MetadataValue::Int(1)),
                        ],
                    ),
                ],
            }];
            let orig_selects = vec![Select {
                keys: [Key::Score].into_iter().collect(),
            }];
            let orig_limits = vec![Limit {
                offset: 0,
                limit: Some(10),
            }];

            ServiceBasedFrontend::finalize_merged_payloads(
                &payloads,
                &mut merged,
                Some(&orig_selects),
                &orig_limits,
            );

            assert_eq!(merged[0].records.len(), 1);
            assert_eq!(
                merged[0].records[0].id, "r_lo",
                "MinK by priority keeps lowest priority (1)"
            );
        }

        #[test]
        fn test_post_merge_k_greater_than_one() {
            let payloads = vec![make_payload_with_group_by(
                "color",
                Aggregate::MinK {
                    keys: vec![Key::Score],
                    k: 2,
                },
                Some(10),
                vec![Key::Score],
            )];
            let mut merged = vec![SearchPayloadResult {
                records: vec![
                    make_record(
                        "r1",
                        Some(0.1),
                        vec![("color", MetadataValue::Str("red".into()))],
                    ),
                    make_record(
                        "r2",
                        Some(0.2),
                        vec![("color", MetadataValue::Str("red".into()))],
                    ),
                    make_record(
                        "r3",
                        Some(0.3),
                        vec![("color", MetadataValue::Str("red".into()))],
                    ),
                    make_record(
                        "b1",
                        Some(0.4),
                        vec![("color", MetadataValue::Str("blue".into()))],
                    ),
                    make_record(
                        "b2",
                        Some(0.5),
                        vec![("color", MetadataValue::Str("blue".into()))],
                    ),
                    make_record(
                        "b3",
                        Some(0.6),
                        vec![("color", MetadataValue::Str("blue".into()))],
                    ),
                ],
            }];
            let orig_selects = vec![Select {
                keys: [Key::Score].into_iter().collect(),
            }];
            let orig_limits = vec![Limit {
                offset: 0,
                limit: Some(10),
            }];

            ServiceBasedFrontend::finalize_merged_payloads(
                &payloads,
                &mut merged,
                Some(&orig_selects),
                &orig_limits,
            );

            assert_eq!(merged[0].records.len(), 4, "2 per group, 2 groups");
            let ids: Vec<&str> = merged[0].records.iter().map(|r| r.id.as_str()).collect();
            assert!(ids.contains(&"r1"));
            assert!(ids.contains(&"r2"));
            assert!(!ids.contains(&"r3"), "r3 dropped by k=2");
            assert!(ids.contains(&"b1"));
            assert!(ids.contains(&"b2"));
            assert!(!ids.contains(&"b3"), "b3 dropped by k=2");
        }

        #[test]
        fn test_post_merge_strip_preserves_user_requested_metadata() {
            let payloads = vec![SearchPayload {
                filter: Filter::default(),
                rank: Default::default(),
                group_by: GroupBy {
                    keys: vec![Key::MetadataField("category".into())],
                    aggregate: Some(Aggregate::MinK {
                        keys: vec![Key::Score],
                        k: 1,
                    }),
                },
                limit: Limit {
                    offset: 0,
                    limit: Some(10),
                },
                select: Select {
                    keys: [
                        Key::Score,
                        Key::MetadataField("color".into()),
                        Key::MetadataField("size".into()),
                    ]
                    .into_iter()
                    .collect(),
                },
            }];
            let mut merged = vec![SearchPayloadResult {
                records: vec![make_record(
                    "a",
                    Some(0.1),
                    vec![
                        ("category", MetadataValue::Str("X".into())),
                        ("color", MetadataValue::Str("red".into())),
                        ("size", MetadataValue::Str("L".into())),
                    ],
                )],
            }];
            let orig_selects = vec![Select {
                keys: [
                    Key::Score,
                    Key::MetadataField("color".into()),
                    Key::MetadataField("size".into()),
                ]
                .into_iter()
                .collect(),
            }];
            let orig_limits = vec![Limit {
                offset: 0,
                limit: Some(10),
            }];

            ServiceBasedFrontend::finalize_merged_payloads(
                &payloads,
                &mut merged,
                Some(&orig_selects),
                &orig_limits,
            );

            let meta = merged[0].records[0].metadata.as_ref().unwrap();
            assert!(
                meta.contains_key("color"),
                "user-requested metadata preserved"
            );
            assert!(
                meta.contains_key("size"),
                "user-requested metadata preserved"
            );
            assert!(
                !meta.contains_key("category"),
                "injected group-by key stripped"
            );
            assert!(merged[0].records[0].score.is_some(), "score preserved");
        }

        #[test]
        fn test_finalize_no_group_by_score_not_selected_sorts_then_strips() {
            let payloads = vec![SearchPayload {
                filter: Filter::default(),
                rank: Default::default(),
                group_by: GroupBy::default(),
                limit: Limit {
                    offset: 0,
                    limit: Some(2),
                },
                select: Select {
                    keys: [Key::Document].into_iter().collect(),
                },
            }];
            let mut merged = vec![SearchPayloadResult {
                records: vec![
                    make_record("c", Some(0.3), vec![]),
                    make_record("a", Some(0.1), vec![]),
                    make_record("b", Some(0.2), vec![]),
                ],
            }];
            let orig_selects = vec![Select {
                keys: [Key::Document].into_iter().collect(),
            }];
            let orig_limits = vec![Limit {
                offset: 0,
                limit: Some(2),
            }];

            ServiceBasedFrontend::finalize_merged_payloads(
                &payloads,
                &mut merged,
                Some(&orig_selects),
                &orig_limits,
            );

            assert_eq!(merged[0].records.len(), 2);
            assert_eq!(merged[0].records[0].id, "a", "sorted by score before strip");
            assert_eq!(merged[0].records[1].id, "b");
            assert!(
                merged[0].records[0].score.is_none(),
                "score stripped after sort"
            );
            assert!(merged[0].records[1].score.is_none());
        }

        #[test]
        fn test_finalize_no_augmentation_skips_stripping() {
            let payloads = vec![SearchPayload {
                filter: Filter::default(),
                rank: Default::default(),
                group_by: GroupBy::default(),
                limit: Limit {
                    offset: 0,
                    limit: Some(10),
                },
                select: Select {
                    keys: [Key::Score].into_iter().collect(),
                },
            }];
            let mut merged = vec![SearchPayloadResult {
                records: vec![
                    make_record("b", Some(0.2), vec![]),
                    make_record("a", Some(0.1), vec![]),
                ],
            }];
            let orig_limits = vec![Limit {
                offset: 0,
                limit: Some(10),
            }];

            ServiceBasedFrontend::finalize_merged_payloads(
                &payloads,
                &mut merged,
                None,
                &orig_limits,
            );

            assert_eq!(merged[0].records[0].id, "a", "sorted by score");
            assert_eq!(merged[0].records[1].id, "b");
            assert!(merged[0].records[0].score.is_some(), "score not stripped");
            assert!(merged[0].records[1].score.is_some());
        }

        #[test]
        fn test_finalize_group_by_without_original_selects() {
            let payloads = vec![make_payload_with_group_by(
                "color",
                Aggregate::MinK {
                    keys: vec![Key::Score],
                    k: 1,
                },
                Some(10),
                vec![Key::Score],
            )];
            let mut merged = vec![SearchPayloadResult {
                records: vec![
                    make_record(
                        "r1",
                        Some(0.5),
                        vec![("color", MetadataValue::Str("red".into()))],
                    ),
                    make_record(
                        "r2",
                        Some(0.1),
                        vec![("color", MetadataValue::Str("red".into()))],
                    ),
                    make_record(
                        "b1",
                        Some(0.3),
                        vec![("color", MetadataValue::Str("blue".into()))],
                    ),
                ],
            }];
            let orig_limits = vec![Limit {
                offset: 0,
                limit: Some(10),
            }];

            ServiceBasedFrontend::finalize_merged_payloads(
                &payloads,
                &mut merged,
                None,
                &orig_limits,
            );

            assert_eq!(merged[0].records.len(), 2, "group-by still applied");
            assert_eq!(merged[0].records[0].id, "r2");
            assert_eq!(merged[0].records[1].id, "b1");
            assert!(
                merged[0].records[0].score.is_some(),
                "no stripping without original_selects"
            );
        }

        #[test]
        fn test_finalize_with_none_scores() {
            let payloads = vec![SearchPayload {
                filter: Filter::default(),
                rank: Default::default(),
                group_by: GroupBy::default(),
                limit: Limit {
                    offset: 0,
                    limit: Some(10),
                },
                select: Select {
                    keys: [Key::Document].into_iter().collect(),
                },
            }];
            let mut merged = vec![SearchPayloadResult {
                records: vec![
                    make_record("a", None, vec![]),
                    make_record("b", Some(0.5), vec![]),
                    make_record("c", None, vec![]),
                ],
            }];
            let orig_limits = vec![Limit {
                offset: 0,
                limit: Some(10),
            }];

            ServiceBasedFrontend::finalize_merged_payloads(
                &payloads,
                &mut merged,
                None,
                &orig_limits,
            );

            assert_eq!(merged[0].records.len(), 3, "all records kept");
        }

        #[test]
        fn test_finalize_empty_records() {
            let payloads = vec![make_payload_with_group_by(
                "color",
                Aggregate::MinK {
                    keys: vec![Key::Score],
                    k: 1,
                },
                Some(10),
                vec![Key::Score],
            )];
            let mut merged = vec![SearchPayloadResult { records: vec![] }];
            let orig_selects = vec![Select {
                keys: [Key::Score].into_iter().collect(),
            }];
            let orig_limits = vec![Limit {
                offset: 0,
                limit: Some(10),
            }];

            ServiceBasedFrontend::finalize_merged_payloads(
                &payloads,
                &mut merged,
                Some(&orig_selects),
                &orig_limits,
            );

            assert!(merged[0].records.is_empty());
        }

        #[test]
        fn test_finalize_offset_exceeds_records() {
            let payloads = vec![SearchPayload {
                filter: Filter::default(),
                rank: Default::default(),
                group_by: GroupBy::default(),
                limit: Limit {
                    offset: 100,
                    limit: Some(10),
                },
                select: Select {
                    keys: [Key::Score].into_iter().collect(),
                },
            }];
            let mut merged = vec![SearchPayloadResult {
                records: vec![
                    make_record("a", Some(0.1), vec![]),
                    make_record("b", Some(0.2), vec![]),
                ],
            }];
            let orig_limits = vec![Limit {
                offset: 100,
                limit: Some(10),
            }];

            ServiceBasedFrontend::finalize_merged_payloads(
                &payloads,
                &mut merged,
                None,
                &orig_limits,
            );

            assert!(
                merged[0].records.is_empty(),
                "offset past end returns empty"
            );
        }

        #[test]
        fn test_finalize_key_metadata_skips_stripping() {
            let payloads = vec![SearchPayload {
                filter: Filter::default(),
                rank: Default::default(),
                group_by: GroupBy {
                    keys: vec![Key::MetadataField("category".into())],
                    aggregate: Some(Aggregate::MinK {
                        keys: vec![Key::Score],
                        k: 1,
                    }),
                },
                limit: Limit {
                    offset: 0,
                    limit: Some(10),
                },
                select: Select {
                    keys: [Key::Metadata, Key::Score].into_iter().collect(),
                },
            }];
            let mut merged = vec![SearchPayloadResult {
                records: vec![
                    make_record(
                        "a",
                        Some(0.1),
                        vec![
                            ("category", MetadataValue::Str("X".into())),
                            ("color", MetadataValue::Str("red".into())),
                        ],
                    ),
                    make_record(
                        "b",
                        Some(0.2),
                        vec![
                            ("category", MetadataValue::Str("Y".into())),
                            ("color", MetadataValue::Str("blue".into())),
                        ],
                    ),
                ],
            }];
            let orig_selects = vec![Select {
                keys: [Key::Metadata, Key::Score].into_iter().collect(),
            }];
            let orig_limits = vec![Limit {
                offset: 0,
                limit: Some(10),
            }];

            ServiceBasedFrontend::finalize_merged_payloads(
                &payloads,
                &mut merged,
                Some(&orig_selects),
                &orig_limits,
            );

            assert_eq!(merged[0].records.len(), 2);
            let meta_a = merged[0].records[0].metadata.as_ref().unwrap();
            assert!(
                meta_a.contains_key("category"),
                "category kept with Key::Metadata"
            );
            assert!(
                meta_a.contains_key("color"),
                "color kept with Key::Metadata"
            );
            assert!(merged[0].records[0].score.is_some());
        }

        // ---- Direct tests for apply_group_by ----

        #[test]
        fn test_apply_group_by_basic_min_k() {
            let group_by = GroupBy {
                keys: vec![Key::MetadataField("color".into())],
                aggregate: Some(Aggregate::MinK {
                    keys: vec![Key::Score],
                    k: 1,
                }),
            };
            let mut records = vec![
                make_record(
                    "r1",
                    Some(0.5),
                    vec![("color", MetadataValue::Str("red".into()))],
                ),
                make_record(
                    "r2",
                    Some(0.1),
                    vec![("color", MetadataValue::Str("red".into()))],
                ),
                make_record(
                    "b1",
                    Some(0.3),
                    vec![("color", MetadataValue::Str("blue".into()))],
                ),
                make_record(
                    "b2",
                    Some(0.9),
                    vec![("color", MetadataValue::Str("blue".into()))],
                ),
            ];

            ServiceBasedFrontend::apply_group_by(&mut records, &group_by);

            assert_eq!(records.len(), 2, "one per group");
            let ids: Vec<&str> = records.iter().map(|r| r.id.as_str()).collect();
            assert!(ids.contains(&"r2"), "red: lowest score 0.1");
            assert!(ids.contains(&"b1"), "blue: lowest score 0.3");
        }

        #[test]
        fn test_apply_group_by_inactive_is_noop() {
            let group_by = GroupBy::default();
            let mut records = vec![
                make_record("a", Some(0.1), vec![]),
                make_record("b", Some(0.2), vec![]),
            ];

            ServiceBasedFrontend::apply_group_by(&mut records, &group_by);

            assert_eq!(records.len(), 2);
            assert_eq!(records[0].id, "a");
            assert_eq!(records[1].id, "b");
        }

        #[test]
        fn test_apply_group_by_empty_records() {
            let group_by = GroupBy {
                keys: vec![Key::MetadataField("color".into())],
                aggregate: Some(Aggregate::MinK {
                    keys: vec![Key::Score],
                    k: 1,
                }),
            };
            let mut records = vec![];

            ServiceBasedFrontend::apply_group_by(&mut records, &group_by);

            assert!(records.is_empty());
        }
    }

    // Ten records r0 to r9 of a new collection, with their documents: "kind" a for r0 to r4 and b for r5 to r9.
    async fn ten_records(
        frontend: &mut ServiceBasedFrontend,
        name: &str,
    ) -> (Collection, Vec<String>) {
        let collection = create_collection_for(frontend, TENANT, DATABASE, name).await;
        let ids: Vec<String> = (0..10).map(|i| format!("r{i}")).collect();
        frontend
            .add(
                AddCollectionRecordsRequest::try_new(
                    TENANT.to_string(),
                    DATABASE.to_string(),
                    collection.collection_id,
                    ids.clone(),
                    (0..10).map(|i| vec![i as f32, (i as f32).sin()]).collect(),
                    Some(
                        ids.iter()
                            .map(|id| Some(format!("document of {id}")))
                            .collect(),
                    ),
                    None,
                    Some(
                        (0..10)
                            .map(|i| {
                                Some(std::collections::HashMap::from([(
                                    "kind".to_string(),
                                    MetadataValue::Str(if i < 5 { "a" } else { "b" }.to_string()),
                                )]))
                            })
                            .collect(),
                    ),
                )
                .unwrap(),
            )
            .await
            .unwrap();
        (collection, ids)
    }

    fn kind_is(kind: &str) -> Where {
        Where::Metadata(MetadataExpression {
            key: "kind".to_string(),
            comparison: MetadataComparison::Primitive(
                PrimitiveOperator::Equal,
                MetadataValue::Str(kind.to_string()),
            ),
        })
    }

    async fn delete_records(
        frontend: &mut ServiceBasedFrontend,
        collection_id: CollectionUuid,
        ids: &[&str],
    ) {
        frontend
            .delete(
                DeleteCollectionRecordsRequest::try_new(
                    TENANT.to_string(),
                    DATABASE.to_string(),
                    collection_id,
                    Some(ids.iter().map(|id| id.to_string()).collect()),
                    None,
                    None,
                )
                .unwrap(),
                "test-region".to_string(),
            )
            .await
            .unwrap();
    }

    fn query_of(collection_id: CollectionUuid, filter: Option<Where>) -> QueryRequest {
        QueryRequest::try_new(
            TENANT.to_string(),
            DATABASE.to_string(),
            collection_id,
            None,
            filter,
            vec![vec![0.0, 1.0]],
            10,
            chroma_types::IncludeList(vec![Include::Document]),
        )
        .unwrap()
    }

    // A search of the ten nearest records, with their scores, among those of a filter.
    fn dense_search_of(collection_id: CollectionUuid, filter: Option<Where>) -> SearchRequest {
        SearchRequest::try_new(
            TENANT.to_string(),
            DATABASE.to_string(),
            collection_id,
            vec![SearchPayload {
                filter: Filter {
                    query_ids: None,
                    where_clause: filter,
                },
                rank: chroma_types::operator::Rank {
                    expr: Some(chroma_types::operator::RankExpr::Knn {
                        query: chroma_types::operator::QueryVector::Dense(vec![0.0, 1.0]),
                        key: chroma_types::operator::Key::Embedding,
                        limit: 10,
                        default: None,
                        return_rank: false,
                    }),
                },
                limit: Limit {
                    offset: 0,
                    limit: Some(10),
                },
                select: chroma_types::operator::Select {
                    keys: [chroma_types::operator::Key::Score].into_iter().collect(),
                },
                ..Default::default()
            }],
            chroma_types::plan::ReadLevel::default(),
        )
        .unwrap()
    }

    // The code reached the hold, within 30 s.
    async fn reached(hold: &chroma_segment::local_hnsw::hooks::Hold, what: &str) {
        tokio::time::timeout(std::time::Duration::from_secs(30), hold.reached.notified())
            .await
            .unwrap_or_else(|_| panic!("{what}"));
    }

    // A single node on a data folder, with the journal mode of SQLite given, and a collection whose index saves every 2
    // records, so that the apply of a write of 2 records writes the save to SQLite: r0 to r9, "kind" a for r0 to r4 and b
    // for r5 to r9.
    async fn saving_every_two(
        root: &std::path::Path,
        journal_mode: chroma_sqlite::config::JournalMode,
    ) -> (ServiceBasedFrontend, CollectionUuid) {
        let mut config = FrontendConfig::sqlite_in_memory();
        let sqlitedb = config.sqlitedb.as_mut().unwrap();
        sqlitedb.url = Some(root.join("chroma.sqlite3").to_str().unwrap().into());
        sqlitedb.journal_mode = journal_mode;
        config.segment_manager.as_mut().unwrap().persist_path = Some(root.to_str().unwrap().into());
        let mut frontend =
            ServiceBasedFrontend::try_from_config(&(config, System::new()), &Registry::new())
                .await
                .unwrap();
        let mut configuration = InternalCollectionConfiguration::default_hnsw();
        if let chroma_types::VectorIndexConfiguration::Hnsw(hnsw) = &mut configuration.vector_index
        {
            hnsw.sync_threshold = 2;
            hnsw.batch_size = 2;
        }
        let collection = frontend
            .create_collection(
                CreateCollectionRequest::try_new(
                    TENANT.to_string(),
                    DatabaseName::new(DATABASE).unwrap(),
                    "saving_every_two".to_string(),
                    None,
                    Some(configuration),
                    None,
                    false,
                )
                .unwrap(),
            )
            .await
            .unwrap();
        frontend
            .add(records_of(
                collection.collection_id,
                (0..10).map(|i| format!("r{i}")).collect(),
                (0..10).map(|i| if i < 5 { "a" } else { "b" }).collect(),
            ))
            .await
            .unwrap();
        (frontend, collection.collection_id)
    }

    // An add of records with their "kind", their documents, and embeddings near the query of query_of.
    fn records_of(
        collection_id: CollectionUuid,
        ids: Vec<String>,
        kinds: Vec<&str>,
    ) -> AddCollectionRecordsRequest {
        AddCollectionRecordsRequest::try_new(
            TENANT.to_string(),
            DATABASE.to_string(),
            collection_id,
            ids.clone(),
            (0..ids.len())
                .map(|i| vec![i as f32, (i as f32).sin()])
                .collect(),
            Some(
                ids.iter()
                    .map(|id| Some(format!("document of {id}")))
                    .collect(),
            ),
            None,
            Some(
                kinds
                    .into_iter()
                    .map(|kind| {
                        Some(std::collections::HashMap::from([(
                            "kind".to_string(),
                            MetadataValue::Str(kind.to_string()),
                        )]))
                    })
                    .collect(),
            ),
        )
        .unwrap()
    }

    // A write of the records given, committed to SQLite and held before the index: the task of the write, and the way
    // to let it go on.
    async fn held_before_the_index(
        held: &str,
        write: impl std::future::Future<Output = ()> + Send + 'static,
    ) -> (
        tokio::task::JoinHandle<()>,
        std::sync::Arc<chroma_segment::local_hnsw::hooks::Hold>,
    ) {
        let apply = chroma_segment::local_hnsw::hooks::hold_apply_of(held);
        let write = tokio::spawn(write);
        reached(&apply, "the write never reached the index").await;
        (write, apply)
    }

    // A read that answers within 10 s, while a write is held before the index: a read that waited for the index would not.
    async fn within_ten_seconds<T>(read: impl std::future::Future<Output = T>, what: &str) -> T {
        tokio::time::timeout(std::time::Duration::from_secs(10), read)
            .await
            .unwrap_or_else(|_| panic!("{what} waited for the index"))
    }

    // A search without a filter while a delete has been committed to SQLite and not yet applied to the index: the index
    // still holds the deleted records. The search answers as its snapshot of SQLite does, without them, and with the
    // other records, as distributed Chroma excludes from a segment the records that its log deletes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_search_answers_without_the_records_of_a_delete_not_yet_in_the_index() {
        let mut frontend = sqlite_frontend().await;
        let (collection, _) = ten_records(&mut frontend, "search_delete_pending").await;
        let collection_id = collection.collection_id;
        let mut deleting = frontend.clone();
        let (delete, apply) = held_before_the_index("r0", async move {
            delete_records(
                &mut deleting,
                collection_id,
                &["r0", "r1", "r2", "r3", "r4"],
            )
            .await
        })
        .await;
        let answered = within_ten_seconds(
            frontend.search(dense_search_of(collection_id, None)),
            "the search",
        )
        .await;
        apply.go.notify_one();
        delete.await.unwrap();
        let answered = answered.expect("the search failed while a delete was not yet in the index");
        let mut found = answered.ids[0].clone();
        found.sort();
        assert_eq!(found, ["r5", "r6", "r7", "r8", "r9"]);
    }

    // A search with a filter while an add has been committed to SQLite and not yet applied to the index: the search finds
    // the new record among the writes that the index does not have yet, as distributed Chroma searches its log, and does
    // not wait for the index.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_search_with_a_filter_finds_a_record_not_yet_in_the_index_without_waiting() {
        let mut frontend = sqlite_frontend().await;
        let (collection, _) = ten_records(&mut frontend, "search_add_pending").await;
        let collection_id = collection.collection_id;
        let mut adding = frontend.clone();
        let (add, apply) = held_before_the_index("late", async move {
            adding
                .add(records_of(
                    collection_id,
                    vec!["late".to_string()],
                    vec!["a"],
                ))
                .await
                .unwrap();
        })
        .await;
        let answered = within_ten_seconds(
            frontend.search(dense_search_of(collection_id, Some(kind_is("a")))),
            "the search",
        )
        .await;
        apply.go.notify_one();
        add.await.unwrap();
        let answered = answered.expect("the search failed while an add was not yet in the index");
        let mut found = answered.ids[0].clone();
        found.sort();
        assert_eq!(found, ["late", "r0", "r1", "r2", "r3", "r4"]);
    }

    // A query with a filter while an add has been committed to SQLite and not yet applied to the index, on a data folder
    // in each journal mode, with an index that saves every 2 records: the query finds the new record without waiting for
    // the index. In journal_mode delete a read that waited with its snapshot open held the save of the index, which
    // writes to SQLite, up to the busy timeout of 1000 s.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_query_with_a_filter_finds_a_record_not_yet_in_the_index_without_waiting() {
        for journal_mode in [
            chroma_sqlite::config::JournalMode::Delete,
            chroma_sqlite::config::JournalMode::Wal,
        ] {
            let root = tempfile::tempdir().unwrap();
            let (mut frontend, collection_id) = saving_every_two(root.path(), journal_mode).await;
            let mut adding = frontend.clone();
            let (add, apply) = held_before_the_index("late1", async move {
                adding
                    .add(records_of(
                        collection_id,
                        vec!["late1".to_string(), "late2".to_string()],
                        vec!["a", "a"],
                    ))
                    .await
                    .unwrap();
            })
            .await;
            let answered = within_ten_seconds(
                frontend.query(query_of(collection_id, Some(kind_is("a")))),
                &format!("in journal mode {journal_mode:?}, the query"),
            )
            .await;
            apply.go.notify_one();
            add.await.unwrap();
            let answered = answered.unwrap_or_else(|err| {
                panic!("in journal mode {journal_mode:?}, the query failed: {err}")
            });
            let mut found = answered.ids[0].clone();
            found.sort();
            assert_eq!(
                found,
                ["late1", "late2", "r0", "r1", "r2", "r3", "r4"],
                "in journal mode {journal_mode:?}"
            );
        }
    }

    // A get with embeddings of a record whose add has been committed to SQLite and not yet applied to the index, on a data
    // folder in each journal mode: the get answers with its embedding, from the writes that the index does not have yet,
    // without waiting for the index.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_get_with_embeddings_reads_a_record_not_yet_in_the_index_without_waiting() {
        for journal_mode in [
            chroma_sqlite::config::JournalMode::Delete,
            chroma_sqlite::config::JournalMode::Wal,
        ] {
            let root = tempfile::tempdir().unwrap();
            let (mut frontend, collection_id) = saving_every_two(root.path(), journal_mode).await;
            let mut adding = frontend.clone();
            let (add, apply) = held_before_the_index("late1", async move {
                adding
                    .add(records_of(
                        collection_id,
                        vec!["late1".to_string(), "late2".to_string()],
                        vec!["a", "a"],
                    ))
                    .await
                    .unwrap();
            })
            .await;
            let got = within_ten_seconds(
                frontend.get(
                    GetRequest::try_new(
                        TENANT.to_string(),
                        DATABASE.to_string(),
                        collection_id,
                        Some(vec!["late2".to_string(), "r3".to_string()]),
                        None,
                        None,
                        0,
                        chroma_types::IncludeList(vec![Include::Embedding]),
                    )
                    .unwrap(),
                ),
                &format!("in journal mode {journal_mode:?}, the get"),
            )
            .await;
            apply.go.notify_one();
            add.await.unwrap();
            let got = got.unwrap_or_else(|err| {
                panic!("in journal mode {journal_mode:?}, the get failed: {err}")
            });
            let mut pairs = got
                .ids
                .into_iter()
                .zip(got.embeddings.expect("embeddings"))
                .collect::<Vec<_>>();
            pairs.sort_by(|a, b| a.0.cmp(&b.0));
            assert_eq!(
                pairs,
                vec![
                    ("late2".to_string(), vec![1.0, 1f32.sin()]),
                    ("r3".to_string(), vec![3.0, 3f32.sin()]),
                ],
                "in journal mode {journal_mode:?}"
            );
        }
    }

    // A query without a filter while a delete has been committed to SQLite and not yet applied to the index: the index
    // still holds the deleted records. The query answers as its snapshot of SQLite does, without them, and every record
    // it gives has its document. Chroma 1.5.9 gives a record that it finds in the index and no longer in SQLite without
    // its document; distributed Chroma, which excludes from a segment the records that its log deletes, does not.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_query_gives_no_record_without_its_document_while_a_delete_is_not_yet_in_the_index() {
        let mut frontend = sqlite_frontend().await;
        let (collection, _) = ten_records(&mut frontend, "query_delete_pending").await;
        let collection_id = collection.collection_id;
        let mut deleting = frontend.clone();
        let (delete, apply) = held_before_the_index("r0", async move {
            delete_records(
                &mut deleting,
                collection_id,
                &["r0", "r1", "r2", "r3", "r4"],
            )
            .await
        })
        .await;
        let answered =
            within_ten_seconds(frontend.query(query_of(collection_id, None)), "the query").await;
        apply.go.notify_one();
        delete.await.unwrap();
        let answered = answered.expect("the query failed while a delete was not yet in the index");
        let documents = answered.documents.expect("documents")[0].clone();
        let without = answered.ids[0]
            .iter()
            .zip(&documents)
            .filter(|(_, document)| document.is_none())
            .map(|(id, _)| id.clone())
            .collect::<Vec<_>>();
        assert!(
            without.is_empty(),
            "records without their document: {without:?}"
        );
        let mut found = answered.ids[0].clone();
        found.sort();
        assert_eq!(found, ["r5", "r6", "r7", "r8", "r9"]);
    }

    // A write whose client goes away after its commit to the log, before its backfill, as a client that disconnects drops
    // the future of its request there: the write is in the log, and a get of its record sees it, with no other write.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_write_whose_client_goes_away_after_the_log_is_seen_by_a_get() {
        let mut frontend = sqlite_frontend().await;
        let collection =
            create_collection_for(&mut frontend, TENANT, DATABASE, "client_goes_away").await;
        let collection_id = collection.collection_id;
        let add = |id: &str, embedding: Vec<f32>| {
            AddCollectionRecordsRequest::try_new(
                TENANT.to_string(),
                DATABASE.to_string(),
                collection_id,
                vec![id.to_string()],
                vec![embedding],
                None,
                None,
                None,
            )
            .unwrap()
        };
        // A first write gives the collection its dimension and its index.
        frontend.add(add("r0", vec![0.0, 1.0])).await.unwrap();
        let hold = chroma_log::sqlite_log::hooks::hold_after_commit(collection_id);
        let mut adding = frontend.clone();
        let request = add("gone", vec![1.0, 0.0]);
        let writing = tokio::spawn(async move { adding.add(request).await });
        tokio::time::timeout(std::time::Duration::from_secs(30), hold.reached.notified())
            .await
            .expect("the write never reached the log");
        writing.abort();
        let _ = writing.await;
        hold.go.notify_one();
        let mut seen = Vec::new();
        for _ in 0..50 {
            seen = frontend
                .get(
                    GetRequest::try_new(
                        TENANT.to_string(),
                        DATABASE.to_string(),
                        collection_id,
                        Some(vec!["gone".to_string()]),
                        None,
                        None,
                        0,
                        chroma_types::IncludeList(vec![]),
                    )
                    .unwrap(),
                )
                .await
                .unwrap()
                .ids;
            if !seen.is_empty() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        assert_eq!(
            seen,
            vec!["gone".to_string()],
            "a write committed to the log stayed unseen for 5 s, with no other write"
        );
    }

    // A get, a count and a query that answer with the records given, and no others.
    async fn the_reads_see(
        frontend: &mut ServiceBasedFrontend,
        collection_id: CollectionUuid,
        expected: &[&str],
    ) {
        let mut got = frontend
            .get(
                GetRequest::try_new(
                    TENANT.to_string(),
                    DATABASE.to_string(),
                    collection_id,
                    None,
                    None,
                    None,
                    0,
                    chroma_types::IncludeList(vec![]),
                )
                .unwrap(),
            )
            .await
            .unwrap()
            .ids;
        got.sort();
        assert_eq!(got, expected);
        let counted = frontend
            .count(
                CountRequest::try_new(
                    TENANT.to_string(),
                    DATABASE.to_string(),
                    collection_id,
                    chroma_types::plan::ReadLevel::default(),
                )
                .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(counted as usize, expected.len());
        let mut queried = frontend
            .query(query_of(collection_id, None))
            .await
            .unwrap()
            .ids
            .remove(0);
        queried.sort();
        assert_eq!(queried, expected);
    }

    // A write that reaches the log and cannot be applied yet, as on a full disk, is answered as written, as in distributed
    // Chroma, where the compaction applies the log after the answer: a conditional commit too. Meanwhile the reads answer
    // with what is applied, and once the records can be applied the next read applies them and sees them.
    #[tokio::test]
    async fn a_write_in_the_log_that_cannot_be_applied_yet_is_answered_and_seen_when_it_can() {
        for spann in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let mut frontend = frontend_with_spann(root.path(), spann).await;
            let collection_id = if spann {
                spann_tail_tests::empty_spann_collection(&mut frontend, "applied_later").await
            } else {
                create_collection_for(&mut frontend, TENANT, DATABASE, "applied_later")
                    .await
                    .collection_id
            };
            add_c(&mut frontend, collection_id).await;
            let db =
                sqlx::SqlitePool::connect(root.path().join("chroma.sqlite3").to_str().unwrap())
                    .await
                    .unwrap();
            sqlx::query(
                "CREATE TRIGGER no_space BEFORE INSERT ON embeddings \
                 BEGIN SELECT RAISE(ABORT, 'no space'); END",
            )
            .execute(&db)
            .await
            .unwrap();

            frontend
                .add(
                    AddCollectionRecordsRequest::try_new(
                        TENANT.to_string(),
                        DATABASE.to_string(),
                        collection_id,
                        vec!["later".to_string()],
                        vec![vec![3.0, 4.0]],
                        None,
                        None,
                        None,
                    )
                    .unwrap(),
                )
                .await
                .unwrap();
            the_reads_see(&mut frontend, collection_id, &["c"]).await;
            let token = conditional_get_of_c(&mut frontend, collection_id)
                .await
                .occ_read_token
                .unwrap()
                .log_upper_bound_offset();
            commit_after_reading_c(&mut frontend, collection_id, token)
                .await
                .unwrap();
            the_reads_see(&mut frontend, collection_id, &["c"]).await;

            sqlx::query("DROP TRIGGER no_space")
                .execute(&db)
                .await
                .unwrap();
            the_reads_see(&mut frontend, collection_id, &["c", "d", "later"]).await;
        }
    }
}
