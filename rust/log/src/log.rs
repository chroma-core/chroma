use crate::grpc_log::{GrpcLog, GrpcPushLogsError, GrpcSealLogError, ScoutLogFragmentsResponse};
use crate::in_memory_log::InMemoryLog;
use crate::sqlite_log::{FunctionPosition, SqliteLog, SqlitePushLogsError};
use crate::types::CollectionInfo;
use chroma_api_types::{StaleReadError, CONDITIONAL_WRITE_CONFLICT_MESSAGE};
use chroma_error::{ChromaError, ErrorCodes};
use chroma_memberlist::client_manager::ClientAssignmentError;
use chroma_types::{
    chroma_proto::PushLogsCondition, Cmek, CollectionUuid, DatabaseName, ForkCollectionError,
    ForkLogsResponse, LogRecord, OperationRecord, ResetError, ResetResponse, TopologyName,
};
use std::fmt::Debug;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PushLogsResult {
    pub record_count: i32,
    pub first_inserted_record_offset: Option<i64>,
}

#[derive(Clone, Debug)]
pub struct CollectionRecord {
    pub collection_id: CollectionUuid,
    pub tenant_id: String,
    pub database_name: String,
    pub last_compaction_time: i64,
    #[allow(dead_code)]
    pub first_record_time: i64,
    pub offset: i64,
    pub collection_version: i32,
    pub collection_logical_size_bytes: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum GarbageCollectError {
    #[error("garbage collect error: {0}")]
    Status(#[from] tonic::Status),
    #[error(transparent)]
    ClientAssignerError(#[from] ClientAssignmentError),
    #[error("could not connect: {0}")]
    Resolution(String),
    #[error("log is not enabled/configured")]
    NotEnabled,
    #[error("log implementation not supported")]
    Unimplemented,
}

/// Structured error for `Log::push_logs` that preserves the backoff reason.
#[derive(Debug, thiserror::Error)]
pub enum PushLogsError {
    /// Backoff due to write batching pressure.
    #[error("log is under write batching pressure; please backoff exponentially and retry")]
    Backoff,
    /// Backoff because the log needs compaction, with the seconds after which the log of the single node expects to take
    /// the write; the log service of distributed Chroma gives none.
    #[error(
        "log needs compaction before accepting more writes; please backoff exponentially and retry"
    )]
    BackoffCompaction { retry_after: Option<u64> },
    /// Conditional writes are not supported by this log implementation.
    #[error("conditional writes are not supported by {0} log")]
    ConditionalWritesUnsupported(&'static str),
    /// The conditional write was rejected because the observed log state changed.
    #[error("conditional write conflict")]
    ConditionalWriteConflict,
    /// The log can no longer check the conditional write: stale, as a read at its token.
    #[error(transparent)]
    StaleRead(#[from] StaleReadError),
    /// The record count cannot be represented by the log-service API.
    #[error("too many records in push_logs request: {0}")]
    RecordCountOutOfRange(usize),
    /// Any other push failure.
    #[error(transparent)]
    Other(Box<dyn ChromaError>),
}

// A log too full answers as the log service of distributed Chroma, through the frontend.
fn push_error_of_sqlite(error: SqlitePushLogsError) -> PushLogsError {
    match error {
        SqlitePushLogsError::BackoffCompaction { retry_after } => {
            PushLogsError::BackoffCompaction {
                retry_after: Some(retry_after),
            }
        }
        SqlitePushLogsError::ConditionalWriteConflict => PushLogsError::ConditionalWriteConflict,
        SqlitePushLogsError::StaleRead(err) => PushLogsError::StaleRead(err),
        other => PushLogsError::Other(Box::new(other)),
    }
}

impl ChromaError for PushLogsError {
    fn code(&self) -> ErrorCodes {
        match self {
            PushLogsError::Backoff => ErrorCodes::ResourceExhausted,
            PushLogsError::BackoffCompaction { .. } => ErrorCodes::ResourceExhausted,
            PushLogsError::ConditionalWritesUnsupported(_) => ErrorCodes::Unimplemented,
            PushLogsError::ConditionalWriteConflict => ErrorCodes::AlreadyExists,
            PushLogsError::StaleRead(e) => e.code(),
            PushLogsError::RecordCountOutOfRange(_) => ErrorCodes::InvalidArgument,
            PushLogsError::Other(e) => e.code(),
        }
    }

    fn retry_after(&self) -> Option<u64> {
        match self {
            PushLogsError::BackoffCompaction { retry_after } => *retry_after,
            _ => None,
        }
    }
}

impl From<GrpcPushLogsError> for PushLogsError {
    fn from(err: GrpcPushLogsError) -> Self {
        match err {
            GrpcPushLogsError::Backoff => PushLogsError::Backoff,
            GrpcPushLogsError::BackoffCompaction => {
                PushLogsError::BackoffCompaction { retry_after: None }
            }
            GrpcPushLogsError::FailedToPushLogs(status)
                if status.code() == tonic::Code::Aborted
                    && status.message() == CONDITIONAL_WRITE_CONFLICT_MESSAGE =>
            {
                PushLogsError::ConditionalWriteConflict
            }
            other => PushLogsError::Other(Box::new(other)),
        }
    }
}

#[derive(Clone, Debug)]
pub enum Log {
    Sqlite(SqliteLog),
    Grpc(GrpcLog),
    #[allow(dead_code)]
    InMemory(InMemoryLog),
}

impl Log {
    pub fn implementation_name(&self) -> &'static str {
        match self {
            Log::Sqlite(_) => "sqlite",
            Log::Grpc(_) => "grpc",
            Log::InMemory(_) => "in-memory",
        }
    }

    pub fn supports_conditional_transactions(&self) -> bool {
        matches!(self, Log::Grpc(_) | Log::Sqlite(_))
    }

    #[tracing::instrument(skip(self))]
    pub async fn read(
        &mut self,
        tenant: &str,
        database_name: DatabaseName,
        collection_id: CollectionUuid,
        offset: i64,
        batch_size: i32,
        end_timestamp: Option<i64>,
    ) -> Result<Vec<LogRecord>, Box<dyn ChromaError>> {
        match self {
            Log::Sqlite(log) => log
                .read(collection_id, offset, batch_size, end_timestamp)
                .await
                .map_err(|e| Box::new(e) as Box<dyn ChromaError>),
            Log::Grpc(log) => log
                .read(
                    database_name,
                    collection_id,
                    offset,
                    batch_size,
                    end_timestamp,
                )
                .await
                .map_err(|e| Box::new(e) as Box<dyn ChromaError>),
            Log::InMemory(log) => Ok(log
                .read(collection_id, offset, batch_size, end_timestamp)
                .await),
        }
    }

    // ScoutLogs returns the offset of the next record to be inserted into the log.
    #[tracing::instrument(skip(self), err(Display))]
    pub async fn scout_logs(
        &mut self,
        tenant: &str,
        database_name: DatabaseName,
        collection_id: CollectionUuid,
        starting_offset: u64,
    ) -> Result<u64, Box<dyn ChromaError>> {
        match self {
            Log::Sqlite(log) => log
                .scout_logs(collection_id, starting_offset as i64)
                .await
                .map_err(|e| Box::new(e) as Box<dyn ChromaError>),
            Log::Grpc(log) => log
                .scout_logs(database_name, collection_id, starting_offset)
                .await
                .map_err(|e| Box::new(e) as Box<dyn ChromaError>),
            Log::InMemory(log) => log
                .scout_logs(collection_id, starting_offset)
                .await
                .map_err(|e| Box::new(e) as Box<dyn ChromaError>),
        }
    }

    /// Returns fragment pointers for the requested log window.
    ///
    /// Only supported by the gRPC log implementation.  Sqlite and InMemory
    /// variants return an error because they do not store fragments in object
    /// storage.
    #[tracing::instrument(skip(self), err(Display))]
    pub async fn scout_log_fragments(
        &mut self,
        database_name: DatabaseName,
        collection_id: CollectionUuid,
        starting_offset: u64,
    ) -> Result<ScoutLogFragmentsResponse, Box<dyn ChromaError>> {
        match self {
            Log::Grpc(log) => log
                .scout_log_fragments(database_name, collection_id, starting_offset)
                .await
                .map_err(|e| Box::new(e) as Box<dyn ChromaError>),
            Log::Sqlite(_) => Err(Box::new(
                crate::grpc_log::GrpcScoutLogFragmentsError::FailedToScoutLogFragments(
                    tonic::Status::unimplemented("ScoutLogFragments not supported by sqlite log"),
                ),
            )),
            Log::InMemory(_) => Err(Box::new(
                crate::grpc_log::GrpcScoutLogFragmentsError::FailedToScoutLogFragments(
                    tonic::Status::unimplemented(
                        "ScoutLogFragments not supported by in-memory log",
                    ),
                ),
            )),
        }
    }

    #[tracing::instrument(skip(self, records), err(Display))]
    pub async fn push_logs(
        &mut self,
        tenant: &str,
        database_name: DatabaseName,
        collection_id: CollectionUuid,
        records: Vec<OperationRecord>,
        cmek: Option<Cmek>,
        condition: Option<PushLogsCondition>,
    ) -> Result<(), PushLogsError> {
        self.push_logs_with_result(
            tenant,
            database_name,
            collection_id,
            records,
            cmek,
            condition,
        )
        .await
        .map(|_| ())
    }

    #[tracing::instrument(skip(self, records), err(Display))]
    pub async fn push_logs_with_result(
        &mut self,
        tenant: &str,
        database_name: DatabaseName,
        collection_id: CollectionUuid,
        records: Vec<OperationRecord>,
        cmek: Option<Cmek>,
        condition: Option<PushLogsCondition>,
    ) -> Result<PushLogsResult, PushLogsError> {
        let record_count = i32::try_from(records.len())
            .map_err(|_| PushLogsError::RecordCountOutOfRange(records.len()))?;
        match self {
            Log::Sqlite(log) => {
                let first_inserted_record_offset = log
                    .push_logs_with_condition(collection_id, records, condition.as_ref())
                    .await
                    .map_err(push_error_of_sqlite)?;
                Ok(PushLogsResult {
                    record_count,
                    first_inserted_record_offset,
                })
            }
            Log::Grpc(log) => log
                .push_logs(database_name, collection_id, records, cmek, condition)
                .await
                .map_err(PushLogsError::from),
            Log::InMemory(_) => {
                if condition.is_some() {
                    Err(PushLogsError::ConditionalWritesUnsupported("in-memory"))
                } else {
                    unimplemented!()
                }
            }
        }
    }

    /// The output of a run of an attached function and the new position of the function, in one transaction of the log
    /// of the single node: the only log whose runner writes the position of a function itself.
    pub async fn push_output_of_function(
        &mut self,
        collection_id: CollectionUuid,
        records: Vec<OperationRecord>,
        position: FunctionPosition,
    ) -> Result<(), PushLogsError> {
        match self {
            Log::Sqlite(log) => log
                .push_output_of_function(collection_id, records, position)
                .await
                .map_err(push_error_of_sqlite),
            Log::Grpc(_) | Log::InMemory(_) => Err(PushLogsError::Other(Box::new(
                SqlitePushLogsError::Unimplemented(
                    "the output of an attached function and its position in one write".to_string(),
                ),
            ))),
        }
    }

    #[tracing::instrument(skip(self), err(Display))]
    pub async fn fork_logs(
        &mut self,
        tenant: &str,
        database_name: DatabaseName,
        source_collection_id: CollectionUuid,
        target_collection_id: CollectionUuid,
        cmek: Option<Cmek>,
    ) -> Result<ForkLogsResponse, ForkCollectionError> {
        match self {
            Log::Sqlite(_) => Err(ForkCollectionError::Local),
            Log::Grpc(log) => log
                .fork_logs(
                    database_name,
                    source_collection_id,
                    target_collection_id,
                    cmek,
                )
                .await
                .map_err(|err| err.boxed().into()),
            Log::InMemory(_) => Err(ForkCollectionError::Local),
        }
    }

    #[tracing::instrument(skip(self), err(Display))]
    pub async fn get_collections_with_new_data(
        &mut self,
        min_compaction_size: u64,
    ) -> Result<Vec<CollectionInfo>, Box<dyn ChromaError>> {
        match self {
            Log::Sqlite(log) => log
                .get_collections_with_new_data(min_compaction_size)
                .await
                .map_err(|e| Box::new(e) as Box<dyn ChromaError>),
            Log::Grpc(log) => log
                .get_collections_with_new_data(min_compaction_size)
                .await
                .map_err(|e| Box::new(e) as Box<dyn ChromaError>),
            Log::InMemory(log) => Ok(log.get_collections_with_new_data(min_compaction_size).await),
        }
    }

    #[tracing::instrument(skip(self), err(Display))]
    pub async fn update_collection_log_offset(
        &mut self,
        tenant: &str,
        database_name: DatabaseName,
        collection_id: CollectionUuid,
        new_offset: i64,
    ) -> Result<(), Box<dyn ChromaError>> {
        match self {
            Log::Sqlite(log) => log
                .update_collection_log_offset(collection_id, new_offset)
                .await
                .map_err(|e| Box::new(e) as Box<dyn ChromaError>),
            Log::Grpc(log) => log
                .update_collection_log_offset(database_name, collection_id, new_offset)
                .await
                .map_err(|e| Box::new(e) as Box<dyn ChromaError>),
            Log::InMemory(log) => {
                log.update_collection_log_offset(collection_id, new_offset)
                    .await
            }
        }
    }

    /// Only supported in distributed.
    #[tracing::instrument(skip(self), err(Display))]
    pub async fn update_collection_log_offset_on_every_node(
        &mut self,
        database_name: DatabaseName,
        collection_id: CollectionUuid,
        new_offset: i64,
    ) -> Result<(), Box<dyn ChromaError>> {
        match self {
            Log::Sqlite(_) => Ok(()),
            Log::Grpc(log) => log
                .update_collection_log_offset_on_every_node(
                    database_name,
                    collection_id,
                    new_offset,
                )
                .await
                .map_err(|e| Box::new(e) as Box<dyn ChromaError>),
            Log::InMemory(_) => Ok(()),
        }
    }

    /// Only supported in distributed. Sqlite has a different workflow.
    #[tracing::instrument(skip(self), err(Display))]
    pub async fn purge_dirty_for_collection(
        &mut self,
        collection_ids: Vec<(CollectionUuid, Option<TopologyName>)>,
    ) -> Result<(), Box<dyn ChromaError>> {
        match self {
            Log::Sqlite(_) => unimplemented!("not implemented for sqlite"),
            Log::Grpc(log) => Ok(log
                .purge_dirty_for_collection(collection_ids)
                .await
                .map_err(|err| Box::new(err) as Box<dyn ChromaError>)?),
            Log::InMemory(_) => unimplemented!("not implemented for in memory"),
        }
    }

    /// Only supported in sqlite. Distributed has a different workflow.
    pub async fn purge_logs(
        &mut self,
        collection_id: CollectionUuid,
        seq_id: u64,
    ) -> Result<(), Box<dyn ChromaError>> {
        match self {
            Log::Sqlite(log) => log
                .purge_logs(collection_id, seq_id)
                .await
                .map_err(|e| Box::new(e) as Box<dyn ChromaError>),
            Log::Grpc(_) => unimplemented!(),
            Log::InMemory(_) => unimplemented!(),
        }
    }

    pub async fn get_max_batch_size(&mut self) -> Result<u32, Box<dyn ChromaError>> {
        match self {
            Log::Sqlite(log) => log
                .get_max_batch_size()
                .await
                .map_err(|err| Box::new(err) as Box<dyn ChromaError>),
            // NOTE(hammadb): This is set to a high value and may cause issues
            // the quota system should be used to limit the number of records
            // upstream.
            Log::Grpc(_) => Ok(1000),
            Log::InMemory(_) => todo!(),
        }
    }

    pub async fn reset(&mut self) -> Result<ResetResponse, ResetError> {
        match self {
            Log::Sqlite(log) => log.reset().await,
            Log::Grpc(_) => Ok(ResetResponse {}),
            Log::InMemory(_) => Ok(ResetResponse {}),
        }
    }

    pub async fn seal_log(&mut self, _: &str, _: CollectionUuid) -> Result<(), GrpcSealLogError> {
        match self {
            Log::Grpc(_) => Err(GrpcSealLogError::NoMoreSeal),
            Log::Sqlite(_) => unimplemented!(),
            Log::InMemory(_) => unimplemented!(),
        }
    }

    pub fn is_ready(&self) -> bool {
        match self {
            Log::Sqlite(_) => true,
            Log::Grpc(log) => log.is_ready(),
            Log::InMemory(_) => true,
        }
    }

    pub async fn garbage_collect_phase2(
        &mut self,
        database_name: Option<DatabaseName>,
        collection_id: CollectionUuid,
    ) -> Result<(), GarbageCollectError> {
        match self {
            Log::Grpc(log) => {
                log.garbage_collect_phase2(database_name, collection_id)
                    .await
            }
            Log::Sqlite(_) => Err(GarbageCollectError::Unimplemented),
            Log::InMemory(_) => Ok(()),
        }
    }

    /// Current dirty-log owners. An empty snapshot means GC should defer this run.
    pub fn dirty_log_members(&self) -> Vec<String> {
        match self {
            Log::Grpc(log) => log.dirty_log_members(),
            Log::Sqlite(_) | Log::InMemory(_) => Vec::new(),
        }
    }

    pub async fn garbage_collect_phase2_for_dirty_log(
        &mut self,
        member_id: &str,
    ) -> Result<(), GarbageCollectError> {
        match self {
            Log::Grpc(log) => log.garbage_collect_phase2_for_dirty_log(member_id).await,
            Log::Sqlite(_) => Err(GarbageCollectError::Unimplemented),
            Log::InMemory(_) => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chroma_types::Operation;

    #[tokio::test]
    async fn in_memory_push_logs_rejects_conditional_writes() {
        let mut log = Log::InMemory(InMemoryLog::new());
        let err = log
            .push_logs(
                "tenant",
                DatabaseName::new("database").expect("valid database name"),
                CollectionUuid::new(),
                vec![OperationRecord {
                    id: "doc-1".to_string(),
                    embedding: None,
                    encoding: None,
                    metadata: None,
                    document: None,
                    operation: Operation::Add,
                }],
                None,
                Some(PushLogsCondition {
                    observed_log_offset: 1,
                    read_ids: vec![],
                }),
            )
            .await
            .expect_err("in-memory log should reject conditional writes");

        assert!(matches!(
            err,
            PushLogsError::ConditionalWritesUnsupported("in-memory")
        ));
        assert_eq!(ErrorCodes::Unimplemented, err.code());
    }

    #[test]
    fn grpc_conditional_write_conflict_maps_to_typed_error() {
        let status = tonic::Status::aborted(CONDITIONAL_WRITE_CONFLICT_MESSAGE);
        let err = PushLogsError::from(GrpcPushLogsError::FailedToPushLogs(status));

        assert!(matches!(err, PushLogsError::ConditionalWriteConflict));
        assert_eq!(ErrorCodes::AlreadyExists, err.code());
        assert_eq!(CONDITIONAL_WRITE_CONFLICT_MESSAGE, err.to_string());
    }
}
