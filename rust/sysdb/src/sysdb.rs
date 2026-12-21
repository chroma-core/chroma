use super::test_sysdb::TestSysDb;
use crate::sqlite::SqliteSysDb;
use crate::{DatabaseOrTopology, GetCollectionsOptions, GrpcSysDbConfig};
use async_trait::async_trait;
use chroma_config::registry::Registry;
use chroma_config::Configurable;
use chroma_error::{ChromaError, ErrorCodes, TonicError, TonicMissingFieldError};
use chroma_types::chroma_proto::sys_db_client::SysDbClient;
use chroma_types::chroma_proto::VersionListForCollection;
use chroma_types::{
    chroma_proto, chroma_proto::CollectionVersionInfo,
    chroma_proto::IncrementCompactionFailureCountRequest, CollectionAndSegments,
    CollectionFlushInfo, CollectionFlushInfoConversionError, CollectionMetadataUpdate,
    CountCollectionsError, CreateCollectionError, CreateDatabaseError, CreateDatabaseResponse,
    CreateTenantError, CreateTenantResponse, Database, DatabaseName, DeleteCollectionError,
    DeleteDatabaseError, DeleteDatabaseResponse, GetCollectionByCrnError, GetCollectionSizeError,
    GetCollectionWithSegmentsError, GetCollectionsError, GetDatabaseError, GetDatabaseResponse,
    GetSegmentsError, GetTenantError, GetTenantResponse, InternalCollectionConfiguration,
    InternalUpdateCollectionConfiguration, ListAttachedFunctionsError, ListCollectionVersionsError,
    ListDatabasesError, ListDatabasesResponse, Metadata, ResetError, ResetResponse,
    SegmentFlushInfo, SegmentFlushInfoConversionError, SegmentUuid, UpdateCollectionError,
    UpdateTenantError, UpdateTenantResponse,
};
use chroma_types::{
    AttachedFunctionUpdateInfo, AttachedFunctionUuid, BatchGetCollectionSoftDeleteStatusError,
    BatchGetCollectionVersionFilePathsError, ClientResolutionError, Collection,
    CollectionConversionError, CollectionUuid, CountForksError, DatabaseUuid,
    FinishCreateAttachedFunctionError, FinishDatabaseDeletionError,
    FlushCompactionAndAttachedFunctionResponse, FlushCompactionResponse,
    FlushCompactionResponseConversionError, ForkCollectionError, Schema, SchemaError, Segment,
    SegmentConversionError, SegmentScope, Tenant, TopologyName,
};
use prost_types;
use std::collections::HashMap;
use std::fmt::Debug;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use thiserror::Error;
use tonic::transport::{Channel, Endpoint};
use tonic::Code;
use tower::ServiceBuilder;
use uuid::{Error, Uuid};

pub const VERSION_FILE_S3_PREFIX: &str = "sysdb/version_files/";

// Helper function to convert serde_json::Value to prost_types::Value
pub(crate) fn json_to_prost_value(json: serde_json::Value) -> prost_types::Value {
    use prost_types::value::Kind;
    let kind = match json {
        serde_json::Value::Null => Kind::NullValue(0),
        serde_json::Value::Bool(b) => Kind::BoolValue(b),
        serde_json::Value::Number(n) => {
            if let Some(f) = n.as_f64() {
                Kind::NumberValue(f)
            } else {
                Kind::NullValue(0)
            }
        }
        serde_json::Value::String(s) => Kind::StringValue(s),
        serde_json::Value::Array(arr) => Kind::ListValue(prost_types::ListValue {
            values: arr.into_iter().map(json_to_prost_value).collect(),
        }),
        serde_json::Value::Object(map) => Kind::StructValue(prost_types::Struct {
            fields: map
                .into_iter()
                .map(|(k, v)| (k, json_to_prost_value(v)))
                .collect(),
        }),
    };
    prost_types::Value { kind: Some(kind) }
}

// Helper function to convert prost_types::Value to serde_json::Value
fn prost_value_to_json(value: prost_types::Value) -> serde_json::Value {
    use prost_types::value::Kind;
    match value.kind {
        Some(Kind::NullValue(_)) => serde_json::Value::Null,
        Some(Kind::BoolValue(b)) => serde_json::Value::Bool(b),
        Some(Kind::NumberValue(n)) => serde_json::Number::from_f64(n)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        Some(Kind::StringValue(s)) => serde_json::Value::String(s),
        Some(Kind::ListValue(list)) => {
            serde_json::Value::Array(list.values.into_iter().map(prost_value_to_json).collect())
        }
        Some(Kind::StructValue(s)) => prost_struct_to_json(s),
        None => serde_json::Value::Null,
    }
}

// Helper function to convert prost_types::Struct to serde_json::Value
fn prost_struct_to_json(s: prost_types::Struct) -> serde_json::Value {
    serde_json::Value::Object(
        s.fields
            .into_iter()
            .map(|(k, v)| (k, prost_value_to_json(v)))
            .collect(),
    )
}

#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant)]
pub enum SysDb {
    Grpc(GrpcSysDb),
    Sqlite(SqliteSysDb),
    #[allow(dead_code)]
    Test(TestSysDb),
}

impl SysDb {
    pub async fn create_tenant(
        &mut self,
        tenant_name: String,
    ) -> Result<CreateTenantResponse, CreateTenantError> {
        match self {
            SysDb::Grpc(grpc) => grpc.create_tenant(tenant_name).await,
            SysDb::Sqlite(sqlite) => sqlite.create_tenant(tenant_name).await,
            SysDb::Test(_) => todo!(),
        }
    }

    pub async fn get_tenant(
        &mut self,
        tenant_name: String,
    ) -> Result<GetTenantResponse, GetTenantError> {
        match self {
            SysDb::Grpc(grpc) => grpc.get_tenant(tenant_name).await,
            SysDb::Sqlite(sqlite) => sqlite.get_tenant(&tenant_name).await,
            SysDb::Test(_) => todo!(),
        }
    }

    pub async fn update_tenant(
        &mut self,
        tenant_id: String,
        resource_name: String,
    ) -> Result<UpdateTenantResponse, UpdateTenantError> {
        match self {
            SysDb::Grpc(grpc) => grpc.update_tenant(tenant_id, resource_name).await,
            SysDb::Sqlite(sqlite) => sqlite.update_tenant(tenant_id, resource_name).await,
            SysDb::Test(test) => test.update_tenant(tenant_id, resource_name).await,
        }
    }

    pub async fn create_database(
        &mut self,
        database_id: Uuid,
        database_name: DatabaseName,
        tenant: String,
    ) -> Result<CreateDatabaseResponse, CreateDatabaseError> {
        match self {
            SysDb::Grpc(grpc) => {
                grpc.create_database(database_id, database_name, tenant)
                    .await
            }
            SysDb::Sqlite(sqlite) => {
                sqlite
                    .create_database(database_id, database_name.as_ref(), &tenant)
                    .await
            }
            SysDb::Test(test) => {
                test.create_database(database_id, database_name, tenant)
                    .await
            }
        }
    }

    /// Count active databases without transferring their metadata.
    pub async fn count_databases(
        &mut self,
        tenant: String,
    ) -> Result<u64, chroma_types::CountDatabasesError> {
        match self {
            SysDb::Grpc(grpc) => grpc.count_databases(tenant).await,
            SysDb::Sqlite(sqlite) => sqlite.count_databases(tenant).await,
            SysDb::Test(test) => test.count_databases(tenant).await,
        }
    }

    pub async fn list_databases(
        &mut self,
        tenant_id: String,
        limit: Option<u32>,
        offset: u32,
    ) -> Result<ListDatabasesResponse, ListDatabasesError> {
        match self {
            SysDb::Grpc(grpc) => grpc.list_databases(tenant_id, limit, offset).await,
            SysDb::Sqlite(sqlite) => sqlite.list_databases(tenant_id, limit, offset).await,
            SysDb::Test(test) => test.list_databases(tenant_id, limit, offset).await,
        }
    }

    pub async fn get_database(
        &mut self,
        database_name: DatabaseName,
        tenant: String,
    ) -> Result<GetDatabaseResponse, GetDatabaseError> {
        match self {
            SysDb::Grpc(grpc) => grpc.get_database(database_name, tenant).await,
            SysDb::Sqlite(sqlite) => sqlite.get_database(database_name.as_ref(), &tenant).await,
            SysDb::Test(test) => test.get_database(database_name, tenant).await,
        }
    }

    pub async fn get_databases_by_ids(
        &mut self,
        ids: Vec<Uuid>,
        tenant: String,
    ) -> Result<Vec<Database>, GetDatabaseError> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        match self {
            SysDb::Grpc(grpc) => grpc.get_databases_by_ids(ids, tenant).await,
            SysDb::Sqlite(sqlite) => sqlite.get_databases_by_ids(&ids, &tenant).await,
            SysDb::Test(test) => Ok(test.get_databases_by_ids(&ids, &tenant)),
        }
    }

    pub async fn get_database_by_id(
        &mut self,
        database_id: Uuid,
        tenant: String,
    ) -> Result<GetDatabaseResponse, GetDatabaseError> {
        match self {
            SysDb::Grpc(grpc) => grpc.get_database_by_id(database_id, tenant).await,
            SysDb::Sqlite(sqlite) => sqlite.get_database_by_id(database_id, &tenant).await,
            SysDb::Test(_) => todo!(),
        }
    }

    pub async fn delete_database(
        &mut self,
        database_name: String,
        tenant: String,
    ) -> Result<DeleteDatabaseResponse, DeleteDatabaseError> {
        match self {
            SysDb::Grpc(grpc) => grpc.delete_database(database_name, tenant).await,
            SysDb::Sqlite(sqlite) => sqlite.delete_database(database_name, tenant).await,
            SysDb::Test(test) => test.delete_database(database_name, tenant).await,
        }
    }

    pub async fn finish_database_deletion(
        &mut self,
        cutoff_time: SystemTime,
    ) -> Result<usize, FinishDatabaseDeletionError> {
        match self {
            SysDb::Grpc(grpc) => grpc.finish_database_deletion(cutoff_time).await,
            SysDb::Sqlite(_) => unimplemented!(),
            SysDb::Test(_) => todo!(),
        }
    }

    pub async fn get_collections(
        &mut self,
        options: GetCollectionsOptions,
    ) -> Result<Vec<Collection>, GetCollectionsError> {
        match self {
            SysDb::Grpc(grpc) => grpc.get_collections(options).await,
            SysDb::Sqlite(sqlite) => sqlite.get_collections(options).await,
            SysDb::Test(test) => test.get_collections(options).await,
        }
    }

    pub async fn get_collection_by_crn(
        &mut self,
        tenant_resource_name: String,
        database: String,
        name: String,
    ) -> Result<Collection, GetCollectionByCrnError> {
        match self {
            SysDb::Grpc(grpc) => {
                grpc.get_collection_by_crn(tenant_resource_name, database, name)
                    .await
            }
            SysDb::Sqlite(sqlite) => {
                sqlite
                    .get_collection_by_crn(tenant_resource_name, database, name)
                    .await
            }
            SysDb::Test(test) => {
                test.get_collection_by_crn(tenant_resource_name, database, name)
                    .await
            }
        }
    }

    pub async fn count_collections(
        &mut self,
        tenant: String,
        database: Option<DatabaseName>,
    ) -> Result<usize, CountCollectionsError> {
        // TODO(Sanket): optimize sqlite and test implementation.
        match self {
            SysDb::Grpc(grpc) => grpc.count_collections(tenant, database).await,
            SysDb::Sqlite(sqlite) => Ok(sqlite
                .get_collections(GetCollectionsOptions {
                    tenant: Some(tenant),
                    database_or_topology: database.map(DatabaseOrTopology::Database),
                    ..Default::default()
                })
                .await
                .map_err(|_| CountCollectionsError::Internal)?
                .len()),
            SysDb::Test(test) => Ok(test
                .get_collections(GetCollectionsOptions {
                    tenant: Some(tenant),
                    database_or_topology: database.map(DatabaseOrTopology::Database),
                    ..Default::default()
                })
                .await
                .map_err(|_| CountCollectionsError::Internal)?
                .len()),
        }
    }

    pub async fn get_collection_size(
        &mut self,
        collection_id: CollectionUuid,
    ) -> Result<usize, GetCollectionSizeError> {
        match self {
            SysDb::Grpc(grpc) => grpc.get_collection_size(collection_id).await,
            SysDb::Sqlite(_) => unimplemented!(),
            SysDb::Test(test) => test.get_collection_size(collection_id).await,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn create_collection(
        &mut self,
        tenant: String,
        database: DatabaseName,
        collection_id: CollectionUuid,
        name: String,
        segments: Vec<Segment>,
        configuration: Option<InternalCollectionConfiguration>,
        schema: Option<Schema>,
        metadata: Option<Metadata>,
        dimension: Option<i32>,
        get_or_create: bool,
    ) -> Result<Collection, CreateCollectionError> {
        match self {
            SysDb::Grpc(grpc) => {
                grpc.create_collection(
                    tenant,
                    database,
                    collection_id,
                    name,
                    segments,
                    configuration,
                    schema,
                    metadata,
                    dimension,
                    get_or_create,
                )
                .await
            }
            SysDb::Sqlite(sqlite) => {
                sqlite
                    .create_collection(
                        tenant,
                        database.as_ref().to_string(),
                        collection_id,
                        name,
                        segments,
                        configuration,
                        schema.clone(),
                        metadata,
                        dimension,
                        get_or_create,
                    )
                    .await
            }
            SysDb::Test(test_sysdb) => {
                let collection = Collection {
                    collection_id,
                    name,
                    config: configuration
                        .unwrap_or(InternalCollectionConfiguration::default_hnsw()),
                    schema,
                    metadata,
                    dimension,
                    tenant: tenant.clone(),
                    database: database.as_ref().to_string(),
                    log_position: 0,
                    version: 0,
                    total_records_post_compaction: 0,
                    size_bytes_post_compaction: 0,
                    last_compaction_time_secs: 0,
                    version_file_path: None,
                    root_collection_id: None,
                    lineage_file_path: None,
                    updated_at: SystemTime::now(),
                    database_id: DatabaseUuid::new(),
                    compaction_failure_count: 0,
                };

                test_sysdb.create_collection_record(collection, segments, get_or_create)
            }
        }
    }

    pub async fn update_collection(
        &mut self,
        database: Option<DatabaseName>,
        collection_id: CollectionUuid,
        name: Option<String>,
        metadata: Option<CollectionMetadataUpdate>,
        dimension: Option<u32>,
        configuration: Option<InternalUpdateCollectionConfiguration>,
    ) -> Result<(), UpdateCollectionError> {
        match self {
            SysDb::Grpc(grpc) => {
                grpc.update_collection(
                    database,
                    collection_id,
                    name,
                    metadata,
                    dimension,
                    configuration,
                )
                .await
            }
            SysDb::Sqlite(sqlite) => {
                sqlite
                    .update_collection(collection_id, name, metadata, dimension, configuration)
                    .await
            }
            SysDb::Test(_) => {
                todo!()
            }
        }
    }

    pub async fn delete_collection(
        &mut self,
        tenant: String,
        database: DatabaseName,
        collection_id: CollectionUuid,
        segment_ids: Vec<SegmentUuid>,
    ) -> Result<(), DeleteCollectionError> {
        match self {
            SysDb::Grpc(grpc) => {
                grpc.delete_collection(tenant, database, collection_id, segment_ids)
                    .await
            }
            SysDb::Sqlite(sqlite) => {
                sqlite
                    .delete_collection(
                        tenant,
                        database.as_ref().to_string(),
                        collection_id,
                        segment_ids,
                    )
                    .await
            }
            SysDb::Test(_) => {
                todo!()
            }
        }
    }

    pub async fn finish_collection_deletion(
        &mut self,
        tenant: String,
        database: String,
        collection_id: CollectionUuid,
    ) -> Result<(), DeleteCollectionError> {
        match self {
            SysDb::Grpc(grpc) => {
                grpc.finish_collection_deletion(tenant, database, collection_id)
                    .await
            }
            SysDb::Sqlite(_) => unimplemented!(),
            SysDb::Test(test) => {
                let _ = tenant;
                let _ = database;
                test.finish_collection_deletion(collection_id).await
            }
        }
    }

    pub async fn fork_collection(
        &mut self,
        source_collection_id: CollectionUuid,
        source_collection_log_compaction_offset: u64,
        source_collection_log_enumeration_offset: u64,
        target_collection_id: CollectionUuid,
        target_collection_name: String,
    ) -> Result<CollectionAndSegments, ForkCollectionError> {
        match self {
            SysDb::Grpc(grpc_sys_db) => {
                grpc_sys_db
                    .fork_collection(
                        source_collection_id,
                        source_collection_log_compaction_offset,
                        source_collection_log_enumeration_offset,
                        target_collection_id,
                        target_collection_name,
                    )
                    .await
            }
            // A single node has no log offsets to carry: its writes are applied before they are acknowledged.
            SysDb::Sqlite(sqlite) => {
                sqlite
                    .fork_collection(
                        source_collection_id,
                        target_collection_id,
                        target_collection_name,
                    )
                    .await
            }
            SysDb::Test(_) => Err(ForkCollectionError::Local),
        }
    }

    /// The target of a fork of the single node, whose copy has ended, shown to the users. Distributed Chroma forks in one
    /// go, with nothing to show at the end.
    pub async fn finish_fork(
        &mut self,
        target_collection_id: CollectionUuid,
    ) -> Result<(), Box<dyn ChromaError>> {
        match self {
            SysDb::Sqlite(sqlite) => sqlite.finish_fork(target_collection_id).await,
            SysDb::Grpc(_) | SysDb::Test(_) => Ok(()),
        }
    }

    /// The targets of the forks of the single node still copying, which a stop left halfway when read at the start.
    pub async fn unfinished_forks(&mut self) -> Result<Vec<CollectionUuid>, Box<dyn ChromaError>> {
        match self {
            SysDb::Sqlite(sqlite) => sqlite.unfinished_forks().await,
            SysDb::Grpc(_) | SysDb::Test(_) => Ok(Vec::new()),
        }
    }

    /// The row of the lineage of a fork of the single node that never happened.
    pub async fn forget_fork(
        &mut self,
        target_collection_id: CollectionUuid,
    ) -> Result<(), Box<dyn ChromaError>> {
        match self {
            SysDb::Sqlite(sqlite) => sqlite.forget_fork(target_collection_id).await,
            SysDb::Grpc(_) | SysDb::Test(_) => Ok(()),
        }
    }

    pub async fn count_forks(
        &mut self,
        source_collection_id: CollectionUuid,
    ) -> Result<usize, CountForksError> {
        match self {
            SysDb::Grpc(grpc) => grpc.count_forks(source_collection_id).await,
            SysDb::Sqlite(sqlite) => sqlite.count_forks(source_collection_id).await,
            SysDb::Test(test) => test.count_forks(source_collection_id).await,
        }
    }

    pub async fn list_attached_functions(
        &mut self,
        collection_id: CollectionUuid,
    ) -> Result<Vec<chroma_proto::AttachedFunction>, ListAttachedFunctionsError> {
        match self {
            SysDb::Grpc(grpc) => grpc.list_attached_functions(collection_id).await,
            SysDb::Sqlite(_) => Err(ListAttachedFunctionsError::NotImplemented),
            SysDb::Test(test) => test.list_attached_functions(collection_id).await,
        }
    }

    pub async fn get_collections_to_gc(
        &mut self,
        cutoff_time: Option<SystemTime>,
        limit: Option<u64>,
        tenant: Option<String>,
        min_versions_if_alive: Option<u64>,
    ) -> Result<Vec<CollectionToGcInfo>, GetCollectionsToGcError> {
        match self {
            SysDb::Grpc(grpc) => {
                grpc.get_collections_to_gc(cutoff_time, limit, tenant, min_versions_if_alive)
                    .await
            }
            SysDb::Sqlite(_) => unimplemented!("Garbage collection does not work for local chroma"),
            SysDb::Test(_) => todo!(),
        }
    }

    pub async fn get_collection_to_gc(
        &mut self,
        collection_id: CollectionUuid,
    ) -> Result<CollectionToGcInfo, GetCollectionsToGcError> {
        match self {
            SysDb::Grpc(grpc) => grpc.get_collection_to_gc(collection_id).await,
            SysDb::Sqlite(_) => unimplemented!("Garbage collection does not work for local chroma"),
            SysDb::Test(_) => todo!(),
        }
    }

    pub async fn get_segments(
        &mut self,
        id: Option<SegmentUuid>,
        r#type: Option<String>,
        scope: Option<SegmentScope>,
        collection: CollectionUuid,
    ) -> Result<Vec<Segment>, GetSegmentsError> {
        match self {
            SysDb::Grpc(grpc) => grpc.get_segments(id, r#type, scope, collection).await,
            SysDb::Sqlite(sqlite) => sqlite.get_segments(id, r#type, scope, collection).await,
            SysDb::Test(test) => test.get_segments(id, r#type, scope, collection).await,
        }
    }

    // Database name is optional because it is not used for local chroma.
    // Also for distributed chroma, if database name is not provided,
    // it will be routed to the non-mcmr sysdb by default.
    // If database name is provided, it will be routed to either the mcmr
    // or non-mcmr sysdb depending on the prefix.
    pub async fn get_collection_with_segments(
        &mut self,
        database: Option<DatabaseName>,
        collection_id: CollectionUuid,
    ) -> Result<CollectionAndSegments, GetCollectionWithSegmentsError> {
        match self {
            SysDb::Grpc(grpc_sys_db) => {
                grpc_sys_db
                    .get_collection_with_segments(database, collection_id)
                    .await
            }
            SysDb::Sqlite(sqlite) => sqlite.get_collection_with_segments(collection_id).await,
            SysDb::Test(test_sys_db) => {
                test_sys_db
                    .get_collection_with_segments(collection_id)
                    .await
            }
        }
    }

    // Only meant for testing.
    pub async fn get_all_functions(
        &mut self,
    ) -> Result<Vec<(String, uuid::Uuid)>, Box<dyn std::error::Error>> {
        match self {
            SysDb::Grpc(grpc) => grpc.get_all_functions().await,
            SysDb::Sqlite(sqlite) => Ok(sqlite.get_all_functions().await?),
            SysDb::Test(_) => unimplemented!("get_all_functions not implemented for test"),
        }
    }

    pub async fn batch_get_collection_version_file_paths(
        &mut self,
        collection_ids: Vec<CollectionUuid>,
        database_name: Option<DatabaseName>,
    ) -> Result<HashMap<CollectionUuid, String>, BatchGetCollectionVersionFilePathsError> {
        match self {
            SysDb::Grpc(grpc) => {
                grpc.batch_get_collection_version_file_paths(collection_ids, database_name)
                    .await
            }
            SysDb::Sqlite(_) => todo!(),
            SysDb::Test(test) => {
                test.batch_get_collection_version_file_paths(collection_ids)
                    .await
            }
        }
    }

    pub async fn batch_get_collection_soft_delete_status(
        &mut self,
        database_name: Option<DatabaseName>,
        collection_ids: Vec<CollectionUuid>,
    ) -> Result<HashMap<CollectionUuid, bool>, BatchGetCollectionSoftDeleteStatusError> {
        match self {
            SysDb::Grpc(grpc) => {
                grpc.batch_get_collection_soft_delete_status(database_name, collection_ids)
                    .await
            }
            SysDb::Sqlite(_) => todo!(),
            SysDb::Test(test) => {
                test.batch_get_collection_soft_delete_status(collection_ids)
                    .await
            }
        }
    }

    pub async fn get_last_compaction_time(
        &mut self,
        tenant_ids: Vec<String>,
    ) -> Result<Vec<Tenant>, GetLastCompactionTimeError> {
        match self {
            SysDb::Grpc(grpc) => grpc.get_last_compaction_time(tenant_ids).await,
            SysDb::Sqlite(_) => todo!(),
            SysDb::Test(test) => test.get_last_compaction_time(tenant_ids).await,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn flush_compaction(
        &mut self,
        tenant_id: String,
        database_name: DatabaseName,
        collection_id: CollectionUuid,
        log_position: i64,
        collection_version: i32,
        segment_flush_info: Arc<[SegmentFlushInfo]>,
        total_records_post_compaction: u64,
        size_bytes_post_compaction: u64,
        schema: Option<Schema>,
    ) -> Result<FlushCompactionResponse, FlushCompactionError> {
        match self {
            SysDb::Grpc(grpc) => {
                grpc.flush_compaction(
                    tenant_id,
                    database_name,
                    collection_id,
                    log_position,
                    collection_version,
                    segment_flush_info,
                    total_records_post_compaction,
                    size_bytes_post_compaction,
                    schema,
                )
                .await
            }
            SysDb::Sqlite(sqlite) => {
                sqlite
                    .flush_compaction(
                        collection_id,
                        log_position,
                        collection_version,
                        segment_flush_info,
                        schema,
                    )
                    .await
            }
            SysDb::Test(test) => {
                test.flush_compaction(
                    tenant_id,
                    collection_id,
                    log_position,
                    collection_version,
                    segment_flush_info,
                    total_records_post_compaction,
                    size_bytes_post_compaction,
                )
                .await
            }
        }
    }

    pub async fn flush_compaction_and_attached_function(
        &mut self,
        collections: Vec<CollectionFlushInfo>,
        attached_function_update: AttachedFunctionUpdateInfo,
    ) -> Result<FlushCompactionAndAttachedFunctionResponse, FlushCompactionError> {
        match self {
            SysDb::Grpc(grpc) => {
                grpc.flush_compaction_and_attached_function(collections, attached_function_update)
                    .await
            }
            SysDb::Sqlite(sqlite) => {
                if !collections.is_empty() {
                    return Err(FlushCompactionError::FailedToFlushCompaction(
                        tonic::Status::unimplemented(
                            "the single node writes the output of an attached function to the log of its output collection",
                        ),
                    ));
                }
                sqlite
                    .update_attached_function_completion_offset(
                        attached_function_update.attached_function_id,
                        attached_function_update.completion_offset,
                    )
                    .await
                    .map_err(FlushCompactionError::FailedToFlushCompaction)?;
                Ok(FlushCompactionAndAttachedFunctionResponse {
                    collections: Vec::new(),
                    completion_offset: attached_function_update.completion_offset,
                })
            }
            SysDb::Test(_) => todo!(),
        }
    }

    pub async fn list_collection_versions(
        &mut self,
        collection_id: CollectionUuid,
    ) -> Result<Vec<CollectionVersionInfo>, ListCollectionVersionsError> {
        match self {
            SysDb::Grpc(_) => todo!(),
            SysDb::Sqlite(_) => todo!(),
            SysDb::Test(test) => test.list_collection_versions(collection_id).await,
        }
    }

    pub async fn mark_version_for_deletion(
        &mut self,
        epoch_id: i64,
        versions: Vec<VersionListForCollection>,
        database_name: DatabaseName,
    ) -> Result<HashMap<String, bool>, MarkVersionForDeletionError> {
        match self {
            SysDb::Grpc(grpc) => {
                grpc.mark_version_for_deletion(epoch_id, versions, database_name)
                    .await
            }
            SysDb::Test(test) => {
                let versions_clone = versions.clone();
                test.mark_version_for_deletion(epoch_id, versions_clone)
                    .await
                    .map_err(|e| {
                        MarkVersionForDeletionError::FailedToMarkVersion(tonic::Status::internal(e))
                    })
                    .map(|_| {
                        let mut result = HashMap::new();
                        for version in versions {
                            result.insert(version.collection_id, true);
                        }
                        result
                    })
            }
            SysDb::Sqlite(_) => todo!(),
        }
    }

    pub async fn delete_collection_version(
        &mut self,
        versions: Vec<VersionListForCollection>,
        database_name: DatabaseName,
    ) -> Result<HashMap<String, bool>, DeleteCollectionVersionError> {
        match self {
            SysDb::Grpc(client) => {
                let response = client
                    .delete_collection_version(versions, database_name)
                    .await?;
                Ok(response)
            }
            SysDb::Test(client) => Ok(client.delete_collection_version(versions).await),
            SysDb::Sqlite(_) => todo!(),
        }
    }

    /// Increment the compaction failure count for a collection.
    pub async fn increment_compaction_failure_count(
        &mut self,
        collection_id: CollectionUuid,
        database_name: &DatabaseName,
    ) -> Result<(), IncrementCompactionFailureCountError> {
        match self {
            SysDb::Grpc(grpc) => {
                grpc.increment_compaction_failure_count(collection_id, database_name)
                    .await
            }
            SysDb::Test(test) => {
                test.increment_compaction_failure_count(collection_id);
                Ok(())
            }
            SysDb::Sqlite(sqlite) => sqlite
                .increment_compaction_failure_count(collection_id)
                .await
                .map_err(IncrementCompactionFailureCountError::Sqlite),
        }
    }

    pub async fn reset(&mut self) -> Result<ResetResponse, ResetError> {
        match self {
            SysDb::Grpc(grpc) => grpc.reset().await,
            SysDb::Sqlite(sqlite) => sqlite.reset().await,
            SysDb::Test(_) => todo!(),
        }
    }

    pub async fn finish_create_attached_function(
        &mut self,
        attached_function_id: AttachedFunctionUuid,
        output_collection_schema_str: String,
    ) -> Result<bool, FinishCreateAttachedFunctionError> {
        match self {
            SysDb::Grpc(grpc) => {
                grpc.finish_create_attached_function(
                    attached_function_id,
                    output_collection_schema_str,
                )
                .await
            }
            SysDb::Sqlite(sqlite) => sqlite
                .finish_create_attached_function(
                    attached_function_id,
                    output_collection_schema_str,
                    local_output_segments,
                )
                .await
                .map_err(|e| match e.code() {
                    Code::NotFound => FinishCreateAttachedFunctionError::AttachedFunctionNotFound,
                    _ => FinishCreateAttachedFunctionError::FailedToFinishCreateAttachedFunction(e),
                }),
            SysDb::Test(test) => test.finish_create_attached_function(
                attached_function_id,
                output_collection_schema_str,
            ),
        }
    }
}

#[derive(Clone, Debug)]
// Since this uses tonic transport channel, cloning is cheap. Each client only supports
// one inflight request at a time, so we need to clone the client for each requester.
pub struct GrpcSysDb {
    #[allow(clippy::type_complexity)]
    client: SysDbClient<chroma_tracing::GrpcClientTraceService<tonic::transport::Channel>>,
    #[allow(clippy::type_complexity)]
    _mcmr_client:
        Option<SysDbClient<chroma_tracing::GrpcClientTraceService<tonic::transport::Channel>>>,
}

#[derive(Error, Debug)]
pub(crate) enum GrpcSysDbError {
    #[error("Failed to connect to sysdb")]
    FailedToConnect(#[from] tonic::transport::Error),
}

impl ChromaError for GrpcSysDbError {
    fn code(&self) -> ErrorCodes {
        match self {
            GrpcSysDbError::FailedToConnect(_) => ErrorCodes::Internal,
        }
    }
}

fn single_region_list_databases_request(
    tenant: String,
    limit: Option<u32>,
    offset: u32,
) -> Result<chroma_proto::ListDatabasesRequest, ListDatabasesError> {
    let limit = limit.map(i32::try_from).transpose().map_err(|_| {
        ListDatabasesError::InvalidPagination(
            "limit exceeds the maximum supported value".to_string(),
        )
    })?;
    let offset = i32::try_from(offset).map_err(|_| {
        ListDatabasesError::InvalidPagination(
            "offset exceeds the maximum supported value".to_string(),
        )
    })?;

    Ok(chroma_proto::ListDatabasesRequest {
        tenant,
        limit,
        offset: Some(offset),
    })
}

#[async_trait]
impl Configurable<(GrpcSysDbConfig, Option<GrpcSysDbConfig>)> for GrpcSysDb {
    async fn try_from_config(
        config: &(GrpcSysDbConfig, Option<GrpcSysDbConfig>),
        _registry: &Registry,
    ) -> Result<Self, Box<dyn ChromaError>> {
        let my_config = &config.0;
        let host = &my_config.host;
        let port = &my_config.port;
        tracing::info!("Connecting to sysdb at {}:{}", host, port);
        let connection_string = format!("http://{}:{}", host, port);
        let endpoint = match Endpoint::from_shared(connection_string) {
            Ok(endpoint) => endpoint,
            Err(e) => {
                return Err(Box::new(GrpcSysDbError::FailedToConnect(e)));
            }
        };
        let endpoint = endpoint
            .connect_timeout(Duration::from_millis(my_config.connect_timeout_ms))
            .timeout(Duration::from_millis(my_config.request_timeout_ms));

        let channel = Channel::balance_list((0..my_config.num_channels).map(|_| endpoint.clone()));
        let channel = ServiceBuilder::new()
            .layer(chroma_tracing::GrpcClientTraceLayer)
            .service(channel);
        let client = SysDbClient::new(channel);
        let mcmr_client = if let Some(mcmr_config) = &config.1 {
            let host = &mcmr_config.host;
            let port = &mcmr_config.port;
            tracing::info!("Connecting to mcmr sysdb at {}:{}", host, port);
            let connection_string = format!("http://{}:{}", host, port);
            let endpoint = match Endpoint::from_shared(connection_string) {
                Ok(endpoint) => endpoint,
                Err(e) => return Err(Box::new(GrpcSysDbError::FailedToConnect(e))),
            };
            let endpoint = endpoint
                .connect_timeout(Duration::from_millis(mcmr_config.connect_timeout_ms))
                .timeout(Duration::from_millis(mcmr_config.request_timeout_ms));
            let channel =
                Channel::balance_list((0..mcmr_config.num_channels).map(|_| endpoint.clone()));
            let channel = ServiceBuilder::new()
                .layer(chroma_tracing::GrpcClientTraceLayer)
                .service(channel);
            Some(SysDbClient::new(channel))
        } else {
            None
        };
        Ok(GrpcSysDb {
            client,
            _mcmr_client: mcmr_client,
        })
    }
}

#[derive(Debug)]
pub struct CollectionToGcInfo {
    pub id: CollectionUuid,
    pub tenant: String,
    pub database: DatabaseName,
    pub name: String,
    pub version_file_path: String,
    pub lineage_file_path: Option<String>,
}

#[derive(Debug, Error)]
pub enum GetCollectionsToGcError {
    #[error("No such collection")]
    NoSuchCollection,
    #[error("Failed to parse uuid")]
    ParsingError(#[from] Error),
    #[error("Grpc request failed")]
    RequestFailed(#[from] tonic::Status),
    #[error("Internal error: {0}")]
    Internal(#[from] Box<dyn ChromaError>),
}

impl ChromaError for GetCollectionsToGcError {
    fn code(&self) -> ErrorCodes {
        match self {
            GetCollectionsToGcError::NoSuchCollection => ErrorCodes::NotFound,
            GetCollectionsToGcError::ParsingError(_) => ErrorCodes::Internal,
            GetCollectionsToGcError::RequestFailed(_) => ErrorCodes::Internal,
            GetCollectionsToGcError::Internal(e) => e.code(),
        }
    }
}

impl TryFrom<chroma_proto::CollectionToGcInfo> for CollectionToGcInfo {
    type Error = GetCollectionsToGcError;

    fn try_from(value: chroma_proto::CollectionToGcInfo) -> Result<Self, Self::Error> {
        let collection_uuid = match Uuid::try_parse(&value.id) {
            Ok(uuid) => uuid,
            Err(e) => return Err(GetCollectionsToGcError::ParsingError(e)),
        };
        let collection_id = CollectionUuid(collection_uuid);
        let database = value
            .database_name
            .and_then(|name| DatabaseName::new(&name))
            .ok_or_else(|| {
                GetCollectionsToGcError::Internal(Box::new(TonicMissingFieldError("database name")))
            })?;
        Ok(CollectionToGcInfo {
            id: collection_id,
            tenant: value.tenant_id,
            database,
            name: value.name,
            version_file_path: value.version_file_path,
            lineage_file_path: value.lineage_file_path,
        })
    }
}

fn parse_get_database_response(
    response: chroma_proto::GetDatabaseResponse,
    identifier: &str,
) -> Result<GetDatabaseResponse, GetDatabaseError> {
    let database = response
        .database
        .ok_or_else(|| GetDatabaseError::NotFound(identifier.to_string()))?;
    let id = Uuid::parse_str(&database.id)
        .map_err(|err| GetDatabaseError::InvalidID(err.to_string()))?;
    Ok(GetDatabaseResponse {
        id,
        name: database.name,
        tenant: database.tenant,
    })
}

impl GrpcSysDb {
    fn client(
        &self,
        database_name: &DatabaseName,
    ) -> Result<
        SysDbClient<chroma_tracing::GrpcClientTraceService<tonic::transport::Channel>>,
        ClientResolutionError,
    > {
        // Route to MCMR client if database has a valid topology prefix (before '+').
        // TopologyName::new() validates the topology is non-empty and well-formed.
        // Otherwise use single region client.
        if let Some(topo_str) = database_name.topology() {
            if TopologyName::new(topo_str).is_ok() {
                if let Some(mcmr_client) = &self._mcmr_client {
                    return Ok(mcmr_client.clone());
                } else {
                    return Err(ClientResolutionError::McmrNotSupported);
                }
            }
        }
        Ok(self.client.clone())
    }

    fn mcmr_client(
        &self,
    ) -> Result<
        SysDbClient<chroma_tracing::GrpcClientTraceService<tonic::transport::Channel>>,
        ClientResolutionError,
    > {
        // Route to MCMR client for valid topology names
        if let Some(mcmr_client) = &self._mcmr_client {
            Ok(mcmr_client.clone())
        } else {
            Err(ClientResolutionError::McmrNotSupported)
        }
    }

    pub async fn create_tenant(
        &mut self,
        tenant_name: String,
    ) -> Result<CreateTenantResponse, CreateTenantError> {
        let req = chroma_proto::CreateTenantRequest {
            name: tenant_name.clone(),
        };
        // TODO(Sanket): More sophisticated error handling here.
        match self.client.create_tenant(req.clone()).await {
            Ok(_) => Ok(CreateTenantResponse {}),
            Err(err) if matches!(err.code(), Code::AlreadyExists) => {
                Err(CreateTenantError::AlreadyExists(tenant_name.clone()))
            }
            Err(err) => Err(CreateTenantError::Internal(err.into())),
        }?;
        if let Some(mut mcmr_client) = self._mcmr_client.clone() {
            return match mcmr_client.create_tenant(req).await {
                Ok(_) => Ok(CreateTenantResponse {}),
                Err(err) if matches!(err.code(), Code::AlreadyExists) => {
                    Err(CreateTenantError::AlreadyExists(tenant_name))
                }
                Err(err) => Err(CreateTenantError::Internal(err.into())),
            };
        }
        Ok(CreateTenantResponse {})
    }

    pub async fn get_tenant(
        &mut self,
        tenant_name: String,
    ) -> Result<GetTenantResponse, GetTenantError> {
        let req = chroma_proto::GetTenantRequest {
            name: tenant_name.clone(),
        };

        // NOTE(tanujnay112): Only checking single region sysdb for now until
        // we figure out what to do tenant repair scenarios.
        match self.client.get_tenant(req.clone()).await {
            Ok(resp) => {
                let tenant = resp
                    .into_inner()
                    .tenant
                    .ok_or(GetTenantError::NotFound(tenant_name.clone()))?;
                Ok(GetTenantResponse {
                    name: tenant.name,
                    resource_name: tenant.resource_name,
                })
            }
            Err(err) => Err(GetTenantError::Internal(err.into())),
        }
    }

    pub(crate) async fn create_database(
        &mut self,
        database_id: Uuid,
        database_name: DatabaseName,
        tenant: String,
    ) -> Result<CreateDatabaseResponse, CreateDatabaseError> {
        let req = chroma_proto::CreateDatabaseRequest {
            id: database_id.to_string(),
            name: database_name.as_ref().to_string(),
            tenant,
        };
        let res = self.client(&database_name)?.create_database(req).await;
        match res {
            Ok(_) => Ok(CreateDatabaseResponse {}),
            Err(e) => {
                tracing::error!("Failed to create database {:?}", e);
                let res = match e.code() {
                    Code::AlreadyExists => {
                        CreateDatabaseError::AlreadyExists(database_name.into_string())
                    }
                    _ => CreateDatabaseError::Internal(e.into()),
                };
                Err(res)
            }
        }
    }

    pub async fn count_databases(
        &mut self,
        tenant: String,
    ) -> Result<u64, chroma_types::CountDatabasesError> {
        Ok(self
            .client
            .count_databases(chroma_proto::CountDatabasesRequest { tenant })
            .await
            .map_err(|err| chroma_types::CountDatabasesError(err.into()))?
            .into_inner()
            .count)
    }

    pub async fn list_databases(
        &mut self,
        tenant: String,
        limit: Option<u32>,
        offset: u32,
    ) -> Result<ListDatabasesResponse, ListDatabasesError> {
        let merge_mcmr_results = self._mcmr_client.is_some();
        let single_region_req =
            single_region_list_databases_request(tenant.clone(), limit, offset)?;
        let single_region_dbs: Vec<Database> =
            match self.client.list_databases(single_region_req).await {
                Ok(resp) => resp
                    .into_inner()
                    .databases
                    .into_iter()
                    .map(|db| {
                        Uuid::parse_str(&db.id)
                            .map_err(|err| ListDatabasesError::InvalidID(err.to_string()))
                            .map(|id| Database {
                                id,
                                name: db.name,
                                tenant: db.tenant.clone(),
                            })
                    })
                    .collect::<Result<Vec<_>, _>>()?,
                Err(err) => return Err(ListDatabasesError::Internal(err.into())),
            };

        // Always paginate in Go SysDB, including when a secondary SysDB is
        // configured. A full page needs neither a count nor a secondary read.
        if !merge_mcmr_results || limit == Some(single_region_dbs.len() as u32) {
            return Ok(single_region_dbs);
        }

        // A nonempty partial page reaches the end of the single-region rows,
        // so continue at the first MCMR row. An empty page may start past that
        // boundary; count rows instead of transferring them to find its offset.
        let mcmr_offset = if single_region_dbs.is_empty() && offset > 0 {
            let count = self
                .client
                .count_databases(chroma_proto::CountDatabasesRequest {
                    tenant: tenant.clone(),
                })
                .await
                .map_err(|err| ListDatabasesError::Internal(err.into()))?
                .into_inner()
                .count;
            u64::from(offset).saturating_sub(count) as usize
        } else {
            0
        };

        // Collect databases from MCMR client if available
        // MCMR returns databases with topology prefixes (e.g., "topology+db_name")
        // Note: MCMR server does not support limit/offset, so we request all and paginate client-side
        let mcmr_req = chroma_proto::ListDatabasesRequest {
            tenant: tenant.clone(),
            limit: None,
            offset: None,
        };
        let mut mcmr_dbs: Vec<Database> = if let Some(mut mcmr_client) = self._mcmr_client.clone() {
            match mcmr_client.list_databases(mcmr_req).await {
                Ok(resp) => resp
                    .into_inner()
                    .databases
                    .into_iter()
                    .map(|db| {
                        Uuid::parse_str(&db.id)
                            .map_err(|err| ListDatabasesError::InvalidID(err.to_string()))
                            .map(|id| Database {
                                id,
                                name: db.name,
                                tenant: db.tenant.clone(),
                            })
                    })
                    .collect::<Result<Vec<_>, _>>()?,
                Err(err) => {
                    tracing::error!("Failed to list databases from MCMR client: {:?}", err);
                    return Err(ListDatabasesError::Internal(err.into()));
                }
            }
        } else {
            Vec::new()
        };

        // Stable sort MCMR databases by topology prefix (the part before '+')
        mcmr_dbs.sort_by_key(|db| {
            DatabaseName::new(db.name.clone())
                .map(|name| name.topology().unwrap_or("".to_string()))
                .unwrap_or("".to_string())
        });

        // The single-region page already has the caller's offset applied.
        // Fill its remaining slots from the residual offset in MCMR.
        let remaining = limit
            .map(|limit| (limit as usize).saturating_sub(single_region_dbs.len()))
            .unwrap_or(usize::MAX);
        let mut page = single_region_dbs;
        page.extend(mcmr_dbs.into_iter().skip(mcmr_offset).take(remaining));
        Ok(page)
    }

    pub async fn get_database(
        &mut self,
        database_name: DatabaseName,
        tenant: String,
    ) -> Result<GetDatabaseResponse, GetDatabaseError> {
        let req = chroma_proto::GetDatabaseRequest {
            name: database_name.as_ref().to_string(),
            tenant,
            id: None,
        };
        let res = self.client(&database_name)?.get_database(req).await;
        match res {
            Ok(res) => {
                let res = match res.into_inner().database {
                    Some(res) => res,
                    None => return Err(GetDatabaseError::NotFound(database_name.into_string())),
                };
                let db_id = match Uuid::parse_str(res.id.as_str()) {
                    Ok(uuid) => uuid,
                    Err(err) => return Err(GetDatabaseError::InvalidID(err.to_string())),
                };
                Ok(GetDatabaseResponse {
                    id: db_id,
                    name: res.name,
                    tenant: res.tenant,
                })
            }
            Err(e) => {
                tracing::error!("Failed to get database {:?}", e);
                let res = match e.code() {
                    Code::NotFound => GetDatabaseError::NotFound(database_name.into_string()),
                    _ => GetDatabaseError::Internal(e.into()),
                };
                Err(res)
            }
        }
    }

    pub async fn get_databases_by_ids(
        &mut self,
        ids: Vec<Uuid>,
        tenant: String,
    ) -> Result<Vec<Database>, GetDatabaseError> {
        let response = self
            .client
            .get_databases_by_ids(chroma_proto::GetDatabasesByIdsRequest {
                tenant,
                ids: ids.iter().map(ToString::to_string).collect(),
            })
            .await
            .map_err(|e| GetDatabaseError::Internal(e.into()))?;
        response
            .into_inner()
            .databases
            .into_iter()
            .map(|db| {
                Ok(Database {
                    id: Uuid::parse_str(&db.id)
                        .map_err(|e| GetDatabaseError::InvalidID(e.to_string()))?,
                    name: db.name,
                    tenant: db.tenant,
                })
            })
            .collect()
    }

    pub async fn get_database_by_id(
        &mut self,
        database_id: Uuid,
        tenant: String,
    ) -> Result<GetDatabaseResponse, GetDatabaseError> {
        let req = chroma_proto::GetDatabaseRequest {
            name: String::new(),
            tenant,
            id: Some(database_id.to_string()),
        };

        // Database IDs do not carry topology routing information. This lookup
        // intentionally supports the single-region SysDB only.
        let single_region_result = self.client.get_database(req).await;
        match single_region_result {
            Ok(res) => {
                return parse_get_database_response(res.into_inner(), &database_id.to_string())
            }
            Err(err) if err.code() == Code::NotFound => {}
            Err(err) => return Err(GetDatabaseError::Internal(err.into())),
        }

        Err(GetDatabaseError::NotFound(database_id.to_string()))
    }

    async fn delete_database(
        &mut self,
        database_name: String,
        tenant: String,
    ) -> Result<DeleteDatabaseResponse, DeleteDatabaseError> {
        let req = chroma_proto::DeleteDatabaseRequest {
            name: database_name.clone(),
            tenant,
        };
        match self.client.delete_database(req).await {
            Ok(_) => Ok(DeleteDatabaseResponse {}),
            Err(err) if matches!(err.code(), Code::NotFound) => {
                Err(DeleteDatabaseError::NotFound(database_name))
            }
            Err(err) => Err(DeleteDatabaseError::Internal(err.into())),
        }
    }

    async fn finish_database_deletion(
        &mut self,
        cutoff_time: SystemTime,
    ) -> Result<usize, FinishDatabaseDeletionError> {
        let req = chroma_proto::FinishDatabaseDeletionRequest {
            cutoff_time: Some(cutoff_time.into()),
        };

        let res = self
            .client
            .finish_database_deletion(req)
            .await
            .map_err(|e| TonicError(e).boxed())?;
        Ok(res.into_inner().num_deleted as usize)
    }

    async fn get_collections(
        &mut self,
        options: GetCollectionsOptions,
    ) -> Result<Vec<Collection>, GetCollectionsError> {
        let GetCollectionsOptions {
            collection_id,
            collection_ids,
            include_soft_deleted,
            name,
            tenant,
            database_or_topology,
            limit,
            offset,
        } = options;

        // Route to MCMR client if database has a valid topology
        let mut client = if let Some(ref db_or_topo) = database_or_topology {
            match db_or_topo {
                DatabaseOrTopology::Database(db) => self
                    .client(db)
                    .map_err(|e| GetCollectionsError::Internal(Box::new(e)))?,
                DatabaseOrTopology::Topology(_) => self
                    .mcmr_client()
                    .map_err(|e| GetCollectionsError::Internal(Box::new(e)))?,
            }
        } else {
            self.client.clone()
        };

        // TODO: move off of status into our own error type
        let collection_id_str = collection_id.map(|id| String::from(id.0));

        let (database, topology_name) = match database_or_topology {
            Some(DatabaseOrTopology::Database(db)) => (Some(db.into_string()), None),
            Some(DatabaseOrTopology::Topology(topo)) => (None, Some(topo.to_string())),
            None => (None, None),
        };

        let res = client
            .get_collections(chroma_proto::GetCollectionsRequest {
                id: collection_id_str,
                ids_filter: collection_ids.map(|ids| {
                    let ids = ids.into_iter().map(|id| id.0.to_string()).collect();
                    chroma_proto::CollectionIdsFilter { ids }
                }),
                name,
                include_soft_deleted: Some(include_soft_deleted),
                limit: limit.map(|l| l as i32),
                offset: Some(offset as i32),
                tenant: tenant.unwrap_or("".to_string()),
                database: database.unwrap_or_else(|| "".to_string()),
                topology_name,
            })
            .await;

        match res {
            Ok(res) => {
                let collections = res.into_inner().collections;

                let collections = collections
                    .into_iter()
                    .map(|proto_collection| proto_collection.try_into())
                    .collect::<Result<Vec<Collection>, CollectionConversionError>>();

                match collections {
                    Ok(collections) => Ok(collections),
                    Err(e) => Err(GetCollectionsError::Internal(e.boxed())),
                }
            }
            Err(e) => Err(GetCollectionsError::Internal(e.into())),
        }
    }

    async fn get_collection_by_crn(
        &mut self,
        tenant_resource_name: String,
        database: String,
        name: String,
    ) -> Result<Collection, GetCollectionByCrnError> {
        let req = chroma_proto::GetCollectionByResourceNameRequest {
            tenant_resource_name: tenant_resource_name.clone(),
            database: database.clone(),
            name: name.clone(),
        };
        let res = self.client.get_collection_by_resource_name(req).await;

        match res {
            Ok(res) => {
                let collection = match res.into_inner().collection {
                    Some(collection) => collection,
                    None => {
                        return Err(GetCollectionByCrnError::NotFound(format!(
                            "{}:{}:{}",
                            tenant_resource_name, database, name
                        )));
                    }
                };

                Ok(collection
                    .try_into()
                    .map_err(|e: CollectionConversionError| {
                        GetCollectionByCrnError::Internal(e.boxed())
                    })?)
            }
            Err(e) => Err(GetCollectionByCrnError::Internal(e.into())),
        }
    }

    async fn count_collections(
        &mut self,
        tenant: String,
        database: Option<DatabaseName>,
    ) -> Result<usize, CountCollectionsError> {
        let request = chroma_proto::CountCollectionsRequest {
            tenant: tenant.clone(),
            database: database.clone().map(|d| d.into_string()),
        };

        if let Some(ref db) = database {
            // When database is specified, route to the appropriate client
            let mut client = self
                .client(db)
                .map_err(|_| CountCollectionsError::Internal)?;
            let res = client
                .count_collections(request)
                .await
                .map_err(|_| CountCollectionsError::Internal)?;
            Ok(res.into_inner().count as usize)
        } else {
            // When no database is specified, query all clients and sum the results
            let mut total_count = 0usize;

            // Query default client
            let res = self
                .client
                .count_collections(request.clone())
                .await
                .map_err(|_| CountCollectionsError::Internal)?;
            total_count += res.into_inner().count as usize;

            // Query MCMR client if available
            if let Some(mcmr_client) = &self._mcmr_client {
                let res = mcmr_client
                    .clone()
                    .count_collections(request)
                    .await
                    .map_err(|_| CountCollectionsError::Internal)?;
                total_count += res.into_inner().count as usize;
            }

            Ok(total_count)
        }
    }

    async fn get_collection_size(
        &mut self,
        collection_id: CollectionUuid,
    ) -> Result<usize, GetCollectionSizeError> {
        let request = chroma_proto::GetCollectionSizeRequest {
            id: collection_id.0.to_string(),
        };
        let res = self.client.get_collection_size(request).await;
        match res {
            Ok(res) => Ok(res.into_inner().total_records_post_compaction as usize),
            Err(e) => match e.code() {
                Code::NotFound => Err(GetCollectionSizeError::NotFound(collection_id.to_string())),
                _ => Err(GetCollectionSizeError::Internal(e.into())),
            },
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn create_collection(
        &mut self,
        tenant: String,
        database: DatabaseName,
        collection_id: CollectionUuid,
        name: String,
        segments: Vec<Segment>,
        configuration: Option<InternalCollectionConfiguration>,
        schema: Option<Schema>,
        metadata: Option<Metadata>,
        dimension: Option<i32>,
        get_or_create: bool,
    ) -> Result<Collection, CreateCollectionError> {
        let configuration_json_str = match configuration {
            Some(configuration) => serde_json::to_string(&configuration)
                .map_err(CreateCollectionError::Configuration)?,
            None => "{}".to_string(),
        };
        let mut client = self
            .client(&database)
            .map_err(|e| CreateCollectionError::Internal(e.boxed()))?;
        let res = client
            .create_collection(chroma_proto::CreateCollectionRequest {
                id: collection_id.0.to_string(),
                tenant,
                database: database.into_string(),
                name: name.clone(),
                segments: segments
                    .into_iter()
                    .map(chroma_proto::Segment::from)
                    .collect(),
                configuration_json_str,
                metadata: metadata.map(|metadata| metadata.into()),
                dimension,
                get_or_create: Some(get_or_create),
                schema_str: schema
                    .map(|s| serde_json::to_string(&s))
                    .transpose()
                    .map_err(|e| {
                        CreateCollectionError::Schema(SchemaError::InvalidSchema {
                            reason: e.to_string(),
                        })
                    })?,
            })
            .await
            .map_err(|err| match err.code() {
                Code::AlreadyExists => CreateCollectionError::AlreadyExists(name),
                Code::Aborted => CreateCollectionError::Aborted(err.message().to_string()),
                _ => CreateCollectionError::Internal(err.into()),
            })?;

        let collection = res
            .into_inner()
            .collection
            .ok_or(CreateCollectionError::Internal(
                TonicMissingFieldError("collection").boxed(),
            ))?
            .try_into()
            .map_err(|e: CollectionConversionError| CreateCollectionError::Internal(e.boxed()))?;
        Ok(collection)
    }

    async fn update_collection(
        &mut self,
        database: Option<DatabaseName>,
        collection_id: CollectionUuid,
        name: Option<String>,
        metadata: Option<CollectionMetadataUpdate>,
        dimension: Option<u32>,
        configuration: Option<InternalUpdateCollectionConfiguration>,
    ) -> Result<(), UpdateCollectionError> {
        let mut client = match &database {
            Some(db) => self
                .client(db)
                .map_err(|e| UpdateCollectionError::Internal(Box::new(e)))?,
            None => self.client.clone(),
        };
        let mut configuration_json_str = None;
        if let Some(configuration) = configuration {
            configuration_json_str = Some(serde_json::to_string(&configuration).unwrap());
        }
        let req = chroma_proto::UpdateCollectionRequest {
            id: collection_id.0.to_string(),
            database: database.map(|db| db.into_string()),
            name: name.clone(),
            metadata_update: metadata.map(|metadata| match metadata {
                CollectionMetadataUpdate::UpdateMetadata(metadata) => {
                    chroma_proto::update_collection_request::MetadataUpdate::Metadata(
                        metadata.into(),
                    )
                }
                CollectionMetadataUpdate::ResetMetadata => {
                    chroma_proto::update_collection_request::MetadataUpdate::ResetMetadata(true)
                }
            }),
            dimension: dimension.map(|dim| dim as i32),
            configuration_json_str,
        };

        client.update_collection(req).await.map_err(|e| {
            if e.code() == Code::NotFound {
                UpdateCollectionError::NotFound(collection_id.to_string())
            } else {
                UpdateCollectionError::Internal(e.into())
            }
        })?;

        Ok(())
    }

    async fn delete_collection(
        &mut self,
        tenant: String,
        database: DatabaseName,
        collection_id: CollectionUuid,
        segment_ids: Vec<SegmentUuid>,
    ) -> Result<(), DeleteCollectionError> {
        self.client(&database)
            .map_err(|e| {
                DeleteCollectionError::Internal(
                    TonicError(tonic::Status::internal(e.to_string())).boxed(),
                )
            })?
            .delete_collection(chroma_proto::DeleteCollectionRequest {
                tenant,
                database: database.into_string(),
                id: collection_id.0.to_string(),
                segment_ids: segment_ids.into_iter().map(|id| id.0.to_string()).collect(),
            })
            .await
            .map_err(|e| {
                if e.code() == Code::NotFound {
                    DeleteCollectionError::NotFound(collection_id.to_string())
                } else {
                    DeleteCollectionError::Internal(e.into())
                }
            })?;
        Ok(())
    }

    async fn finish_collection_deletion(
        &mut self,
        tenant: String,
        database: String,
        collection_id: CollectionUuid,
    ) -> Result<(), DeleteCollectionError> {
        let database_name = DatabaseName::new(&database).ok_or_else(|| {
            DeleteCollectionError::Internal(Box::new(TonicError(tonic::Status::invalid_argument(
                format!("invalid database name: '{}'", database),
            ))) as Box<dyn ChromaError>)
        })?;
        let mut client = self
            .client(&database_name)
            .map_err(|e| DeleteCollectionError::Internal(Box::new(e) as Box<dyn ChromaError>))?;
        client
            .finish_collection_deletion(chroma_proto::FinishCollectionDeletionRequest {
                tenant,
                database,
                id: collection_id.0.to_string(),
            })
            .await
            .map_err(|e| {
                if e.code() == Code::NotFound {
                    DeleteCollectionError::NotFound(collection_id.to_string())
                } else {
                    DeleteCollectionError::Internal(e.into())
                }
            })?;
        Ok(())
    }

    pub async fn fork_collection(
        &mut self,
        source_collection_id: CollectionUuid,
        source_collection_log_compaction_offset: u64,
        source_collection_log_enumeration_offset: u64,
        target_collection_id: CollectionUuid,
        target_collection_name: String,
    ) -> Result<CollectionAndSegments, ForkCollectionError> {
        let res = self
            .client
            .fork_collection(chroma_proto::ForkCollectionRequest {
                source_collection_id: source_collection_id.0.to_string(),
                source_collection_log_compaction_offset,
                source_collection_log_enumeration_offset,
                target_collection_id: target_collection_id.0.to_string(),
                target_collection_name: target_collection_name.clone(),
            })
            .await
            .map_err(|err| match err.code() {
                Code::AlreadyExists => ForkCollectionError::AlreadyExists(target_collection_name),
                Code::NotFound => ForkCollectionError::NotFound(source_collection_id.0.to_string()),
                _ => ForkCollectionError::Internal(err.into()),
            })?
            .into_inner();
        let raw_segment_counts = res.segments.len();
        let mut segment_map: HashMap<_, _> = res
            .segments
            .into_iter()
            .map(|seg| (seg.scope(), seg))
            .collect();
        if segment_map.len() < raw_segment_counts {
            return Err(ForkCollectionError::DuplicateSegment);
        }
        Ok(CollectionAndSegments {
            collection: res
                .collection
                .ok_or(ForkCollectionError::Field("collection".to_string()))?
                .try_into()?,
            metadata_segment: segment_map
                .remove(&chroma_proto::SegmentScope::Metadata)
                .ok_or(ForkCollectionError::Field("metadata".to_string()))?
                .try_into()?,
            record_segment: segment_map
                .remove(&chroma_proto::SegmentScope::Record)
                .ok_or(ForkCollectionError::Field("record".to_string()))?
                .try_into()?,
            vector_segment: segment_map
                .remove(&chroma_proto::SegmentScope::Vector)
                .ok_or(ForkCollectionError::Field("vector".to_string()))?
                .try_into()?,
        })
    }

    pub async fn count_forks(
        &mut self,
        source_collection_id: CollectionUuid,
    ) -> Result<usize, CountForksError> {
        let res = self
            .client
            .count_forks(chroma_proto::CountForksRequest {
                source_collection_id: source_collection_id.0.to_string(),
            })
            .await
            .map_err(|err| match err.code() {
                Code::NotFound => CountForksError::NotFound(source_collection_id.0.to_string()),
                _ => CountForksError::Internal(err.into()),
            })?
            .into_inner();

        Ok(res.count as usize)
    }

    pub async fn list_attached_functions(
        &mut self,
        collection_id: CollectionUuid,
    ) -> Result<Vec<chroma_proto::AttachedFunction>, ListAttachedFunctionsError> {
        let res = self
            .client
            .get_attached_functions(chroma_proto::GetAttachedFunctionsRequest {
                #[allow(deprecated)]
                id: None,
                name: None,
                input_collection_id: Some(collection_id.0.to_string()),
                ids: vec![],
                only_ready: Some(true),
            })
            .await
            .map_err(|err| match err.code() {
                Code::NotFound => ListAttachedFunctionsError::NotFound(collection_id.0.to_string()),
                _ => ListAttachedFunctionsError::Internal(err.into()),
            })?
            .into_inner();

        Ok(res.attached_functions)
    }

    pub async fn fail_attached_function(
        &mut self,
        request: chroma_proto::FailAttachedFunctionRequest,
    ) -> Result<i32, tonic::Status> {
        Ok(self
            .client
            .fail_attached_function(request)
            .await?
            .into_inner()
            .failure_count)
    }

    pub async fn set_attached_function_failure_count(
        &mut self,
        request: chroma_proto::SetAttachedFunctionFailureCountRequest,
    ) -> Result<i32, tonic::Status> {
        Ok(self
            .client
            .set_attached_function_failure_count(request)
            .await?
            .into_inner()
            .failure_count)
    }

    pub async fn get_collections_to_gc(
        &mut self,
        cutoff_time: Option<SystemTime>,
        limit: Option<u64>,
        tenant: Option<String>,
        min_versions_if_alive: Option<u64>,
    ) -> Result<Vec<CollectionToGcInfo>, GetCollectionsToGcError> {
        let req = chroma_proto::ListCollectionsToGcRequest {
            cutoff_time: cutoff_time.map(|t| t.into()),
            limit,
            tenant_id: tenant,
            min_versions_if_alive,
        };

        let res = self
            .client
            .list_collections_to_gc(req.clone())
            .await
            .map_err(GetCollectionsToGcError::RequestFailed)?;

        let mut collections: Vec<CollectionToGcInfo> = res
            .into_inner()
            .collections
            .into_iter()
            .map(|c| c.try_into())
            .collect::<Result<Vec<CollectionToGcInfo>, GetCollectionsToGcError>>()?;

        // NOTE(tanujnay112): We actually end up returning <= limit * |topologies| collections.
        if let Some(mcmr_client) = self._mcmr_client.as_mut() {
            match mcmr_client.list_collections_to_gc(req).await {
                Ok(mcmr_res) => {
                    let mcmr_collections: Vec<CollectionToGcInfo> = mcmr_res
                        .into_inner()
                        .collections
                        .into_iter()
                        .filter_map(|c| c.try_into().ok())
                        .collect();
                    let len = mcmr_collections.len();
                    collections.extend(mcmr_collections);
                    tracing::debug!(
                        "Successfully retrieved {} collections from mcmr_client",
                        len
                    );
                }
                Err(e) => {
                    tracing::error!(
                        error = ?e,
                        "Failed to get collections from mcmr_client - collections from mcmr sysdb will be missing from GC list"
                    );
                    // Intentionally continue
                }
            }
        }

        Ok(collections)
    }

    pub async fn get_collection_to_gc(
        &mut self,
        collection_id: CollectionUuid,
    ) -> Result<CollectionToGcInfo, GetCollectionsToGcError> {
        let mut collections = self
            .get_collections(GetCollectionsOptions {
                collection_id: Some(collection_id),
                // Soft-deleted collections still need full GC. Hiding them here
                // incorrectly sends manual requests to the log-only fallback.
                include_soft_deleted: true,
                ..Default::default()
            })
            .await
            .map_err(|e| {
                if e.code() == ErrorCodes::NotFound {
                    GetCollectionsToGcError::NoSuchCollection
                } else {
                    GetCollectionsToGcError::Internal(e.boxed())
                }
            })?;

        if collections.is_empty() {
            return Err(GetCollectionsToGcError::NoSuchCollection);
        }
        if collections.len() > 1 {
            tracing::error!(
                "Multiple collections returned when querying for ID: {}",
                collection_id
            );
            return Err(GetCollectionsToGcError::NoSuchCollection);
        }

        let collection = collections.remove(0);

        let database_name = DatabaseName::new(&collection.database).ok_or_else(|| {
            GetCollectionsToGcError::Internal(Box::new(chroma_error::TonicMissingFieldError(
                "database_name",
            )))
        })?;

        Ok(CollectionToGcInfo {
            id: collection.collection_id,
            tenant: collection.tenant,
            database: database_name,
            name: collection.name,
            version_file_path: collection.version_file_path.unwrap_or_default(),
            lineage_file_path: collection.lineage_file_path,
        })
    }

    async fn get_segments(
        &mut self,
        id: Option<SegmentUuid>,
        r#type: Option<String>,
        scope: Option<SegmentScope>,
        collection: CollectionUuid,
    ) -> Result<Vec<Segment>, GetSegmentsError> {
        let res = self
            .client
            .get_segments(chroma_proto::GetSegmentsRequest {
                // TODO: modularize
                id: id.as_ref().map(ToString::to_string),
                r#type,
                scope: scope.map(|x| x as i32),
                collection: collection.to_string(),
            })
            .await;
        match res {
            Ok(res) => {
                let segments = res.into_inner().segments;
                let converted_segments = segments
                    .into_iter()
                    .map(|proto_segment| proto_segment.try_into())
                    .collect::<Result<Vec<Segment>, SegmentConversionError>>();

                match converted_segments {
                    Ok(segments) => Ok(segments),
                    Err(e) => Err(GetSegmentsError::Internal(e.boxed())),
                }
            }
            Err(e) => Err(GetSegmentsError::Internal(e.into())),
        }
    }

    async fn get_collection_with_segments(
        &mut self,
        database: Option<DatabaseName>,
        collection_id: CollectionUuid,
    ) -> Result<CollectionAndSegments, GetCollectionWithSegmentsError> {
        let mut client = match &database {
            Some(db) => self
                .client(db)
                .map_err(|e| GetCollectionWithSegmentsError::Internal(Box::new(e)))?,
            None => self.client.clone(),
        };
        let res = client
            .get_collection_with_segments(chroma_proto::GetCollectionWithSegmentsRequest {
                id: collection_id.to_string(),
                database: database.map(|db| db.into_string()),
            })
            .await?
            .into_inner();
        let raw_segment_counts = res.segments.len();
        let mut segment_map: HashMap<_, _> = res
            .segments
            .into_iter()
            .map(|seg| (seg.scope(), seg))
            .collect();
        if segment_map.len() < raw_segment_counts {
            return Err(GetCollectionWithSegmentsError::DuplicateSegment);
        }
        Ok(CollectionAndSegments {
            collection: res
                .collection
                .ok_or(GetCollectionWithSegmentsError::Field(
                    "collection".to_string(),
                ))?
                .try_into()?,
            metadata_segment: segment_map
                .remove(&chroma_proto::SegmentScope::Metadata)
                .ok_or(GetCollectionWithSegmentsError::Field(
                    "metadata".to_string(),
                ))?
                .try_into()?,
            record_segment: segment_map
                .remove(&chroma_proto::SegmentScope::Record)
                .ok_or(GetCollectionWithSegmentsError::Field("record".to_string()))?
                .try_into()?,
            vector_segment: segment_map
                .remove(&chroma_proto::SegmentScope::Vector)
                .ok_or(GetCollectionWithSegmentsError::Field("vector".to_string()))?
                .try_into()?,
        })
    }

    async fn get_all_functions(
        &mut self,
    ) -> Result<Vec<(String, uuid::Uuid)>, Box<dyn std::error::Error>> {
        let res = self
            .client
            .get_functions(chroma_proto::GetFunctionsRequest {})
            .await?;

        let operators = res.into_inner().functions;
        let mut result = Vec::new();
        for op in operators {
            let id = uuid::Uuid::parse_str(&op.id)?;
            result.push((op.name, id));
        }
        Ok(result)
    }

    async fn batch_get_collection_version_file_paths(
        &mut self,
        collection_ids: Vec<CollectionUuid>,
        database_name: Option<DatabaseName>,
    ) -> Result<HashMap<CollectionUuid, String>, BatchGetCollectionVersionFilePathsError> {
        let mut client = match &database_name {
            Some(db_name) => self.client(db_name)?,
            None => self.client.clone(),
        };
        let res = client
            .batch_get_collection_version_file_paths(
                chroma_proto::BatchGetCollectionVersionFilePathsRequest {
                    collection_ids: collection_ids
                        .into_iter()
                        .map(|id| id.0.to_string())
                        .collect(),
                    database_name: database_name.map(|d| d.into_string()),
                },
            )
            .await?;
        let collection_id_to_path = res.into_inner().collection_id_to_version_file_path;
        let mut result = HashMap::new();
        for (key, value) in collection_id_to_path {
            let collection_id = CollectionUuid(Uuid::try_parse(&key).map_err(|err| {
                BatchGetCollectionVersionFilePathsError::Uuid(err, key.to_string())
            })?);
            result.insert(collection_id, value);
        }
        Ok(result)
    }

    async fn batch_get_collection_soft_delete_status(
        &mut self,
        database_name: Option<DatabaseName>,
        collection_ids: Vec<CollectionUuid>,
    ) -> Result<HashMap<CollectionUuid, bool>, BatchGetCollectionSoftDeleteStatusError> {
        let mut client = match &database_name {
            Some(db_name) => self.client(db_name)?,
            None => self.client.clone(),
        };
        let res = client
            .batch_get_collection_soft_delete_status(
                chroma_proto::BatchGetCollectionSoftDeleteStatusRequest {
                    collection_ids: collection_ids
                        .into_iter()
                        .map(|id| id.0.to_string())
                        .collect(),
                    database_name: database_name.map(|d| d.into_string()),
                },
            )
            .await?;
        let collection_id_to_status = res.into_inner().collection_id_to_is_soft_deleted;
        tracing::debug!(
            "BatchGetCollectionSoftDeleteStatusResponse: {} entries",
            collection_id_to_status.len()
        );
        let mut result = HashMap::new();
        for (key, value) in collection_id_to_status {
            let collection_id = CollectionUuid(Uuid::try_parse(&key).map_err(|err| {
                BatchGetCollectionSoftDeleteStatusError::Uuid(err, key.to_string())
            })?);
            tracing::debug!("Collection {} is soft deleted: {}", collection_id, value);
            result.insert(collection_id, value);
        }
        Ok(result)
    }

    async fn get_last_compaction_time(
        &mut self,
        tenant_ids: Vec<String>,
    ) -> Result<Vec<Tenant>, GetLastCompactionTimeError> {
        let mut results: HashMap<String, Tenant> = HashMap::new();

        let mut clients = vec![&mut self.client];
        if let Some(ref mut mcmr_client) = self._mcmr_client {
            clients.push(mcmr_client);
        }

        for client in clients {
            match client
                .get_last_compaction_time_for_tenant(
                    chroma_proto::GetLastCompactionTimeForTenantRequest {
                        tenant_id: tenant_ids.clone(),
                    },
                )
                .await
            {
                Ok(res) => {
                    let tenant_results = res
                        .into_inner()
                        .tenant_last_compaction_time
                        .into_iter()
                        .filter_map(|proto_tenant| proto_tenant.try_into().ok())
                        .collect::<Vec<Tenant>>();

                    for new_tenant in tenant_results {
                        let tenant_id = new_tenant.id.clone();
                        let entry = results.entry(tenant_id);

                        entry
                            .and_modify(|existing_tenant| {
                                if new_tenant.last_compaction_time
                                    > existing_tenant.last_compaction_time
                                {
                                    *existing_tenant = new_tenant.clone();
                                }
                            })
                            .or_insert(new_tenant);
                    }
                }
                Err(e) => {
                    // Log the error but continue with other clients
                    // This allows partial results when tenants are distributed across backends
                    tracing::warn!(
                        error = %e,
                        "Failed to get last compaction time from one client, continuing with other clients"
                    );
                }
            }
        }

        let results: Vec<Tenant> = results.into_values().collect();

        if results.is_empty() {
            return Err(GetLastCompactionTimeError::TenantNotFound);
        }

        Ok(results)
    }

    #[allow(clippy::too_many_arguments)]
    async fn flush_compaction(
        &mut self,
        tenant_id: String,
        database_name: DatabaseName,
        collection_id: CollectionUuid,
        log_position: i64,
        collection_version: i32,
        segment_flush_info: Arc<[SegmentFlushInfo]>,
        total_records_post_compaction: u64,
        size_bytes_post_compaction: u64,
        schema: Option<Schema>,
    ) -> Result<FlushCompactionResponse, FlushCompactionError> {
        let segment_compaction_info =
            segment_flush_info
                .iter()
                .map(|segment_flush_info| segment_flush_info.try_into())
                .collect::<Result<
                    Vec<chroma_proto::FlushSegmentCompactionInfo>,
                    SegmentFlushInfoConversionError,
                >>();

        let segment_compaction_info = match segment_compaction_info {
            Ok(segment_compaction_info) => segment_compaction_info,
            Err(e) => {
                return Err(FlushCompactionError::SegmentFlushInfoConversionError(e));
            }
        };

        let schema_str = schema
            .map(|s| serde_json::to_string(&s))
            .transpose()
            .map_err(|e| {
                FlushCompactionError::Schema(SchemaError::InvalidSchema {
                    reason: e.to_string(),
                })
            })?;
        let req = chroma_proto::FlushCollectionCompactionRequest {
            tenant_id,
            collection_id: collection_id.0.to_string(),
            log_position,
            collection_version,
            segment_compaction_info,
            total_records_post_compaction,
            size_bytes_post_compaction,
            schema_str,
            database_name: Some(database_name.clone().into_string()),
        };

        let res = self
            .client(&database_name)?
            .flush_collection_compaction(req)
            .await;
        match res {
            Ok(res) => {
                let res = res.into_inner();
                // Convert proto response to our type
                let collection_id =
                    CollectionUuid(uuid::Uuid::parse_str(&res.collection_id).map_err(|_| {
                        FlushCompactionError::FlushCompactionResponseConversionError(
                            FlushCompactionResponseConversionError::InvalidUuid,
                        )
                    })?);
                Ok(FlushCompactionResponse {
                    collection_id,
                    collection_version: res.collection_version,
                    last_compaction_time: res.last_compaction_time,
                })
            }
            Err(e) => Err(FlushCompactionError::FailedToFlushCompaction(e)),
        }
    }

    async fn flush_compaction_and_attached_function(
        &mut self,
        collections: Vec<CollectionFlushInfo>,
        attached_function_update: AttachedFunctionUpdateInfo,
    ) -> Result<FlushCompactionAndAttachedFunctionResponse, FlushCompactionError> {
        // Process all collections into flush compaction requests
        let flush_compactions = collections
            .into_iter()
            .map(|collection| collection.try_into())
            .collect::<Result<Vec<_>, _>>()?;

        let attached_function_update_proto = Some(chroma_proto::AttachedFunctionUpdateInfo {
            id: attached_function_update.attached_function_id.0.to_string(),
            completion_offset: attached_function_update.completion_offset,
        });

        let req = chroma_proto::FlushCollectionCompactionAndAttachedFunctionRequest {
            flush_compactions,
            attached_function_update: attached_function_update_proto,
        };

        let res = self
            .client
            .flush_collection_compaction_and_attached_function(req)
            .await;
        match res {
            Ok(res) => {
                let res = res.into_inner();
                let res = match res.try_into() {
                    Ok(res) => res,
                    Err(e) => {
                        return Err(
                            FlushCompactionError::FlushCompactionResponseConversionError(e),
                        );
                    }
                };
                Ok(res)
            }
            Err(e) => {
                if e.code() == Code::FailedPrecondition {
                    return Err(FlushCompactionError::FailedToFlushCompaction(e));
                }
                Err(FlushCompactionError::FailedToFlushCompaction(e))
            }
        }
    }

    async fn mark_version_for_deletion(
        &mut self,
        epoch_id: i64,
        versions: Vec<chroma_proto::VersionListForCollection>,
        database_name: DatabaseName,
    ) -> Result<HashMap<String, bool>, MarkVersionForDeletionError> {
        let database_name_str = Some(database_name.as_ref().to_string());

        let req = chroma_proto::MarkVersionForDeletionRequest {
            epoch_id,
            versions,
            database_name: database_name_str,
        };

        let res = self
            .client(&database_name)
            .map_err(|e| {
                MarkVersionForDeletionError::FailedToMarkVersion(tonic::Status::internal(
                    e.to_string(),
                ))
            })?
            .mark_version_for_deletion(req)
            .await?;
        Ok(res.into_inner().collection_id_to_success)
    }

    async fn delete_collection_version(
        &mut self,
        versions: Vec<chroma_proto::VersionListForCollection>,
        database_name: DatabaseName,
    ) -> Result<HashMap<String, bool>, DeleteCollectionVersionError> {
        let req = chroma_proto::DeleteCollectionVersionRequest {
            epoch_id: 0, // TODO: Pass this through
            versions,
            database_name: Some(database_name.as_ref().to_string()),
        };
        tracing::trace!(
            "delete_collection_version request: epoch_id={}, versions={:?}",
            req.epoch_id,
            req.versions,
        );

        let res = self
            .client(&database_name)
            .map_err(|e| {
                DeleteCollectionVersionError::FailedToDeleteVersion(tonic::Status::internal(
                    e.to_string(),
                ))
            })?
            .delete_collection_version(req)
            .await?;
        Ok(res.into_inner().collection_id_to_success)
    }

    async fn increment_compaction_failure_count(
        &mut self,
        collection_id: CollectionUuid,
        database_name: &DatabaseName,
    ) -> Result<(), IncrementCompactionFailureCountError> {
        let req = IncrementCompactionFailureCountRequest {
            collection_id: collection_id.0.to_string(),
            database_name: Some(database_name.clone().into_string()),
        };

        let _res = self
            .client(database_name)?
            .increment_compaction_failure_count(req)
            .await?;
        Ok(())
    }

    async fn update_tenant(
        &mut self,
        tenant_id: String,
        resource_name: String,
    ) -> Result<UpdateTenantResponse, UpdateTenantError> {
        let req = chroma_proto::SetTenantResourceNameRequest {
            id: tenant_id,
            resource_name,
        };
        // TODO(Sanket): More sophisticated error handling here.
        self.client.set_tenant_resource_name(req.clone()).await?;
        if let Some(mut mcmr_client) = self._mcmr_client.clone() {
            mcmr_client.set_tenant_resource_name(req).await?;
        }
        Ok(UpdateTenantResponse {})
    }

    async fn reset(&mut self) -> Result<ResetResponse, ResetError> {
        // Call the Rust SysDB service's reset_state which will fan out to all backends
        self.client
            .reset_state(())
            .await
            .map_err(|e| TonicError(e).boxed())?;
        if let Some(mut mcmr_client) = self._mcmr_client.clone() {
            mcmr_client
                .reset_state(())
                .await
                .map_err(|e| TonicError(e).boxed())?;
        }

        Ok(ResetResponse {})
    }

    async fn finish_create_attached_function(
        &mut self,
        attached_function_id: AttachedFunctionUuid,
        output_collection_schema_str: String,
    ) -> Result<bool, FinishCreateAttachedFunctionError> {
        let req = chroma_proto::FinishCreateAttachedFunctionRequest {
            id: attached_function_id.0.to_string(),
            output_collection_schema_str,
        };
        let response = self
            .client
            .finish_create_attached_function(req)
            .await
            .map_err(|e| match e.code() {
                Code::NotFound => FinishCreateAttachedFunctionError::AttachedFunctionNotFound,
                _ => FinishCreateAttachedFunctionError::FailedToFinishCreateAttachedFunction(e),
            })?;
        Ok(response.into_inner().created)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn create_attached_function(
        &mut self,
        name: String,
        operator_name: String,
        input_collection_id: chroma_types::CollectionUuid,
        output_collection_name: String,
        params: serde_json::Value,
        tenant_name: String,
        database_name: String,
        min_records_for_invocation: u64,
    ) -> Result<(chroma_types::AttachedFunctionUuid, bool), AttachFunctionError> {
        // Convert serde_json::Value to prost_types::Struct for gRPC
        // Params must be an object (or null/empty object)
        let params_struct = match params {
            serde_json::Value::Object(map) => Some(prost_types::Struct {
                fields: map
                    .into_iter()
                    .map(|(k, v)| (k, json_to_prost_value(v)))
                    .collect(),
            }),
            serde_json::Value::Null => None,
            _ => {
                return Err(AttachFunctionError::InvalidArgument(
                    "params must be a json object".to_string(),
                ))
            }
        };
        let req = chroma_proto::AttachFunctionRequest {
            name: name.clone(),
            function_name: operator_name.clone(),
            input_collection_id: input_collection_id.to_string(),
            output_collection_name: output_collection_name.clone(),
            params: params_struct,
            tenant_id: tenant_name.clone(),
            database: database_name.clone(),
            min_records_for_invocation,
        };
        let response = self
            .client
            .attach_function(req)
            .await
            .map_err(attach_function_error_from_status)?
            .into_inner();
        // Parse the returned attached_function_id - this should always succeed since the server generated it
        // If this fails, it indicates a serious server bug or protocol corruption
        let attached_function = response.attached_function.ok_or_else(|| {
            tracing::error!("Server did not return attached function in response");
            AttachFunctionError::ServerReturnedInvalidData
        })?;

        let attached_function_id = chroma_types::AttachedFunctionUuid(
            uuid::Uuid::parse_str(&attached_function.id).map_err(|e| {
                tracing::error!(
                    attached_function_id = %attached_function.id,
                    error = %e,
                    "Server returned invalid attached_function_id UUID - attached function was created but response is corrupt"
                );
                AttachFunctionError::ServerReturnedInvalidData
            })?,
        );
        Ok((attached_function_id, response.created))
    }

    pub async fn add_attached_function_input(
        &mut self,
        attached_function_id: chroma_types::AttachedFunctionUuid,
        input_collection_id: chroma_types::CollectionUuid,
    ) -> Result<(chroma_types::AttachedFunctionUuid, bool), AttachFunctionError> {
        let req = chroma_proto::AddAttachedFunctionInputRequest {
            attached_function_id: attached_function_id.to_string(),
            input_collection_id: input_collection_id.to_string(),
        };

        let response = self
            .client
            .add_attached_function_input(req)
            .await
            .map_err(attach_function_error_from_status)?
            .into_inner();

        let attached_function = response.attached_function.ok_or_else(|| {
            tracing::error!("Server did not return attached function in response");
            AttachFunctionError::ServerReturnedInvalidData
        })?;

        let parsed_attached_function_id = chroma_types::AttachedFunctionUuid(
            uuid::Uuid::parse_str(&attached_function.id).map_err(|e| {
                tracing::error!(
                    attached_function_id = %attached_function.id,
                    error = %e,
                    "Server returned invalid attached_function_id UUID - attached function input was added but response is corrupt"
                );
                AttachFunctionError::ServerReturnedInvalidData
            })?,
        );

        Ok((parsed_attached_function_id, response.created))
    }

    /// Helper function to convert a proto AttachedFunction to a chroma_types::AttachedFunction
    #[allow(clippy::result_large_err)]
    fn attached_function_from_proto(
        attached_function: chroma_proto::AttachedFunction,
    ) -> Result<chroma_types::AttachedFunction, GetAttachedFunctionError> {
        // Parse attached_function_id
        let attached_function_id = chroma_types::AttachedFunctionUuid(
            uuid::Uuid::parse_str(&attached_function.id).map_err(|e| {
                tracing::error!(
                    attached_function_id = %attached_function.id,
                    error = %e,
                    "Server returned invalid attached_function_id UUID"
                );
                GetAttachedFunctionError::ServerReturnedInvalidData
            })?,
        );

        // Parse input_collection_id
        let parsed_input_collection_id = chroma_types::CollectionUuid(
            uuid::Uuid::parse_str(&attached_function.input_collection_id).map_err(|e| {
                tracing::error!(
                    input_collection_id = %attached_function.input_collection_id,
                    error = %e,
                    "Server returned invalid input_collection_id UUID"
                );
                GetAttachedFunctionError::ServerReturnedInvalidData
            })?,
        );

        // Convert params from Struct to JSON string
        let params_str = attached_function.params.map(|s| {
            let json_value = prost_struct_to_json(s);
            serde_json::to_string(&json_value).unwrap_or_else(|_| "{}".to_string())
        });

        // Parse output_collection_id if present
        let parsed_output_collection_id =
            if let Some(id_str) = attached_function.output_collection_id.as_ref() {
                if id_str.is_empty() {
                    None
                } else {
                    Some(chroma_types::CollectionUuid(
                        uuid::Uuid::parse_str(id_str).map_err(|e| {
                            tracing::error!(
                                output_collection_id = %id_str,
                                error = %e,
                                "Server returned invalid output_collection_id UUID"
                            );
                            GetAttachedFunctionError::ServerReturnedInvalidData
                        })?,
                    ))
                }
            } else {
                None
            };

        // Parse function_id from the dedicated UUID field
        let function_id = uuid::Uuid::parse_str(&attached_function.function_id).map_err(|e| {
            tracing::error!(
                function_id = %attached_function.function_id,
                error = %e,
                "Server returned invalid function_id UUID"
            );
            GetAttachedFunctionError::ServerReturnedInvalidData
        })?;

        Ok(chroma_types::AttachedFunction {
            id: attached_function_id,
            name: attached_function.name,
            function_id,
            input_collection_id: parsed_input_collection_id,
            output_collection_name: attached_function.output_collection_name,
            output_collection_id: parsed_output_collection_id,
            params: params_str,
            tenant_id: attached_function.tenant_id,
            database_id: attached_function.database_id,
            last_run: None,
            completion_offset: attached_function.completion_offset,
            min_records_for_invocation: attached_function.min_records_for_invocation,
            is_deleted: false,
            is_async: attached_function.is_async,
            failure_count: attached_function.failure_count,
            created_at: std::time::SystemTime::UNIX_EPOCH
                + std::time::Duration::from_micros(attached_function.created_at),
            updated_at: std::time::SystemTime::UNIX_EPOCH
                + std::time::Duration::from_micros(attached_function.updated_at),
        })
    }

    /// Get attached functions using flexible query parameters
    /// All parameters are optional - None means don't filter on that field
    /// Maximum 100 IDs can be queried at once
    pub async fn get_attached_functions(
        &mut self,
        name: Option<String>,
        input_collection_id: Option<chroma_types::CollectionUuid>,
        ids: Vec<chroma_types::AttachedFunctionUuid>,
        only_ready: bool,
    ) -> Result<Vec<chroma_types::AttachedFunction>, GetAttachedFunctionError> {
        // Enforce a reasonable limit on the number of IDs to prevent overly large queries
        const MAX_IDS: usize = 100;
        if ids.len() > MAX_IDS {
            return Err(GetAttachedFunctionError::InvalidArgument(format!(
                "Too many IDs provided: {} (maximum: {})",
                ids.len(),
                MAX_IDS
            )));
        }

        // Convert ids to strings for the proto request
        let ids_as_strings: Vec<String> = ids.into_iter().map(|id| id.0.to_string()).collect();

        // If we have exactly one ID, also set the deprecated id field for backward compatibility
        let single_id = if ids_as_strings.len() == 1 {
            Some(ids_as_strings[0].clone())
        } else {
            None
        };

        let req = chroma_proto::GetAttachedFunctionsRequest {
            #[allow(deprecated)]
            id: single_id,
            name,
            input_collection_id: input_collection_id.map(|id| id.to_string()),
            only_ready: Some(only_ready),
            ids: ids_as_strings,
        };

        let response = match self.client.get_attached_functions(req).await {
            Ok(resp) => resp,
            Err(status) => {
                return Err(GetAttachedFunctionError::FailedToGetAttachedFunction(
                    status,
                ));
            }
        };
        let response = response.into_inner();

        let mut result = Vec::with_capacity(response.attached_functions.len());
        for attached_function in response.attached_functions {
            result.push(Self::attached_function_from_proto(attached_function)?);
        }

        Ok(result)
    }

    pub async fn soft_delete_attached_function(
        &mut self,
        name: String,
        input_collection_id: chroma_types::CollectionUuid,
        delete_output: bool,
    ) -> Result<(), DeleteAttachedFunctionError> {
        let req = chroma_proto::DetachFunctionRequest {
            name,
            delete_output,
            input_collection_id: input_collection_id.to_string(),
        };

        match self.client.detach_function(req).await {
            Ok(_) => Ok(()),
            Err(status) => {
                if status.code() == tonic::Code::NotFound {
                    Err(DeleteAttachedFunctionError::NotFound)
                } else {
                    Err(DeleteAttachedFunctionError::FailedToDeleteAttachedFunction(
                        status,
                    ))
                }
            }
        }
    }

    async fn get_attached_functions_to_gc(
        &mut self,
        cutoff_time: SystemTime,
        limit: i32,
    ) -> Result<Vec<chroma_types::AttachedFunctionUuid>, GetAttachedFunctionsToGcError> {
        let cutoff_timestamp = prost_types::Timestamp {
            seconds: cutoff_time
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_secs() as i64,
            nanos: 0,
        };

        let req = chroma_proto::GetAttachedFunctionsToGcRequest {
            cutoff_time: Some(cutoff_timestamp),
            limit,
        };

        let res = self
            .client
            .get_attached_functions_to_gc(req)
            .await
            .map_err(GetAttachedFunctionsToGcError::FailedToGetAttachedFunctionsToGc)?;

        let attached_function_ids: Result<Vec<chroma_types::AttachedFunctionUuid>, _> = res
            .into_inner()
            .attached_functions
            .into_iter()
            .map(|af| {
                uuid::Uuid::parse_str(&af.id)
                    .map(chroma_types::AttachedFunctionUuid)
                    .map_err(|e| {
                        tracing::error!(
                            attached_function_id = %af.id,
                            error = %e,
                            "Server returned invalid attached_function_id UUID"
                        );
                        GetAttachedFunctionsToGcError::ServerReturnedInvalidData
                    })
            })
            .collect();

        attached_function_ids
    }

    async fn finish_attached_function_deletion(
        &mut self,
        attached_function_id: chroma_types::AttachedFunctionUuid,
    ) -> Result<(), FinishAttachedFunctionDeletionError> {
        let req = chroma_proto::FinishAttachedFunctionDeletionRequest {
            attached_function_id: attached_function_id.to_string(),
        };

        self.client
            .finish_attached_function_deletion(req)
            .await
            .map_err(FinishAttachedFunctionDeletionError::FailedToFinishDeletion)?;

        Ok(())
    }
}

#[derive(Error, Debug)]
pub enum GetAttachedFunctionsToGcError {
    #[error("Failed to get attached functions to gc: {0}")]
    FailedToGetAttachedFunctionsToGc(#[from] tonic::Status),
    #[error("Server returned invalid data - response contains corrupt attached function IDs")]
    ServerReturnedInvalidData,
    #[error("Not implemented for this SysDb backend")]
    NotImplemented,
}

impl ChromaError for GetAttachedFunctionsToGcError {
    fn code(&self) -> ErrorCodes {
        ErrorCodes::Internal
    }
}

#[derive(Error, Debug)]
pub enum FinishAttachedFunctionDeletionError {
    #[error("Failed to finish attached function deletion: {0}")]
    FailedToFinishDeletion(#[from] tonic::Status),
    #[error("Not implemented for this SysDb backend")]
    NotImplemented,
}

impl ChromaError for FinishAttachedFunctionDeletionError {
    fn code(&self) -> ErrorCodes {
        ErrorCodes::Internal
    }
}

#[derive(Error, Debug)]
pub enum GetLastCompactionTimeError {
    #[error("Failed to fetch")]
    FailedToGetLastCompactionTime(#[from] tonic::Status),

    #[error("Tenant not found in sysdb")]
    TenantNotFound,
}

impl ChromaError for GetLastCompactionTimeError {
    fn code(&self) -> ErrorCodes {
        match self {
            GetLastCompactionTimeError::FailedToGetLastCompactionTime(_) => ErrorCodes::Internal,
            GetLastCompactionTimeError::TenantNotFound => ErrorCodes::Internal,
        }
    }
}

#[derive(Error, Debug)]
pub enum FlushCompactionError {
    #[error("Failed to flush compaction: {0}")]
    FailedToFlushCompaction(#[from] tonic::Status),
    #[error("Failed to convert segment flush info: {0}")]
    SegmentFlushInfoConversionError(#[from] SegmentFlushInfoConversionError),
    #[error("Failed to convert collection flush info: {0}")]
    CollectionFlushInfoConversionError(#[from] CollectionFlushInfoConversionError),
    #[error("Failed to convert flush compaction response: {0}")]
    FlushCompactionResponseConversionError(#[from] FlushCompactionResponseConversionError),
    #[error("Collection not found in sysdb")]
    CollectionNotFound,
    #[error("Segment not found in sysdb")]
    SegmentNotFound,
    #[error("Failed to serialize schema: {0}")]
    Schema(#[from] SchemaError),
    #[error("Failed to get client for database: {0}")]
    ClientResolutionError(#[from] ClientResolutionError),
}

impl ChromaError for FlushCompactionError {
    fn code(&self) -> ErrorCodes {
        match self {
            FlushCompactionError::FailedToFlushCompaction(status) => status.code().into(),
            FlushCompactionError::SegmentFlushInfoConversionError(_) => ErrorCodes::Internal,
            FlushCompactionError::CollectionFlushInfoConversionError(_) => ErrorCodes::Internal,
            FlushCompactionError::FlushCompactionResponseConversionError(_) => ErrorCodes::Internal,
            FlushCompactionError::CollectionNotFound => ErrorCodes::Internal,
            FlushCompactionError::SegmentNotFound => ErrorCodes::Internal,
            FlushCompactionError::Schema(e) => e.code(),
            FlushCompactionError::ClientResolutionError(e) => e.code(),
        }
    }

    fn should_trace_error(&self) -> bool {
        self.code() == ErrorCodes::Internal
    }
}

#[derive(Error, Debug)]
pub enum MarkVersionForDeletionError {
    #[error("Failed to mark version for deletion")]
    FailedToMarkVersion(#[from] tonic::Status),
}

impl ChromaError for MarkVersionForDeletionError {
    fn code(&self) -> ErrorCodes {
        match self {
            MarkVersionForDeletionError::FailedToMarkVersion(_) => ErrorCodes::Internal,
        }
    }
}

#[derive(Error, Debug)]
pub enum DeleteCollectionVersionError {
    #[error("Failed to delete version: {0}")]
    FailedToDeleteVersion(#[from] tonic::Status),
}

impl ChromaError for DeleteCollectionVersionError {
    fn code(&self) -> ErrorCodes {
        match self {
            DeleteCollectionVersionError::FailedToDeleteVersion(e) => e.code().into(),
        }
    }
}

#[derive(Error, Debug)]
pub enum IncrementCompactionFailureCountError {
    #[error("Failed to increment compaction failure count: {0}")]
    FailedToIncrement(#[from] tonic::Status),
    #[error("SQLite error: {0}")]
    Sqlite(#[from] sqlx::Error),
    #[error("Client resolution error: {0}")]
    ClientResolution(#[from] ClientResolutionError),
    #[error("Unimplemented: increment_compaction_failure_count is not supported for SqliteSysDb")]
    Unimplemented,
}

impl ChromaError for IncrementCompactionFailureCountError {
    fn code(&self) -> ErrorCodes {
        match self {
            IncrementCompactionFailureCountError::FailedToIncrement(_) => ErrorCodes::Internal,
            IncrementCompactionFailureCountError::Sqlite(_) => ErrorCodes::Internal,
            IncrementCompactionFailureCountError::ClientResolution(_) => ErrorCodes::Internal,
            IncrementCompactionFailureCountError::Unimplemented => ErrorCodes::Internal,
        }
    }
}

//////////////////////////  Attached Function Operations //////////////////////////

// The errors of an attach as the sysdb answers them, the gRPC one and the SQLite one, which answers as it.
fn attach_function_error_from_status(e: tonic::Status) -> AttachFunctionError {
    match e.code() {
        Code::AlreadyExists => AttachFunctionError::AlreadyExists(e.message().to_string()),
        Code::FailedPrecondition => {
            AttachFunctionError::CollectionAlreadyHasFunction(e.message().to_string())
        }
        Code::InvalidArgument => AttachFunctionError::InvalidArgument(e.message().to_string()),
        Code::NotFound => AttachFunctionError::FunctionNotFound(e.message().to_string()),
        _ => AttachFunctionError::InternalError(e),
    }
}

// The segments of the output collection of an attached function on the single node: those of a collection of HNSW,
// the index that distributed Chroma gives the output collections too.
fn local_output_segments(collection: CollectionUuid) -> Vec<Segment> {
    [
        (
            chroma_types::SegmentType::HnswLocalPersisted,
            SegmentScope::VECTOR,
        ),
        (chroma_types::SegmentType::Sqlite, SegmentScope::METADATA),
    ]
    .into_iter()
    .map(|(r#type, scope)| Segment {
        id: SegmentUuid::new(),
        r#type,
        scope,
        collection,
        metadata: None,
        file_path: Default::default(),
    })
    .collect()
}

impl SysDb {
    #[allow(clippy::too_many_arguments)]
    pub async fn create_attached_function(
        &mut self,
        name: String,
        operator_name: String,
        input_collection_id: chroma_types::CollectionUuid,
        output_collection_name: String,
        params: serde_json::Value,
        tenant_name: String,
        database_name: String,
        min_records_for_invocation: u64,
    ) -> Result<(chroma_types::AttachedFunctionUuid, bool), AttachFunctionError> {
        match self {
            SysDb::Grpc(grpc) => {
                grpc.create_attached_function(
                    name,
                    operator_name,
                    input_collection_id,
                    output_collection_name,
                    params,
                    tenant_name,
                    database_name,
                    min_records_for_invocation,
                )
                .await
            }
            SysDb::Sqlite(sqlite) => sqlite
                .create_attached_function(
                    name,
                    operator_name,
                    input_collection_id,
                    output_collection_name,
                    params,
                    tenant_name,
                    database_name,
                    min_records_for_invocation,
                )
                .await
                .map_err(attach_function_error_from_status),
            SysDb::Test(test_sysdb) => {
                // Generate a new ID for the attached function
                let attached_function_id = chroma_types::AttachedFunctionUuid::new();

                // Create the attached function
                let attached_function = chroma_types::AttachedFunction {
                    id: attached_function_id,
                    name: name.clone(),
                    function_id: uuid::Uuid::new_v4(), // Generate a UUID for the function
                    input_collection_id,
                    output_collection_name: output_collection_name.clone(),
                    output_collection_id: None, // Will be set later when output collection is created
                    params: if params.is_null() {
                        None
                    } else {
                        Some(params.to_string())
                    },
                    tenant_id: tenant_name,
                    database_id: database_name,
                    last_run: None,
                    completion_offset: 0, // Start at offset 0
                    min_records_for_invocation,
                    is_deleted: false,
                    is_async: true,
                    failure_count: 0,
                    created_at: std::time::SystemTime::now(),
                    updated_at: std::time::SystemTime::now(),
                };

                test_sysdb.create_attached_function_record(attached_function)
            }
        }
    }

    pub async fn add_attached_function_input(
        &mut self,
        attached_function_id: chroma_types::AttachedFunctionUuid,
        input_collection_id: chroma_types::CollectionUuid,
    ) -> Result<(chroma_types::AttachedFunctionUuid, bool), AttachFunctionError> {
        match self {
            SysDb::Grpc(grpc) => {
                grpc.add_attached_function_input(attached_function_id, input_collection_id)
                    .await
            }
            SysDb::Sqlite(sqlite) => sqlite
                .add_attached_function_input(attached_function_id, input_collection_id)
                .await
                .map_err(attach_function_error_from_status),
            SysDb::Test(test) => {
                test.add_attached_function_input(attached_function_id, input_collection_id)
            }
        }
    }

    /// Get attached functions using flexible query parameters
    /// All parameters are optional - None means don't filter on that field
    /// Maximum 100 IDs can be queried at once
    pub async fn get_attached_functions(
        &mut self,
        name: Option<String>,
        input_collection_id: Option<chroma_types::CollectionUuid>,
        ids: Vec<chroma_types::AttachedFunctionUuid>,
        only_ready: bool,
    ) -> Result<Vec<chroma_types::AttachedFunction>, GetAttachedFunctionError> {
        // Enforce the same limit here as in GrpcSysDb
        const MAX_IDS: usize = 100;
        if ids.len() > MAX_IDS {
            return Err(GetAttachedFunctionError::InvalidArgument(format!(
                "Too many IDs provided: {} (maximum: {})",
                ids.len(),
                MAX_IDS
            )));
        }

        match self {
            SysDb::Grpc(grpc) => {
                grpc.get_attached_functions(name, input_collection_id, ids, only_ready)
                    .await
            }
            SysDb::Sqlite(sqlite) => sqlite
                .get_attached_functions(name, input_collection_id, ids, only_ready)
                .await
                .map_err(GetAttachedFunctionError::FailedToGetAttachedFunction),
            SysDb::Test(test) => {
                test.get_attached_functions(name, input_collection_id, ids, only_ready)
            }
        }
    }

    pub async fn soft_delete_attached_function(
        &mut self,
        name: String,
        input_collection_id: chroma_types::CollectionUuid,
        delete_output: bool,
    ) -> Result<(), DeleteAttachedFunctionError> {
        match self {
            SysDb::Grpc(grpc) => {
                grpc.soft_delete_attached_function(name, input_collection_id, delete_output)
                    .await
            }
            SysDb::Sqlite(sqlite) => sqlite
                .soft_delete_attached_function(name, input_collection_id, delete_output)
                .await
                .map_err(|status| {
                    if status.code() == tonic::Code::NotFound {
                        DeleteAttachedFunctionError::NotFound
                    } else {
                        DeleteAttachedFunctionError::FailedToDeleteAttachedFunction(status)
                    }
                }),
            SysDb::Test(_) => Err(DeleteAttachedFunctionError::NotImplemented),
        }
    }

    pub async fn get_attached_functions_to_gc(
        &mut self,
        cutoff_time: SystemTime,
        limit: i32,
    ) -> Result<Vec<chroma_types::AttachedFunctionUuid>, GetAttachedFunctionsToGcError> {
        match self {
            SysDb::Grpc(grpc) => grpc.get_attached_functions_to_gc(cutoff_time, limit).await,
            SysDb::Sqlite(_) => Err(GetAttachedFunctionsToGcError::NotImplemented),
            SysDb::Test(_) => Err(GetAttachedFunctionsToGcError::NotImplemented),
        }
    }

    pub async fn finish_attached_function_deletion(
        &mut self,
        attached_function_id: chroma_types::AttachedFunctionUuid,
    ) -> Result<(), FinishAttachedFunctionDeletionError> {
        match self {
            SysDb::Grpc(grpc) => {
                grpc.finish_attached_function_deletion(attached_function_id)
                    .await
            }
            SysDb::Sqlite(_) => Err(FinishAttachedFunctionDeletionError::NotImplemented),
            SysDb::Test(_) => Err(FinishAttachedFunctionDeletionError::NotImplemented),
        }
    }
}

//////////////////////////  Work Queue Operations //////////////////////////

impl SysDb {
    pub async fn try_finish_async_attached_function_invocation(
        &mut self,
        request: chroma_types::chroma_proto::TryFinishAsyncAttachedFunctionInvocationRequest,
    ) -> Result<
        tonic::Response<
            chroma_types::chroma_proto::TryFinishAsyncAttachedFunctionInvocationResponse,
        >,
        tonic::Status,
    > {
        match self {
            SysDb::Grpc(grpc) => {
                grpc.client
                    .clone()
                    .try_finish_async_attached_function_invocation(request)
                    .await
            }
            SysDb::Sqlite(sqlite) => sqlite
                .try_finish_async_attached_function_invocation(request)
                .await
                .map(tonic::Response::new),
            SysDb::Test(test) => {
                test.try_finish_async_attached_function_invocation(request)
                    .await
            }
        }
    }

    pub async fn fail_attached_function(
        &mut self,
        request: chroma_proto::FailAttachedFunctionRequest,
    ) -> Result<i32, tonic::Status> {
        match self {
            SysDb::Grpc(grpc) => grpc.fail_attached_function(request).await,
            SysDb::Sqlite(sqlite) => {
                sqlite
                    .change_attached_function_failure_count(
                        &request.attached_function_id,
                        &request.collection_id,
                        None,
                    )
                    .await
            }
            SysDb::Test(test) => test.fail_attached_function(request).await,
        }
    }

    pub async fn set_attached_function_failure_count(
        &mut self,
        request: chroma_proto::SetAttachedFunctionFailureCountRequest,
    ) -> Result<i32, tonic::Status> {
        match self {
            SysDb::Grpc(grpc) => grpc.set_attached_function_failure_count(request).await,
            SysDb::Sqlite(sqlite) => {
                sqlite
                    .change_attached_function_failure_count(
                        &request.attached_function_id,
                        &request.collection_id,
                        Some(request.failure_count),
                    )
                    .await
            }
            SysDb::Test(test) => test.set_attached_function_failure_count(request).await,
        }
    }

    pub async fn check_invocation_status(
        &mut self,
        request: chroma_types::chroma_proto::CheckInvocationStatusRequest,
    ) -> Result<
        tonic::Response<chroma_types::chroma_proto::CheckInvocationStatusResponse>,
        tonic::Status,
    > {
        match self {
            SysDb::Grpc(grpc) => grpc.client.clone().check_invocation_status(request).await,
            SysDb::Sqlite(sqlite) => sqlite
                .check_invocation_status(request)
                .await
                .map(tonic::Response::new),
            SysDb::Test(_) => unimplemented!(),
        }
    }

    pub async fn finalize_async_attached_function_repair(
        &mut self,
        request: chroma_types::chroma_proto::FinalizeAsyncAttachedFunctionRepairRequest,
    ) -> Result<(), tonic::Status> {
        match self {
            SysDb::Grpc(grpc) => grpc
                .client
                .clone()
                .finalize_async_attached_function_repair(request)
                .await
                .map(|_| ()),
            SysDb::Sqlite(sqlite) => {
                sqlite
                    .finalize_async_attached_function_repair(request)
                    .await
            }
            SysDb::Test(_) => unimplemented!(),
        }
    }
}

#[derive(Error, Debug)]
pub enum AttachFunctionError {
    #[error("AlreadyExistsError: {0}")]
    AlreadyExists(String),
    #[error("CollectionAlreadyHasFunctionError: {0}")]
    CollectionAlreadyHasFunction(String),
    #[error("InvalidArgumentError: {0}")]
    InvalidArgument(String),
    #[error("FunctionNotFoundError: {0}")]
    FunctionNotFound(String),
    #[error("InternalError: {0}")]
    InternalError(#[from] tonic::Status),
    #[error(
        "Server returned invalid data - attached function was created but response is corrupt"
    )]
    ServerReturnedInvalidData,
}

impl ChromaError for AttachFunctionError {
    fn code(&self) -> ErrorCodes {
        match self {
            AttachFunctionError::AlreadyExists(_) => ErrorCodes::AlreadyExists,
            AttachFunctionError::CollectionAlreadyHasFunction(_) => ErrorCodes::FailedPrecondition,
            AttachFunctionError::InvalidArgument(_) => ErrorCodes::InvalidArgument,
            AttachFunctionError::FunctionNotFound(_) => ErrorCodes::NotFound,
            AttachFunctionError::InternalError(e) => e.code().into(),
            AttachFunctionError::ServerReturnedInvalidData => ErrorCodes::Internal,
        }
    }
}

impl From<AttachFunctionError> for chroma_types::AttachFunctionError {
    fn from(e: AttachFunctionError) -> Self {
        match e {
            AttachFunctionError::AlreadyExists(msg) => {
                chroma_types::AttachFunctionError::AlreadyExists(msg)
            }
            AttachFunctionError::CollectionAlreadyHasFunction(msg) => {
                chroma_types::AttachFunctionError::CollectionAlreadyHasFunction(msg)
            }
            AttachFunctionError::InvalidArgument(msg) => {
                chroma_types::AttachFunctionError::InvalidArgument(msg)
            }
            AttachFunctionError::FunctionNotFound(msg) => {
                chroma_types::AttachFunctionError::FunctionNotFound(msg)
            }
            AttachFunctionError::InternalError(status) => {
                chroma_types::AttachFunctionError::Internal(Box::new(chroma_error::TonicError(
                    status,
                )))
            }
            AttachFunctionError::ServerReturnedInvalidData => {
                chroma_types::AttachFunctionError::Internal(Box::new(
                    AttachFunctionError::ServerReturnedInvalidData,
                ))
            }
        }
    }
}

#[derive(Error, Debug)]
pub enum GetAttachedFunctionError {
    #[error("Attached function not found")]
    NotFound,
    #[error("Attached function not ready - still initializing")]
    NotReady,
    #[error("Failed to get attached function: {0}")]
    FailedToGetAttachedFunction(tonic::Status),
    #[error("Server returned invalid data")]
    ServerReturnedInvalidData,
    #[error("Invalid argument: {0}")]
    InvalidArgument(String),
}

impl ChromaError for GetAttachedFunctionError {
    fn code(&self) -> ErrorCodes {
        match self {
            GetAttachedFunctionError::NotFound => ErrorCodes::NotFound,
            GetAttachedFunctionError::NotReady => ErrorCodes::FailedPrecondition,
            GetAttachedFunctionError::FailedToGetAttachedFunction(e) => e.code().into(),
            GetAttachedFunctionError::ServerReturnedInvalidData => ErrorCodes::Internal,
            GetAttachedFunctionError::InvalidArgument(_) => ErrorCodes::InvalidArgument,
        }
    }
}

#[derive(Error, Debug)]
pub enum DeleteAttachedFunctionError {
    #[error("Attached function not found")]
    NotFound,
    #[error("Failed to delete attached function: {0}")]
    FailedToDeleteAttachedFunction(#[from] tonic::Status),
    #[error("Not implemented for this SysDb backend")]
    NotImplemented,
}

impl ChromaError for DeleteAttachedFunctionError {
    fn code(&self) -> ErrorCodes {
        match self {
            DeleteAttachedFunctionError::NotFound => ErrorCodes::NotFound,
            DeleteAttachedFunctionError::FailedToDeleteAttachedFunction(e) => e.code().into(),
            DeleteAttachedFunctionError::NotImplemented => ErrorCodes::Internal,
        }
    }
}

#[cfg(test)]
mod tests {
    use tonic::Status;

    use super::*;

    #[tokio::test]
    async fn test_k8s_integration_gc_lookup_soft_deleted_collection() {
        let mut sysdb = GrpcSysDb::try_from_config(
            &(
                GrpcSysDbConfig {
                    host: "localhost".to_string(),
                    port: 50051,
                    connect_timeout_ms: 5000,
                    request_timeout_ms: 10000,
                    num_channels: 1,
                },
                None,
            ),
            &Registry::new(),
        )
        .await
        .unwrap();
        let tenant = format!("gc-lookup-{}", Uuid::new_v4());
        let database = "gc-lookup".to_string();
        let id = CollectionUuid::new();
        sysdb
            .client
            .create_tenant(chroma_proto::CreateTenantRequest {
                name: tenant.clone(),
            })
            .await
            .unwrap();
        sysdb
            .client
            .create_database(chroma_proto::CreateDatabaseRequest {
                id: Uuid::new_v4().to_string(),
                name: database.clone(),
                tenant: tenant.clone(),
            })
            .await
            .unwrap();
        sysdb
            .client
            .create_collection(chroma_proto::CreateCollectionRequest {
                id: id.to_string(),
                name: "gc-lookup".to_string(),
                configuration_json_str: "{}".to_string(),
                tenant: tenant.clone(),
                database: database.clone(),
                ..Default::default()
            })
            .await
            .unwrap();

        assert_eq!(sysdb.get_collection_to_gc(id).await.unwrap().id, id);
        assert!(matches!(
            sysdb.get_collection_to_gc(CollectionUuid::new()).await,
            Err(GetCollectionsToGcError::NoSuchCollection)
        ));

        // Reproduce manual GC on a collection inside a soft-deleted database.
        sysdb
            .client
            .delete_database(chroma_proto::DeleteDatabaseRequest {
                name: database.clone(),
                tenant: tenant.clone(),
            })
            .await
            .unwrap();
        let ordinary_lookup = sysdb
            .get_collections(GetCollectionsOptions {
                collection_id: Some(id),
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(ordinary_lookup.is_empty());

        let candidate = sysdb
            .get_collection_to_gc(id)
            .await
            .expect("soft-deleted collections must reach full GC, not log-only cleanup");
        assert_eq!(candidate.id, id);
        assert_eq!(candidate.tenant, tenant);

        sysdb
            .client
            .finish_collection_deletion(chroma_proto::FinishCollectionDeletionRequest {
                id: id.to_string(),
                tenant,
                database: candidate.database.into_string(),
            })
            .await
            .unwrap();
        assert!(matches!(
            sysdb.get_collection_to_gc(id).await,
            Err(GetCollectionsToGcError::NoSuchCollection)
        ));
    }

    #[test]
    fn flush_compaction_error() {
        let fce = FlushCompactionError::FailedToFlushCompaction(Status::failed_precondition(
            "collection soft deleted",
        ));
        assert!(!fce.should_trace_error());
    }

    #[test]
    fn flush_compaction_error_preserves_aborted_code() {
        let fce = FlushCompactionError::FailedToFlushCompaction(Status::aborted("retryable"));
        assert_eq!(fce.code(), ErrorCodes::Aborted);
        assert!(!fce.should_trace_error());
    }

    #[test]
    fn single_region_list_databases_preserves_pagination() {
        let request =
            single_region_list_databases_request("tenant".to_string(), Some(25), 50).unwrap();

        assert_eq!(request.tenant, "tenant");
        assert_eq!(request.limit, Some(25));
        assert_eq!(request.offset, Some(50));
    }

    #[test]
    fn single_region_list_databases_preserves_unbounded_offset() {
        let request = single_region_list_databases_request("tenant".to_string(), None, 50).unwrap();

        assert_eq!(request.tenant, "tenant");
        assert_eq!(request.limit, None);
        assert_eq!(request.offset, Some(50));
    }

    #[test]
    fn single_region_list_databases_rejects_wire_overflow() {
        let too_large = i32::MAX as u32 + 1;
        let maximum = single_region_list_databases_request(
            "tenant".to_string(),
            Some(i32::MAX as u32),
            i32::MAX as u32,
        )
        .unwrap();

        assert_eq!(maximum.limit, Some(i32::MAX));
        assert_eq!(maximum.offset, Some(i32::MAX));

        assert!(matches!(
            single_region_list_databases_request("tenant".to_string(), Some(too_large), 0),
            Err(ListDatabasesError::InvalidPagination(_))
        ));
        assert!(matches!(
            single_region_list_databases_request(
                "tenant".to_string(),
                Some(i32::MAX as u32),
                too_large,
            ),
            Err(ListDatabasesError::InvalidPagination(_))
        ));
    }

    #[test]
    fn get_collections_to_gc_error_internal_propagation() {
        // Test that Internal errors are properly propagated with their original error code
        let internal_error = GetCollectionsToGcError::Internal(Box::new(chroma_error::TonicError(
            Status::internal("database error"),
        )));
        assert_eq!(internal_error.code(), ErrorCodes::Internal);

        // Test that NoSuchCollection returns NotFound
        let not_found_error = GetCollectionsToGcError::NoSuchCollection;
        assert_eq!(not_found_error.code(), ErrorCodes::NotFound);
    }
}

#[cfg(test)]
#[path = "database_pagination_tests.rs"]
mod database_pagination_tests;
