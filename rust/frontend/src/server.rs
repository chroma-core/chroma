// Changed from the original Chroma file; see the git history for the changes and their authors.
use async_trait::async_trait;
use axum::{
    extract::{DefaultBodyLimit, Path, Query, State},
    http::{header::HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, patch, post},
    Json, Router, ServiceExt,
};
use chroma_api_types::{
    ForkCollectionPayload, GetUserIdentityResponse, HeartbeatResponse, OccReadToken,
};
use chroma_metering::{
    CollectionForkContext, CollectionReadContext, CollectionWriteContext, Enterable,
    ExternalCollectionReadContext, MeteredFutureExt, ReadAction, StartRequest, WriteAction,
};
use chroma_system::System;
use chroma_tracing::add_tracing_middleware;
use chroma_types::{
    decode_embeddings, maybe_decode_update_embeddings, plan::ReadLevel, validate_name,
    AddAttachedFunctionInputRequest, AddAttachedFunctionInputResponse, AddCollectionRecordsPayload,
    AddCollectionRecordsResponse, AttachFunctionRequest, AttachFunctionResponse, Collection,
    CollectionConfiguration, CollectionMetadataUpdate, CollectionUuid, ConditionalBufferedWrite,
    ConditionalCommitPayload, ConditionalCommitRequest, ConditionalCommitResult,
    ConditionalGetRequestPayload, ConditionalGetResponse, ConditionalTransactionOperationPayload,
    CountCollectionsRequest, CountCollectionsResponse, CountRequest, CountResponse,
    CreateCollectionPayload, CreateCollectionRequest, CreateDatabaseRequest,
    CreateDatabaseResponse, CreateTenantRequest, CreateTenantResponse, DatabaseName,
    DeleteCollectionRecordsPayload, DeleteCollectionRecordsResponse, DeleteCollectionResponse,
    DeleteDatabaseRequest, DeleteDatabaseResponse, DetachFunctionRequest, DetachFunctionResponse,
    ForkCollectionResponse, GetAttachedFunctionResponse, GetCollectionByCrnRequest,
    GetCollectionByIdRequest, GetCollectionRequest, GetDatabaseRequest, GetDatabaseResponse,
    GetRequest, GetRequestPayload, GetResponse, GetTenantRequest, GetTenantResponse,
    HealthCheckResponse, IndexStatusResponse, InternalCollectionConfiguration,
    InternalUpdateCollectionConfiguration, ListCollectionsRequest, ListCollectionsResponse,
    ListDatabasesRequest, ListDatabasesResponse, QueryRequest, QueryRequestPayload, QueryResponse,
    Schema, SearchRequest, SearchRequestPayload, SearchResponse, ServerInfo,
    UpdateCollectionPayload, UpdateCollectionRecordsPayload, UpdateCollectionRecordsResponse,
    UpdateCollectionResponse, UpdateTenantRequest, UpdateTenantResponse,
    UpsertCollectionRecordsPayload, UpsertCollectionRecordsResponse,
};
use frontend_core::auth::AuthError;
use frontend_core::routes::{SystemMetrics, SystemState};
use mdac::{Rule, Scorecard, ScorecardGuard};
use opentelemetry::global;
use opentelemetry::metrics::{Counter, Meter};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::{str::FromStr, time::Instant};
#[cfg(unix)]
use tokio::signal::unix::{signal, SignalKind};
#[cfg(windows)]
use tokio::signal::windows::ctrl_c;
use tower_http::cors::CorsLayer;
use utoipa::openapi::security::{ApiKey, ApiKeyValue, SecurityScheme};
use utoipa::ToSchema;
use utoipa::{Modify, OpenApi};
use utoipa_axum::router::OpenApiRouter;
use utoipa_swagger_ui::SwaggerUi;
use uuid::Uuid;

use crate::{
    ac::AdmissionControlledService,
    auth::{AuthenticateAndAuthorize, AuthzAction, AuthzResource},
    config::FrontendServerConfig,
    quota::{Action, QuotaEnforcer, QuotaPayload},
    server_middleware::{
        always_json_errors_middleware, default_json_content_type_middleware, no_store_middleware,
    },
    traced_json::TracedJson,
    types::errors::{ErrorResponse, ServerError, ValidationError},
    Frontend,
};

#[derive(Clone, Copy, Debug, thiserror::Error)]
#[error("Too many requests; backoff and try again")]
struct RateLimitError;

impl chroma_error::ChromaError for RateLimitError {
    fn code(&self) -> chroma_error::ErrorCodes {
        chroma_error::ErrorCodes::ResourceExhausted
    }
}

/// Response containing the fork count for a collection.
#[derive(Debug, Serialize, ToSchema)]
pub struct ForkCountResponse {
    /// The number of forks for this collection.
    pub count: usize,
}

async fn graceful_shutdown(system: System) {
    #[cfg(unix)]
    {
        let mut sigterm = match signal(SignalKind::terminate()) {
            Ok(s) => s,
            Err(err) => {
                tracing::error!("Failed to create SIGTERM handler: {err}");
                return;
            }
        };
        let mut sigint = match signal(SignalKind::interrupt()) {
            Ok(s) => s,
            Err(err) => {
                tracing::error!("Failed to create SIGINT handler: {err}");
                return;
            }
        };
        tokio::select! {
            _ = sigterm.recv() => {
                tracing::info!("Received SIGTERM, shutting down service");
            }
            _ = sigint.recv() => {
                tracing::info!("Received SIGINT, shutting down service");
            }
        }
    }

    #[cfg(windows)]
    {
        match ctrl_c() {
            Ok(mut ctrl_c_signal) => {
                ctrl_c_signal.recv().await;
                tracing::info!("Received Ctrl+C, shutting down service");
            }
            Err(err) => {
                tracing::error!("Failed to create Ctrl+C handler: {err}");
                return;
            }
        }
    }

    system.stop().await;
    system.join().await;
}

pub struct Metrics {
    system: SystemMetrics,
    reset: Counter<u64>,
    create_tenant: Counter<u64>,
    get_tenant: Counter<u64>,
    update_tenant: Counter<u64>,
    list_databases: Counter<u64>,
    count_databases: Counter<u64>,
    create_database: Counter<u64>,
    get_database: Counter<u64>,
    delete_database: Counter<u64>,
    create_collection: Counter<u64>,
    list_collections: Counter<u64>,
    count_collections: Counter<u64>,
    get_collection: Counter<u64>,
    get_collection_by_crn: Counter<u64>,
    get_collection_by_id: Counter<u64>,
    update_collection: Counter<u64>,
    delete_collection: Counter<u64>,
    fork_collection: Counter<u64>,
    fork_count: Counter<u64>,
    collection_add: Counter<u64>,
    collection_update: Counter<u64>,
    collection_upsert: Counter<u64>,
    collection_delete: Counter<u64>,
    collection_count: Counter<u64>,
    collection_get: Counter<u64>,
    collection_conditional_get: Counter<u64>,
    collection_conditional_commit: Counter<u64>,
    collection_index_status: Counter<u64>,
    collection_query: Counter<u64>,
    collection_search: Counter<u64>,
    attach_function: Counter<u64>,
    add_attached_function_input: Counter<u64>,
    get_attached_function: Counter<u64>,
    detach_function: Counter<u64>,
}

impl Metrics {
    pub fn new(meter: Meter) -> Metrics {
        Metrics {
            system: SystemMetrics::new(&meter),
            reset: meter.u64_counter("reset").build(),
            create_tenant: meter.u64_counter("create_tenant").build(),
            get_tenant: meter.u64_counter("get_tenant").build(),
            update_tenant: meter.u64_counter("update_tenant").build(),
            list_databases: meter.u64_counter("list_databases").build(),
            count_databases: meter.u64_counter("count_databases").build(),
            create_database: meter.u64_counter("create_database").build(),
            get_database: meter.u64_counter("get_database").build(),
            delete_database: meter.u64_counter("delete_database").build(),
            create_collection: meter.u64_counter("create_collection").build(),
            list_collections: meter.u64_counter("list_collections").build(),
            count_collections: meter.u64_counter("count_collections").build(),
            get_collection: meter.u64_counter("get_collection").build(),
            get_collection_by_crn: meter.u64_counter("get_collection_by_crn").build(),
            get_collection_by_id: meter.u64_counter("get_collection_by_id").build(),
            update_collection: meter.u64_counter("update_collection").build(),
            delete_collection: meter.u64_counter("delete_collection").build(),
            fork_collection: meter.u64_counter("fork_collection").build(),
            fork_count: meter.u64_counter("fork_count").build(),
            collection_add: meter.u64_counter("collection_add").build(),
            collection_update: meter.u64_counter("collection_update").build(),
            collection_upsert: meter.u64_counter("collection_upsert").build(),
            collection_delete: meter.u64_counter("collection_delete").build(),
            collection_count: meter.u64_counter("collection_count").build(),
            collection_get: meter.u64_counter("collection_get").build(),
            collection_conditional_get: meter.u64_counter("collection_conditional_get").build(),
            collection_conditional_commit: meter
                .u64_counter("collection_conditional_commit")
                .build(),
            collection_index_status: meter.u64_counter("collection_index_status").build(),
            collection_query: meter.u64_counter("collection_query").build(),
            collection_search: meter.u64_counter("collection_search").build(),
            attach_function: meter.u64_counter("attach_function").build(),
            add_attached_function_input: meter.u64_counter("add_attached_function_input").build(),
            get_attached_function: meter.u64_counter("get_attached_function").build(),
            detach_function: meter.u64_counter("detach_function").build(),
        }
    }
}

fn reject_topology_database_operation(
    database_name: &DatabaseName,
    unsupported_feature: &str,
) -> Result<(), ServerError> {
    if database_name.topology().is_some() {
        return Err(ValidationError::InvalidArgument(format!(
            "multi-region databases do not support {unsupported_feature}"
        ))
        .into());
    }
    Ok(())
}

#[derive(Clone)]
pub(crate) struct FrontendServer {
    config: FrontendServerConfig,
    frontend: Frontend,
    scorecard_enabled: Arc<AtomicBool>,
    scorecard: Arc<Scorecard<'static>>,
    metrics: Arc<Metrics>,
    auth: Arc<dyn AuthenticateAndAuthorize>,
    quota_enforcer: Arc<dyn QuotaEnforcer>,
    system: System,
}

impl FrontendServer {
    pub fn new(
        config: FrontendServerConfig,
        frontend: Frontend,
        rules: Vec<Rule>,
        auth: Arc<dyn AuthenticateAndAuthorize>,
        quota_enforcer: Arc<dyn QuotaEnforcer>,
        system: System,
    ) -> FrontendServer {
        // NOTE(rescrv):  Assume statically no more than 128 threads because we won't deploy on
        // hardware with that many threads anytime soon for frontends, if ever.
        let scorecard_enabled = Arc::new(AtomicBool::new(config.scorecard_enabled));
        // SAFETY(rescrv):  This is safe because 128 is non-zero.
        let scorecard = Arc::new(Scorecard::new(&(), rules, 128.try_into().unwrap()));
        let metrics = Arc::new(Metrics::new(global::meter("chroma")));
        FrontendServer {
            config,
            frontend,
            scorecard_enabled,
            scorecard,
            metrics,
            auth,
            quota_enforcer,
            system,
        }
    }

    /// Accepts an optional `ready_tx` channel that emits the bound port when the server is ready.
    pub async fn run(self, ready_tx: Option<tokio::sync::oneshot::Sender<u16>>) {
        let system = self.system.clone();

        let FrontendServerConfig {
            port,
            listen_address,
            max_payload_size_bytes,
            circuit_breaker,
            cors_allow_origins,
            ..
        } = self.config.clone();

        let (docs_router, docs_api) =
            OpenApiRouter::with_openapi(ApiDoc::openapi()).split_for_parts();

        let docs_router = docs_router.merge(SwaggerUi::new("/docs").url("/openapi.json", docs_api));

        let app = Router::new()
            // `GET /` goes to `root`
            .route(
                "/api/v1/{*any}",
                get(v1_deprecation_notice)
                    .put(v1_deprecation_notice)
                    .patch(v1_deprecation_notice)
                    .delete(v1_deprecation_notice)
                    .head(v1_deprecation_notice)
                    .options(v1_deprecation_notice),
            )
            .merge(frontend_core::routes::system_router::<FrontendServer>())
            .route("/api/v2/reset", post(reset))
            .route("/api/v2/collections/{crn}", get(get_collection_by_crn))
            .route(
                "/api/v2/tenants/{tenant}/databases/{database}/collections/by-id/{collection_id}",
                get(get_collection_by_id),
            )
            .route("/api/v2/tenants", post(create_tenant))
            .route("/api/v2/tenants/{tenant_name}", get(get_tenant))
            .route("/api/v2/tenants/{tenant_name}", patch(update_tenant))
            .route(
                "/api/v2/tenants/{tenant}/databases_count",
                get(count_databases),
            )
            .route(
                "/api/v2/tenants/{tenant}/databases",
                get(list_databases).post(create_database),
            )
            .route("/api/v2/tenants/{tenant}/databases/batch/get", post(get_databases_by_ids))
            .route(
                "/api/v2/tenants/{tenant}/databases/by-id/{database_id}",
                get(get_database_by_id),
            )
            .route(
                "/api/v2/tenants/{tenant}/databases/{database}",
                get(get_database).delete(delete_database),
            )
            .route(
                "/api/v2/tenants/{tenant}/databases/{database}/collections",
                post(create_collection).get(list_collections),
            )
            .route(
                "/api/v2/tenants/{tenant}/databases/{database}/collections_count",
                get(count_collections),
            )
            .route(
                "/api/v2/tenants/{tenant}/databases/{database}/collections/{collection_id}",
                get(get_collection)
                    .put(update_collection)
                    .delete(delete_collection),
            )
            .route(
                "/api/v2/tenants/{tenant}/databases/{database}/collections/{collection_id}/fork",
                post(fork_collection),
            )
            .route(
                "/api/v2/tenants/{tenant}/databases/{database}/collections/{collection_id}/fork_count",
                get(fork_count),
            )
            .route(
                "/api/v2/tenants/{tenant}/databases/{database}/collections/{collection_id}/add",
                post(collection_add),
            )
            .route(
                "/api/v2/tenants/{tenant}/databases/{database}/collections/{collection_id}/update",
                post(collection_update),
            )
            .route(
                "/api/v2/tenants/{tenant}/databases/{database}/collections/{collection_id}/upsert",
                post(collection_upsert),
            )
            .route(
                "/api/v2/tenants/{tenant}/databases/{database}/collections/{collection_id}/delete",
                post(collection_delete),
            )
            .route(
                "/api/v2/tenants/{tenant}/databases/{database}/collections/{collection_id}/count",
                get(collection_count),
            )
            .route(
                "/api/v2/tenants/{tenant}/databases/{database}/collections/{collection_id}/indexing_status",
                get(indexing_status),
            )
            .route(
                "/api/v2/tenants/{tenant}/databases/{database}/collections/{collection_id}/get",
                post(collection_get),
            )
            .route(
                "/api/v2/tenants/{tenant}/databases/{database}/collections/{collection_id}/conditional/get",
                post(collection_conditional_get),
            )
            .route(
                "/api/v2/tenants/{tenant}/databases/{database}/collections/{collection_id}/conditional/commit",
                post(collection_conditional_commit),
            )
            .route(
                "/api/v2/tenants/{tenant}/databases/{database}/collections/{collection_id}/query",
                post(collection_query),
            )
            .route(
                "/api/v2/tenants/{tenant}/databases/{database}/collections/{collection_id}/search",
                post(collection_search),
            )
            .route(
                "/api/v2/tenants/{tenant}/databases/{database}/collections/{collection_id}/functions/attach",
                post(attach_function),
            )
            .route(
                "/api/v2/tenants/{tenant}/databases/{database}/collections/{collection_id}/functions/{function_name}",
                get(get_attached_function),
            )
            .route(
                "/api/v2/tenants/{tenant}/databases/{database}/collections/{collection_id}/attached_functions/{name}/add_input",
                post(add_attached_function_input),
            )
            .route(
                "/api/v2/tenants/{tenant}/databases/{database}/collections/{collection_id}/attached_functions/{name}/detach",
                post(detach_function),
            )
            .merge(docs_router)
            .with_state(self)
            .layer(DefaultBodyLimit::max(max_payload_size_bytes))
            .layer(axum::middleware::from_fn(
                default_json_content_type_middleware,
            ))
            .layer(axum::middleware::from_fn(always_json_errors_middleware));

        let mut app = add_tracing_middleware(app);

        if let Some(cors_allow_origins) = cors_allow_origins {
            let origins = cors_allow_origins
                .into_iter()
                .map(|origin| {
                    origin
                        .parse()
                        .unwrap_or_else(|_| panic!("Invalid origin: {}", origin))
                })
                .collect::<Vec<_>>();

            let mut cors_builder = CorsLayer::new()
                .allow_headers(tower_http::cors::Any)
                .allow_methods(tower_http::cors::Any);
            if origins.len() == 1 && origins[0] == "*" {
                cors_builder = cors_builder.allow_origin(tower_http::cors::Any);
            } else {
                cors_builder = cors_builder.allow_origin(origins);
            }

            app = app.layer(cors_builder);
        }
        // Outermost, so that it also covers the answers of the layers above.
        let app = app.layer(axum::middleware::from_fn(no_store_middleware));

        let addr = format!("{}:{}", listen_address, port);
        tracing::info!(%addr, "Frontend server listening on address");
        let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
        let bound_port = listener
            .local_addr()
            .expect("Failed to get local address of server")
            .port();
        if let Some(ready_tx) = ready_tx {
            ready_tx
                .send(bound_port)
                .expect("Failed to send bound port. Receiver has been dropped.");
        }
        if circuit_breaker.enabled() {
            let service = AdmissionControlledService::new(circuit_breaker, app);
            axum::serve(listener, service.into_make_service())
                .with_graceful_shutdown(graceful_shutdown(system))
                .await
                .unwrap();
        } else {
            axum::serve(listener, app)
                .with_graceful_shutdown(graceful_shutdown(system))
                .await
                .unwrap();
        };
    }

    fn scorecard_request(
        &self,
        tags: &[&str],
    ) -> Result<ScorecardGuard, Box<dyn chroma_error::ChromaError>> {
        if self.scorecard_enabled.load(Ordering::Relaxed) {
            self.scorecard
                .track(tags)
                .map(|ticket| ScorecardGuard::new(Arc::clone(&self.scorecard), Some(ticket)))
                .ok_or_else(|| Box::new(RateLimitError) as _)
        } else {
            Ok(ScorecardGuard::new(Arc::clone(&self.scorecard), None))
        }
    }
}

impl FrontendServer {
    async fn authenticate_and_authorize(
        &self,
        headers: &HeaderMap,
        action: AuthzAction,
        resource: AuthzResource,
    ) -> Result<GetUserIdentityResponse, ServerError> {
        Ok(self
            .auth
            .authenticate_and_authorize(headers, action, resource)
            .await?)
    }

    // This is used to authenticate API operations that are collection-specific.
    // We need to send additional collection info to the auth service.
    async fn authenticate_and_authorize_collection(
        &mut self,
        headers: &HeaderMap,
        action: AuthzAction,
        resource: AuthzResource,
        database_name: DatabaseName,
        collection_id: CollectionUuid,
    ) -> Result<GetUserIdentityResponse, ServerError> {
        let collection = if let Some(tenant) = resource.tenant.as_deref() {
            self.frontend
                .get_cached_collection_for_tenant(database_name, collection_id, tenant)
                .await?
        } else {
            tracing::warn!("authenticate_and_authorize given no tenant");
            return Err(AuthError(StatusCode::UNAUTHORIZED).into());
        };
        Ok(self
            .auth
            .authenticate_and_authorize_collection(headers, action, resource, collection)
            .await?)
    }
}

#[async_trait]
impl SystemState for FrontendServer {
    async fn healthcheck(&self) -> HealthCheckResponse {
        self.frontend.healthcheck().await
    }

    async fn heartbeat(&self) -> Result<HeartbeatResponse, ServerError> {
        Ok(self.frontend.heartbeat().await?)
    }

    fn max_batch_size(&self) -> u32 {
        self.frontend.clone().get_max_batch_size()
    }

    fn version(&self) -> String {
        // TODO: Decide on how to handle versioning across python / rust frontend
        // for now return a hardcoded version
        "1.0.0".to_string()
    }

    fn server_info(&self) -> Option<ServerInfo> {
        self.config.server_info.clone()
    }

    fn auth(&self) -> &dyn AuthenticateAndAuthorize {
        self.auth.as_ref()
    }

    fn system_metrics(&self) -> &SystemMetrics {
        &self.metrics.system
    }
}

////////////////////////// Method Handlers //////////////////////////
// These handlers simply proxy the call and the relevant inputs into
// the appropriate method on the `FrontendServer` struct.

/// Reset database
/// Resets the database. Requires authorization.
#[utoipa::path(
    post,
    path = "/api/v2/reset",
    summary = "Reset database",
    description = "Resets the database. Requires authorization.",
    tag = "System",
    security(
        ("ApiKeyAuth" = [])
    ),
    responses(
        (status = 200, description = "Reset successful", body = bool),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 500, description = "Server error", body = ErrorResponse)
    ),
    extensions(
        ("x-hidden" = json!(true))
    )
)]
async fn reset(
    headers: HeaderMap,
    State(mut server): State<FrontendServer>,
) -> Result<Json<bool>, ServerError> {
    server.metrics.reset.add(1, &[]);
    server
        .authenticate_and_authorize(
            &headers,
            AuthzAction::Reset,
            AuthzResource {
                tenant: None,
                database: None,
                collection: None,
            },
        )
        .await?;
    server.frontend.reset().await?;
    Ok(Json(true))
}

#[derive(Deserialize, Debug, ToSchema)]
struct CreateTenantPayload {
    name: String,
}

/// Create tenant
/// Creates a new tenant.
#[utoipa::path(
    post,
    path = "/api/v2/tenants",
    summary = "Create tenant",
    description = "Creates a new tenant.",
    tag = "Tenant",
    security(
        ("ApiKeyAuth" = [])
    ),
    request_body = CreateTenantPayload,
    responses(
        (status = 200, description = "Tenant created successfully", body = CreateTenantResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 500, description = "Server error", body = ErrorResponse)
    )
)]
async fn create_tenant(
    headers: HeaderMap,
    State(mut server): State<FrontendServer>,
    Json(request): Json<CreateTenantPayload>,
) -> Result<Json<CreateTenantResponse>, ServerError> {
    server.metrics.create_tenant.add(1, &[]);
    tracing::info!(name: "create_tenant", tenant_name = %request.name);
    server
        .authenticate_and_authorize(
            &headers,
            AuthzAction::CreateTenant,
            AuthzResource {
                tenant: Some(request.name.clone()),
                database: None,
                collection: None,
            },
        )
        .await?;
    let request = CreateTenantRequest::try_new(request.name)?;
    Ok(Json(server.frontend.create_tenant(request).await?))
}

/// Get tenant
/// Returns an existing tenant by name.
#[utoipa::path(
    get,
    path = "/api/v2/tenants/{tenant_name}",
    summary = "Get tenant",
    description = "Returns an existing tenant by name.",
    tag = "Tenant",
    security(
        ("ApiKeyAuth" = [])
    ),
    params(
        ("tenant_name" = String, Path, description = "Tenant UUID")
    ),
    responses(
        (status = 200, description = "Tenant found", body = GetTenantResponse,
            example = json!({
                "name": "1e30d217-3d78-4f8c-b244-79381dc6a254",
                "resource_name": null
            })
        ),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 404, description = "Tenant not found", body = ErrorResponse),
        (status = 500, description = "Server error", body = ErrorResponse)
    )
)]
async fn get_tenant(
    headers: HeaderMap,
    Path(name): Path<String>,
    State(mut server): State<FrontendServer>,
) -> Result<Json<GetTenantResponse>, ServerError> {
    server.metrics.get_tenant.add(1, &[]);
    tracing::info!(name: "get_tenant", tenant_name = %name);
    server
        .authenticate_and_authorize(
            &headers,
            AuthzAction::GetTenant,
            AuthzResource {
                tenant: Some(name.clone()),
                database: None,
                collection: None,
            },
        )
        .await?;
    let request = GetTenantRequest::try_new(name)?;
    Ok(Json(server.frontend.get_tenant(request).await?))
}

#[derive(Deserialize, Serialize, ToSchema, Debug)]
pub struct UpdateTenantPayload {
    pub resource_name: String,
}

/// Update tenant
/// Updates an existing tenant by name.
#[utoipa::path(
    patch,
    path = "/api/v2/tenants/{tenant_name}",
    summary = "Update tenant",
    description = "Updates an existing tenant by name.",
    tag = "Tenant",
    security(
        ("ApiKeyAuth" = [])
    ),
    params(
        ("tenant_name" = String, Path, description = "Tenant UUID")
    ),
    request_body = UpdateTenantPayload,
    responses(
        (status = 200, description = "Tenant updated successfully", body = UpdateTenantResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 404, description = "Tenant not found", body = ErrorResponse),
        (status = 409, description = "Tenant resource name already set", body = ErrorResponse),
        (status = 500, description = "Server error", body = ErrorResponse)
    )
)]
async fn update_tenant(
    headers: HeaderMap,
    Path(name): Path<String>,
    State(mut server): State<FrontendServer>,
    Json(payload): Json<UpdateTenantPayload>,
) -> Result<Json<UpdateTenantResponse>, ServerError> {
    server.metrics.update_tenant.add(1, &[]);
    tracing::info!(name: "update_tenant", tenant_name = %name);
    server
        .authenticate_and_authorize(
            &headers,
            AuthzAction::UpdateTenant,
            AuthzResource {
                tenant: Some(name.clone()),
                database: None,
                collection: None,
            },
        )
        .await?;
    let request = UpdateTenantRequest::try_new(name, payload.resource_name)?;
    Ok(Json(server.frontend.update_tenant(request).await?))
}

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct InvalidDatabaseError(String);

impl From<validator::ValidationError> for InvalidDatabaseError {
    fn from(err: validator::ValidationError) -> Self {
        let message = err
            .message
            .map(|m| m.to_string())
            .unwrap_or_else(|| "invalid database name".to_string());
        Self(message)
    }
}

impl chroma_error::ChromaError for InvalidDatabaseError {
    fn code(&self) -> chroma_error::ErrorCodes {
        chroma_error::ErrorCodes::InvalidArgument
    }
}

#[derive(Deserialize, Serialize, ToSchema, Debug)]
pub struct CreateDatabasePayload {
    pub name: String,
}

/// Create database
/// Creates a new database for a tenant.
#[utoipa::path(
    post,
    path = "/api/v2/tenants/{tenant}/databases",
    summary = "Create database",
    description = "Creates a new database for a tenant.",
    tag = "Database",
    security(
        ("ApiKeyAuth" = [])
    ),
    request_body = CreateDatabasePayload,
    responses(
        (status = 200, description = "Database created successfully", body = CreateDatabaseResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 500, description = "Server error", body = ErrorResponse)
    ),
    params(
        ("tenant" = String, Path, description = "Tenant UUID")
    ),
    extensions(
        ("x-codeSamples" = json!([
            {
                "lang": "terminal",
                "label": "Create Database",
                "source": "chroma db create my-new-db"
            }
        ]))
    )
)]
async fn create_database(
    headers: HeaderMap,
    Path(tenant): Path<String>,
    State(mut server): State<FrontendServer>,
    Json(CreateDatabasePayload { name }): Json<CreateDatabasePayload>,
) -> Result<Json<CreateDatabaseResponse>, ServerError> {
    if let Err(err) = validate_name(&name) {
        return Err(InvalidDatabaseError::from(err).into());
    }
    server.metrics.create_database.add(1, &[]);
    tracing::info!(name: "create_database", tenant_name = %tenant, database_name = %name);
    server
        .authenticate_and_authorize(
            &headers,
            AuthzAction::CreateDatabase,
            AuthzResource {
                tenant: Some(tenant.clone()),
                database: Some(name.clone()),
                collection: None,
            },
        )
        .await?;
    // enforce scorecard
    let _guard =
        server.scorecard_request(&["op:create_database", format!("tenant:{}", tenant).as_str()])?;
    // Enforce quota.
    let api_token = headers
        .get("x-chroma-token")
        .map(|val| val.to_str().unwrap_or_default())
        .map(|val| val.to_string());
    let mut quota_payload = QuotaPayload::new(Action::CreateDatabase, tenant.clone(), api_token);
    quota_payload = quota_payload.with_collection_name(&name);
    let _ = server.quota_enforcer.enforce(&quota_payload).await?;
    let database_name = DatabaseName::new(name).ok_or_else(|| {
        ValidationError::InvalidArgument("database name must be at least 3 characters".to_string())
    })?;
    let create_database_request = CreateDatabaseRequest::try_new(tenant, database_name)?;
    let res = server
        .frontend
        .create_database(create_database_request)
        .await?;
    Ok(Json(res))
}

#[derive(Deserialize, ToSchema, Debug)]
struct ListDatabasesParams {
    limit: Option<u32>,
    #[serde(default)]
    offset: u32,
}

/// List databases
/// Lists all databases for a tenant.
#[utoipa::path(
    get,
    path = "/api/v2/tenants/{tenant}/databases",
    summary = "List databases",
    description = "Lists all databases for a tenant.",
    tag = "Database",
    security(
        ("ApiKeyAuth" = [])
    ),
    responses(
        (status = 200, description = "List of databases", body = ListDatabasesResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 500, description = "Server error", body = ErrorResponse)
    ),
    params(
        ("tenant" = String, Path, description = "Tenant UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254"),
        ("limit" = Option<u32>, Query, description = "Limit for pagination", minimum = 1, example = 10),
        ("offset" = Option<u32>, Query, description = "Offset for pagination", minimum = 0, example = 0)
    ),
    extensions(
        ("x-codeSamples" = json!([
            {
                "lang": "terminal",
                "label": "List Databases",
                "source": "chroma db list"
            }
        ]))
    )
)]
async fn list_databases(
    headers: HeaderMap,
    Path(tenant): Path<String>,
    Query(ListDatabasesParams { limit, offset }): Query<ListDatabasesParams>,
    State(mut server): State<FrontendServer>,
) -> Result<Json<ListDatabasesResponse>, ServerError> {
    server.metrics.list_databases.add(1, &[]);
    tracing::info!(name: "list_databases", tenant_name = %tenant);
    server
        .authenticate_and_authorize(
            &headers,
            AuthzAction::ListDatabases,
            AuthzResource {
                tenant: Some(tenant.clone()),
                database: None,
                collection: None,
            },
        )
        .await?;
    let _guard =
        server.scorecard_request(&["op:list_databases", format!("tenant:{}", tenant).as_str()])?;

    let request = ListDatabasesRequest::try_new(tenant, limit, offset)?;
    Ok(Json(server.frontend.list_databases(request).await?))
}

/// Count active single-region databases without listing them.
#[utoipa::path(
    get,
    path = "/api/v2/tenants/{tenant}/databases_count",
    summary = "Count single-region databases",
    description = "Returns the number of active single-region databases in a tenant. Topology-prefixed databases are not included.",
    tag = "Database",
    security(("ApiKeyAuth" = [])),
    params(("tenant" = String, Path, description = "Tenant UUID")),
    responses(
        (status = 200, description = "Database count", body = u64),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 500, description = "Server error", body = ErrorResponse)
    )
)]
async fn count_databases(
    headers: HeaderMap,
    Path(tenant): Path<String>,
    State(mut server): State<FrontendServer>,
) -> Result<Json<u64>, ServerError> {
    server.metrics.count_databases.add(1, &[]);
    tracing::info!(name: "count_databases", tenant_name = %tenant);
    server
        .authenticate_and_authorize(
            &headers,
            AuthzAction::ListDatabases,
            AuthzResource {
                tenant: Some(tenant.clone()),
                database: None,
                collection: None,
            },
        )
        .await?;
    let _guard =
        server.scorecard_request(&["op:list_databases", format!("tenant:{}", tenant).as_str()])?;
    Ok(Json(server.frontend.count_databases(tenant).await?))
}

/// Get database
/// Returns a database by name.
#[utoipa::path(
    get,
    path = "/api/v2/tenants/{tenant}/databases/{database}",
    summary = "Get database",
    description = "Returns a database by name.",
    tag = "Database",
    security(
        ("ApiKeyAuth" = [])
    ),
    responses(
        (status = 200, description = "Database retrieved successfully", body = GetDatabaseResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 404, description = "Database not found", body = ErrorResponse),
        (status = 500, description = "Server error", body = ErrorResponse)
    ),
    params(
        ("tenant" = String, Path, description = "Tenant UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254"),
        ("database" = String, Path, description = "Database name")
    )
)]
async fn get_database(
    headers: HeaderMap,
    Path((tenant, database)): Path<(String, String)>,
    State(mut server): State<FrontendServer>,
) -> Result<Json<GetDatabaseResponse>, ServerError> {
    server.metrics.get_database.add(1, &[]);
    tracing::info!(name: "get_database", tenant_name = %tenant, database_name = %database);
    server
        .authenticate_and_authorize(
            &headers,
            AuthzAction::GetDatabase,
            AuthzResource {
                tenant: Some(tenant.clone()),
                database: Some(database.clone()),
                collection: None,
            },
        )
        .await?;
    let _guard =
        server.scorecard_request(&["op:get_database", format!("tenant:{}", tenant).as_str()])?;
    let database_name = DatabaseName::new(database).ok_or_else(|| {
        ValidationError::InvalidArgument("database name must be at least 3 characters".to_string())
    })?;
    let request = GetDatabaseRequest::try_new(tenant, database_name)?;
    let res = server.frontend.get_database(request).await?;
    Ok(Json(res))
}

#[derive(Deserialize, ToSchema)]
struct GetDatabasesByIdsPayload {
    ids: Vec<Uuid>,
}

#[utoipa::path(
    post,
    path = "/api/v2/tenants/{tenant}/databases/batch/get",
    tag = "Database",
    request_body = GetDatabasesByIdsPayload,
    responses((status = 200, body = Vec<chroma_types::Database>), (status = 400, body = ErrorResponse), (status = 401, body = ErrorResponse)),
    params(("tenant" = String, Path)),
    security(("ApiKeyAuth" = []))
)]
async fn get_databases_by_ids(
    headers: HeaderMap,
    Path(tenant): Path<String>,
    State(mut server): State<FrontendServer>,
    Json(payload): Json<GetDatabasesByIdsPayload>,
) -> Result<Json<Vec<chroma_types::Database>>, ServerError> {
    if payload.ids.len() > 1000 {
        return Err(ValidationError::InvalidArgument(
            "at most 1000 database IDs are allowed".to_string(),
        )
        .into());
    }
    server
        .authenticate_and_authorize(
            &headers,
            AuthzAction::ListDatabases,
            AuthzResource {
                tenant: Some(tenant.clone()),
                database: None,
                collection: None,
            },
        )
        .await?;
    let _guard =
        server.scorecard_request(&["op:list_databases", format!("tenant:{}", tenant).as_str()])?;
    server.metrics.list_databases.add(1, &[]);
    Ok(Json(
        server
            .frontend
            .get_databases_by_ids(tenant, payload.ids)
            .await?,
    ))
}

/// Get database by ID
/// Returns a database by ID, scoped to a tenant.
#[utoipa::path(
    get,
    path = "/api/v2/tenants/{tenant}/databases/by-id/{database_id}",
    summary = "Get database by ID",
    description = "Returns a database by ID, scoped to a tenant.",
    tag = "Database",
    security(
        ("ApiKeyAuth" = [])
    ),
    responses(
        (status = 200, description = "Database retrieved successfully", body = GetDatabaseResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 404, description = "Database not found", body = ErrorResponse),
        (status = 500, description = "Server error", body = ErrorResponse)
    ),
    params(
        ("tenant" = String, Path, description = "Tenant UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254"),
        ("database_id" = Uuid, Path, description = "Database UUID")
    )
)]
async fn get_database_by_id(
    headers: HeaderMap,
    Path((tenant, database_id)): Path<(String, Uuid)>,
    State(mut server): State<FrontendServer>,
) -> Result<Json<GetDatabaseResponse>, ServerError> {
    server.metrics.get_database.add(1, &[]);
    tracing::info!(name: "get_database_by_id", tenant_name = %tenant, database_id = %database_id);
    let _guard = server.scorecard_request(&[
        "op:get_database_by_id",
        format!("tenant:{}", tenant).as_str(),
    ])?;
    let database = server
        .frontend
        .get_database_by_id(tenant.clone(), database_id)
        .await?;
    server
        .authenticate_and_authorize(
            &headers,
            AuthzAction::GetDatabase,
            AuthzResource {
                tenant: Some(tenant),
                database: Some(database.name.clone()),
                collection: None,
            },
        )
        .await?;
    Ok(Json(database))
}

/// Delete database
/// Deletes a database by name.
#[utoipa::path(
    delete,
    path = "/api/v2/tenants/{tenant}/databases/{database}",
    summary = "Delete database",
    description = "Deletes a database by name.",
    tag = "Database",
    security(
        ("ApiKeyAuth" = [])
    ),
    responses(
        (status = 200, description = "Database deleted successfully", body = DeleteDatabaseResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 404, description = "Database not found", body = ErrorResponse),
        (status = 500, description = "Server error", body = ErrorResponse)
    ),
    params(
        ("tenant" = String, Path, description = "Tenant UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254"),
        ("database" = String, Path, description = "Database name")
    ),
    extensions(
        ("x-codeSamples" = json!([
            {
                "lang": "terminal",
                "label": "Delete Database",
                "source": "chroma db delete my-db"
            }
        ]))
    )
)]
async fn delete_database(
    headers: HeaderMap,
    Path((tenant, database)): Path<(String, String)>,
    State(mut server): State<FrontendServer>,
) -> Result<Json<DeleteDatabaseResponse>, ServerError> {
    server.metrics.delete_database.add(1, &[]);
    tracing::info!(name: "delete_database", tenant_name = %tenant, database_name = %database);
    server
        .authenticate_and_authorize(
            &headers,
            AuthzAction::DeleteDatabase,
            AuthzResource {
                tenant: Some(tenant.clone()),
                database: Some(database.clone()),
                collection: None,
            },
        )
        .await?;
    let _guard =
        server.scorecard_request(&["op:delete_database", format!("tenant:{}", tenant).as_str()])?;
    let request = DeleteDatabaseRequest::try_new(tenant, database)?;
    Ok(Json(server.frontend.delete_database(request).await?))
}

#[derive(Deserialize, Debug)]
struct ListCollectionsParams {
    limit: Option<u32>,
    #[serde(default)]
    offset: u32,
}

/// List collections
/// Lists all collections in a database.
#[utoipa::path(
    get,
    path = "/api/v2/tenants/{tenant}/databases/{database}/collections",
    summary = "List collections",
    description = "Lists all collections in a database.",
    tag = "Collection",
    security(
        ("ApiKeyAuth" = [])
    ),
    responses(
        (status = 200, description = "List of collections", body = ListCollectionsResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 500, description = "Server error", body = ErrorResponse)
    ),
    params(
        ("tenant" = String, Path, description = "Tenant UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254"),
        ("database" = String, Path, description = "Database name"),
        ("limit" = Option<u32>, Query, description = "Limit for pagination", minimum = 1, example = 10),
        ("offset" = Option<u32>, Query, description = "Offset for pagination", minimum = 0, example = 0)
    ),
    extensions(
        ("x-codeSamples" = json!([
            {
                "lang": "typescript",
                "label": "List collections",
                "source": "const collections = await client.listCollections({ limit: 10, offset: 0 });"
            },
            {
                "lang": "python",
                "label": "List collections",
                "source": "collections = client.list_collections()"
            },
            {
                "lang": "rust",
                "label": "List collections",
                "source": "let collections = client.list_collections(10, Some(0)).await?;"
            }
        ]))
    )
)]
async fn list_collections(
    headers: HeaderMap,
    Path((tenant, database)): Path<(String, String)>,
    Query(ListCollectionsParams { limit, offset }): Query<ListCollectionsParams>,
    State(mut server): State<FrontendServer>,
) -> Result<Json<ListCollectionsResponse>, ServerError> {
    server.metrics.list_collections.add(1, &[]);
    tracing::info!(name: "list_collections", tenant_name = %tenant, database_name = %database, limit = ?limit, offset = ?offset);
    server
        .authenticate_and_authorize(
            &headers,
            AuthzAction::ListCollections,
            AuthzResource {
                tenant: Some(tenant.clone()),
                database: Some(database.clone()),
                collection: None,
            },
        )
        .await?;
    let _guard = server
        .scorecard_request(&["op:list_collections", format!("tenant:{}", tenant).as_str()])?;
    let api_token = headers
        .get("x-chroma-token")
        .map(|val| val.to_str().unwrap_or_default())
        .map(|val| val.to_string());

    let mut quota_payload = QuotaPayload::new(Action::ListCollections, tenant.clone(), api_token);
    if let Some(provided_limit) = limit {
        quota_payload = quota_payload.with_limit(provided_limit);
    }

    let quota_overrides = server.quota_enforcer.enforce(&quota_payload).await?;

    let validated_limit = match quota_overrides {
        Some(overrides) => Some(overrides.limit),
        None => limit,
    };

    // TODO: Limit shouldn't be optional here
    let database_name = DatabaseName::new(&database).ok_or_else(|| {
        ValidationError::InvalidArgument("database name must be at least 3 characters".to_string())
    })?;
    let request = ListCollectionsRequest::try_new(tenant, database_name, validated_limit, offset)?;
    Ok(Json(server.frontend.list_collections(request).await?))
}

/// Get number of collections
/// Returns the total number of collections in a database.
#[utoipa::path(
    get,
    path = "/api/v2/tenants/{tenant}/databases/{database}/collections_count",
    summary = "Get number of collections",
    description = "Returns the total number of collections in a database.",
    tag = "Collection",
    security(
        ("ApiKeyAuth" = [])
    ),
    responses(
        (status = 200, description = "Count of collections", body = CountCollectionsResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 500, description = "Server error", body = ErrorResponse)
    ),
    params(
        ("tenant" = String, Path, description = "Tenant UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254"),
        ("database" = String, Path, description = "Database name")
    ),
    extensions(
        ("x-codeSamples" = json!([
            {
                "lang": "typescript",
                "label": "Count collections",
                "source": "const count: number = await client.countCollections();"
            },
            {
                "lang": "python",
                "label": "Count collections",
                "source": "count = client.count_collections()"
            },
            {
                "lang": "rust",
                "label": "Count collections",
                "source": "let count = client.count_collections().await?;"
            }
        ]))
    )
)]
async fn count_collections(
    headers: HeaderMap,
    Path((tenant, database)): Path<(String, String)>,
    State(mut server): State<FrontendServer>,
) -> Result<Json<CountCollectionsResponse>, ServerError> {
    server.metrics.count_collections.add(1, &[]);
    tracing::info!(name: "count_collections", tenant_name = %tenant, database_name = %database);
    server
        .authenticate_and_authorize(
            &headers,
            AuthzAction::CountCollections,
            AuthzResource {
                tenant: Some(tenant.clone()),
                database: Some(database.clone()),
                collection: None,
            },
        )
        .await?;
    let _guard = server.scorecard_request(&[
        "op:count_collections",
        format!("tenant:{}", tenant).as_str(),
    ])?;

    let database_name = DatabaseName::new(&database).ok_or_else(|| {
        ValidationError::InvalidArgument("database name must be at least 3 characters".to_string())
    })?;
    let request = CountCollectionsRequest::try_new(tenant, database_name)?;
    Ok(Json(server.frontend.count_collections(request).await?))
}

/// Create collection
/// Creates a new collection in a database.
#[utoipa::path(
    post,
    path = "/api/v2/tenants/{tenant}/databases/{database}/collections",
    summary = "Create collection",
    description = "Creates a new collection in a database.",
    tag = "Collection",
    security(
        ("ApiKeyAuth" = [])
    ),
    request_body(
        content = CreateCollectionPayload,
        description = "Collection creation payload",
        example = json!({
            "name": "my_collection",
            "schema": null,
            "configuration": null,
            "metadata": {"key": "value"},
            "get_or_create": false
        })
    ),
    responses(
        (status = 200, description = "Collection created successfully", body = Collection),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 500, description = "Server error", body = ErrorResponse)
    ),
    params(
        ("tenant" = String, Path, description = "Tenant UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254"),
        ("database" = String, Path, description = "Database name")
    ),
    extensions(
        ("x-codeSamples" = json!([
            {
                "lang": "typescript",
                "label": "Create collection",
                "source": "const collection = await client.createCollection({ name: 'my_collection' });"
            },
            {
                "lang": "python",
                "label": "Create collection",
                "source": "collection = client.create_collection(name='my_collection')"
            },
            {
                "lang": "rust",
                "label": "Create collection",
                "source": "let collection = client.get_or_create_collection(\"my_collection\", None).await?;"
            }
        ]))
    )
)]
async fn create_collection(
    headers: HeaderMap,
    Path((tenant, database)): Path<(String, String)>,
    State(mut server): State<FrontendServer>,
    Json(payload): Json<CreateCollectionPayload>,
) -> Result<Json<Collection>, ServerError> {
    server.metrics.create_collection.add(1, &[]);
    tracing::info!(name: "create_collection", tenant_name = %tenant, database_name = %database);
    server
        .authenticate_and_authorize(
            &headers,
            AuthzAction::CreateCollection,
            AuthzResource {
                tenant: Some(tenant.clone()),
                database: Some(database.clone()),
                collection: Some(payload.name.clone()),
            },
        )
        .await?;
    let _guard = server.scorecard_request(&[
        "op:create_collection",
        format!("tenant:{}", tenant).as_str(),
    ])?;
    let api_token = headers
        .get("x-chroma-token")
        .map(|val| val.to_str().unwrap_or_default())
        .map(|val| val.to_string());
    let mut quota_payload = QuotaPayload::new(Action::CreateCollection, tenant.clone(), api_token);
    quota_payload = quota_payload.with_collection_name(&payload.name);
    if let Some(metadata) = &payload.metadata {
        quota_payload = quota_payload.with_create_collection_metadata(metadata);
    }
    let _ = server.quota_enforcer.enforce(&quota_payload).await?;

    let payload_clone = payload.clone();

    let configuration = match payload_clone.configuration {
        Some(c) => {
            let knn_index = server.frontend.knn_index_for(c.spann.is_some());
            Some(InternalCollectionConfiguration::try_from_config(
                c,
                knn_index,
                payload_clone.metadata,
            )?)
        }
        None => Some(InternalCollectionConfiguration::try_from_config(
            CollectionConfiguration::default(),
            server.config.frontend.default_knn_index,
            payload_clone.metadata,
        )?),
    };

    let database_name = DatabaseName::new(database).ok_or_else(|| {
        ValidationError::InvalidArgument("database name must be at least 3 characters".to_string())
    })?;
    let request = CreateCollectionRequest::try_new(
        tenant,
        database_name,
        payload.name,
        payload.metadata,
        configuration,
        payload.schema,
        payload.get_or_create,
    )?;
    let collection = server.frontend.create_collection(request).await?;

    Ok(Json(collection))
}

/// Get collection
/// Returns a collection by ID or name.
#[utoipa::path(
    get,
    path = "/api/v2/tenants/{tenant}/databases/{database}/collections/{collection_id}",
    summary = "Get collection",
    description = "Returns a collection by ID or name.",
    tag = "Collection",
    security(
        ("ApiKeyAuth" = [])
    ),
    responses(
        (status = 200, description = "Collection found", body = Collection),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 404, description = "Collection not found", body = ErrorResponse),
        (status = 500, description = "Server error", body = ErrorResponse)
    ),
    params(
        ("tenant" = String, Path, description = "Tenant UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254"),
        ("database" = String, Path, description = "Database name"),
        ("collection_id" = String, Path, description = "Collection UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254")
    ),
    extensions(
        ("x-codeSamples" = json!([
            {
                "lang": "typescript",
                "label": "Get collection",
                "source": "const collection = await client.getCollection({ name: 'my_collection' });"
            },
            {
                "lang": "python",
                "label": "Get collection",
                "source": "collection = client.get_collection(name='my_collection')"
            },
            {
                "lang": "rust",
                "label": "Get collection",
                "source": "let collection = client.get_collection(\"my_collection\").await?;"
            }
        ]))
    )
)]
async fn get_collection(
    headers: HeaderMap,
    Path((tenant, database, collection_name)): Path<(String, String, String)>,
    State(mut server): State<FrontendServer>,
) -> Result<Json<Collection>, ServerError> {
    server.metrics.get_collection.add(1, &[]);
    tracing::info!(name: "get_collection", tenant_name = %tenant, database_name = %database, collection_name = %collection_name);
    server
        .authenticate_and_authorize(
            &headers,
            AuthzAction::GetCollection,
            AuthzResource {
                tenant: Some(tenant.clone()),
                database: Some(database.clone()),
                collection: Some(collection_name.clone()),
            },
        )
        .await?;
    let _guard =
        server.scorecard_request(&["op:get_collection", format!("tenant:{}", tenant).as_str()])?;
    let database_name = DatabaseName::new(&database).ok_or_else(|| {
        ValidationError::InvalidArgument("database name must be at least 3 characters".to_string())
    })?;
    let request = GetCollectionRequest::try_new(tenant, database_name, collection_name)?;
    let collection = server.frontend.get_collection(request).await?;
    Ok(Json(collection))
}

/// Get collection by CRN
/// Returns a collection by Chroma Resource Name.
#[utoipa::path(
    get,
    path = "/api/v2/collections/{crn}",
    summary = "Get collection by CRN",
    description = "Returns a collection by Chroma Resource Name.",
    tag = "Collection",
    security(
        ("ApiKeyAuth" = [])
    ),
    responses(
        (status = 200, description = "Collection found", body = Collection),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 404, description = "Collection not found", body = ErrorResponse),
        (status = 500, description = "Server error", body = ErrorResponse)
    ),
    params(
        ("crn" = String, Path, description = "Chroma Resource Name", example = "my_tenant:my_database:my_collection")
    ),
    extensions(
        ("x-codeSamples" = json!([
            {
                "lang": "typescript",
                "label": "Get collection by CRN",
                "source": "const collection = await client.getCollectionByCrn('my_tenant:my_database:my_collection');"
            },
            {
                "lang": "python",
                "label": "Get collection by CRN",
                "source": "collection = client.get_collection_by_crn('my_tenant:my_database:my_collection')"
            }
        ])),
        ("x-hidden" = json!(true))
    )
)]
async fn get_collection_by_crn(
    headers: HeaderMap,
    Path(crn): Path<String>,
    State(mut server): State<FrontendServer>,
) -> Result<Json<Collection>, ServerError> {
    server.metrics.get_collection_by_crn.add(1, &[]);
    tracing::info!(name: "get_collection_by_crn", crn = %crn);
    server
        .authenticate_and_authorize(
            &headers,
            AuthzAction::GetCollectionByCrn,
            AuthzResource {
                tenant: None,
                database: None,
                collection: Some(crn.clone()),
            },
        )
        .await?;
    let request = GetCollectionByCrnRequest::try_new(crn)?;
    let collection = server.frontend.get_collection_by_crn(request).await?;
    Ok(Json(collection))
}

/// Get collection by ID
/// Returns a collection by its UUID.
#[utoipa::path(
    get,
    path = "/api/v2/tenants/{tenant}/databases/{database}/collections/by-id/{collection_id}",
    summary = "Get collection by ID",
    description = "Returns a collection by its UUID within a specific tenant and database.",
    tag = "Collection",
    security(
        ("ApiKeyAuth" = [])
    ),
    responses(
        (status = 200, description = "Collection found", body = Collection),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 404, description = "Collection not found", body = ErrorResponse),
        (status = 500, description = "Server error", body = ErrorResponse)
    ),
    params(
        ("tenant" = String, Path, description = "Tenant ID"),
        ("database" = String, Path, description = "Database name"),
        ("collection_id" = String, Path, description = "Collection UUID")
    ),
    extensions(
        ("x-codeSamples" = json!([
            {
                "lang": "typescript",
                "label": "Get collection by ID",
                "source": "const collection = await client.getCollectionById({ id: 'collection-uuid-here' });"
            },
            {
                "lang": "python",
                "label": "Get collection by ID",
                "source": "collection = client.get_collection_by_id(uuid.UUID('collection-uuid-here'))"
            }
        ]))
    )
)]
async fn get_collection_by_id(
    headers: HeaderMap,
    Path((tenant, database, collection_id)): Path<(String, String, String)>,
    State(mut server): State<FrontendServer>,
) -> Result<Json<Collection>, ServerError> {
    server.metrics.get_collection_by_id.add(1, &[]);
    tracing::info!(name: "get_collection_by_id", tenant = %tenant, database = %database, collection_id = %collection_id);

    // First authorize with the provided tenant/database
    server
        .authenticate_and_authorize(
            &headers,
            AuthzAction::GetCollection,
            AuthzResource {
                tenant: Some(tenant.clone()),
                database: Some(database.clone()),
                collection: Some(collection_id.clone()),
            },
        )
        .await?;
    let _guard =
        server.scorecard_request(&["op:get_collection", format!("tenant:{}", tenant).as_str()])?;

    let database_name = DatabaseName::new(&database).ok_or_else(|| {
        ValidationError::InvalidArgument("database name must be at least 3 characters".to_string())
    })?;

    // Fetch collection by ID, scoped to tenant/database
    let request = GetCollectionByIdRequest::try_new(collection_id, tenant, database_name)?;
    let collection = server.frontend.get_collection_by_id(request).await?;

    Ok(Json(collection))
}

/// Update collection
/// Updates an existing collection's name or metadata.
#[utoipa::path(
    put,
    path = "/api/v2/tenants/{tenant}/databases/{database}/collections/{collection_id}",
    summary = "Update collection",
    description = "Updates an existing collection's name or metadata.",
    tag = "Collection",
    security(
        ("ApiKeyAuth" = [])
    ),
    request_body(
        content = UpdateCollectionPayload,
        description = "Collection update payload",
        example = json!({
            "new_name": "updated_collection_name",
            "new_metadata": {"key": "value"},
            "new_configuration": null
        })
    ),
    responses(
        (status = 200, description = "Collection updated successfully", body = UpdateCollectionResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 404, description = "Collection not found", body = ErrorResponse),
        (status = 500, description = "Server error", body = ErrorResponse)
    ),
    params(
        ("tenant" = String, Path, description = "Tenant UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254"),
        ("database" = String, Path, description = "Database name"),
        ("collection_id" = String, Path, description = "Collection UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254")
    ),
    extensions(
        ("x-codeSamples" = json!([
            {
                "lang": "typescript",
                "label": "Update collection",
                "source": "await collection.modify({ name: 'new_name', metadata: { key: 'value' } });"
            },
            {
                "lang": "python",
                "label": "Update collection",
                "source": "collection.modify(name='new_name', metadata={'key': 'value'})"
            },
            {
                "lang": "rust",
                "label": "Update collection",
                "source": "use chroma_types::Metadata;\nlet mut metadata = Metadata::new();\nmetadata.insert(\"key\".to_string(), \"value\".into());\ncollection.modify(Some(\"new_name\"), Some(metadata)).await?;"
            }
        ]))
    )
)]
async fn update_collection(
    headers: HeaderMap,
    Path((tenant, database, collection_id)): Path<(String, String, String)>,
    State(mut server): State<FrontendServer>,
    Json(payload): Json<UpdateCollectionPayload>,
) -> Result<Json<UpdateCollectionResponse>, ServerError> {
    server.metrics.update_collection.add(1, &[]);
    tracing::info!(name: "update_collection", tenant_name = %tenant, database_name = %database, collection_id = %collection_id);
    let database_name = DatabaseName::new(&database).ok_or_else(|| {
        ValidationError::InvalidArgument("database name must be at least 3 characters".to_string())
    })?;
    server
        .authenticate_and_authorize_collection(
            &headers,
            AuthzAction::UpdateCollection,
            AuthzResource {
                tenant: Some(tenant.clone()),
                database: Some(database.clone()),
                collection: Some(collection_id.clone()),
            },
            database_name.clone(),
            CollectionUuid::from_str(&collection_id).map_err(|_| ValidationError::CollectionId)?,
        )
        .await?;
    let _guard = server.scorecard_request(&[
        "op:update_collection",
        format!("tenant:{}", tenant).as_str(),
    ])?;
    let api_token = headers
        .get("x-chroma-token")
        .map(|val| val.to_str().unwrap_or_default())
        .map(|val| val.to_string());
    let mut quota_payload = QuotaPayload::new(Action::UpdateCollection, tenant.clone(), api_token);
    if let Some(new_name) = &payload.new_name {
        quota_payload = quota_payload.with_collection_new_name(new_name);
    }
    if let Some(new_metadata) = &payload.new_metadata {
        quota_payload = quota_payload.with_update_collection_metadata(new_metadata);
    }
    let _ = server.quota_enforcer.enforce(&quota_payload).await?;

    let collection_id =
        CollectionUuid::from_str(&collection_id).map_err(|_| ValidationError::CollectionId)?;

    let configuration = match payload.new_configuration {
        Some(c) => Some(InternalUpdateCollectionConfiguration::try_from(c)?),
        None => None,
    };

    let request = chroma_types::UpdateCollectionRequest::try_new(
        Some(database_name),
        collection_id,
        payload.new_name,
        payload
            .new_metadata
            .map(CollectionMetadataUpdate::UpdateMetadata),
        configuration,
    )?;

    server.frontend.update_collection(request).await?;

    Ok(Json(UpdateCollectionResponse {}))
}

/// Delete collection
/// Deletes a collection in a database.
#[utoipa::path(
    delete,
    path = "/api/v2/tenants/{tenant}/databases/{database}/collections/{collection_id}",
    summary = "Delete collection",
    description = "Deletes a collection in a database.",
    tag = "Collection",
    security(
        ("ApiKeyAuth" = [])
    ),
    responses(
        (status = 200, description = "Collection deleted successfully", body = DeleteCollectionResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 404, description = "Collection not found", body = ErrorResponse),
        (status = 500, description = "Server error", body = ErrorResponse)
    ),
    params(
        ("tenant" = String, Path, description = "Tenant UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254"),
        ("database" = String, Path, description = "Database name"),
        ("collection_id" = String, Path, description = "Collection UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254")
    ),
    extensions(
        ("x-codeSamples" = json!([
            {
                "lang": "typescript",
                "label": "Delete collection",
                "source": "await client.deleteCollection({ name: 'my_collection' });"
            },
            {
                "lang": "python",
                "label": "Delete collection",
                "source": "client.delete_collection(name='my_collection')"
            },
            {
                "lang": "rust",
                "label": "Delete collection",
                "source": "client.delete_collection(\"my_collection\").await?;"
            }
        ]))
    )
)]
async fn delete_collection(
    headers: HeaderMap,
    Path((tenant, database, collection_name)): Path<(String, String, String)>,
    State(mut server): State<FrontendServer>,
) -> Result<Json<DeleteCollectionResponse>, ServerError> {
    server.metrics.delete_collection.add(1, &[]);
    tracing::info!(name: "delete_collection", tenant_name = %tenant, database_name = %database);
    server
        .authenticate_and_authorize(
            &headers,
            AuthzAction::DeleteCollection,
            AuthzResource {
                tenant: Some(tenant.clone()),
                database: Some(database.clone()),
                collection: Some(collection_name.clone()),
            },
        )
        .await?;
    let _guard = server.scorecard_request(&[
        "op:delete_collection",
        format!("tenant:{}", tenant).as_str(),
    ])?;
    let request =
        chroma_types::DeleteCollectionRequest::try_new(tenant, database, collection_name)?;

    Ok(Json(server.frontend.delete_collection(request).await?))
}

/// Fork collection
/// Creates a fork of an existing collection.
#[utoipa::path(
    post,
    path = "/api/v2/tenants/{tenant}/databases/{database}/collections/{collection_id}/fork",
    summary = "Fork collection",
    description = "Creates a fork of an existing collection.",
    tag = "Collection",
    security(
        ("ApiKeyAuth" = [])
    ),
    request_body = ForkCollectionPayload,
    responses(
        (status = 200, description = "Collection forked successfully", body = ForkCollectionResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 404, description = "Collection not found", body = ErrorResponse),
        (status = 500, description = "Server error", body = ErrorResponse)
    ),
    params(
        ("tenant" = String, Path, description = "Tenant UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254"),
        ("database" = String, Path, description = "Database name"),
        ("collection_id" = String, Path, description = "Collection UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254")
    ),
    extensions(
        ("x-codeSamples" = json!([
            {
                "lang": "typescript",
                "label": "Fork collection",
                "source": "const forked = await collection.fork({ name: 'forked_collection' });"
            },
            {
                "lang": "python",
                "label": "Fork collection",
                "source": "forked = collection.fork(new_name='forked_collection')"
            },
            {
                "lang": "rust",
                "label": "Fork collection",
                "source": "let forked = collection.fork(\"forked_collection\").await?;"
            }
        ]))
    )
)]
async fn fork_collection(
    headers: HeaderMap,
    Path((tenant, database, collection_id)): Path<(String, String, String)>,
    State(mut server): State<FrontendServer>,
    Json(payload): Json<ForkCollectionPayload>,
) -> Result<Json<ForkCollectionResponse>, ServerError> {
    server.metrics.fork_collection.add(1, &[]);
    tracing::info!(name: "fork_collection", tenant_name = %tenant, database_name = %database, collection_id = %collection_id);
    server
        .authenticate_and_authorize(
            &headers,
            AuthzAction::ForkCollection,
            AuthzResource {
                tenant: Some(tenant.clone()),
                database: Some(database.clone()),
                collection: Some(collection_id.clone()),
            },
        )
        .await?;
    let database_name = DatabaseName::new(&database).ok_or_else(|| {
        ValidationError::InvalidArgument("database name must be at least 3 characters".to_string())
    })?;
    reject_topology_database_operation(&database_name, "forking")?;
    let _guard = server.scorecard_request(&[
        "op:fork_collection",
        format!("tenant:{}", tenant).as_str(),
        format!("collection:{}", collection_id).as_str(),
    ])?;

    let api_token = headers
        .get("x-chroma-token")
        .map(|val| val.to_str().unwrap_or_default())
        .map(|val| val.to_string());
    let collection_id =
        CollectionUuid::from_str(&collection_id).map_err(|_| ValidationError::CollectionId)?;
    let mut quota_payload = QuotaPayload::new(Action::ForkCollection, tenant.clone(), api_token);
    quota_payload = quota_payload.with_collection_uuid(collection_id);
    quota_payload = quota_payload.with_collection_name(&payload.new_name);
    let _ = server.quota_enforcer.enforce(&quota_payload).await?;

    // Create a metering context
    let metering_context_container =
        chroma_metering::create::<CollectionForkContext>(CollectionForkContext::new(
            tenant.clone(),
            database.clone(),
            collection_id.0.to_string(),
            server.config.region.clone(),
        ));

    let request = chroma_types::ForkCollectionRequest::try_new(
        tenant,
        database,
        collection_id,
        payload.new_name,
    )?;

    Ok(Json(
        server
            .frontend
            .fork_collection(request)
            .meter(metering_context_container)
            .await?,
    ))
}

/// Get fork count
/// Returns the number of forks for a collection.
#[utoipa::path(
    get,
    path = "/api/v2/tenants/{tenant}/databases/{database}/collections/{collection_id}/fork_count",
    summary = "Get fork count",
    description = "Returns the number of forks for a collection.",
    tag = "Collection",
    security(
        ("ApiKeyAuth" = [])
    ),
    responses(
        (status = 200, description = "Fork count retrieved successfully", body = ForkCountResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 404, description = "Collection not found", body = ErrorResponse),
        (status = 500, description = "Server error", body = ErrorResponse)
    ),
    params(
        ("tenant" = String, Path, description = "Tenant UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254"),
        ("database" = String, Path, description = "Database name"),
        ("collection_id" = String, Path, description = "Collection UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254")
    ),
    extensions(
        ("x-codeSamples" = json!([
            {
                "lang": "typescript",
                "label": "Get fork count",
                "source": "const count = await collection.forkCount();"
            },
            {
                "lang": "python",
                "label": "Get fork count",
                "source": "count = collection.fork_count()"
            }
        ]))
    )
)]
async fn fork_count(
    headers: HeaderMap,
    Path((tenant, database, collection_id)): Path<(String, String, String)>,
    State(mut server): State<FrontendServer>,
) -> Result<Json<ForkCountResponse>, ServerError> {
    server.metrics.fork_count.add(1, &[]);
    tracing::info!(name: "fork_count", tenant_name = %tenant, database_name = %database, collection_id = %collection_id);
    let database_name = DatabaseName::new(&database).ok_or_else(|| {
        ValidationError::InvalidArgument("database name must be at least 3 characters".to_string())
    })?;
    let collection_uuid =
        CollectionUuid::from_str(&collection_id).map_err(|_| ValidationError::CollectionId)?;
    server
        .authenticate_and_authorize_collection(
            &headers,
            AuthzAction::CountForks,
            AuthzResource {
                tenant: Some(tenant.clone()),
                database: Some(database.clone()),
                collection: Some(collection_id.clone()),
            },
            database_name,
            collection_uuid,
        )
        .await?;
    let _guard = server.scorecard_request(&[
        "op:fork_count",
        format!("tenant:{}", tenant).as_str(),
        format!("collection:{}", collection_id).as_str(),
    ])?;

    let count = server.frontend.fork_count(collection_uuid).await?;

    Ok(Json(ForkCountResponse { count }))
}

/// Add records
/// Adds records to a collection.
#[utoipa::path(
    post,
    path = "/api/v2/tenants/{tenant}/databases/{database}/collections/{collection_id}/add",
    summary = "Add records",
    description = "Adds records to a collection.",
    tag = "Record",
    security(
        ("ApiKeyAuth" = [])
    ),
    request_body = AddCollectionRecordsPayload,
    responses(
        (status = 201, description = "Collection added successfully", body = AddCollectionRecordsResponse),
        (status = 400, description = "Invalid data for collection addition")
    ),
    params(
        ("tenant" = String, Path, description = "Tenant UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254"),
        ("database" = String, Path, description = "Database name"),
        ("collection_id" = String, Path, description = "Collection UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254")
    ),
    extensions(
        ("x-codeSamples" = json!([
            {
                "lang": "typescript",
                "label": "Add records",
                "source": "await collection.add({ ids: ['id1', 'id2'], embeddings: [[0.1, 0.2], [0.3, 0.4]], documents: ['doc1', 'doc2'] });"
            },
            {
                "lang": "python",
                "label": "Add records",
                "source": "collection.add(ids=['id1', 'id2'], embeddings=[[0.1, 0.2], [0.3, 0.4]], documents=['doc1', 'doc2'])"
            },
            {
                "lang": "rust",
                "label": "Add records",
                "source": "collection.add(\n    vec![\"id1\".to_string(), \"id2\".to_string()],\n    vec![vec![0.1, 0.2], vec![0.3, 0.4]],\n    Some(vec![Some(\"doc1\".to_string()), Some(\"doc2\".to_string())]),\n    None,\n    None\n).await?;"
            }
        ]))
    )
)]
// NOTE(hammadb) collection_[add, upsert, update] can have large payloads, so we trace
// the individual method since the overall handler span includes buffering
// the body.
#[tracing::instrument(name = "collection_add", skip_all)]
async fn collection_add(
    headers: HeaderMap,
    Path((tenant, database, collection_id)): Path<(String, String, String)>,
    State(mut server): State<FrontendServer>,
    TracedJson(payload): TracedJson<AddCollectionRecordsPayload>,
) -> Result<(StatusCode, Json<AddCollectionRecordsResponse>), ServerError> {
    server.metrics.collection_add.add(1, &[]);
    server
        .authenticate_and_authorize_collection(
            &headers,
            AuthzAction::Add,
            AuthzResource {
                tenant: Some(tenant.clone()),
                database: Some(database.clone()),
                collection: Some(collection_id.clone()),
            },
            DatabaseName::new(&database).ok_or_else(|| {
                ValidationError::InvalidArgument(
                    "database name must be at least 3 characters".to_string(),
                )
            })?,
            CollectionUuid::from_str(&collection_id).map_err(|_| ValidationError::CollectionId)?,
        )
        .await?;
    let collection_id =
        CollectionUuid(Uuid::parse_str(&collection_id).map_err(|_| ValidationError::CollectionId)?);
    let _guard = server.scorecard_request(&[
        "op:write",
        format!("tenant:{}", tenant).as_str(),
        format!("collection:{}", collection_id).as_str(),
    ])?;
    let api_token = headers
        .get("x-chroma-token")
        .map(|val| val.to_str().unwrap_or_default())
        .map(|val| val.to_string());

    let database_name = DatabaseName::new(&database).ok_or_else(|| {
        ValidationError::InvalidArgument("database name must be at least 3 characters".to_string())
    })?;
    // The schema only for an enforcer that reads it: a collection without a dimension, before its first write, is
    // not cached, so this read goes to the catalog.
    let collection = if server.quota_enforcer.uses_schema() {
        Some(
            server
                .frontend
                .get_cached_collection_for_tenant(database_name, collection_id, &tenant)
                .await?,
        )
    } else {
        None
    };

    let mut quota_payload = QuotaPayload::new(Action::Add, tenant.clone(), api_token);
    quota_payload = quota_payload.with_ids(&payload.ids);

    let payload_embeddings: Vec<Vec<f32>> = decode_embeddings(payload.embeddings)?;
    quota_payload = quota_payload.with_add_embeddings(&payload_embeddings);
    if let Some(metadatas) = &payload.metadatas {
        quota_payload = quota_payload.with_metadatas(metadatas);
    }
    if let Some(documents) = &payload.documents {
        quota_payload = quota_payload.with_documents(documents);
    }
    if let Some(uris) = &payload.uris {
        quota_payload = quota_payload.with_uris(uris);
    }
    quota_payload = quota_payload.with_collection_uuid(collection_id);
    if let Some(schema) = collection
        .as_ref()
        .and_then(|collection| collection.schema.as_ref())
    {
        quota_payload = quota_payload.with_schema(schema);
    }
    let _ = server.quota_enforcer.enforce(&quota_payload).await?;

    // Create a metering context
    let metering_context_container =
        chroma_metering::create::<CollectionWriteContext>(CollectionWriteContext::new(
            tenant.clone(),
            database.clone(),
            collection_id.0.to_string(),
            WriteAction::Add,
            server.config.region.clone(),
        ));

    metering_context_container.enter();

    chroma_metering::with_current(|context| {
        context.start_request(Instant::now());
    });

    tracing::info!(name: "collection_add", tenant_name = %tenant, database_name = %database, collection_id = %collection_id, num_ids = %payload.ids.len());
    let request = chroma_types::AddCollectionRecordsRequest::try_new(
        tenant,
        database,
        collection_id,
        payload.ids,
        payload_embeddings,
        payload.documents,
        payload.uris,
        payload.metadatas,
    )?;

    let res = server
        .frontend
        .add(request)
        .meter(metering_context_container)
        .await?;

    Ok((StatusCode::CREATED, Json(res)))
}

/// Update records
/// Updates records in a collection by ID.
#[utoipa::path(
    post,
    path = "/api/v2/tenants/{tenant}/databases/{database}/collections/{collection_id}/update",
    summary = "Update records",
    description = "Updates records in a collection by ID.",
    tag = "Record",
    security(
        ("ApiKeyAuth" = [])
    ),
    request_body = UpdateCollectionRecordsPayload,
    responses(
        (status = 200, description = "Collection updated successfully", body = UpdateCollectionRecordsResponse),
        (status = 404, description = "Collection not found")
    ),
    params(
        ("tenant" = String, Path, description = "Tenant UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254"),
        ("database" = String, Path, description = "Database name"),
        ("collection_id" = String, Path, description = "Collection UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254")
    ),
    extensions(
        ("x-codeSamples" = json!([
            {
                "lang": "typescript",
                "label": "Update records",
                "source": "await collection.update({ ids: ['id1'], documents: ['updated doc'], metadatas: [{ key: 'value' }] });"
            },
            {
                "lang": "python",
                "label": "Update records",
                "source": "collection.update(ids=['id1'], documents=['updated doc'], metadatas=[{'key': 'value'}])"
            },
            {
                "lang": "rust",
                "label": "Update records",
                "source": "use chroma_types::UpdateMetadata;\nlet mut metadata = UpdateMetadata::new();\nmetadata.insert(\"key\".to_string(), chroma_types::UpdateMetadataValue::Str(\"value\".to_string()));\ncollection.update(\n    vec![\"id1\".to_string()],\n    None,\n    Some(vec![Some(\"updated doc\".to_string())]),\n    None,\n    Some(vec![Some(metadata)])\n).await?;"
            }
        ]))
    )
)]
// NOTE(hammadb) collection_[add, upsert, update] can have large payloads, so we trace
// the individual method since the overall handler span includes buffering
// the body.
#[tracing::instrument(name = "collection_update", skip_all)]
async fn collection_update(
    headers: HeaderMap,
    Path((tenant, database, collection_id)): Path<(String, String, String)>,
    State(mut server): State<FrontendServer>,
    TracedJson(payload): TracedJson<UpdateCollectionRecordsPayload>,
) -> Result<Json<UpdateCollectionRecordsResponse>, ServerError> {
    server.metrics.collection_update.add(1, &[]);
    server
        .authenticate_and_authorize_collection(
            &headers,
            AuthzAction::Update,
            AuthzResource {
                tenant: Some(tenant.clone()),
                database: Some(database.clone()),
                collection: Some(collection_id.clone()),
            },
            DatabaseName::new(&database).ok_or_else(|| {
                ValidationError::InvalidArgument(
                    "database name must be at least 3 characters".to_string(),
                )
            })?,
            CollectionUuid::from_str(&collection_id).map_err(|_| ValidationError::CollectionId)?,
        )
        .await?;
    let collection_id =
        CollectionUuid(Uuid::parse_str(&collection_id).map_err(|_| ValidationError::CollectionId)?);
    let _guard = server.scorecard_request(&[
        "op:write",
        format!("tenant:{}", tenant).as_str(),
        format!("collection:{}", collection_id).as_str(),
    ])?;
    let api_token = headers
        .get("x-chroma-token")
        .map(|val| val.to_str().unwrap_or_default())
        .map(|val| val.to_string());

    let database_name = DatabaseName::new(&database).ok_or_else(|| {
        ValidationError::InvalidArgument("database name must be at least 3 characters".to_string())
    })?;
    // The schema only for an enforcer that reads it: a collection without a dimension, before its first write, is
    // not cached, so this read goes to the catalog.
    let collection = if server.quota_enforcer.uses_schema() {
        Some(
            server
                .frontend
                .get_cached_collection_for_tenant(database_name, collection_id, &tenant)
                .await?,
        )
    } else {
        None
    };

    let mut quota_payload = QuotaPayload::new(Action::Update, tenant.clone(), api_token);
    quota_payload = quota_payload.with_ids(&payload.ids);
    let payload_embeddings: Option<Vec<Option<Vec<f32>>>> =
        maybe_decode_update_embeddings(payload.embeddings)?;
    if let Some(embeddings) = &payload_embeddings {
        quota_payload = quota_payload.with_update_embeddings(embeddings);
    }
    if let Some(metadatas) = &payload.metadatas {
        quota_payload = quota_payload.with_update_metadatas(metadatas);
    }
    if let Some(documents) = &payload.documents {
        quota_payload = quota_payload.with_documents(documents);
    }
    if let Some(uris) = &payload.uris {
        quota_payload = quota_payload.with_uris(uris);
    }
    if let Some(schema) = collection
        .as_ref()
        .and_then(|collection| collection.schema.as_ref())
    {
        quota_payload = quota_payload.with_schema(schema);
    }
    let _ = server.quota_enforcer.enforce(&quota_payload).await?;

    // Create a metering context
    let metering_context_container =
        chroma_metering::create::<CollectionWriteContext>(CollectionWriteContext::new(
            tenant.clone(),
            database.clone(),
            collection_id.0.to_string(),
            WriteAction::Update,
            server.config.region.clone(),
        ));

    metering_context_container.enter();

    chroma_metering::with_current(|context| {
        context.start_request(Instant::now());
    });

    tracing::info!(name: "collection_update", tenant_name = %tenant, database_name = %database, collection_id = %collection_id, num_ids = %payload.ids.len());
    let request = chroma_types::UpdateCollectionRecordsRequest::try_new(
        tenant,
        database,
        collection_id,
        payload.ids,
        payload_embeddings,
        payload.documents,
        payload.uris,
        payload.metadatas,
    )?;

    Ok(Json(
        server
            .frontend
            .update(request)
            .meter(metering_context_container)
            .await?,
    ))
}

/// Upsert records
/// Upserts records in a collection (create if not exists, otherwise update).
#[utoipa::path(
    post,
    path = "/api/v2/tenants/{tenant}/databases/{database}/collections/{collection_id}/upsert",
    summary = "Upsert records",
    description = "Upserts records in a collection (create if not exists, otherwise update).",
    tag = "Record",
    security(
        ("ApiKeyAuth" = [])
    ),
    request_body = UpsertCollectionRecordsPayload,
    responses(
        (status = 200, description = "Records upserted successfully", body = UpsertCollectionRecordsResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 404, description = "Collection not found", body = ErrorResponse),
        (status = 500, description = "Server error", body = ErrorResponse),
    ),
    params(
        ("tenant" = String, Path, description = "Tenant UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254"),
        ("database" = String, Path, description = "Database name"),
        ("collection_id" = String, Path, description = "Collection UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254"),
    ),
    extensions(
        ("x-codeSamples" = json!([
            {
                "lang": "typescript",
                "label": "Upsert records",
                "source": "await collection.upsert({ ids: ['id1', 'id2'], embeddings: [[0.1, 0.2], [0.3, 0.4]], documents: ['doc1', 'doc2'] });"
            },
            {
                "lang": "python",
                "label": "Upsert records",
                "source": "collection.upsert(ids=['id1', 'id2'], embeddings=[[0.1, 0.2], [0.3, 0.4]], documents=['doc1', 'doc2'])"
            },
            {
                "lang": "rust",
                "label": "Upsert records",
                "source": "collection.upsert(\n    vec![\"id1\".to_string(), \"id2\".to_string()],\n    vec![vec![0.1, 0.2], vec![0.3, 0.4]],\n    Some(vec![Some(\"doc1\".to_string()), Some(\"doc2\".to_string())]),\n    None,\n    None\n).await?;"
            }
        ]))
    )
)]
// NOTE(hammadb) collection_[add, upsert, update] can have large payloads, so we trace
// the individual method since the overall handler span includes buffering
// the body.
#[tracing::instrument(name = "collection_upsert", skip_all)]
async fn collection_upsert(
    headers: HeaderMap,
    Path((tenant, database, collection_id)): Path<(String, String, String)>,
    State(mut server): State<FrontendServer>,
    TracedJson(payload): TracedJson<UpsertCollectionRecordsPayload>,
) -> Result<Json<UpsertCollectionRecordsResponse>, ServerError> {
    server.metrics.collection_upsert.add(1, &[]);
    server
        .authenticate_and_authorize_collection(
            &headers,
            AuthzAction::Upsert,
            AuthzResource {
                tenant: Some(tenant.clone()),
                database: Some(database.clone()),
                collection: Some(collection_id.clone()),
            },
            DatabaseName::new(&database).ok_or_else(|| {
                ValidationError::InvalidArgument(
                    "database name must be at least 3 characters".to_string(),
                )
            })?,
            CollectionUuid::from_str(&collection_id).map_err(|_| ValidationError::CollectionId)?,
        )
        .await?;
    let collection_id =
        CollectionUuid(Uuid::parse_str(&collection_id).map_err(|_| ValidationError::CollectionId)?);
    let _guard = server.scorecard_request(&[
        "op:write",
        format!("tenant:{}", tenant).as_str(),
        format!("collection:{}", collection_id).as_str(),
    ])?;
    let api_token = headers
        .get("x-chroma-token")
        .map(|val| val.to_str().unwrap_or_default())
        .map(|val| val.to_string());

    let database_name = DatabaseName::new(&database).ok_or_else(|| {
        ValidationError::InvalidArgument("database name must be at least 3 characters".to_string())
    })?;
    // The schema only for an enforcer that reads it: a collection without a dimension, before its first write, is
    // not cached, so this read goes to the catalog.
    let collection = if server.quota_enforcer.uses_schema() {
        Some(
            server
                .frontend
                .get_cached_collection_for_tenant(database_name, collection_id, &tenant)
                .await?,
        )
    } else {
        None
    };

    let mut quota_payload = QuotaPayload::new(Action::Upsert, tenant.clone(), api_token);
    quota_payload = quota_payload.with_ids(&payload.ids);
    let payload_embeddings: Vec<Vec<f32>> = decode_embeddings(payload.embeddings)?;
    quota_payload = quota_payload.with_add_embeddings(&payload_embeddings);
    if let Some(metadatas) = &payload.metadatas {
        quota_payload = quota_payload.with_update_metadatas(metadatas);
    }
    if let Some(documents) = &payload.documents {
        quota_payload = quota_payload.with_documents(documents);
    }
    if let Some(uris) = &payload.uris {
        quota_payload = quota_payload.with_uris(uris);
    }
    quota_payload = quota_payload.with_collection_uuid(collection_id);
    if let Some(schema) = collection
        .as_ref()
        .and_then(|collection| collection.schema.as_ref())
    {
        quota_payload = quota_payload.with_schema(schema);
    }
    let _ = server.quota_enforcer.enforce(&quota_payload).await?;

    // Create a metering context
    let metering_context_container =
        chroma_metering::create::<CollectionWriteContext>(CollectionWriteContext::new(
            tenant.clone(),
            database.clone(),
            collection_id.0.to_string(),
            WriteAction::Upsert,
            server.config.region.clone(),
        ));

    metering_context_container.enter();

    chroma_metering::with_current(|context| {
        context.start_request(Instant::now());
    });

    tracing::info!(name: "collection_upsert", tenant_name = %tenant, database_name = %database, collection_id = %collection_id, num_ids = %payload.ids.len());
    let request = chroma_types::UpsertCollectionRecordsRequest::try_new(
        tenant,
        database,
        collection_id,
        payload.ids,
        payload_embeddings,
        payload.documents,
        payload.uris,
        payload.metadatas,
    )?;

    Ok(Json(
        server
            .frontend
            .upsert(request)
            .meter(metering_context_container)
            .await?,
    ))
}

/// Delete records
/// Deletes records in a collection. Can filter by IDs or metadata.
#[utoipa::path(
    post,
    path = "/api/v2/tenants/{tenant}/databases/{database}/collections/{collection_id}/delete",
    summary = "Delete records",
    description = "Deletes records in a collection. Can filter by IDs or metadata.",
    tag = "Record",
    security(
        ("ApiKeyAuth" = [])
    ),
    request_body = DeleteCollectionRecordsPayload,
    responses(
        (status = 200, description = "Records deleted successfully", body = DeleteCollectionRecordsResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 404, description = "Collection not found", body = ErrorResponse),
        (status = 500, description = "Server error", body = ErrorResponse),
    ),
    params(
        ("tenant" = String, Path, description = "Tenant UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254"),
        ("database" = String, Path, description = "Database name"),
        ("collection_id" = String, Path, description = "Collection UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254"),
    ),
    extensions(
        ("x-codeSamples" = json!([
            {
                "lang": "typescript",
                "label": "Delete records by IDs",
                "source": "await collection.delete({ ids: ['id1', 'id2'] });"
            },
            {
                "lang": "typescript",
                "label": "Delete records by metadata filter",
                "source": "await collection.delete({ where: { category: 'old' } });"
            },
            {
                "lang": "python",
                "label": "Delete records by IDs",
                "source": "collection.delete(ids=['id1', 'id2'])"
            },
            {
                "lang": "python",
                "label": "Delete records by metadata filter",
                "source": "collection.delete(where={'category': 'old'})"
            },
            {
                "lang": "rust",
                "label": "Delete records by IDs",
                "source": "collection.delete(Some(vec![\"id1\".to_string(), \"id2\".to_string()]), None).await?;"
            },
            {
                "lang": "rust",
                "label": "Delete records by metadata filter",
                "source": "use chroma_types::{Where, MetadataExpression, MetadataComparison, MetadataValue, PrimitiveOperator};\nlet where_clause = Where::Metadata(MetadataExpression {\n    key: \"category\".to_string(),\n    comparison: MetadataComparison::Primitive(PrimitiveOperator::Equal, MetadataValue::Str(\"old\".to_string())),\n});\ncollection.delete(None, Some(where_clause)).await?;"
            }
        ]))
    )
)]
async fn collection_delete(
    headers: HeaderMap,
    Path((tenant, database, collection_id)): Path<(String, String, String)>,
    State(mut server): State<FrontendServer>,
    Json(payload): Json<DeleteCollectionRecordsPayload>,
) -> Result<Json<DeleteCollectionRecordsResponse>, ServerError> {
    server.metrics.collection_delete.add(1, &[]);
    let requester_identity = server
        .authenticate_and_authorize_collection(
            &headers,
            AuthzAction::Delete,
            AuthzResource {
                tenant: Some(tenant.clone()),
                database: Some(database.clone()),
                collection: Some(collection_id.clone()),
            },
            DatabaseName::new(&database).ok_or_else(|| {
                ValidationError::InvalidArgument(
                    "database name must be at least 3 characters".to_string(),
                )
            })?,
            CollectionUuid::from_str(&collection_id).map_err(|_| ValidationError::CollectionId)?,
        )
        .await?;
    let collection_id =
        CollectionUuid::from_str(&collection_id).map_err(|_| ValidationError::CollectionId)?;
    let _guard = server.scorecard_request(&[
        "op:write",
        format!("tenant:{}", tenant).as_str(),
        format!("collection:{}", collection_id).as_str(),
    ])?;
    let r#where = payload.where_fields.parse()?;
    let api_token = headers
        .get("x-chroma-token")
        .map(|val| val.to_str().unwrap_or_default())
        .map(|val| val.to_string());
    let mut quota_payload = QuotaPayload::new(Action::Delete, tenant.clone(), api_token);
    if let Some(ids) = &payload.ids {
        quota_payload = quota_payload.with_ids(ids);
    }
    if let Some(r#where) = &r#where {
        quota_payload = quota_payload.with_where(r#where);
    }
    let _ = server.quota_enforcer.enforce(&quota_payload).await?;

    // Create a metering context
    // NOTE(c-gamble): This is a read context because read happens first on delete, then write.
    let metering_context_container =
        chroma_metering::create::<CollectionReadContext>(CollectionReadContext::new(
            requester_identity.tenant.clone(),
            database.clone(),
            collection_id.0.to_string(),
            ReadAction::GetForDelete,
            server.config.region.clone(),
        ));

    tracing::info!(name: "collection_delete", tenant_name = %tenant, database_name = %database, collection_id = %collection_id, num_ids = %payload.ids.as_ref().map_or(0, |ids| ids.len()), has_where = r#where.is_some());
    let request = chroma_types::DeleteCollectionRecordsRequest::try_new(
        tenant,
        database,
        collection_id,
        payload.ids,
        r#where,
        payload.limit,
    )?;

    let response = Box::pin(
        server
            .frontend
            .delete(request, server.config.region.clone())
            .meter(metering_context_container),
    )
    .await?;

    Ok(Json(response))
}

#[derive(Deserialize, ToSchema, Debug)]
struct CountParams {
    #[serde(default)]
    read_level: ReadLevel,
}

/// Get number of records
/// Returns the number of records in a collection.
#[utoipa::path(
    get,
    path = "/api/v2/tenants/{tenant}/databases/{database}/collections/{collection_id}/count",
    summary = "Get number of records",
    description = "Returns the number of records in a collection.",
    tag = "Record",
    security(
        ("ApiKeyAuth" = [])
    ),
    responses(
        (status = 200, description = "Number of records in the collection", body = CountResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 404, description = "Collection not found", body = ErrorResponse),
        (status = 500, description = "Server error", body = ErrorResponse)
    ),
    params(
        ("tenant" = String, Path, description = "Tenant UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254"),
        ("database" = String, Path, description = "Database name"),
        ("collection_id" = String, Path, description = "Collection UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254"),
        ("read_level" = Option<ReadLevel>, Query, description = "Read level for consistency vs performance tradeoffs")
    ),
    extensions(
        ("x-codeSamples" = json!([
            {
                "lang": "typescript",
                "label": "Count records",
                "source": "const count = await collection.count();"
            },
            {
                "lang": "python",
                "label": "Count records",
                "source": "count = collection.count()"
            },
            {
                "lang": "rust",
                "label": "Count records",
                "source": "let count = collection.count().await?;"
            }
        ]))
    )
)]
async fn collection_count(
    headers: HeaderMap,
    Path((tenant, database, collection_id)): Path<(String, String, String)>,
    Query(CountParams { read_level }): Query<CountParams>,
    State(mut server): State<FrontendServer>,
) -> Result<Json<CountResponse>, ServerError> {
    server.metrics.collection_count.add(1, &[]);
    tracing::info!(
        name: "collection_count",
        tenant = tenant,
        database = database,
        collection_id = collection_id
    );
    let requester_identity = server
        .authenticate_and_authorize_collection(
            &headers,
            AuthzAction::Count,
            AuthzResource {
                tenant: Some(tenant.clone()),
                database: Some(database.clone()),
                collection: Some(collection_id.clone()),
            },
            DatabaseName::new(&database).ok_or_else(|| {
                ValidationError::InvalidArgument(
                    "database name must be at least 3 characters".to_string(),
                )
            })?,
            CollectionUuid::from_str(&collection_id).map_err(|_| ValidationError::CollectionId)?,
        )
        .await?;
    let _guard = server.scorecard_request(&[
        "op:read",
        format!("tenant:{}", tenant).as_str(),
        format!("collection:{}", collection_id).as_str(),
        format!("requester:{}", requester_identity.tenant).as_str(),
    ])?;

    // Create a metering context
    let metering_context_container = if requester_identity.tenant == tenant {
        chroma_metering::create::<CollectionReadContext>(CollectionReadContext::new(
            requester_identity.tenant.clone(),
            database.clone(),
            collection_id.clone(),
            ReadAction::Count,
            server.config.region.clone(),
        ))
    } else {
        chroma_metering::create::<ExternalCollectionReadContext>(
            ExternalCollectionReadContext::new(
                requester_identity.tenant.clone(),
                database.clone(),
                collection_id.clone(),
                ReadAction::Count,
                server.config.region.clone(),
            ),
        )
    };

    let request = CountRequest::try_new(
        tenant,
        database,
        CollectionUuid::from_str(&collection_id).map_err(|_| ValidationError::CollectionId)?,
        read_level,
    )?;

    Ok(Json(
        server
            .frontend
            .count(request)
            .meter(metering_context_container)
            .await?,
    ))
}

/// Get indexing status
/// Returns the indexing status of a collection.
#[utoipa::path(
    get,
    path = "/api/v2/tenants/{tenant}/databases/{database}/collections/{collection_id}/indexing_status",
    summary = "Get indexing status",
    description = "Returns the indexing status of a collection.",
    tag = "Record",
    security(
        ("ApiKeyAuth" = [])
    ),
    responses(
        (status = 200, description = "Index status retrieved successfully", body = IndexStatusResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 404, description = "Collection not found", body = ErrorResponse),
        (status = 500, description = "Server error", body = ErrorResponse)
    ),
    params(
        ("tenant" = String, Path, description = "Tenant UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254"),
        ("database" = String, Path, description = "Database name"),
        ("collection_id" = String, Path, description = "Collection UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254")
    ),
    extensions(
        ("x-codeSamples" = json!([
            {
                "lang": "typescript",
                "label": "Get indexing status",
                "source": "const status: IndexingStatus = await collection.getIndexingStatus();"
            },
            {
                "lang": "python",
                "label": "Get indexing status",
                "source": "status = collection.get_indexing_status()"
            },
            {
                "lang": "rust",
                "label": "Get indexing status",
                "source": "let status = collection.get_indexing_status().await?;"
            }
        ]))
    )
)]
async fn indexing_status(
    headers: HeaderMap,
    Path((tenant, database, collection_id)): Path<(String, String, String)>,
    State(mut server): State<FrontendServer>,
) -> Result<Json<IndexStatusResponse>, ServerError> {
    server.metrics.collection_index_status.add(1, &[]);
    tracing::info!(
        name: "index_status",
        tenant = tenant,
        database = database,
        collection_id = collection_id
    );

    let _guard = server.scorecard_request(&[
        "op:indexing_status",
        format!("tenant:{}", tenant).as_str(),
        format!("collection:{}", collection_id).as_str(),
    ])?;

    server
        .authenticate_and_authorize_collection(
            &headers,
            AuthzAction::Count,
            AuthzResource {
                tenant: Some(tenant.clone()),
                database: Some(database.clone()),
                collection: Some(collection_id.clone()),
            },
            DatabaseName::new(&database).ok_or_else(|| {
                ValidationError::InvalidArgument(
                    "database name must be at least 3 characters".to_string(),
                )
            })?,
            CollectionUuid::from_str(&collection_id).map_err(|_| ValidationError::CollectionId)?,
        )
        .await?;

    let metering_context_container =
        chroma_metering::create::<CollectionReadContext>(CollectionReadContext::new(
            tenant.clone(),
            database.clone(),
            collection_id.clone(),
            ReadAction::Query,
            server.config.region.clone(),
        ));

    metering_context_container.enter();

    chroma_metering::with_current(|context| {
        context.start_request(Instant::now());
    });

    let collection_id =
        CollectionUuid::from_str(&collection_id).map_err(|_| ValidationError::CollectionId)?;
    let database_name = DatabaseName::new(database).ok_or_else(|| {
        ValidationError::InvalidArgument("database name must be at least 3 characters".to_string())
    })?;

    Ok(Json(
        server
            .frontend
            .indexing_status(tenant, database_name, collection_id)
            .meter(metering_context_container)
            .await?,
    ))
}

/// Get records
/// Returns records from a collection by ID or metadata filter.
#[utoipa::path(
    post,
    path = "/api/v2/tenants/{tenant}/databases/{database}/collections/{collection_id}/get",
    summary = "Get records",
    description = "Returns records from a collection by ID or metadata filter.",
    tag = "Record",
    security(
        ("ApiKeyAuth" = [])
    ),
    request_body = GetRequestPayload,
    responses(
        (status = 200, description = "Records retrieved from the collection", body = GetResponse,
            example = json!({
                "ids": ["record1", "record2"],
                "embeddings": [[0.1, 0.2, 0.3], [0.4, 0.5, 0.6]],
                "documents": ["Document 1", "Document 2"],
                "uris": null,
                "metadatas": [{"key": "value"}, {"key2": "value2"}],
                "include": ["documents", "metadatas", "embeddings"]
            })
        ),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 404, description = "Collection not found", body = ErrorResponse),
        (status = 500, description = "Server error", body = ErrorResponse)
    ),
    params(
        ("tenant" = String, Path, description = "Tenant UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254"),
        ("database" = String, Path, description = "Database name"),
        ("collection_id" = String, Path, description = "Collection UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254")
    ),
    extensions(
        ("x-codeSamples" = json!([
            {
                "lang": "typescript",
                "label": "Get records by IDs",
                "source": "const results = await collection.get({ ids: ['id1', 'id2'] });"
            },
            {
                "lang": "typescript",
                "label": "Get records by metadata filter",
                "source": "const results = await collection.get({ where: { category: 'science' }, limit: 10 });"
            },
            {
                "lang": "python",
                "label": "Get records by IDs",
                "source": "results = collection.get(ids=['id1', 'id2'])"
            },
            {
                "lang": "python",
                "label": "Get records by metadata filter",
                "source": "results = collection.get(where={'category': 'science'}, limit=10)"
            },
            {
                "lang": "rust",
                "label": "Get records by IDs",
                "source": "use chroma_types::IncludeList;\nlet response = collection.get(\n    Some(vec![\"id1\".to_string(), \"id2\".to_string()]),\n    None,\n    None,\n    None,\n    Some(IncludeList::default_get())\n).await?;"
            },
            {
                "lang": "rust",
                "label": "Get records by metadata filter",
                "source": "use chroma_types::{Where, MetadataExpression, MetadataComparison, MetadataValue, PrimitiveOperator, IncludeList};\nlet where_clause = Where::Metadata(MetadataExpression {\n    key: \"category\".to_string(),\n    comparison: MetadataComparison::Primitive(PrimitiveOperator::Equal, MetadataValue::Str(\"science\".to_string())),\n});\nlet response = collection.get(None, Some(where_clause), Some(10), None, None).await?;"
            }
        ]))
    )
)]
async fn collection_get(
    headers: HeaderMap,
    Path((tenant, database, collection_id)): Path<(String, String, String)>,
    State(mut server): State<FrontendServer>,
    Json(payload): Json<GetRequestPayload>,
) -> Result<Json<GetResponse>, ServerError> {
    server.metrics.collection_get.add(1, &[]);
    let requester_identity = server
        .authenticate_and_authorize_collection(
            &headers,
            AuthzAction::Get,
            AuthzResource {
                tenant: Some(tenant.clone()),
                database: Some(database.clone()),
                collection: Some(collection_id.clone()),
            },
            DatabaseName::new(&database).ok_or_else(|| {
                ValidationError::InvalidArgument(
                    "database name must be at least 3 characters".to_string(),
                )
            })?,
            CollectionUuid::from_str(&collection_id).map_err(|_| ValidationError::CollectionId)?,
        )
        .await?;
    let collection_id =
        CollectionUuid::from_str(&collection_id).map_err(|_| ValidationError::CollectionId)?;
    let _guard = server.scorecard_request(&[
        "op:read",
        format!("tenant:{}", tenant).as_str(),
        format!("collection:{}", collection_id).as_str(),
        format!("requester:{}", requester_identity.tenant).as_str(),
    ])?;
    let parsed_where = payload.where_fields.parse()?;
    let api_token = headers
        .get("x-chroma-token")
        .map(|val| val.to_str().unwrap_or_default())
        .map(|val| val.to_string());
    let mut quota_payload = QuotaPayload::new(Action::Get, tenant.clone(), api_token);
    if let Some(ids) = &payload.ids {
        quota_payload = quota_payload.with_ids(ids);
    }
    if let Some(r#where) = &parsed_where {
        quota_payload = quota_payload.with_where(r#where);
    }
    if let Some(provided_limit) = payload.limit {
        quota_payload = quota_payload.with_limit(provided_limit);
    }

    let quota_overrides = server.quota_enforcer.enforce(&quota_payload).await?;

    let validated_limit = match quota_overrides {
        Some(overrides) => Some(overrides.limit),
        None => payload.limit,
    };

    // Create a metering context
    let metering_context_container = if requester_identity.tenant == tenant {
        chroma_metering::create::<CollectionReadContext>(CollectionReadContext::new(
            requester_identity.tenant.clone(),
            database.clone(),
            collection_id.0.to_string(),
            ReadAction::Get,
            server.config.region.clone(),
        ))
    } else {
        chroma_metering::create::<ExternalCollectionReadContext>(
            ExternalCollectionReadContext::new(
                requester_identity.tenant.clone(),
                database.clone(),
                collection_id.0.to_string(),
                ReadAction::Get,
                server.config.region.clone(),
            ),
        )
    };

    metering_context_container.enter();

    chroma_metering::with_current(|context| {
        context.start_request(Instant::now());
    });

    tracing::info!(
        name: "collection_get",
        num_ids = payload.ids.as_ref().map_or(0, |ids| ids.len()),
        include = ?payload.include,
        has_where = parsed_where.is_some(),
    );

    let request = GetRequest::try_new(
        tenant,
        database,
        collection_id,
        payload.ids,
        parsed_where,
        // TODO: Limit shouldn't be optional here
        validated_limit,
        payload.offset.unwrap_or(0),
        payload.include,
    )?;
    let res = Box::pin(
        server
            .frontend
            .get(request)
            .meter(metering_context_container),
    )
    .await?;
    Ok(Json(res))
}

fn parse_collection_scope(
    database: &str,
    collection_id: &str,
) -> Result<(DatabaseName, CollectionUuid), ServerError> {
    let database_name = DatabaseName::new(database).ok_or_else(|| {
        ValidationError::InvalidArgument("database name must be at least 3 characters".to_string())
    })?;
    let collection_id =
        CollectionUuid::from_str(collection_id).map_err(|_| ValidationError::CollectionId)?;
    Ok((database_name, collection_id))
}

fn conditional_operation_authz_action(
    operation: &ConditionalTransactionOperationPayload,
) -> AuthzAction {
    match operation {
        ConditionalTransactionOperationPayload::Add(_) => AuthzAction::Add,
        ConditionalTransactionOperationPayload::Update(_) => AuthzAction::Update,
        ConditionalTransactionOperationPayload::Upsert(_) => AuthzAction::Upsert,
        ConditionalTransactionOperationPayload::Delete(_) => AuthzAction::Delete,
    }
}

fn conditional_operation_to_buffered_write(
    tenant: &str,
    database: &str,
    collection_id: CollectionUuid,
    operation: ConditionalTransactionOperationPayload,
) -> Result<ConditionalBufferedWrite, ServerError> {
    match operation {
        ConditionalTransactionOperationPayload::Add(payload) => {
            let embeddings =
                decode_embeddings(payload.embeddings).map_err(ValidationError::from)?;
            let request = chroma_types::AddCollectionRecordsRequest::try_new(
                tenant.to_string(),
                database.to_string(),
                collection_id,
                payload.ids,
                embeddings,
                payload.documents,
                payload.uris,
                payload.metadatas,
            )?;
            Ok(ConditionalBufferedWrite::Add(request))
        }
        ConditionalTransactionOperationPayload::Update(payload) => {
            let embeddings = maybe_decode_update_embeddings(payload.embeddings)
                .map_err(ValidationError::from)?;
            let request = chroma_types::UpdateCollectionRecordsRequest::try_new(
                tenant.to_string(),
                database.to_string(),
                collection_id,
                payload.ids,
                embeddings,
                payload.documents,
                payload.uris,
                payload.metadatas,
            )?;
            Ok(ConditionalBufferedWrite::Update(request))
        }
        ConditionalTransactionOperationPayload::Upsert(payload) => {
            let embeddings =
                decode_embeddings(payload.embeddings).map_err(ValidationError::from)?;
            let request = chroma_types::UpsertCollectionRecordsRequest::try_new(
                tenant.to_string(),
                database.to_string(),
                collection_id,
                payload.ids,
                embeddings,
                payload.documents,
                payload.uris,
                payload.metadatas,
            )?;
            Ok(ConditionalBufferedWrite::Upsert(request))
        }
        ConditionalTransactionOperationPayload::Delete(payload) => {
            let r#where = payload.where_fields.parse()?;
            let request = chroma_types::DeleteCollectionRecordsRequest::try_new(
                tenant.to_string(),
                database.to_string(),
                collection_id,
                payload.ids,
                r#where,
                payload.limit,
            )?;
            Ok(ConditionalBufferedWrite::Delete(request))
        }
    }
}

async fn enforce_conditional_write_quota(
    server: &FrontendServer,
    tenant: &str,
    api_token: Option<String>,
    collection_id: CollectionUuid,
    schema: Option<&Schema>,
    write: &ConditionalBufferedWrite,
) -> Result<(), ServerError> {
    let mut quota_payload = match write {
        ConditionalBufferedWrite::Add(request) => {
            let mut payload = QuotaPayload::new(Action::Add, tenant.to_string(), api_token)
                .with_ids(&request.ids)
                .with_add_embeddings(&request.embeddings)
                .with_collection_uuid(collection_id);
            if let Some(metadatas) = &request.metadatas {
                payload = payload.with_metadatas(metadatas);
            }
            if let Some(documents) = &request.documents {
                payload = payload.with_documents(documents);
            }
            if let Some(uris) = &request.uris {
                payload = payload.with_uris(uris);
            }
            payload
        }
        ConditionalBufferedWrite::Update(request) => {
            let mut payload = QuotaPayload::new(Action::Update, tenant.to_string(), api_token)
                .with_ids(&request.ids)
                .with_collection_uuid(collection_id);
            if let Some(embeddings) = &request.embeddings {
                payload = payload.with_update_embeddings(embeddings);
            }
            if let Some(metadatas) = &request.metadatas {
                payload = payload.with_update_metadatas(metadatas);
            }
            if let Some(documents) = &request.documents {
                payload = payload.with_documents(documents);
            }
            if let Some(uris) = &request.uris {
                payload = payload.with_uris(uris);
            }
            payload
        }
        ConditionalBufferedWrite::Upsert(request) => {
            let mut payload = QuotaPayload::new(Action::Upsert, tenant.to_string(), api_token)
                .with_ids(&request.ids)
                .with_add_embeddings(&request.embeddings)
                .with_collection_uuid(collection_id);
            if let Some(metadatas) = &request.metadatas {
                payload = payload.with_update_metadatas(metadatas);
            }
            if let Some(documents) = &request.documents {
                payload = payload.with_documents(documents);
            }
            if let Some(uris) = &request.uris {
                payload = payload.with_uris(uris);
            }
            payload
        }
        ConditionalBufferedWrite::Delete(request) => {
            let mut payload = QuotaPayload::new(Action::Delete, tenant.to_string(), api_token)
                .with_collection_uuid(collection_id);
            if let Some(ids) = &request.ids {
                payload = payload.with_ids(ids);
            }
            if let Some(r#where) = &request.r#where {
                payload = payload.with_where(r#where);
            }
            if let Some(limit) = request.limit {
                payload = payload.with_limit(limit);
            }
            payload
        }
    };
    if let Some(schema) = schema {
        quota_payload = quota_payload.with_schema(schema);
    }
    let _ = server.quota_enforcer.enforce(&quota_payload).await?;
    Ok(())
}

/// Conditional get
/// Returns records from a collection and exposes the OCC read token used by the read.
#[utoipa::path(
    post,
    path = "/api/v2/tenants/{tenant}/databases/{database}/collections/{collection_id}/conditional/get",
    summary = "Conditional get",
    description = "Returns records from a collection and includes the OCC read token for conditional transactions.",
    tag = "Record",
    security(
        ("ApiKeyAuth" = [])
    ),
    request_body = ConditionalGetRequestPayload,
    responses(
        (status = 200, description = "Records retrieved from the collection", body = ConditionalGetResponse),
        (status = 400, description = "Invalid request", body = ErrorResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 404, description = "Collection not found", body = ErrorResponse),
        (status = 500, description = "Server error", body = ErrorResponse)
    ),
    params(
        ("tenant" = String, Path, description = "Tenant UUID"),
        ("database" = String, Path, description = "Database name"),
        ("collection_id" = String, Path, description = "Collection UUID")
    ),
    extensions(
        ("x-hidden" = json!(true))
    )
)]
async fn collection_conditional_get(
    headers: HeaderMap,
    Path((tenant, database, collection_id)): Path<(String, String, String)>,
    State(mut server): State<FrontendServer>,
    Json(payload): Json<ConditionalGetRequestPayload>,
) -> Result<Json<ConditionalGetResponse>, ServerError> {
    server.metrics.collection_conditional_get.add(1, &[]);
    server
        .frontend
        .ensure_conditional_transactions_supported_for_tenant(&tenant)?;
    let (database_name, collection_id) = parse_collection_scope(&database, &collection_id)?;
    let requester_identity = server
        .authenticate_and_authorize_collection(
            &headers,
            AuthzAction::Get,
            AuthzResource {
                tenant: Some(tenant.clone()),
                database: Some(database.clone()),
                collection: Some(collection_id.0.to_string()),
            },
            database_name,
            collection_id,
        )
        .await?;
    let _guard = server.scorecard_request(&[
        "op:read",
        "op:conditional_get",
        format!("tenant:{}", tenant).as_str(),
        format!("collection:{}", collection_id).as_str(),
        format!("requester:{}", requester_identity.tenant).as_str(),
    ])?;

    let read_token = payload.read_token;
    let get_payload = payload.into_get_payload();
    let parsed_where = get_payload.where_fields.parse()?;
    let api_token = headers
        .get("x-chroma-token")
        .map(|val| val.to_str().unwrap_or_default())
        .map(|val| val.to_string());
    let mut quota_payload = QuotaPayload::new(Action::Get, tenant.clone(), api_token);
    if let Some(ids) = &get_payload.ids {
        quota_payload = quota_payload.with_ids(ids);
    }
    if let Some(r#where) = &parsed_where {
        quota_payload = quota_payload.with_where(r#where);
    }
    if let Some(provided_limit) = get_payload.limit {
        quota_payload = quota_payload.with_limit(provided_limit);
    }
    let quota_overrides = server.quota_enforcer.enforce(&quota_payload).await?;
    let validated_limit = match quota_overrides {
        Some(overrides) => Some(overrides.limit),
        None => get_payload.limit,
    };

    let metering_context_container = if requester_identity.tenant == tenant {
        chroma_metering::create::<CollectionReadContext>(CollectionReadContext::new(
            requester_identity.tenant.clone(),
            database.clone(),
            collection_id.0.to_string(),
            ReadAction::Get,
            server.config.region.clone(),
        ))
    } else {
        chroma_metering::create::<ExternalCollectionReadContext>(
            ExternalCollectionReadContext::new(
                requester_identity.tenant.clone(),
                database.clone(),
                collection_id.0.to_string(),
                ReadAction::Get,
                server.config.region.clone(),
            ),
        )
    };
    metering_context_container.enter();
    chroma_metering::with_current(|context| {
        context.start_request(Instant::now());
    });

    let mut request = GetRequest::try_new(
        tenant,
        database,
        collection_id,
        get_payload.ids,
        parsed_where,
        validated_limit,
        get_payload.offset.unwrap_or(0),
        get_payload.include,
    )?;
    request = match read_token {
        Some(read_token) => request.with_occ_read_token(OccReadToken::try_new(read_token)?),
        None => request.with_occ_read_token_generation(),
    };
    let response = server
        .frontend
        .get(request)
        .meter(metering_context_container)
        .await?;
    let response_read_token = response
        .occ_read_token()
        .map(|token| token.log_upper_bound_offset())
        .or(read_token)
        .ok_or_else(|| {
            ValidationError::InvalidArgument(
                "conditional get response did not include a read token".to_string(),
            )
        })?;
    Ok(Json(ConditionalGetResponse::from_get_response(
        response,
        response_read_token,
    )))
}

/// Conditional commit
/// Commits buffered writes with the transaction's OCC read token and read set.
#[utoipa::path(
    post,
    path = "/api/v2/tenants/{tenant}/databases/{database}/collections/{collection_id}/conditional/commit",
    summary = "Conditional commit",
    description = "Commits buffered writes as one conditional append using the transaction's OCC read token and read set.",
    tag = "Record",
    security(
        ("ApiKeyAuth" = [])
    ),
    request_body = ConditionalCommitPayload,
    responses(
        (status = 200, description = "Conditional transaction committed", body = ConditionalCommitResult),
        (status = 400, description = "Invalid request", body = ErrorResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 404, description = "Collection not found", body = ErrorResponse),
        (status = 409, description = "Conditional write conflict", body = ErrorResponse),
        (status = 500, description = "Server error", body = ErrorResponse)
    ),
    params(
        ("tenant" = String, Path, description = "Tenant UUID"),
        ("database" = String, Path, description = "Database name"),
        ("collection_id" = String, Path, description = "Collection UUID")
    ),
    extensions(
        ("x-hidden" = json!(true))
    )
)]
async fn collection_conditional_commit(
    headers: HeaderMap,
    Path((tenant, database, collection_id)): Path<(String, String, String)>,
    State(mut server): State<FrontendServer>,
    Json(payload): Json<ConditionalCommitPayload>,
) -> Result<Json<ConditionalCommitResult>, ServerError> {
    server.metrics.collection_conditional_commit.add(1, &[]);
    server
        .frontend
        .ensure_conditional_commit_supported_for_tenant(&tenant)?;
    let (database_name, collection_id) = parse_collection_scope(&database, &collection_id)?;
    let mut authz_actions = BTreeSet::new();
    for operation in &payload.operations {
        authz_actions.insert(conditional_operation_authz_action(operation));
    }
    if authz_actions.is_empty() {
        authz_actions.insert(AuthzAction::Get);
    }
    for action in authz_actions {
        server
            .authenticate_and_authorize_collection(
                &headers,
                action,
                AuthzResource {
                    tenant: Some(tenant.clone()),
                    database: Some(database.clone()),
                    collection: Some(collection_id.0.to_string()),
                },
                database_name.clone(),
                collection_id,
            )
            .await?;
    }
    let _guard = server.scorecard_request(&[
        "op:write",
        "op:conditional_commit",
        format!("tenant:{}", tenant).as_str(),
        format!("collection:{}", collection_id).as_str(),
    ])?;

    let collection = server
        .frontend
        .get_cached_collection_for_tenant(database_name, collection_id, &tenant)
        .await?;
    let api_token = headers
        .get("x-chroma-token")
        .map(|val| val.to_str().unwrap_or_default())
        .map(|val| val.to_string());
    let observed_log_offset = payload
        .read_token
        .map(|read_token| -> Result<i64, ServerError> {
            let read_token = OccReadToken::try_new(read_token)?;
            i64::try_from(read_token.log_upper_bound_offset()).map_err(|_| {
                ValidationError::InvalidArgument(format!(
                    "conditional read token {} exceeds i64 range",
                    read_token.log_upper_bound_offset()
                ))
                .into()
            })
        })
        .transpose()?;
    if observed_log_offset.is_none() && !payload.read_ids.is_empty() {
        return Err(ValidationError::InvalidArgument(
            "conditional commit with read_ids requires read_token".to_string(),
        )
        .into());
    }
    let mut buffered_writes = Vec::with_capacity(payload.operations.len());

    for operation in payload.operations {
        let write =
            conditional_operation_to_buffered_write(&tenant, &database, collection_id, operation)?;
        enforce_conditional_write_quota(
            &server,
            &tenant,
            api_token.clone(),
            collection_id,
            collection.schema.as_ref(),
            &write,
        )
        .await?;
        buffered_writes.push(write);
    }

    if buffered_writes.is_empty() {
        return Ok(Json(ConditionalCommitResult {
            first_inserted_record_offset: None,
            record_count: 0,
        }));
    }

    let result = server
        .frontend
        .conditional_commit(
            ConditionalCommitRequest {
                buffered_writes,
                observed_log_offset,
                read_ids: payload.read_ids,
            },
            server.config.region.clone(),
        )
        .await?;
    Ok(Json(result))
}

/// Query collection
/// Queries a collection using dense vector search with metadata and full-text search filtering.
#[utoipa::path(
    post,
    path = "/api/v2/tenants/{tenant}/databases/{database}/collections/{collection_id}/query",
    summary = "Query collection",
    description = "Queries a collection using dense vector search with metadata and full-text search filtering.",
    tag = "Record",
    security(
        ("ApiKeyAuth" = [])
    ),
    request_body(
        content = QueryRequestPayload,
        description = "Query request payload",
        example = json!({
            "query_embeddings": [[0.1, 0.2, 0.3]],
            "n_results": 10,
            "include": ["documents", "metadatas", "distances"]
        })
    ),
    responses(
        (status = 200, description = "Records matching the query", body = QueryResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 404, description = "Collection not found", body = ErrorResponse),
        (status = 500, description = "Server error", body = ErrorResponse),
    ),
    params(
        ("tenant" = String, Path, description = "Tenant UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254"),
        ("database" = String, Path, description = "Database name"),
        ("collection_id" = String, Path, description = "Collection UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254"),
        ("limit" = Option<u32>, Query, description = "Limit for pagination", minimum = 1, example = 10),
        ("offset" = Option<u32>, Query, description = "Offset for pagination", minimum = 0, example = 0)
    ),
    extensions(
        ("x-codeSamples" = json!([
            {
                "lang": "typescript",
                "label": "Query with embeddings",
                "source": "const results = await collection.query({ queryEmbeddings: [[0.1, 0.2, 0.3]], nResults: 10 });"
            },
            {
                "lang": "typescript",
                "label": "Query with text",
                "source": "const results = await collection.query({ queryTexts: ['search text'], nResults: 10 });"
            },
            {
                "lang": "python",
                "label": "Query with embeddings",
                "source": "results = collection.query(query_embeddings=[[0.1, 0.2, 0.3]], n_results=10)"
            },
            {
                "lang": "python",
                "label": "Query with text",
                "source": "results = collection.query(query_texts=['search text'], n_results=10)"
            },
            {
                "lang": "rust",
                "label": "Query with embeddings",
                "source": "let results = collection.query(\n    vec![vec![0.1, 0.2, 0.3]],\n    Some(10),\n    None,\n    None,\n    None\n).await?;"
            },
            {
                "lang": "rust",
                "label": "Query with metadata filter",
                "source": "use chroma_types::{Where, MetadataExpression, MetadataComparison, MetadataValue, PrimitiveOperator};\nlet where_clause = Where::Metadata(MetadataExpression {\n    key: \"category\".to_string(),\n    comparison: MetadataComparison::Primitive(PrimitiveOperator::Equal, MetadataValue::Str(\"science\".to_string())),\n});\nlet results = collection.query(\n    vec![vec![0.1, 0.2, 0.3]],\n    Some(10),\n    Some(where_clause),\n    None,\n    None\n).await?;"
            }
        ]))
    )
)]

async fn collection_query(
    headers: HeaderMap,
    Path((tenant, database, collection_id)): Path<(String, String, String)>,
    State(mut server): State<FrontendServer>,
    TracedJson(payload): TracedJson<QueryRequestPayload>,
) -> Result<Json<QueryResponse>, ServerError> {
    server.metrics.collection_query.add(1, &[]);
    let requester_identity = server
        .authenticate_and_authorize_collection(
            &headers,
            AuthzAction::Query,
            AuthzResource {
                tenant: Some(tenant.clone()),
                database: Some(database.clone()),
                collection: Some(collection_id.clone()),
            },
            DatabaseName::new(&database).ok_or_else(|| {
                ValidationError::InvalidArgument(
                    "database name must be at least 3 characters".to_string(),
                )
            })?,
            CollectionUuid::from_str(&collection_id).map_err(|_| ValidationError::CollectionId)?,
        )
        .await?;
    let collection_id =
        CollectionUuid::from_str(&collection_id).map_err(|_| ValidationError::CollectionId)?;
    let _guard = server.scorecard_request(&[
        "op:read",
        format!("tenant:{}", tenant).as_str(),
        format!("collection:{}", collection_id).as_str(),
        format!("requester:{}", requester_identity.tenant).as_str(),
    ])?;
    let parsed_where = payload.where_fields.parse()?;
    let api_token = headers
        .get("x-chroma-token")
        .map(|val| val.to_str().unwrap_or_default())
        .map(|val| val.to_string());
    let mut quota_payload = QuotaPayload::new(Action::Query, tenant.clone(), api_token);
    if let Some(ids) = &payload.ids {
        quota_payload = quota_payload.with_ids(ids);
    }
    if let Some(r#where) = &parsed_where {
        quota_payload = quota_payload.with_where(r#where);
    }
    quota_payload = quota_payload.with_query_embeddings(&payload.query_embeddings);
    if let Some(n_results) = payload.n_results {
        quota_payload = quota_payload.with_n_results(n_results);
    }
    if let Some(ids) = &payload.ids {
        quota_payload = quota_payload.with_query_ids(ids);
    }
    let _ = server.quota_enforcer.enforce(&quota_payload).await?;

    // Create a metering context
    let metering_context_container = if requester_identity.tenant == tenant {
        chroma_metering::create::<CollectionReadContext>(CollectionReadContext::new(
            requester_identity.tenant.clone(),
            database.clone(),
            collection_id.0.to_string(),
            ReadAction::Query,
            server.config.region.clone(),
        ))
    } else {
        chroma_metering::create::<ExternalCollectionReadContext>(
            ExternalCollectionReadContext::new(
                requester_identity.tenant.clone(),
                database.clone(),
                collection_id.0.to_string(),
                ReadAction::Query,
                server.config.region.clone(),
            ),
        )
    };

    metering_context_container.enter();

    chroma_metering::with_current(|context| {
        context.start_request(Instant::now());
    });

    tracing::info!(
        name: "collection_query",
        num_ids = payload.ids.as_ref().map_or(0, |ids| ids.len()),
        num_embeddings = payload.query_embeddings.len(),
        include = ?payload.include,
        has_where = parsed_where.is_some(),
    );
    let request = QueryRequest::try_new(
        tenant,
        database,
        collection_id,
        payload.ids,
        parsed_where,
        payload.query_embeddings,
        payload.n_results.unwrap_or(10),
        payload.include,
    )?;

    // pin the request since future exceeds size limit (16KB)
    // Box::pin is required to avoid stack overflow by moving future to heap
    let res = Box::pin(
        server
            .frontend
            .query(request)
            .meter(metering_context_container),
    )
    .await?;

    Ok(Json(res))
}

/// Search records
/// Searches records from a collection with dense, sparse, or hybrid vector search.
#[utoipa::path(
    post,
    path = "/api/v2/tenants/{tenant}/databases/{database}/collections/{collection_id}/search",
    summary = "Search records",
    description = "Searches records from a collection with dense, sparse, or hybrid vector search.",
    tag = "Record",
    security(
        ("ApiKeyAuth" = [])
    ),
    request_body(
        content = SearchRequestPayload,
        description = "Search request payload",
        example = json!({
            "searches": [{
                "query_embeddings": [[0.1, 0.2, 0.3]],
                "n_results": 10
            }],
            "read_level": "IndexAndWal"
        })
    ),
    responses(
        (status = 200, description = "Records searched from the collection", body = SearchResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 404, description = "Collection not found", body = ErrorResponse),
        (status = 500, description = "Server error", body = ErrorResponse)
    ),
    params(
        ("tenant" = String, Path, description = "Tenant UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254"),
        ("database" = String, Path, description = "Database name"),
        ("collection_id" = String, Path, description = "Collection UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254")
    ),
    extensions(
        ("x-codeSamples" = json!([
            {
                "lang": "typescript",
                "label": "Search with embeddings",
                "source": "import { Search, K, Knn } from 'chromadb';\nconst results = await collection.search(new Search().rank(Knn({ query: [0.1, 0.2, 0.3], limit: 10 })));"
            },
            {
                "lang": "python",
                "label": "Search with embeddings",
                "source": "from chromadb import Search, Knn\nsearch = Search().rank(Knn(query=[0.1, 0.2, 0.3], limit=10))\nresults = collection.search(search)"
            },
            {
                "lang": "rust",
                "label": "Search with embeddings",
                "source": "use chroma_types::plan::{SearchPayload, ReadLevel};\nuse chroma_types::operator::{RankExpr, QueryVector, Key};\nlet search = SearchPayload::default()\n    .rank(RankExpr::Knn {\n        query: QueryVector::Dense(vec![0.1, 0.2, 0.3]),\n        key: Key::Embedding,\n        limit: 10,\n        default: None,\n        return_rank: false,\n    })\n    .limit(Some(10), 0)\n    .select([Key::Document, Key::Score]);\nlet results = collection.search(vec![search]).await?;"
            },
            {
                "lang": "rust",
                "label": "Search with metadata filter",
                "source": "use chroma_types::plan::{SearchPayload, ReadLevel};\nuse chroma_types::operator::{RankExpr, QueryVector, Key};\nlet search = SearchPayload::default()\n    .r#where(Key::field(\"category\").eq(\"science\"))\n    .rank(RankExpr::Knn {\n        query: QueryVector::Dense(vec![0.1, 0.2, 0.3]),\n        key: Key::Embedding,\n        limit: 100,\n        default: None,\n        return_rank: false,\n    })\n    .limit(Some(10), 0)\n    .select([Key::Document, Key::Score]);\nlet results = collection.search(vec![search]).await?;"
            }
        ]))
    )
)]
async fn collection_search(
    headers: HeaderMap,
    Path((tenant, database, collection_id)): Path<(String, String, String)>,
    State(mut server): State<FrontendServer>,
    TracedJson(payload): TracedJson<SearchRequestPayload>,
) -> Result<Json<SearchResponse>, ServerError> {
    server.metrics.collection_search.add(1, &[]);
    let requester_identity = server
        .authenticate_and_authorize_collection(
            &headers,
            AuthzAction::Search,
            AuthzResource {
                tenant: Some(tenant.clone()),
                database: Some(database.clone()),
                collection: Some(collection_id.clone()),
            },
            DatabaseName::new(&database).ok_or_else(|| {
                ValidationError::InvalidArgument(
                    "database name must be at least 3 characters".to_string(),
                )
            })?,
            CollectionUuid::from_str(&collection_id).map_err(|_| ValidationError::CollectionId)?,
        )
        .await?;
    let collection_id =
        CollectionUuid::from_str(&collection_id).map_err(|_| ValidationError::CollectionId)?;
    let _guard = server.scorecard_request(&[
        // TODO: Make this a read operation once we stablize this
        // "op:read",
        "op:search",
        format!("tenant:{}", tenant).as_str(),
        format!("collection:{}", collection_id).as_str(),
        format!("requester:{}", requester_identity.tenant).as_str(),
    ])?;

    let api_token = headers
        .get("x-chroma-token")
        .map(|val| val.to_str().unwrap_or_default())
        .map(|val| val.to_string());

    let quota_payload = QuotaPayload::new(Action::Search, tenant.clone(), api_token)
        .with_search_payloads(payload.searches.as_slice());
    let quota_override = server.quota_enforcer.enforce(&quota_payload).await?;

    // Create a metering context
    let metering_context_container = if requester_identity.tenant == tenant {
        chroma_metering::create::<CollectionReadContext>(CollectionReadContext::new(
            requester_identity.tenant.clone(),
            database.clone(),
            collection_id.0.to_string(),
            ReadAction::Search,
            server.config.region.clone(),
        ))
    } else {
        chroma_metering::create::<ExternalCollectionReadContext>(
            ExternalCollectionReadContext::new(
                requester_identity.tenant.clone(),
                database.clone(),
                collection_id.0.to_string(),
                ReadAction::Search,
                server.config.region.clone(),
            ),
        )
    };

    metering_context_container.enter();

    chroma_metering::with_current(|context| {
        context.start_request(Instant::now());
    });

    tracing::info!(
        name: "collection_search",
        num_queries = payload.searches.len(),
    );

    // Override limit by quota
    let mut searches = payload.searches;
    if let Some(quota_override) = quota_override {
        for payload in &mut searches {
            let override_limit = match payload.limit.limit {
                Some(limit) => quota_override.limit.min(limit),
                None => quota_override.limit,
            };
            payload.limit.limit = Some(override_limit);
        }
    }

    let request = SearchRequest::try_new(
        tenant,
        database,
        collection_id,
        searches,
        payload.read_level,
    )?;
    let res = server
        .frontend
        .search(request)
        .meter(metering_context_container)
        .await?;
    Ok(Json(res))
}

/// Attach function
/// Attaches a function to a collection.
#[utoipa::path(
    post,
    path = "/api/v2/tenants/{tenant}/databases/{database}/collections/{collection_id}/functions/attach",
    summary = "Attach function",
    description = "Attaches a function to a collection.",
    tag = "Function",
    security(
        ("ApiKeyAuth" = [])
    ),
    request_body(
        content = AttachFunctionRequest,
        description = "Function attachment request",
        example = json!({
            "name": "my_function",
            "function_id": "1e30d217-3d78-4f8c-b244-79381dc6a254",
            "output_collection": "output_collection_name",
            "params": {}
        })
    ),
    responses(
        (status = 200, description = " Function attached successfully", body = AttachFunctionResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 500, description = "Server error", body = ErrorResponse)
    ),
    params(
        ("tenant" = String, Path, description = "Tenant UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254"),
        ("database" = String, Path, description = "Database name"),
        ("collection_id" = String, Path, description = "Collection UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254")
    )
)]
async fn attach_function(
    headers: HeaderMap,
    Path((tenant, database, collection_id)): Path<(String, String, String)>,
    State(mut server): State<FrontendServer>,
    TracedJson(request): TracedJson<AttachFunctionRequest>,
) -> Result<Json<AttachFunctionResponse>, ServerError> {
    server.metrics.attach_function.add(1, &[]);
    server
        .authenticate_and_authorize(
            &headers,
            AuthzAction::CreateAttachedFunction,
            AuthzResource {
                tenant: Some(tenant.clone()),
                database: Some(database.clone()),
                collection: Some(collection_id.clone()),
            },
        )
        .await?;

    let _guard = server.scorecard_request(&[
        "op:attach_function",
        format!("tenant:{}", tenant).as_str(),
        format!("database:{}", database).as_str(),
    ])?;

    let database_name = DatabaseName::new(database).ok_or_else(|| {
        ValidationError::InvalidArgument("database name must be at least 3 characters".to_string())
    })?;
    reject_topology_database_operation(&database_name, "attached functions")?;
    let res = server
        .frontend
        .attach_function(tenant, database_name, collection_id, request)
        .await?;
    Ok(Json(res))
}

/// Get attached function
/// Returns an attached function by name.
#[utoipa::path(
    get,
    path = "/api/v2/tenants/{tenant}/databases/{database}/collections/{collection_id}/functions/{function_name}",
    summary = "Get attached function",
    description = "Returns an attached function by name.",
    tag = "Function",
    security(
        ("ApiKeyAuth" = [])
    ),
    responses(
        (status = 200, description = "Attached function retrieved successfully", body = GetAttachedFunctionResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 404, description = "Attached function not found", body = ErrorResponse),
        (status = 500, description = "Server error", body = ErrorResponse)
    ),
    params(
        ("tenant" = String, Path, description = "Tenant UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254"),
        ("database" = String, Path, description = "Database name"),
        ("collection_id" = String, Path, description = "Collection UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254"),
        ("function_name" = String, Path, description = "Function name")
    )
)]
async fn get_attached_function(
    headers: HeaderMap,
    Path((tenant, database, collection_id, function_name)): Path<(String, String, String, String)>,
    State(mut server): State<FrontendServer>,
) -> Result<Json<GetAttachedFunctionResponse>, ServerError> {
    server.metrics.get_attached_function.add(1, &[]);
    server
        .authenticate_and_authorize(
            &headers,
            AuthzAction::GetCollection, // Using GetCollection as the auth action for getting attached functions
            AuthzResource {
                tenant: Some(tenant.clone()),
                database: Some(database.clone()),
                collection: Some(collection_id.clone()),
            },
        )
        .await?;

    let _guard = server.scorecard_request(&[
        "op:get_attached_function",
        format!("tenant:{}", tenant).as_str(),
        format!("database:{}", database).as_str(),
    ])?;

    let database_name = DatabaseName::new(database).ok_or_else(|| {
        ValidationError::InvalidArgument("database name must be at least 3 characters".to_string())
    })?;
    reject_topology_database_operation(&database_name, "attached functions")?;
    let attached_function = server
        .frontend
        .get_attached_function(tenant, database_name, collection_id, function_name)
        .await?;
    let attached_function_api =
        chroma_types::AttachedFunctionApiResponse::from_attached_function(attached_function)?;
    Ok(Json(GetAttachedFunctionResponse {
        attached_function: attached_function_api,
    }))
}

/// Add an input collection to an async attached function.
#[utoipa::path(
    post,
    path = "/api/v2/tenants/{tenant}/databases/{database}/collections/{collection_id}/attached_functions/{name}/add_input",
    summary = "Add attached function input",
    description = "Adds a new input collection to an existing async attached function.",
    tag = "Function",
    security(
        ("ApiKeyAuth" = [])
    ),
    request_body = AddAttachedFunctionInputRequest,
    responses(
        (status = 200, description = "Attached function input added successfully", body = AddAttachedFunctionInputResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 500, description = "Server error", body = ErrorResponse)
    ),
    params(
        ("tenant" = String, Path, description = "Tenant UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254"),
        ("database" = String, Path, description = "Database name"),
        ("collection_id" = String, Path, description = "Collection UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254"),
        ("name" = String, Path, description = "Function name")
    )
)]
async fn add_attached_function_input(
    headers: HeaderMap,
    Path((tenant, database, collection_id, name)): Path<(String, String, String, String)>,
    State(mut server): State<FrontendServer>,
    TracedJson(request): TracedJson<AddAttachedFunctionInputRequest>,
) -> Result<Json<AddAttachedFunctionInputResponse>, ServerError> {
    server.metrics.add_attached_function_input.add(1, &[]);

    server
        .authenticate_and_authorize(
            &headers,
            AuthzAction::CreateAttachedFunction,
            AuthzResource {
                tenant: Some(tenant.clone()),
                database: Some(database.clone()),
                collection: Some(collection_id.clone()),
            },
        )
        .await?;

    server
        .authenticate_and_authorize(
            &headers,
            AuthzAction::CreateAttachedFunction,
            AuthzResource {
                tenant: Some(tenant.clone()),
                database: Some(database.clone()),
                collection: Some(request.input_collection_id.to_string()),
            },
        )
        .await?;

    let _guard = server.scorecard_request(&[
        "op:add_attached_function_input",
        format!("tenant:{}", tenant).as_str(),
        format!("database:{}", database).as_str(),
    ])?;

    let database_name = DatabaseName::new(database).ok_or_else(|| {
        ValidationError::InvalidArgument("database name must be at least 3 characters".to_string())
    })?;
    reject_topology_database_operation(&database_name, "attached functions")?;
    let res = server
        .frontend
        .add_attached_function_input(tenant, database_name, collection_id, name, request)
        .await?;
    Ok(Json(res))
}

/// Detach function
/// Detaches a function from a collection.
#[utoipa::path(
    post,
    path = "/api/v2/tenants/{tenant}/databases/{database}/collections/{collection_id}/attached_functions/{name}/detach",
    summary = "Detach function",
    description = "Detaches a function from a collection.",
    tag = "Function",
    security(
        ("ApiKeyAuth" = [])
    ),
    request_body = DetachFunctionRequest,
    responses(
        (status = 200, description = "Function detached successfully", body = DetachFunctionResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 500, description = "Server error", body = ErrorResponse)
    ),
    params(
        ("tenant" = String, Path, description = "Tenant UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254"),
        ("database" = String, Path, description = "Database name"),
        ("collection_id" = String, Path, description = "Collection UUID", example = "1e30d217-3d78-4f8c-b244-79381dc6a254"),
        ("name" = String, Path, description = "Function name")
    )
)]
async fn detach_function(
    headers: HeaderMap,
    Path((tenant, database_name, collection_id, name)): Path<(String, String, String, String)>,
    State(mut server): State<FrontendServer>,
    TracedJson(request): TracedJson<DetachFunctionRequest>,
) -> Result<Json<DetachFunctionResponse>, ServerError> {
    server.metrics.detach_function.add(1, &[]);
    server
        .authenticate_and_authorize(
            &headers,
            AuthzAction::RemoveAttachedFunction,
            AuthzResource {
                tenant: Some(tenant.clone()),
                database: Some(database_name.clone()),
                collection: Some(collection_id.clone()),
            },
        )
        .await?;

    let _guard = server.scorecard_request(&[
        "op:detach_function",
        format!("tenant:{}", tenant).as_str(),
        format!("database:{}", database_name).as_str(),
    ])?;

    let database_name_typed = DatabaseName::new(database_name).ok_or_else(|| {
        ValidationError::InvalidArgument("database name must be at least 3 characters".to_string())
    })?;
    reject_topology_database_operation(&database_name_typed, "attached functions")?;
    let res = server
        .frontend
        .detach_function(tenant, database_name_typed, collection_id, name, request)
        .await?;
    Ok(Json(res))
}

async fn v1_deprecation_notice() -> Response {
    let err_response = ErrorResponse::new(
        "Unimplemented".to_string(),
        "The v1 API is deprecated. Please use /v2 apis".to_string(),
    );
    (StatusCode::GONE, Json(err_response)).into_response()
}

////////////////////////////////////////////////////////////
/// OpenAPI
////////////////////////////////////////////////////////////
struct ChromaTokenSecurityAddon;
impl Modify for ChromaTokenSecurityAddon {
    fn modify(&self, openapi: &mut utoipa::openapi::OpenApi) {
        // NOTE(philipithomas) - This unwrap is usually safe, and will crash the service on initialization if it's not.
        let components = openapi
            .components
            .as_mut()
            .expect("It should be able to get components as mutable");
        components.add_security_scheme(
            "ApiKeyAuth",
            SecurityScheme::ApiKey(ApiKey::Header(ApiKeyValue::new("x-chroma-token"))),
        );
    }
}

#[derive(OpenApi)]
#[openapi(
    paths(
        frontend_core::routes::healthcheck,
        frontend_core::routes::heartbeat,
        frontend_core::routes::pre_flight_checks,
        reset,
        frontend_core::routes::version,
        frontend_core::routes::get_user_identity,
        create_tenant,
        get_tenant,
        update_tenant,
        list_databases,
        count_databases,
        create_database,
        get_database,
        get_database_by_id,
        get_databases_by_ids,
        delete_database,
        create_collection,
        list_collections,
        count_collections,
        get_collection,
        get_collection_by_crn,
        get_collection_by_id,
        update_collection,
        delete_collection,
        fork_collection,
        fork_count,
        collection_add,
        collection_update,
        collection_upsert,
        collection_delete,
        collection_count,
        collection_get,
        collection_conditional_get,
        collection_conditional_commit,
        collection_query,
        collection_search,
        attach_function,
        add_attached_function_input,
        get_attached_function,
        detach_function,
        indexing_status,
    ),
    // Apply our new security scheme here
    modifiers(&ChromaTokenSecurityAddon)
)]
struct ApiDoc;

#[cfg(test)]
mod tests {
    use crate::{config::FrontendServerConfig, Frontend, FrontendServer};
    use chroma_config::{registry::Registry, Configurable};
    use chroma_system::System;
    use chroma_types::ServerInfo;
    use reqwest::{Client, Method, RequestBuilder, StatusCode};
    use std::sync::Arc;

    async fn test_server(config: FrontendServerConfig) -> u16 {
        test_server_with_auth(config, Arc::new(())).await
    }

    async fn test_server_with_auth(
        config: FrontendServerConfig,
        auth: Arc<dyn crate::auth::AuthenticateAndAuthorize>,
    ) -> u16 {
        test_server_with(config, auth, Arc::new(())).await
    }

    async fn test_server_with(
        mut config: FrontendServerConfig,
        auth: Arc<dyn crate::auth::AuthenticateAndAuthorize>,
        quota_enforcer: Arc<dyn crate::quota::QuotaEnforcer>,
    ) -> u16 {
        let registry = Registry::new();
        let system = System::new();

        // Binding to port 0 will let the OS choose an available port. This avoids port conflicts when running tests in parallel.
        config.port = 0;

        let frontend = Frontend::try_from_config(&(config.clone().frontend, system), &registry)
            .await
            .unwrap();
        let app = FrontendServer::new(
            config,
            frontend,
            vec![],
            auth,
            quota_enforcer,
            System::new(),
        );

        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();

        tokio::task::spawn(async move {
            app.run(Some(ready_tx)).await;
        });

        // Wait for port
        ready_rx.await.unwrap()
    }

    async fn assert_invalid_argument(request: RequestBuilder, expected_message_fragment: &str) {
        let res = request.send().await.unwrap();

        assert_eq!(res.status(), StatusCode::BAD_REQUEST);

        let response_json = res.json::<serde_json::Value>().await.unwrap();
        assert_eq!(
            response_json["error"],
            serde_json::Value::String("InvalidArgumentError".to_string()),
        );
        assert!(
            response_json["message"]
                .as_str()
                .unwrap()
                .contains(expected_message_fragment),
            "expected error message to contain {:?}, got: {:?}",
            expected_message_fragment,
            response_json["message"]
        );
    }

    fn multi_region_database() -> &'static str {
        "topology+multiregiondb"
    }

    #[tokio::test]
    async fn test_pre_flight_checks_server_block() {
        async fn pre_flight_checks(config: FrontendServerConfig) -> serde_json::Value {
            let port = test_server(config).await;
            Client::new()
                .get(format!("http://127.0.0.1:{port}/api/v2/pre-flight-checks"))
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json()
                .await
                .unwrap()
        }

        // Without the block, Chroma's answer: the two fields and nothing else.
        let config = FrontendServerConfig::single_node_default();
        let answer = pre_flight_checks(config.clone()).await;
        let max_batch_size = answer["max_batch_size"].clone();
        assert!(max_batch_size.as_u64().unwrap() > 0);
        assert_eq!(
            answer,
            serde_json::json!({"max_batch_size": max_batch_size, "supports_base64_encoding": true})
        );

        // Without authentication, the block goes to everyone.
        let mut config = config;
        config.server_info = Some(ServerInfo {
            name: "Chroma".to_string(),
            version: "1.0.0-preview.2".to_string(),
            features: vec!["sparse_vector_index".to_string(), "fork".to_string()],
        });
        assert_eq!(
            pre_flight_checks(config).await,
            serde_json::json!({
                "max_batch_size": max_batch_size,
                "supports_base64_encoding": true,
                "server": {
                    "name": "Chroma",
                    "version": "1.0.0-preview.2",
                    "features": ["sparse_vector_index", "fork"],
                },
            })
        );
    }

    #[tokio::test]
    async fn test_pre_flight_checks_server_block_only_with_a_valid_key() {
        let mut config = FrontendServerConfig::single_node_default();
        config.server_authn_credentials = Some("key-a".to_string());
        config.server_info = Some(ServerInfo {
            name: "Chroma".to_string(),
            version: "1.0.0-preview.2".to_string(),
            features: vec!["api_keys".to_string()],
        });
        let auth = crate::token_auth::TokenAuthentication::from_config(&config)
            .unwrap()
            .unwrap();
        let port = test_server_with_auth(config, Arc::new(auth)).await;
        let pre_flight_checks = move |key: Option<&'static str>| async move {
            let mut request =
                Client::new().get(format!("http://127.0.0.1:{port}/api/v2/pre-flight-checks"));
            if let Some(key) = key {
                request = request.header("x-chroma-token", key);
            }
            let response = request.send().await.unwrap();
            // Never a 401: a client asks before it knows how to authenticate.
            assert_eq!(response.status(), StatusCode::OK);
            response.json::<serde_json::Value>().await.unwrap()
        };
        // Without a valid key, Chroma's answer.
        let chroma = pre_flight_checks(None).await;
        let max_batch_size = chroma["max_batch_size"].clone();
        assert_eq!(
            chroma,
            serde_json::json!({"max_batch_size": max_batch_size, "supports_base64_encoding": true})
        );
        assert_eq!(pre_flight_checks(Some("key-b")).await, chroma);
        assert_eq!(
            pre_flight_checks(Some("key-a")).await,
            serde_json::json!({
                "max_batch_size": max_batch_size,
                "supports_base64_encoding": true,
                "server": {
                    "name": "Chroma",
                    "version": "1.0.0-preview.2",
                    "features": ["api_keys"],
                },
            })
        );
    }

    #[tokio::test]
    async fn test_api_answers_are_never_cached() {
        let mut config = FrontendServerConfig::single_node_default();
        config.server_authn_credentials = Some("key-a".to_string());
        let auth = crate::token_auth::TokenAuthentication::from_config(&config)
            .unwrap()
            .unwrap();
        let port = test_server_with_auth(config, Arc::new(auth)).await;
        // With and without a key, and for an error: every answer depends on the key.
        for (path, key) in [
            ("/api/v2/auth/identity", Some("key-a")),
            ("/api/v2/auth/identity", None),
            ("/api/v2/pre-flight-checks", Some("key-a")),
            ("/api/v2/pre-flight-checks", None),
            ("/api/v2/heartbeat", None),
            ("/api/v2/no-such-route", None),
        ] {
            let mut request = Client::new().get(format!("http://127.0.0.1:{port}{path}"));
            if let Some(key) = key {
                request = request.header("x-chroma-token", key);
            }
            let response = request.send().await.unwrap();
            assert_eq!(
                response.headers()[reqwest::header::CACHE_CONTROL],
                "no-store",
                "{path} with key {key:?}, status {}",
                response.status()
            );
        }
    }

    #[tokio::test]
    async fn test_resource_name_and_collection_by_crn_on_a_single_node() {
        let port = test_server(FrontendServerConfig::single_node_default()).await;
        let client = Client::new();
        let base = format!("http://127.0.0.1:{port}/api/v2");
        let tenant = {
            let (client, base) = (&client, &base);
            move || async move {
                client
                    .get(format!("{base}/tenants/default_tenant"))
                    .send()
                    .await
                    .unwrap()
                    .json::<serde_json::Value>()
                    .await
                    .unwrap()
            }
        };
        let set = |tenant: &'static str, resource_name: &'static str| {
            client
                .patch(format!("{base}/tenants/{tenant}"))
                .json(&serde_json::json!({ "resource_name": resource_name }))
                .send()
        };
        let by_crn = |crn: &'static str| client.get(format!("{base}/collections/{crn}")).send();

        assert_eq!(tenant().await["resource_name"], serde_json::Value::Null);
        assert_eq!(
            by_crn("resource:default_database:crn")
                .await
                .unwrap()
                .status(),
            StatusCode::NOT_FOUND
        );

        let response = set("default_tenant", "resource").await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(tenant().await["resource_name"], "resource");
        // As Chroma Cloud: the resource name of a tenant is set once.
        let response = set("default_tenant", "another").await.unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        assert_eq!(
            response.json::<serde_json::Value>().await.unwrap(),
            serde_json::json!({"error": "ChromaError", "message": "Failed to set resource name"})
        );
        assert_eq!(tenant().await["resource_name"], "resource");
        let response = set("no_such_tenant", "another").await.unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);

        let created = client
            .post(format!(
                "{base}/tenants/default_tenant/databases/default_database/collections"
            ))
            .json(&serde_json::json!({"name": "crn"}))
            .send()
            .await
            .unwrap()
            .json::<serde_json::Value>()
            .await
            .unwrap();
        let response = by_crn("resource:default_database:crn").await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let found = response.json::<serde_json::Value>().await.unwrap();
        assert_eq!(found["id"], created["id"]);
        assert_eq!(found["name"], "crn");
        for missing in [
            "resource:default_database:missing",
            "resource:no_database:crn",
            "another:default_database:crn",
        ] {
            let response = by_crn(missing).await.unwrap();
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "{missing}");
        }
    }

    // A quota enforcer that reads the schema, as on Chroma Cloud: it notes whether the payload brought one.
    struct SchemaQuota(Arc<std::sync::atomic::AtomicBool>);

    impl crate::quota::QuotaEnforcer for SchemaQuota {
        fn enforce<'a>(
            &'a self,
            payload: &'a crate::quota::QuotaPayload<'a>,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<
                        Output = Result<
                            Option<crate::quota::QuotaOverrides>,
                            crate::quota::QuotaEnforcerError,
                        >,
                    > + Send
                    + 'a,
            >,
        > {
            if payload.schema.is_some() {
                self.0.store(true, std::sync::atomic::Ordering::SeqCst);
            }
            Box::pin(std::future::ready(Ok(None)))
        }
    }

    // The reads of the catalog for a collection during its first add, as the cache of collections counts them.
    async fn catalog_reads_of_a_first_add(
        quota_enforcer: Arc<dyn crate::quota::QuotaEnforcer>,
    ) -> usize {
        let port = test_server_with(
            FrontendServerConfig::single_node_default(),
            Arc::new(()),
            quota_enforcer,
        )
        .await;
        let client = Client::new();
        let base = format!(
            "http://127.0.0.1:{port}/api/v2/tenants/default_tenant/databases/default_database/collections"
        );
        let created = client
            .post(&base)
            .json(&serde_json::json!({"name": format!("first-add-{}", uuid::Uuid::new_v4())}))
            .send()
            .await
            .unwrap()
            .json::<serde_json::Value>()
            .await
            .unwrap();
        let id = created["id"].as_str().unwrap().to_string();
        let collection_id = chroma_types::CollectionUuid(uuid::Uuid::parse_str(&id).unwrap());
        let misses = || {
            crate::get_collection_with_segments_provider::CATALOG_READS
                .lock()
                .unwrap()
                .get(&collection_id)
                .copied()
                .unwrap_or_default()
        };
        let before = misses();
        client
            .post(format!("{base}/{id}/add"))
            .json(&serde_json::json!({"ids": ["a", "b"], "embeddings": [[1.0, 0.0], [0.0, 1.0]]}))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        misses() - before
    }

    #[tokio::test]
    async fn test_writes_read_the_collection_for_the_quota_only_when_it_uses_the_schema() {
        let seen = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let with_schema = catalog_reads_of_a_first_add(Arc::new(SchemaQuota(seen.clone()))).await;
        // As on Chroma Cloud, an enforcer that reads the schema gets it.
        assert!(seen.load(std::sync::atomic::Ordering::SeqCst));
        // The single node, whose enforcer reads nothing, saves that read of the catalog.
        let single_node = catalog_reads_of_a_first_add(Arc::new(())).await;
        assert_eq!(single_node + 1, with_schema);
    }

    #[test]
    fn test_openapi_describes_the_server_block() {
        use utoipa::OpenApi;
        let openapi = serde_json::to_value(super::ApiDoc::openapi()).unwrap();
        let schemas = &openapi["components"]["schemas"];
        // The fields of Chroma stay required, the block is optional.
        assert_eq!(
            schemas["ChecklistResponse"]["required"],
            serde_json::json!(["max_batch_size", "supports_base64_encoding"])
        );
        assert!(schemas["ChecklistResponse"]["properties"]["server"].is_object());
        assert_eq!(
            schemas["ServerInfo"]["required"],
            serde_json::json!(["name", "version", "features"])
        );
    }

    #[tokio::test]
    async fn test_count_databases_is_tenant_scoped() {
        let port = test_server(FrontendServerConfig::single_node_default()).await;
        let client = Client::new();
        let base = format!("http://localhost:{port}/api/v2/tenants");
        for tenant in ["count-tenant", "other-tenant"] {
            client
                .post(&base)
                .json(&serde_json::json!({"name": tenant}))
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap();
        }
        let count_url = format!("{base}/count-tenant/databases_count");
        assert_eq!(
            client
                .get(&count_url)
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json::<u64>()
                .await
                .unwrap(),
            0
        );
        for (tenant, name) in [
            ("count-tenant", "first-db"),
            ("count-tenant", "second-db"),
            ("other-tenant", "other-db"),
        ] {
            client
                .post(format!("{base}/{tenant}/databases"))
                .json(&serde_json::json!({"name": name}))
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap();
        }
        assert_eq!(
            client
                .get(&count_url)
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json::<u64>()
                .await
                .unwrap(),
            2
        );
        client
            .delete(format!("{base}/count-tenant/databases/first-db"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        assert_eq!(
            client
                .get(&count_url)
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json::<u64>()
                .await
                .unwrap(),
            1
        );
    }

    #[tokio::test]
    async fn test_bulk_database_lookup() {
        let port = test_server(FrontendServerConfig::single_node_default()).await;
        let client = Client::new();
        let base = format!("http://localhost:{port}/api/v2/tenants/default_tenant/databases");
        let response = client
            .post(&base)
            .json(&serde_json::json!({"name": "bulk-test"}))
            .send()
            .await
            .unwrap();
        assert!(response.status().is_success());
        let database: chroma_types::Database = client
            .get(format!("{base}/bulk-test"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let ids = vec![database.id, database.id, uuid::Uuid::new_v4()];
        let response = client
            .post(format!("{base}/batch/get"))
            .json(&serde_json::json!({"ids": ids}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let matches: Vec<chroma_types::Database> = response.json().await.unwrap();
        assert_eq!(matches.len(), 1);
        assert_eq!(matches[0].id, database.id);
        let response = client
            .post(format!("{base}/batch/get"))
            .json(&serde_json::json!({"ids": vec![database.id; 1000]}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response
                .json::<Vec<chroma_types::Database>>()
                .await
                .unwrap()
                .len(),
            1
        );
        for tenant in ["other-tenant", "default_tenant"] {
            let query_ids = if tenant == "other-tenant" {
                vec![database.id]
            } else {
                vec![]
            };
            let response = client
                .post(format!(
                    "http://localhost:{port}/api/v2/tenants/{tenant}/databases/batch/get"
                ))
                .json(&serde_json::json!({"ids": query_ids}))
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert!(response
                .json::<Vec<chroma_types::Database>>()
                .await
                .unwrap()
                .is_empty());
        }
        assert_invalid_argument(
            client
                .post(format!("{base}/batch/get"))
                .json(&serde_json::json!({"ids": vec![database.id; 1001]})),
            "1000",
        )
        .await;
    }

    #[tokio::test]
    async fn test_cors() {
        let mut config = FrontendServerConfig::single_node_default();
        config.cors_allow_origins = Some(vec!["http://localhost:8000".to_string()]);

        let port = test_server(config).await;

        let client = Client::new();
        let res = client
            .request(
                Method::OPTIONS,
                format!("http://localhost:{}/api/v2/heartbeat", port),
            )
            .header("Origin", "http://localhost:8000")
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 200);

        let allow_origin = res.headers().get("Access-Control-Allow-Origin");
        assert_eq!(allow_origin.unwrap(), "http://localhost:8000");

        let allow_methods = res.headers().get("Access-Control-Allow-Methods");
        assert_eq!(allow_methods.unwrap(), "*");

        let allow_headers = res.headers().get("Access-Control-Allow-Headers");
        assert_eq!(allow_headers.unwrap(), "*");
    }

    #[tokio::test]
    async fn test_cors_wildcard() {
        let mut config = FrontendServerConfig::single_node_default();
        config.cors_allow_origins = Some(vec!["*".to_string()]);

        let port = test_server(config).await;

        let client = Client::new();
        let res = client
            .request(
                Method::OPTIONS,
                format!("http://localhost:{}/api/v2/heartbeat", port),
            )
            .header("Origin", "http://localhost:8000")
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 200);

        let allow_origin = res.headers().get("Access-Control-Allow-Origin");
        assert_eq!(allow_origin.unwrap(), "*");

        let allow_methods = res.headers().get("Access-Control-Allow-Methods");
        assert_eq!(allow_methods.unwrap(), "*");

        let allow_headers = res.headers().get("Access-Control-Allow-Headers");
        assert_eq!(allow_headers.unwrap(), "*");
    }

    #[tokio::test]
    async fn test_defaults_to_json_content_type() {
        let port = test_server(FrontendServerConfig::single_node_default()).await;

        // We don't send a content-type header
        let client = reqwest::Client::new();
        let res = client
            .post(format!("http://localhost:{}/api/v2/tenants", port))
            .body(serde_json::to_string(&serde_json::json!({ "name": "test" })).unwrap())
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 200);
    }

    #[tokio::test]
    async fn test_plaintext_error_conversion() {
        // By default, axum returns plaintext errors for some errors. This asserts that there's middleware to ensure all errors are returned as JSON.
        let port = test_server(FrontendServerConfig::single_node_default()).await;

        let client = Client::new();
        let res = client
            .post(format!("http://localhost:{}/api/v2/tenants", port))
            .header("content-type", "application/json")
            .body("{") // invalid JSON
            .send()
            .await
            .unwrap();

        // Should have returned JSON
        assert_eq!(
            res.headers().get("content-type").unwrap(),
            "application/json"
        );
        let response_json = res.json::<serde_json::Value>().await.unwrap();
        assert_eq!(
            response_json["error"],
            serde_json::Value::String("InvalidArgumentError".to_string())
        );
    }

    #[tokio::test]
    async fn fork_collection_rejects_multi_region_database() {
        let port = test_server(FrontendServerConfig::single_node_default()).await;

        let client = Client::new();
        let collection_id = uuid::Uuid::new_v4().to_string();
        assert_invalid_argument(
            client
                .post(format!(
                    "http://localhost:{}/api/v2/tenants/test_tenant/databases/{}/collections/{}/fork",
                    port,
                    multi_region_database(),
                    collection_id
                ))
                .header("content-type", "application/json")
                .body(
                    serde_json::to_string(&serde_json::json!({
                        "new_name": "forked_collection"
                    }))
                    .unwrap(),
                ),
            "multi-region databases do not support forking",
        )
        .await;
    }

    #[tokio::test]
    async fn attach_function_rejects_multi_region_database() {
        let port = test_server(FrontendServerConfig::single_node_default()).await;

        let client = Client::new();
        let collection_id = uuid::Uuid::new_v4().to_string();
        assert_invalid_argument(
            client
                .post(format!(
                    "http://localhost:{}/api/v2/tenants/test_tenant/databases/{}/collections/{}/functions/attach",
                    port,
                    multi_region_database(),
                    collection_id
                ))
                .header("content-type", "application/json")
                .body(
                    serde_json::to_string(&serde_json::json!({
                        "name": "my_function",
                        "function_id": uuid::Uuid::new_v4().to_string(),
                        "output_collection": "output_collection"
                    }))
                    .unwrap(),
                ),
            "multi-region databases do not support attached functions",
        )
        .await;
    }

    #[tokio::test]
    async fn get_attached_function_rejects_multi_region_database() {
        let port = test_server(FrontendServerConfig::single_node_default()).await;

        let client = Client::new();
        let collection_id = uuid::Uuid::new_v4().to_string();
        assert_invalid_argument(
            client.get(format!(
                "http://localhost:{}/api/v2/tenants/test_tenant/databases/{}/collections/{}/functions/my_function",
                port,
                multi_region_database(),
                collection_id
            )),
            "multi-region databases do not support attached functions",
        )
        .await;
    }

    #[tokio::test]
    async fn add_attached_function_input_rejects_multi_region_database() {
        let port = test_server(FrontendServerConfig::single_node_default()).await;

        let client = Client::new();
        let collection_id = uuid::Uuid::new_v4().to_string();
        assert_invalid_argument(
            client
                .post(format!(
                    "http://localhost:{}/api/v2/tenants/test_tenant/databases/{}/collections/{}/attached_functions/my_function/add_input",
                    port,
                    multi_region_database(),
                    collection_id
                ))
                .header("content-type", "application/json")
                .body(
                    serde_json::to_string(&serde_json::json!({
                        "input_collection_id": uuid::Uuid::new_v4().to_string()
                    }))
                    .unwrap(),
                ),
            "multi-region databases do not support attached functions",
        )
        .await;
    }

    #[tokio::test]
    async fn detach_function_rejects_multi_region_database() {
        let port = test_server(FrontendServerConfig::single_node_default()).await;

        let client = Client::new();
        let collection_id = uuid::Uuid::new_v4().to_string();
        assert_invalid_argument(
            client
                .post(format!(
                    "http://localhost:{}/api/v2/tenants/test_tenant/databases/{}/collections/{}/attached_functions/my_function/detach",
                    port,
                    multi_region_database(),
                    collection_id
                ))
                .header("content-type", "application/json")
                .body(
                    serde_json::to_string(&serde_json::json!({
                        "delete_output": false
                    }))
                    .unwrap(),
                ),
            "multi-region databases do not support attached functions",
        )
        .await;
    }
}
