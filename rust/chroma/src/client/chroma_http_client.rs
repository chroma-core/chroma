use backon::ExponentialBuilder;
use backon::Retryable;
use chroma_api_types::{ErrorResponse, StaleReadError};
use chroma_error::ChromaValidationError;
use chroma_types::Collection;
use chroma_types::Metadata;
use chroma_types::Schema;
use chroma_types::WhereError;
use failsafe::futures::CircuitBreaker as _;
use failsafe::FailurePredicate;
use parking_lot::Mutex;
use reqwest::header::HeaderMap;
use reqwest::Method;
use reqwest::StatusCode;
use serde::{de::DeserializeOwned, Serialize};
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;

use chroma_api_types::{GetUserIdentityResponse, HeartbeatResponse};
use chroma_types::{
    AddAttachedFunctionInputRequest, AddAttachedFunctionInputResponse, GetAttachedFunctionResponse,
};

use crate::attached_function::ChromaAttachedFunction;
use crate::client::ChromaAuthMethod;
use crate::client::ChromaHttpClientOptions;
use crate::client::ChromaHttpClientOptionsError;
use crate::collection::ChromaCollection;

const USER_AGENT: &str = concat!(
    "Chroma Rust Client v",
    env!("CARGO_PKG_VERSION"),
    " (https://github.com/chroma-core/chroma)"
);

/// Errors that originate from the Chroma client during request execution.
#[derive(Error, Debug)]
pub enum ChromaHttpClientError {
    /// Network-level HTTP request failed.
    #[error("Request error: {0}")]
    RequestError(#[from] reqwest::Error),
    /// Chroma API returned an error status with a structured error message.
    ///
    /// Contains the error message from the server and the HTTP status code that triggered the error.
    #[error("API error: {0} ({1})")]
    ApiError(String, reqwest::StatusCode),
    /// The server refused the request for now, and said how long to wait in its header `Retry-After`.
    ///
    /// Contains the error message from the server and the time to wait. Without that header, a
    /// refusal is an [`ChromaHttpClientError::ApiError`] with the status 429.
    #[error("API error: {0} (429 Too Many Requests)")]
    RetryAfter(String, Duration),
    /// Client lacks access to a unique database or cannot determine which database to use.
    #[error("Could not resolve database ID: {0}")]
    CouldNotResolveDatabaseId(String),
    /// JSON serialization or deserialization of request/response bodies failed.
    #[error("Serialization/Deserialization error: {0}")]
    SerdeError(#[from] serde_json::Error),
    /// Request parameters failed validation checks before transmission.
    #[error("Validation error: {0}")]
    ValidationError(#[from] ChromaValidationError),
    /// Every configured backend was unavailable because its circuit breaker rejected the call.
    #[error("No backend is currently available")]
    NoBackendAvailable,
    // NOTE(rescrv):  The where validation drops the ChromaValidationError.  Bigger refactor.
    // TODO(rescrv):  Address the above note.
    /// Where clause failed validation checks.
    ///
    /// This error is returned when a where clause provided to a query operation contains
    /// invalid syntax or semantics. It represents a simplified version of the underlying
    /// validation error from the where clause parser.
    #[error("Invalid where clause")]
    InvalidWhere,
    /// No embedding function is configured for a collection that needs to embed documents.
    #[error("You must provide an embedding function to compute embeddings from documents")]
    MissingEmbeddingFunction,
    /// Documents were required because embeddings were omitted.
    #[error("Documents are required when embeddings are not provided")]
    MissingDocumentsForEmbedding,
    /// The configured embedding function failed.
    #[error("Embedding function error: {0}")]
    EmbeddingFunctionError(String),
    /// Conditional transaction state validation failed before a request was sent.
    #[error("Conditional transaction error: {0}")]
    ConditionalTransactionError(#[from] chroma_types::ConditionalTransactionError),
    /// A transactional read token was stale or invalid.
    #[error("Stale read error: {0}")]
    StaleReadError(#[from] StaleReadError),
    /// Manual commit was attempted inside a `run` callback.
    #[error("txn.commit() cannot be called inside run()")]
    ConditionalCommitInsideRun,
}

impl From<WhereError> for ChromaHttpClientError {
    fn from(err: WhereError) -> Self {
        match err {
            WhereError::Serialization(json) => Self::SerdeError(json),
            WhereError::Validation(_) => Self::InvalidWhere,
        }
    }
}

#[cfg(feature = "opentelemetry")]
static METRICS: std::sync::LazyLock<crate::client::metrics::Metrics> =
    std::sync::LazyLock::new(crate::client::metrics::Metrics::new);

// Default failsafe policy: trip a backend when either the weighted success
// rate drops below 80% across a 30s window with at least 5 requests, or when
// 5 retryable failures happen consecutively. Once tripped, the backend is
// rejected for an equal-jittered backoff that starts at 10s and grows up to
// 300s. In this client, only errors matched by `BackendFailurePredicate`
// contribute to those failure counters.
type BackendCircuitBreaker = failsafe::StateMachine<
    failsafe::failure_policy::OrElse<
        failsafe::failure_policy::SuccessRateOverTimeWindow<failsafe::backoff::EqualJittered>,
        failsafe::failure_policy::ConsecutiveFailures<failsafe::backoff::EqualJittered>,
    >,
    (),
>;

#[derive(Debug, Clone)]
struct Backend {
    base_url: reqwest::Url,
    client: reqwest::Client,
    breaker: Option<Arc<BackendCircuitBreaker>>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RequestRouting {
    ReadOnly,
    SingleBackend,
}

#[derive(Debug)]
enum BackendSendError {
    Rejected,
    Request(ChromaHttpClientError),
}

/// The time to wait in the header `Retry-After` of a refusal, when it is a number of seconds.
fn retry_after_of(response: &reqwest::Response) -> Option<Duration> {
    if response.status() != StatusCode::TOO_MANY_REQUESTS {
        return None;
    }
    let seconds = response
        .headers()
        .get(reqwest::header::RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim()
        .parse()
        .ok()?;
    Some(Duration::from_secs(seconds))
}

fn api_error(
    message: String,
    status: StatusCode,
    retry_after: Option<Duration>,
) -> ChromaHttpClientError {
    match retry_after {
        Some(retry_after) => ChromaHttpClientError::RetryAfter(message, retry_after),
        None => ChromaHttpClientError::ApiError(message, status),
    }
}

#[derive(Debug, Clone, Copy)]
struct BackendFailurePredicate;

impl FailurePredicate<ChromaHttpClientError> for BackendFailurePredicate {
    fn is_err(&self, err: &ChromaHttpClientError) -> bool {
        match err {
            ChromaHttpClientError::RequestError(_)
            | ChromaHttpClientError::SerdeError(_)
            | ChromaHttpClientError::RetryAfter(_, _) => true,
            ChromaHttpClientError::ApiError(_, status) => {
                *status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error()
            }
            ChromaHttpClientError::CouldNotResolveDatabaseId(_)
            | ChromaHttpClientError::ValidationError(_)
            | ChromaHttpClientError::NoBackendAvailable
            | ChromaHttpClientError::InvalidWhere
            | ChromaHttpClientError::MissingEmbeddingFunction
            | ChromaHttpClientError::MissingDocumentsForEmbedding
            | ChromaHttpClientError::EmbeddingFunctionError(_)
            | ChromaHttpClientError::ConditionalTransactionError(_)
            | ChromaHttpClientError::StaleReadError(_)
            | ChromaHttpClientError::ConditionalCommitInsideRun => false,
        }
    }
}

fn new_backend_circuit_breaker() -> Arc<BackendCircuitBreaker> {
    Arc::new(failsafe::Config::new().build())
}

/// Client handle for interacting with Chroma
///
/// This is the primary entry point for all database-level operations. A `ChromaClient` manages
/// connection state, authentication, automatic retries, and tenant/database resolution.
/// Operations include database lifecycle management, collection enumeration, and system health checks.
///
/// # Architecture
///
/// Each client maintains:
/// - An HTTP client pool for concurrent requests
/// - Cached tenant and database IDs resolved from authentication
/// - A retry policy with exponential backoff
/// - Optional OpenTelemetry metrics when the `opentelemetry` feature is enabled
///
/// # Cloning
///
/// `ChromaClient` implements `Clone` with shared connection pooling but independent cached state.
/// This enables spawning concurrent operations while maintaining efficient resource usage.
///
/// # Examples
///
/// ```
/// use chroma::{ChromaHttpClient, client::ChromaHttpClientOptions, client::ChromaAuthMethod};
///
/// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
/// let options = ChromaHttpClientOptions {
///     endpoint: "https://api.trychroma.com".parse()?,
///     auth_method: ChromaAuthMethod::cloud_api_key("my-key")?,
///     ..Default::default()
/// };
/// let client = ChromaHttpClient::new(options);
///
/// let heartbeat = client.heartbeat().await?;
/// assert!(heartbeat.nanosecond_heartbeat > 0);
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
pub struct ChromaHttpClient {
    base_url: reqwest::Url,
    clients: Vec<Backend>,
    retry_policy: ExponentialBuilder,
    tenant_id: Arc<Mutex<Option<String>>>,
    database_name: Arc<Mutex<Option<String>>>,
    resolve_tenant_or_database_lock: Arc<tokio::sync::Mutex<()>>,
    auth_method: ChromaAuthMethod,
}

impl Default for ChromaHttpClient {
    fn default() -> Self {
        Self::new(ChromaHttpClientOptions::default())
    }
}

impl Clone for ChromaHttpClient {
    fn clone(&self) -> Self {
        ChromaHttpClient {
            base_url: self.base_url.clone(),
            clients: self.clients.clone(),
            retry_policy: self.retry_policy,
            tenant_id: Arc::new(Mutex::new(self.tenant_id.lock().clone())),
            database_name: Arc::new(Mutex::new(self.database_name.lock().clone())),
            resolve_tenant_or_database_lock: Arc::new(tokio::sync::Mutex::new(())),
            auth_method: self.auth_method.clone(),
        }
    }
}

/// Represents a database within a Chroma tenant.
///
/// A database is a logical namespace for organizing collections. Each database has a unique
/// identifier and a user-assigned name. This struct is returned by [`ChromaHttpClient::list_databases`].
// TODO: remove and replace with actual Database struct
#[derive(serde::Deserialize, Debug)]
#[allow(dead_code)]
pub struct Database {
    /// The unique identifier for this database.
    pub id: String,
    /// The user-assigned name for this database.
    pub name: String,
}

impl ChromaHttpClient {
    /// Constructs a client from explicit configuration options.
    ///
    /// Initializes the HTTP client with the specified endpoint, authentication, and retry behavior.
    /// The client immediately becomes ready to make API calls without requiring additional setup.
    ///
    /// # Examples
    ///
    /// ```
    /// use chroma::{ChromaHttpClient, client::ChromaHttpClientOptions, client::ChromaAuthMethod};
    ///
    /// # fn example() -> Result<(), Box<dyn std::error::Error>> {
    /// let options = ChromaHttpClientOptions {
    ///     endpoint: "https://api.trychroma.com".parse()?,
    ///     auth_method: ChromaAuthMethod::cloud_api_key("my-key")?,
    ///     ..Default::default()
    /// };
    /// let client = ChromaHttpClient::new(options);
    /// # Ok(())
    /// # }
    /// ```
    pub fn new(options: ChromaHttpClientOptions) -> Self {
        let mut default_headers = HeaderMap::new();
        default_headers.append("user-agent", USER_AGENT.try_into().unwrap());

        let client = reqwest::Client::builder()
            .default_headers(default_headers)
            // Set a pool idle timeout to prevent the client from using connections that are
            // about to be closed by the server (which often have a 60s timeout).
            // Ref: https://github.com/hyperium/hyper/issues/2136#issuecomment-589488526
            .pool_idle_timeout(Duration::from_secs(30))
            .build()
            .expect("Failed to initialize TLS backend");

        let endpoints = options.all_endpoints();
        let use_circuit_breakers = endpoints.len() > 1;
        let clients = endpoints
            .iter()
            .cloned()
            .map(|base_url| Backend {
                base_url,
                client: client.clone(),
                breaker: use_circuit_breakers.then(new_backend_circuit_breaker),
            })
            .collect::<Vec<_>>();

        ChromaHttpClient {
            base_url: options.endpoint.clone(),
            clients,
            retry_policy: options.retry_options.into(),
            tenant_id: Arc::new(Mutex::new(options.tenant_id)),
            database_name: Arc::new(Mutex::new(options.database_name)),
            resolve_tenant_or_database_lock: Arc::new(tokio::sync::Mutex::new(())),
            auth_method: options.auth_method,
        }
    }

    /// This client, that never sends a request again by itself, for a caller that decides when to.
    pub fn without_retries(mut self) -> Self {
        self.retry_policy = crate::client::ChromaRetryOptions {
            max_retries: 0,
            ..Default::default()
        }
        .into();
        self
    }

    /// Returns a clone of this client that shares the same underlying HTTP
    /// connection pool but is re-scoped to `auth_method`, `tenant_id`, and
    /// `database_name`.
    ///
    /// This is the cheap way to fan a single long-lived client out across many
    /// credentials (for example, a server forwarding each caller's token): the
    /// reqwest connection pool, retry policy, and endpoint configuration are
    /// reused; only the auth method, tenant, and database are swapped. Setting
    /// all three together means a re-scoped credential can't be accidentally
    /// paired with an inherited tenant or database, and setting the tenant
    /// explicitly avoids the identity lookup that resolving it would otherwise
    /// require.
    pub fn with_scope(
        &self,
        auth_method: ChromaAuthMethod,
        tenant_id: impl AsRef<str>,
        database_name: impl AsRef<str>,
    ) -> Self {
        let mut cloned = self.clone();
        cloned.auth_method = auth_method;
        cloned.set_tenant_id(tenant_id);
        cloned.set_database_name(database_name);
        cloned
    }

    pub(crate) fn chroma_cloud_api_key(&self) -> Option<&str> {
        self.auth_method.chroma_cloud_api_key()
    }

    /// Constructs a client from environment variables.
    ///
    /// Reads configuration from `CHROMA_ENDPOINT`, `CHROMA_HOST`, `CHROMA_TENANT`,
    /// and `CHROMA_DATABASE`. Falls back to default local endpoint if neither
    /// `CHROMA_ENDPOINT` nor `CHROMA_HOST` is set.
    ///
    /// # Errors
    ///
    /// Returns an error if the endpoint URL is malformed.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use chroma::ChromaHttpClient;
    ///
    /// # fn example() -> Result<(), Box<dyn std::error::Error>> {
    /// let client = ChromaHttpClient::from_env()?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn from_env() -> Result<Self, ChromaHttpClientOptionsError> {
        Ok(Self::new(ChromaHttpClientOptions::from_env()?))
    }

    /// Constructs a client configured for Chroma Cloud from environment variables.
    ///
    /// Reads `CHROMA_API_KEY` (required), `CHROMA_ENDPOINT` or `CHROMA_HOST`
    /// (defaults to Chroma Cloud), `CHROMA_TENANT`, and `CHROMA_DATABASE` from
    /// the environment.
    ///
    /// # Errors
    ///
    /// Returns an error if `CHROMA_API_KEY` is not set or the endpoint URL is malformed.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use chroma::ChromaHttpClient;
    ///
    /// # fn example() -> Result<(), Box<dyn std::error::Error>> {
    /// let client = ChromaHttpClient::cloud()?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn cloud() -> Result<Self, ChromaHttpClientOptionsError> {
        Ok(Self::new(ChromaHttpClientOptions::from_cloud_env()?))
    }

    /// Assigns the database to use for subsequent collection operations.
    ///
    /// Overrides any previously cached or configured database name. Operations after this call
    /// will target the specified database until changed again.
    ///
    /// # Examples
    ///
    /// ```
    /// # use chroma::ChromaHttpClient;
    /// # fn example(client: ChromaHttpClient) {
    /// client.set_database_name("production");
    /// # }
    /// ```
    pub fn set_database_name(&self, database_name: impl AsRef<str>) {
        let mut lock = self.database_name.lock();
        *lock = Some(database_name.as_ref().to_string());
    }

    /// Assigns the tenant to use for subsequent operations.
    ///
    /// Overrides any previously cached or configured tenant ID, skipping the
    /// identity lookup that would otherwise be needed to resolve it.
    ///
    /// # Examples
    ///
    /// ```
    /// # use chroma::ChromaHttpClient;
    /// # fn example(client: ChromaHttpClient) {
    /// client.set_tenant_id("my-tenant");
    /// # }
    /// ```
    pub fn set_tenant_id(&self, tenant_id: impl AsRef<str>) {
        let mut lock = self.tenant_id.lock();
        *lock = Some(tenant_id.as_ref().to_string());
    }

    /// Resolves the database name for collection operations.
    ///
    /// Returns the cached database name if available, otherwise fetches and caches the user's
    /// identity information. Uses a lock to prevent concurrent resolution attempts.
    pub async fn get_database_name(&self) -> Result<String, ChromaHttpClientError> {
        {
            let database_name_lock = self.database_name.lock();
            if let Some(database_name) = &*database_name_lock {
                return Ok(database_name.clone());
            }
        }

        let _guard = self.resolve_tenant_or_database_lock.lock().await;

        {
            let database_name_lock = self.database_name.lock();
            if let Some(database_name) = &*database_name_lock {
                return Ok(database_name.clone());
            }
        }

        let identity = self.get_auth_identity().await?;

        if identity.databases.len() > 1 {
            return Err(ChromaHttpClientError::CouldNotResolveDatabaseId(
                "Client has access to multiple databases; please provide a database_name"
                    .to_string(),
            ));
        }

        let database_name = identity.databases.into_iter().next().ok_or_else(|| {
            ChromaHttpClientError::CouldNotResolveDatabaseId(
                "Client has access to no databases".to_string(),
            )
        })?;

        {
            let mut database_name_lock = self.database_name.lock();
            *database_name_lock = Some(database_name.clone());
        }

        Ok(database_name.clone())
    }

    /// Resolves the tenant ID for the authenticated user.
    ///
    /// Returns the cached tenant ID if available, otherwise fetches and caches the user's
    /// identity information. Uses a lock to prevent concurrent resolution attempts.
    pub async fn get_tenant_id(&self) -> Result<String, ChromaHttpClientError> {
        {
            let tenant_id_lock = self.tenant_id.lock();
            if let Some(tenant_id) = &*tenant_id_lock {
                return Ok(tenant_id.clone());
            }
        }

        let _guard = self.resolve_tenant_or_database_lock.lock().await;
        {
            let tenant_id_lock = self.tenant_id.lock();
            if let Some(tenant_id) = &*tenant_id_lock {
                return Ok(tenant_id.clone());
            }
        }

        let identity = self.get_auth_identity().await?;
        let tenant_id = identity.tenant;

        {
            let mut tenant_id_lock = self.tenant_id.lock();
            *tenant_id_lock = Some(tenant_id.clone());
        }

        Ok(tenant_id)
    }

    /// Creates a new database within the authenticated tenant.
    ///
    /// The database becomes immediately available for collection operations after creation.
    /// Database names must be unique within a tenant.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - A database with the same name already exists
    /// - Network communication fails
    /// - The tenant ID cannot be resolved
    ///
    /// # Examples
    ///
    /// ```
    /// # use chroma::ChromaHttpClient;
    /// # async fn example(client: ChromaHttpClient) -> Result<(), Box<dyn std::error::Error>> {
    /// client.create_database("analytics").await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn create_database(
        &self,
        name: impl AsRef<str>,
    ) -> Result<(), ChromaHttpClientError> {
        // Returns empty map ({})
        self.send::<_, (), serde_json::Value>(
            "create_database",
            Method::POST,
            format!("/api/v2/tenants/{}/databases", self.get_tenant_id().await?),
            Some(serde_json::json!({ "name": name.as_ref() })),
            None,
        )
        .await?;

        Ok(())
    }

    /// Enumerates all databases accessible to this client within the authenticated tenant.
    ///
    /// # Errors
    ///
    /// Returns an error if network communication fails or tenant ID cannot be resolved.
    ///
    /// # Examples
    ///
    /// ```
    /// # use chroma::ChromaHttpClient;
    /// # async fn example(client: ChromaHttpClient) -> Result<(), Box<dyn std::error::Error>> {
    /// let databases = client.list_databases().await?;
    /// for db in databases {
    ///     println!("Database: {} (ID: {})", db.name, db.id);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn list_databases(&self) -> Result<Vec<Database>, ChromaHttpClientError> {
        let tenant_id = self.get_tenant_id().await?;

        self.send_read_only::<(), (), _>(
            "list_databases",
            Method::GET,
            format!("/api/v2/tenants/{}/databases", tenant_id),
            None,
            None,
        )
        .await
    }

    /// Looks up one database of the authenticated tenant by name.
    ///
    /// A successful answer means the database exists and belongs to this tenant; a caller that
    /// only needs that fact can discard the returned record. A database that does not exist is an
    /// error, not an empty answer.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - No database of that name exists in the tenant
    /// - Network communication fails
    /// - The tenant ID cannot be resolved
    ///
    /// # Examples
    ///
    /// ```
    /// # use chroma::ChromaHttpClient;
    /// # async fn example(client: ChromaHttpClient) -> Result<(), Box<dyn std::error::Error>> {
    /// let database = client.get_database("analytics").await?;
    /// println!("Database: {} (ID: {})", database.name, database.id);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn get_database(
        &self,
        database_name: impl AsRef<str>,
    ) -> Result<Database, ChromaHttpClientError> {
        let tenant_id = self.get_tenant_id().await?;

        self.send_read_only::<(), (), _>(
            "get_database",
            Method::GET,
            format!(
                "/api/v2/tenants/{}/databases/{}",
                tenant_id,
                database_name.as_ref()
            ),
            None,
            None,
        )
        .await
    }

    /// Deletes a database from the current tenant.
    pub async fn delete_database(
        &self,
        database_name: impl AsRef<str>,
    ) -> Result<(), ChromaHttpClientError> {
        // Returns empty map ({})
        self.send::<(), (), serde_json::Value>(
            "delete_database",
            Method::DELETE,
            format!(
                "/api/v2/tenants/{}/databases/{}",
                self.get_tenant_id().await?,
                database_name.as_ref()
            ),
            None,
            None,
        )
        .await?;

        Ok(())
    }

    /// Retrieves identity information for the authenticated user.
    ///
    /// Returns the tenant and database access details for the current authentication credentials.
    /// This is used internally to resolve tenant and database IDs but can also be called directly
    /// to verify authentication status.
    ///
    /// # Errors
    ///
    /// Returns an error if authentication fails or network communication fails.
    ///
    /// # Examples
    ///
    /// ```
    /// # use chroma::ChromaHttpClient;
    /// # async fn example(client: ChromaHttpClient) -> Result<(), Box<dyn std::error::Error>> {
    /// let identity = client.get_auth_identity().await?;
    /// println!("Tenant: {}", identity.tenant);
    /// println!("Databases: {}", identity.databases.len());
    /// # Ok(())
    /// # }
    /// ```
    pub async fn get_auth_identity(
        &self,
    ) -> Result<GetUserIdentityResponse, ChromaHttpClientError> {
        self.send_read_only::<(), (), _>(
            "get_auth_identity",
            Method::GET,
            "/api/v2/auth/identity".to_string(),
            None,
            None,
        )
        .await
    }

    /// Performs a health check against the Chroma server.
    ///
    /// Sends a lightweight request to verify server availability and responsiveness.
    /// The response contains a nanosecond-precision timestamp from the server.
    ///
    /// # Errors
    ///
    /// Returns an error if the server is unreachable or returns an error status.
    ///
    /// # Examples
    ///
    /// ```
    /// # use chroma::ChromaHttpClient;
    /// # async fn example(client: ChromaHttpClient) -> Result<(), Box<dyn std::error::Error>> {
    /// let heartbeat = client.heartbeat().await?;
    /// assert!(heartbeat.nanosecond_heartbeat > 0);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn heartbeat(&self) -> Result<HeartbeatResponse, ChromaHttpClientError> {
        self.send_read_only::<(), (), _>(
            "heartbeat",
            Method::GET,
            "/api/v2/heartbeat".to_string(),
            None,
            None,
        )
        .await
    }

    /// What the server says it has beyond the single node of Chroma, such as `spann`: the `features` of the `server`
    /// block of `/api/v2/pre-flight-checks`. Chroma does not send that block, and says nothing.
    pub async fn server_features(&self) -> Result<Vec<String>, ChromaHttpClientError> {
        let checks: serde_json::Value = self
            .send_read_only::<(), (), _>(
                "pre_flight_checks",
                Method::GET,
                "/api/v2/pre-flight-checks".to_string(),
                None,
                None,
            )
            .await?;
        Ok(checks["server"]["features"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|feature| feature.as_str().map(str::to_string))
            .collect())
    }

    /// Retrieves an existing collection or creates it if it doesn't exist.
    ///
    /// Idempotent collection access that always succeeds if the name is valid. If a collection
    /// with the given name already exists, returns a handle to it. Otherwise, creates a new
    /// collection with the specified configuration.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - Network communication fails
    /// - The database name cannot be resolved
    /// - Request validation fails
    ///
    /// # Examples
    ///
    /// ```
    /// # use chroma::ChromaHttpClient;
    /// # async fn example(client: ChromaHttpClient) -> Result<(), Box<dyn std::error::Error>> {
    /// let collection = client.get_or_create_collection(
    ///     "my_vectors",
    ///     None,
    ///     None
    /// ).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn get_or_create_collection(
        &self,
        name: impl AsRef<str>,
        schema: Option<Schema>,
        metadata: Option<Metadata>,
    ) -> Result<ChromaCollection, ChromaHttpClientError> {
        self.common_create_collection(name, schema, metadata, true)
            .await
    }

    /// Creates a new collection with the specified parameters.
    ///
    /// Fails if a collection with the same name already exists in the database.
    /// To get an existing collection or create it if missing, use [`get_or_create_collection`](Self::get_or_create_collection).
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - A collection with the same name already exists
    /// - Network communication fails
    /// - The database name cannot be resolved
    /// - Request validation fails
    ///
    /// # Examples
    ///
    /// ```
    /// # use chroma::ChromaHttpClient;
    /// # async fn example(client: ChromaHttpClient) -> Result<(), Box<dyn std::error::Error>> {
    /// let collection = client.create_collection(
    ///     "embeddings",
    ///     None,
    ///     None
    /// ).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn create_collection(
        &self,
        name: impl AsRef<str>,
        schema: Option<Schema>,
        metadata: Option<Metadata>,
    ) -> Result<ChromaCollection, ChromaHttpClientError> {
        self.common_create_collection(name, schema, metadata, false)
            .await
    }

    /// Retrieves an existing collection by name.
    pub async fn get_collection(
        &self,
        name: impl AsRef<str>,
    ) -> Result<ChromaCollection, ChromaHttpClientError> {
        let tenant_id = self.get_tenant_id().await?;
        let database_name = self.get_database_name().await?;

        let collection: chroma_types::Collection = self
            .send_read_only::<(), _, chroma_types::Collection>(
                "get_collection",
                Method::GET,
                format!(
                    "/api/v2/tenants/{}/databases/{}/collections/{}",
                    tenant_id,
                    database_name,
                    name.as_ref()
                ),
                None,
                None::<()>,
            )
            .await?;

        Ok(ChromaCollection::new(self.clone(), collection))
    }

    /// Retrieves an existing collection by its ID.
    ///
    /// Returns a collection handle that can be used to perform operations on the collection's
    /// data (add, query, update, delete records).
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - No collection with the given ID exists
    /// - Network communication fails
    ///
    /// # Examples
    ///
    /// ```
    /// # use chroma::ChromaHttpClient;
    /// # async fn example(client: ChromaHttpClient) -> Result<(), Box<dyn std::error::Error>> {
    /// let collection = client.get_collection_by_id("collection-uuid-here").await?;
    /// println!("Collection name: {}", collection.name());
    /// # Ok(())
    /// # }
    /// ```
    pub async fn get_collection_by_id(
        &self,
        id: impl AsRef<str>,
    ) -> Result<ChromaCollection, ChromaHttpClientError> {
        let tenant_id = self.get_tenant_id().await?;
        let database_name = self.get_database_name().await?;

        let collection: chroma_types::Collection = self
            .send_read_only::<(), _, chroma_types::Collection>(
                "get_collection_by_id",
                Method::GET,
                format!(
                    "/api/v2/tenants/{}/databases/{}/collections/by-id/{}",
                    tenant_id,
                    database_name,
                    id.as_ref()
                ),
                None,
                None::<()>,
            )
            .await?;

        Ok(ChromaCollection::new(self.clone(), collection))
    }

    /// Retrieves an attached function by name for a specific collection.
    pub async fn get_attached_function(
        &self,
        input_collection_id: chroma_types::CollectionUuid,
        name: impl AsRef<str>,
    ) -> Result<ChromaAttachedFunction, ChromaHttpClientError> {
        let tenant_id = self.get_tenant_id().await?;
        let database_name = self.get_database_name().await?;

        let response = self
            .send_read_only::<(), (), GetAttachedFunctionResponse>(
                "get_attached_function",
                Method::GET,
                format!(
                    "/api/v2/tenants/{}/databases/{}/collections/{}/functions/{}",
                    tenant_id,
                    database_name,
                    input_collection_id,
                    name.as_ref()
                ),
                None,
                None,
            )
            .await?;

        Ok(ChromaAttachedFunction {
            client: self.clone(),
            attached_function: Arc::new(response.attached_function),
        })
    }

    /// Adds a new input collection to an existing attached function.
    pub async fn add_attached_function_input(
        &self,
        existing_input_collection_id: chroma_types::CollectionUuid,
        name: impl AsRef<str>,
        new_input_collection_id: chroma_types::CollectionUuid,
    ) -> Result<ChromaAttachedFunction, ChromaHttpClientError> {
        let tenant_id = self.get_tenant_id().await?;
        let database_name = self.get_database_name().await?;
        let request = AddAttachedFunctionInputRequest::try_new(new_input_collection_id)?;

        let response = self
            .send::<AddAttachedFunctionInputRequest, (), AddAttachedFunctionInputResponse>(
                "add_attached_function_input",
                Method::POST,
                format!(
                    "/api/v2/tenants/{}/databases/{}/collections/{}/attached_functions/{}/add_input",
                    tenant_id, database_name, existing_input_collection_id, name.as_ref()
                ),
                Some(request),
                None,
            )
            .await?;

        Ok(ChromaAttachedFunction {
            client: self.clone(),
            attached_function: Arc::new(response.attached_function),
        })
    }

    /// Removes a collection and all its records from the database.
    ///
    /// Permanently deletes the collection and all contained embeddings, metadata, and documents.
    /// This operation cannot be undone.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The collection does not exist
    /// - Network communication fails
    /// - The database or tenant cannot be resolved
    ///
    /// # Examples
    ///
    /// ```
    /// # use chroma::ChromaHttpClient;
    /// # async fn example(client: ChromaHttpClient) -> Result<(), Box<dyn std::error::Error>> {
    /// client.delete_collection("old_embeddings").await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn delete_collection(
        &self,
        name: impl AsRef<str>,
    ) -> Result<(), ChromaHttpClientError> {
        let tenant_id = self.get_tenant_id().await?;
        let database_name = self.get_database_name().await?;

        self.send::<(), (), serde_json::Value>(
            "delete_collection",
            Method::DELETE,
            format!(
                "/api/v2/tenants/{}/databases/{}/collections/{}",
                tenant_id,
                database_name,
                name.as_ref()
            ),
            None,
            None,
        )
        .await?;

        Ok(())
    }

    /// Returns the total number of collections in the current database.
    ///
    /// This is more efficient than listing all collections when only the count is needed,
    /// as it avoids transferring collection metadata over the network.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - Network communication fails
    /// - The database name cannot be resolved
    /// - The authenticated user lacks read permissions
    ///
    /// # Examples
    ///
    /// ```
    /// # use chroma::ChromaHttpClient;
    /// # async fn example(client: ChromaHttpClient) -> Result<(), Box<dyn std::error::Error>> {
    /// let count = client.count_collections().await?;
    /// println!("Total collections: {}", count);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn count_collections(&self) -> Result<u32, ChromaHttpClientError> {
        let tenant_id = self.get_tenant_id().await?;
        let database_name = self.get_database_name().await?;

        self.send_read_only::<(), (), _>(
            "count_collections",
            Method::GET,
            format!(
                "/api/v2/tenants/{}/databases/{}/collections_count",
                tenant_id, database_name
            ),
            None,
            None,
        )
        .await
    }

    /// Enumerates collections in the specified database with pagination support.
    ///
    /// Returns collection handles that can be used to perform read and write operations.
    /// Results are ordered consistently but the specific ordering is implementation-defined.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - Network communication fails
    /// - The database name cannot be resolved
    /// - The authenticated user lacks read permissions
    ///
    /// # Examples
    ///
    /// ```
    /// # use chroma::ChromaHttpClient;
    /// # async fn example(client: ChromaHttpClient) -> Result<(), Box<dyn std::error::Error>> {
    /// let collections = client.list_collections(
    ///     10,
    ///     Some(0)
    /// ).await?;
    /// for collection in collections {
    ///     println!("Collection: {}", collection.name());
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn list_collections(
        &self,
        limit: usize,
        offset: Option<usize>,
    ) -> Result<Vec<ChromaCollection>, ChromaHttpClientError> {
        let tenant_id = self.get_tenant_id().await?;
        let database_name = self.get_database_name().await?;

        #[derive(Serialize)]
        struct QueryParams {
            limit: usize,
            offset: Option<usize>,
        }

        let collections = self
            .send_read_only::<(), _, Vec<Collection>>(
                "list_collections",
                Method::GET,
                format!(
                    "/api/v2/tenants/{}/databases/{}/collections",
                    tenant_id, database_name
                ),
                None,
                Some(QueryParams { limit, offset }),
            )
            .await?;

        Ok(collections
            .into_iter()
            .map(|collection| ChromaCollection::new(self.clone(), collection))
            .collect())
    }

    /// Attaches a function to a collection.
    ///
    /// Functions execute automatically when data is written to the input collection,
    /// producing results in a separate output collection.
    ///
    /// # Arguments
    ///
    /// * `function_id` - The function identifier (e.g., "statistics", "record_counter")
    /// * `name` - A unique name for this attached function instance
    /// * `input_collection_id` - UUID of the collection that triggers the function
    /// * `output_collection` - Name for the collection where function output is stored
    /// * `params` - Optional JSON parameters for the function
    ///
    /// # Returns
    ///
    /// A tuple of (response, created) where `created` is true if newly created,
    /// false if an attached function with this name already existed.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use chroma::ChromaHttpClient;
    /// # async fn example(client: ChromaHttpClient) -> Result<(), Box<dyn std::error::Error>> {
    /// let (response, created) = client.attach_function(
    ///     "statistics",
    ///     "my_stats",
    ///     "00000000-0000-0000-0000-000000000001",
    ///     "my_stats_output",
    ///     None,
    /// ).await?;
    /// println!("Attached function ID: {}", response.attached_function.id);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn attach_function(
        &self,
        function_id: impl AsRef<str>,
        name: impl AsRef<str>,
        input_collection_id: impl AsRef<str>,
        output_collection: impl AsRef<str>,
        params: Option<serde_json::Value>,
    ) -> Result<(chroma_types::AttachFunctionResponse, bool), ChromaHttpClientError> {
        let tenant_id = self.get_tenant_id().await?;
        let database_name = self.get_database_name().await?;

        let response: chroma_types::AttachFunctionResponse = self
            .send(
                "attach_function",
                Method::POST,
                format!(
                    "/api/v2/tenants/{}/databases/{}/collections/{}/functions/attach",
                    tenant_id,
                    database_name,
                    input_collection_id.as_ref()
                ),
                Some(serde_json::json!({
                    "name": name.as_ref(),
                    "function_id": function_id.as_ref(),
                    "output_collection": output_collection.as_ref(),
                    "params": params.unwrap_or(serde_json::json!({})),
                })),
                None::<()>,
            )
            .await?;

        let created = response.created;
        Ok((response, created))
    }

    /// Detaches a function from a collection, preventing further executions.
    ///
    /// # Arguments
    ///
    /// * `input_collection_id` - UUID of the collection the function is attached to
    /// * `name` - Name of the attached function instance to detach
    /// * `delete_output` - Whether to also delete the output collection
    ///
    /// # Returns
    ///
    /// `true` if the function was successfully detached.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use chroma::ChromaHttpClient;
    /// # async fn example(client: ChromaHttpClient) -> Result<(), Box<dyn std::error::Error>> {
    /// let success = client.detach_function(
    ///     "00000000-0000-0000-0000-000000000001",
    ///     "my_stats",
    ///     false,
    /// ).await?;
    /// assert!(success);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn detach_function(
        &self,
        input_collection_id: impl AsRef<str>,
        name: impl AsRef<str>,
        delete_output: bool,
    ) -> Result<bool, ChromaHttpClientError> {
        let tenant_id = self.get_tenant_id().await?;
        let database_name = self.get_database_name().await?;

        let response: chroma_types::DetachFunctionResponse = self
            .send(
                "detach_function",
                Method::POST,
                format!(
                    "/api/v2/tenants/{}/databases/{}/collections/{}/attached_functions/{}/detach",
                    tenant_id,
                    database_name,
                    input_collection_id.as_ref(),
                    name.as_ref()
                ),
                Some(serde_json::json!({
                    "delete_output": delete_output,
                })),
                None::<()>,
            )
            .await?;

        Ok(response.success)
    }

    async fn common_create_collection(
        &self,
        name: impl AsRef<str>,
        schema: Option<Schema>,
        metadata: Option<Metadata>,
        get_or_create: bool,
    ) -> Result<ChromaCollection, ChromaHttpClientError> {
        let tenant_id = self.get_tenant_id().await?;
        let database_name = self.get_database_name().await?;

        let collection: chroma_types::Collection = self
            .send(
                "create_collection",
                Method::POST,
                format!(
                    "/api/v2/tenants/{}/databases/{}/collections",
                    tenant_id, database_name
                ),
                Some(serde_json::json!({
                    "name": name.as_ref(),
                    "schema": schema,
                    "metadata": metadata,
                    "get_or_create": get_or_create,
                })),
                None::<()>,
            )
            .await?;

        Ok(ChromaCollection::new(self.clone(), collection))
    }

    pub(crate) async fn send<
        Body: Serialize,
        QueryParams: Serialize,
        Response: DeserializeOwned,
    >(
        &self,
        operation_name: &str,
        method: Method,
        path: impl AsRef<str>,
        body: Option<Body>,
        query_params: Option<QueryParams>,
    ) -> Result<Response, ChromaHttpClientError> {
        self.send_with_routing(
            RequestRouting::SingleBackend,
            operation_name,
            method,
            path.as_ref(),
            body.as_ref(),
            query_params.as_ref(),
        )
        .await
    }

    pub(crate) async fn send_read_only<
        Body: Serialize,
        QueryParams: Serialize,
        Response: DeserializeOwned,
    >(
        &self,
        operation_name: &str,
        method: Method,
        path: impl AsRef<str>,
        body: Option<Body>,
        query_params: Option<QueryParams>,
    ) -> Result<Response, ChromaHttpClientError> {
        self.send_with_routing(
            RequestRouting::ReadOnly,
            operation_name,
            method,
            path.as_ref(),
            body.as_ref(),
            query_params.as_ref(),
        )
        .await
    }

    async fn send_with_routing<
        Body: Serialize + ?Sized,
        QueryParams: Serialize + ?Sized,
        Response: DeserializeOwned,
    >(
        &self,
        routing: RequestRouting,
        operation_name: &str,
        method: Method,
        path: &str,
        body: Option<&Body>,
        query_params: Option<&QueryParams>,
    ) -> Result<Response, ChromaHttpClientError> {
        let mut last_error = None;

        for backend in &self.clients {
            match self
                .send_with_backend(backend, operation_name, &method, path, body, query_params)
                .await
            {
                Ok(response) => return Ok(response),
                Err(BackendSendError::Rejected) => continue,
                Err(BackendSendError::Request(err)) => {
                    if routing == RequestRouting::SingleBackend {
                        return Err(err);
                    }
                    last_error = Some(err);
                }
            }
        }

        Err(last_error.unwrap_or(ChromaHttpClientError::NoBackendAvailable))
    }

    async fn send_with_backend<
        Body: Serialize + ?Sized,
        QueryParams: Serialize + ?Sized,
        Response: DeserializeOwned,
    >(
        &self,
        backend: &Backend,
        operation_name: &str,
        method: &Method,
        path: &str,
        body: Option<&Body>,
        query_params: Option<&QueryParams>,
    ) -> Result<Response, BackendSendError> {
        if let Some(breaker) = backend.breaker.as_ref() {
            match breaker
                .call_with(
                    BackendFailurePredicate,
                    self.send_on_backend(backend, operation_name, method, path, body, query_params),
                )
                .await
            {
                Ok(response) => Ok(response),
                Err(failsafe::Error::Inner(err)) => Err(BackendSendError::Request(err)),
                Err(failsafe::Error::Rejected) => Err(BackendSendError::Rejected),
            }
        } else {
            self.send_on_backend(backend, operation_name, method, path, body, query_params)
                .await
                .map_err(BackendSendError::Request)
        }
    }

    async fn send_on_backend<
        Body: Serialize + ?Sized,
        QueryParams: Serialize + ?Sized,
        Response: DeserializeOwned,
    >(
        &self,
        backend: &Backend,
        operation_name: &str,
        method: &Method,
        path: &str,
        body: Option<&Body>,
        query_params: Option<&QueryParams>,
    ) -> Result<Response, ChromaHttpClientError> {
        let url = backend.base_url.join(path).expect(
            "The base URL is valid and we control all path construction, so this should never fail",
        );

        let attempt = || async {
            let mut request = self
                .auth_method
                .apply(backend.client.request(method.clone(), url.clone()));
            if let Some(body) = body {
                request = request.json(body);
            }
            if let Some(query_params) = query_params {
                request = request.query(query_params);
            }

            tracing::trace!(url = %url, method =? method, "Sending request");

            #[cfg(feature = "opentelemetry")]
            let started_at = std::time::Instant::now();

            let response = request.send().await.map_err(|err| (err, None))?;

            #[cfg(feature = "opentelemetry")]
            {
                METRICS.record_request(
                    operation_name,
                    response.status().as_u16(),
                    started_at.elapsed().as_secs_f64() * 1000.0,
                );
            }
            #[cfg(not(feature = "opentelemetry"))]
            {
                let _ = operation_name;
            }

            if let Err(err) = response.error_for_status_ref() {
                return Err((err, Some(response)));
            }

            Ok::<reqwest::Response, (reqwest::Error, Option<reqwest::Response>)>(response)
        };

        let response = attempt
            .retry(&self.retry_policy)
            .notify(|(err, _), _| {
                tracing::warn!(
                    url = %url,
                    method =? method,
                    status =? err.status(),
                    "Request failed with retryable error. Retrying...",
                );

                #[cfg(feature = "opentelemetry")]
                METRICS.increment_retry(operation_name);
            })
            .when(|(err, _)| {
                err.status()
                    .map(|status| status == StatusCode::TOO_MANY_REQUESTS)
                    .unwrap_or_default()
                    || (*method == Method::GET
                        && err.status().map(|s| s.is_server_error()).unwrap_or(true))
            })
            .await;

        let response = match response {
            Ok(response) => response,
            Err((err, maybe_response)) => {
                if let Some(response) = maybe_response {
                    let status = response.status();
                    let retry_after = retry_after_of(&response);
                    let text = response.text().await.unwrap_or_default();
                    let json = match serde_json::from_str::<serde_json::Value>(&text) {
                        Ok(json) => json,
                        Err(_) => {
                            tracing::trace!(
                                url = %url,
                                method =? method,
                                "Received non-JSON error response: {}",
                                text
                            );

                            return Err(api_error(
                                format!("Non-JSON error response: {}", text),
                                status,
                                retry_after,
                            ));
                        }
                    };

                    if tracing::enabled!(tracing::Level::TRACE) {
                        tracing::trace!(
                            url = %url,
                            method =? method,
                            "Received response: {}",
                            serde_json::to_string_pretty(&json).unwrap_or_else(|_| "<failed to serialize>".to_string())
                        );
                    }

                    if let Ok(refusal) = serde_json::from_value::<ErrorResponse>(json) {
                        return Err(api_error(
                            format!("{}: {}", refusal.error, refusal.message),
                            status,
                            retry_after,
                        ));
                    }
                }

                return Err(ChromaHttpClientError::RequestError(err));
            }
        };

        let json = response.json::<serde_json::Value>().await?;

        if tracing::enabled!(tracing::Level::TRACE) {
            tracing::trace!(
                url = %url,
                method =? method,
                "Received response: {}",
                serde_json::to_string_pretty(&json).unwrap_or_else(|_| "<failed to serialize>".to_string())
            );
        }

        let json = serde_json::from_value::<Response>(json)?;

        Ok(json)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::ChromaRetryOptions;
    use crate::tests::{unique_collection_name, with_client};
    use chroma_types::{EmbeddingFunctionConfiguration, EmbeddingFunctionNewConfiguration};
    use httpmock::{HttpMockResponse, MockServer};
    use std::sync::atomic::AtomicBool;
    use std::time::Duration;

    #[tokio::test]
    #[test_log::test]
    async fn test_k8s_integration_heartbeat() {
        with_client(|client| async move {
            let heartbeat = client.heartbeat().await.unwrap();
            assert!(heartbeat.nanosecond_heartbeat > 0);
        })
        .await;
    }

    #[tokio::test]
    #[test_log::test]
    async fn test_k8s_integration_get_auth_identity() {
        with_client(|client| async move {
            let identity = client.get_auth_identity().await.unwrap();
            assert!(!identity.tenant.is_empty());
        })
        .await;
    }

    #[tokio::test]
    #[test_log::test]
    async fn a_refusal_says_how_long_to_wait_when_its_header_does() {
        let server = MockServer::start_async().await;
        for (path, header) in [
            ("/with", Some("34")),
            ("/not-a-number", Some("Wed, 21 Oct 2026 07:28:00 GMT")),
            ("/without", None),
        ] {
            server
                .mock_async(|when, then| {
                    when.method("POST").path(path);
                    let then = then
                        .status(429)
                        .body(r#"{"error":"ChromaError","message":"later"}"#);
                    if let Some(header) = header {
                        then.header("Retry-After", header);
                    }
                })
                .await;
        }
        let client = ChromaHttpClient::new(ChromaHttpClientOptions {
            endpoint: server.base_url().parse().unwrap(),
            ..Default::default()
        })
        .without_retries();
        let send = |path: &'static str| {
            let client = client.clone();
            async move {
                client
                    .send::<(), (), serde_json::Value>("refused", Method::POST, path, None, None)
                    .await
                    .unwrap_err()
            }
        };

        let error = send("/with").await;
        assert!(
            matches!(&error, ChromaHttpClientError::RetryAfter(message, wait)
                if message == "ChromaError: later" && *wait == Duration::from_secs(34)),
            "{error:?}"
        );
        assert_eq!(
            error.to_string(),
            "API error: ChromaError: later (429 Too Many Requests)"
        );
        for path in ["/not-a-number", "/without"] {
            let error = send(path).await;
            assert!(
                matches!(
                    &error,
                    ChromaHttpClientError::ApiError(_, StatusCode::TOO_MANY_REQUESTS)
                ),
                "{error:?}"
            );
        }
    }

    #[tokio::test]
    #[test_log::test]
    async fn a_client_without_retries_sends_a_request_once() {
        let server = MockServer::start_async().await;
        let mock = server
            .mock_async(|when, then| {
                when.method("GET").path("/down");
                then.status(503).body("down");
            })
            .await;
        let client = ChromaHttpClient::new(ChromaHttpClientOptions {
            endpoint: server.base_url().parse().unwrap(),
            ..Default::default()
        })
        .without_retries();
        client
            .send::<(), (), serde_json::Value>("down", Method::GET, "/down", None, None)
            .await
            .unwrap_err();
        assert_eq!(mock.calls(), 1);
    }

    #[tokio::test]
    #[test_log::test]
    async fn the_features_of_a_server_come_from_its_pre_flight_checks() {
        for (checks, features) in [
            (
                r#"{"max_batch_size":100,"supports_base64_encoding":true,"server":{"name":"Chroma","version":"1.0.0","features":["search","spann"]}}"#,
                vec!["search", "spann"],
            ),
            // Chroma's answer.
            (
                r#"{"max_batch_size":100,"supports_base64_encoding":true}"#,
                vec![],
            ),
        ] {
            let server = MockServer::start_async().await;
            server
                .mock_async(|when, then| {
                    when.method("GET").path("/api/v2/pre-flight-checks");
                    then.status(200)
                        .header("content-type", "application/json")
                        .body(checks);
                })
                .await;
            let client = ChromaHttpClient::new(ChromaHttpClientOptions {
                endpoint: server.base_url().parse().unwrap(),
                ..Default::default()
            });
            assert_eq!(client.server_features().await.unwrap(), features);
        }
    }

    #[tokio::test]
    #[test_log::test]
    async fn test_retries_get_requests() {
        let server = MockServer::start_async().await;

        let was_called = Arc::new(AtomicBool::new(false));
        let mock = server
            .mock_async(|when, then| {
                when.method("GET").path("/retry-get");
                // then.status(500);

                let was_called = was_called.clone();
                then.respond_with(move |_| {
                    if was_called.swap(true, std::sync::atomic::Ordering::SeqCst) {
                        return HttpMockResponse::builder()
                            .status(200)
                            .body(r#"{"value": "ok"}"#)
                            .build();
                    }

                    HttpMockResponse::builder()
                        .status(500)
                        .body("Internal Server Error")
                        .build()
                });
            })
            .await;

        let client = ChromaHttpClient::new(ChromaHttpClientOptions {
            endpoint: server.base_url().parse().unwrap(),
            retry_options: ChromaRetryOptions {
                max_retries: 3,
                min_delay: Duration::from_millis(1),
                max_delay: Duration::from_millis(1),
                jitter: false,
            },
            ..Default::default()
        });

        let response: serde_json::Value = client
            .send::<(), (), serde_json::Value>("retry_get", Method::GET, "/retry-get", None, None)
            .await
            .unwrap();

        assert_eq!(response, serde_json::json!({"value": "ok"}));
        assert_eq!(mock.calls(), 2);
    }

    #[tokio::test]
    #[test_log::test]
    async fn test_retries_non_get_on_429() {
        let server = MockServer::start_async().await;

        let was_called = Arc::new(AtomicBool::new(false));
        let mock = server
            .mock_async(|when, then| {
                when.method("POST").path("/retry-post");

                let was_called = was_called.clone();

                then.respond_with(move |_| {
                    if was_called.swap(true, std::sync::atomic::Ordering::SeqCst) {
                        return HttpMockResponse::builder()
                            .status(200)
                            .body(r#"{"status": "ok"}"#)
                            .build();
                    }

                    HttpMockResponse::builder()
                        .status(429)
                        .body("Too Many Requests")
                        .build()
                });
            })
            .await;

        let client = ChromaHttpClient::new(ChromaHttpClientOptions {
            endpoint: server.base_url().parse().unwrap(),
            retry_options: ChromaRetryOptions {
                max_retries: 2,
                min_delay: Duration::from_millis(1),
                max_delay: Duration::from_millis(1),
                jitter: false,
            },
            ..Default::default()
        });

        let response: serde_json::Value = client
            .send::<serde_json::Value, (), serde_json::Value>(
                "retry_post",
                Method::POST,
                "/retry-post",
                Some(serde_json::json!({"request": "body"})),
                None::<()>,
            )
            .await
            .unwrap();

        assert_eq!(response, serde_json::json!({"status": "ok"}));
        assert_eq!(mock.calls(), 2);
    }

    #[tokio::test]
    #[test_log::test]
    async fn test_auth_token_is_sent_as_request_header() {
        let server = MockServer::start_async().await;
        let mock = server
            .mock_async(|when, then| {
                when.method("GET")
                    .path("/with-auth")
                    .header("x-chroma-token", "secret-token");
                then.status(200).body(r#"{"value": "ok"}"#);
            })
            .await;

        let client = ChromaHttpClient::new(ChromaHttpClientOptions {
            endpoint: server.base_url().parse().unwrap(),
            auth_method: ChromaAuthMethod::cloud_api_key("secret-token").unwrap(),
            ..Default::default()
        });

        let response: serde_json::Value = client
            .send::<(), (), serde_json::Value>("with_auth", Method::GET, "/with-auth", None, None)
            .await
            .unwrap();

        assert_eq!(response, serde_json::json!({"value": "ok"}));
        mock.assert();
    }

    #[tokio::test]
    #[test_log::test]
    async fn test_with_scope_sets_auth_tenant_and_database() {
        let server = MockServer::start_async().await;
        let mock = server
            .mock_async(|when, then| {
                when.method("GET")
                    .path("/scoped")
                    .header("x-chroma-token", "scoped-token");
                then.status(200).body(r#"{"value": "ok"}"#);
            })
            .await;

        let base = ChromaHttpClient::new(ChromaHttpClientOptions {
            endpoint: server.base_url().parse().unwrap(),
            ..Default::default()
        });
        let scoped = base.with_scope(
            ChromaAuthMethod::cloud_api_key("scoped-token").unwrap(),
            "my-tenant",
            "my-database",
        );

        // Tenant and database are set without any identity-resolution request.
        assert_eq!(scoped.get_tenant_id().await.unwrap(), "my-tenant");
        assert_eq!(scoped.get_database_name().await.unwrap(), "my-database");

        let response: serde_json::Value = scoped
            .send::<(), (), serde_json::Value>("scoped", Method::GET, "/scoped", None, None)
            .await
            .unwrap();
        assert_eq!(response, serde_json::json!({"value": "ok"}));
        mock.assert();
    }

    #[tokio::test]
    #[test_log::test]
    async fn test_single_backend_has_no_circuit_breaker() {
        let client = ChromaHttpClient::default();
        assert_eq!(client.clients.len(), 1);
        assert!(client.clients[0].breaker.is_none());
    }

    #[tokio::test]
    #[test_log::test]
    async fn test_read_only_requests_fail_over_to_subsequent_backend() {
        let first = MockServer::start_async().await;
        let second = MockServer::start_async().await;

        let first_mock = first
            .mock_async(|when, then| {
                when.method("POST").path("/read-only");
                then.status(500).body("Internal Server Error");
            })
            .await;
        let second_mock = second
            .mock_async(|when, then| {
                when.method("POST").path("/read-only");
                then.status(200).body(r#"{"value": "ok"}"#);
            })
            .await;

        let client = ChromaHttpClient::new(ChromaHttpClientOptions {
            endpoint: first.base_url().parse().unwrap(),
            endpoints: vec![second.base_url().parse().unwrap()],
            retry_options: ChromaRetryOptions {
                max_retries: 1,
                min_delay: Duration::from_millis(1),
                max_delay: Duration::from_millis(1),
                jitter: false,
            },
            ..Default::default()
        });

        let response: serde_json::Value = client
            .send_read_only::<serde_json::Value, (), serde_json::Value>(
                "read_only",
                Method::POST,
                "/read-only",
                Some(serde_json::json!({"request": "body"})),
                None::<()>,
            )
            .await
            .unwrap();

        assert_eq!(response, serde_json::json!({"value": "ok"}));
        assert_eq!(first_mock.calls(), 1);
        assert_eq!(second_mock.calls(), 1);
        assert!(client
            .clients
            .iter()
            .all(|backend| backend.breaker.is_some()));
    }

    #[tokio::test]
    #[test_log::test]
    async fn test_mutating_requests_do_not_fail_over_to_subsequent_backend() {
        let first = MockServer::start_async().await;
        let second = MockServer::start_async().await;

        let first_mock = first
            .mock_async(|when, then| {
                when.method("POST").path("/write-once");
                then.status(500).body("Internal Server Error");
            })
            .await;
        let second_mock = second
            .mock_async(|when, then| {
                when.method("POST").path("/write-once");
                then.status(200).body(r#"{"value": "ok"}"#);
            })
            .await;

        let client = ChromaHttpClient::new(ChromaHttpClientOptions {
            endpoint: first.base_url().parse().unwrap(),
            endpoints: vec![second.base_url().parse().unwrap()],
            retry_options: ChromaRetryOptions {
                max_retries: 1,
                min_delay: Duration::from_millis(1),
                max_delay: Duration::from_millis(1),
                jitter: false,
            },
            ..Default::default()
        });

        let err = client
            .send::<serde_json::Value, (), serde_json::Value>(
                "write_once",
                Method::POST,
                "/write-once",
                Some(serde_json::json!({"request": "body"})),
                None::<()>,
            )
            .await
            .unwrap_err();

        match err {
            ChromaHttpClientError::ApiError(_, status) => {
                assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
            }
            other => panic!("Expected ApiError, got {other:?}"),
        }

        assert_eq!(first_mock.calls(), 1);
        assert_eq!(second_mock.calls(), 0);
    }

    #[tokio::test]
    #[test_log::test]
    async fn test_k8s_integration_parses_error() {
        with_client(|mut client| async move {
            let collection = client.new_collection("foo").await;
            let err = client
                .create_collection(collection.name(), None, None)
                .await
                .unwrap_err();

            match err {
                ChromaHttpClientError::ApiError(msg, status) => {
                    assert_eq!(status, StatusCode::CONFLICT);
                    assert!(msg.contains("already exists"));
                }
                _ => panic!("Expected ApiError"),
            };
        })
        .await;
    }

    #[tokio::test]
    #[test_log::test]
    async fn test_k8s_integration_list_collections() {
        with_client(|mut client| async move {
            let first = client.new_collection("first").await;
            let second = client.new_collection("second").await;
            let first = first.name();
            let second = second.name();

            let collections = client.list_collections(1000, None).await.unwrap();
            let names: std::collections::HashSet<_> = collections
                .iter()
                .map(|collection| collection.name().to_string())
                .collect();

            assert!(names.contains(first));
            assert!(names.contains(second));
            let positions = collections
                .iter()
                .enumerate()
                .filter(|(_, collection)| collection.name() == first || collection.name() == second)
                .collect::<Vec<_>>();
            assert_eq!(positions.len(), 2);
        })
        .await;
    }

    #[tokio::test]
    #[test_log::test]
    async fn test_k8s_integration_count_collections() {
        with_client(|mut client| async move {
            let initial_count = client.count_collections().await.unwrap();

            let _collection = client.new_collection("count_test").await;

            let new_count = client.count_collections().await.unwrap();
            // Since tests run in parallel we simply assert the count is greater than the initial count
            // Note this can still race with some deletion but it's a good enough test for now until we move
            // off of testing against cloud
            assert!(new_count > initial_count);
        })
        .await;
    }

    #[tokio::test]
    #[test_log::test]
    async fn test_k8s_integration_create_collection() {
        with_client(|mut client| async move {
            let schema = Schema::default_with_embedding_function(
                EmbeddingFunctionConfiguration::Known(EmbeddingFunctionNewConfiguration {
                    name: "bar".to_string(),
                    config: serde_json::json!({}),
                }),
            );
            let collection1 = client.new_collection("foo").await;
            let collection2 = client
                .get_or_create_collection(collection1.name(), Some(schema), None)
                .await
                .unwrap();
            assert_eq!(collection1.name(), collection2.name());
            assert_eq!(collection1.schema(), collection2.schema());
        })
        .await;
    }

    #[tokio::test]
    #[test_log::test]
    async fn test_k8s_integration_get_collection() {
        with_client(|mut client| async move {
            let collection = client.new_collection("my_collection").await;
            let name = collection.name().to_string();
            let collection = client.get_collection(collection.name()).await.unwrap();
            assert_eq!(collection.collection.name, name);
        })
        .await;
    }

    #[tokio::test]
    #[test_log::test]
    async fn test_k8s_integration_get_collection_by_id() {
        with_client(|mut client| async move {
            let collection = client.new_collection("my_collection").await;
            let id = collection.id();
            let name = collection.name().to_string();

            let retrieved = client.get_collection_by_id(id.to_string()).await.unwrap();
            assert_eq!(retrieved.name(), name);
            assert_eq!(retrieved.id(), id);

            let nonexistent_id = uuid::Uuid::new_v4().to_string();
            let err = client
                .get_collection_by_id(&nonexistent_id)
                .await
                .unwrap_err();
            match err {
                ChromaHttpClientError::ApiError(_, status) => {
                    assert_eq!(status, StatusCode::NOT_FOUND);
                }
                _ => panic!("Expected ApiError for non-existent collection ID"),
            };
        })
        .await;
    }

    #[tokio::test]
    #[test_log::test]
    async fn test_k8s_integration_delete_collection() {
        with_client(|client| async move {
            let name = unique_collection_name("to_be_deleted");

            client
                .create_collection(name.clone(), None, None)
                .await
                .unwrap();

            client.delete_collection(name.clone()).await.unwrap();

            let err = client.get_collection(name.clone()).await.unwrap_err();

            match err {
                ChromaHttpClientError::ApiError(msg, status) => {
                    assert_eq!(status, StatusCode::NOT_FOUND);
                    assert!(msg.contains("does not exist"));
                }
                _ => panic!("Expected ApiError"),
            };
        })
        .await;
    }
}
