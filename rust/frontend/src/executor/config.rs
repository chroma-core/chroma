use std::time::Duration;

use super::{distributed::DistributedExecutor, local::LocalExecutor, Executor};
use crate::executor::distributed::ClientSelectionConfig;
use async_trait::async_trait;
use backon::ExponentialBuilder;
use chroma_config::{registry::Registry, Configurable};
use chroma_error::ChromaError;
use chroma_error::ErrorCodes;
use chroma_memberlist::client_manager::Tier;
use chroma_system::System;
use chroma_types::{Collection, GrpcConfig};
use serde::{Deserialize, Serialize};
use thiserror::Error;

fn default_query_service_port() -> u16 {
    50051
}

/// Configuration for the distributed executor.
/// # Fields
/// - `connections_per_node` - The number of connections to maintain per node
/// - `replication_factor` - The target replication factor for the request
/// - `connect_timeout_ms` - The timeout for connecting to a node
/// - `request_timeout_ms` - The timeout for the request
/// - `assignment` - The assignment policy to use for routing requests
/// - `memberlist_provider` - The memberlist provider to use for getting the list of nodes
/// - `grpc` - gRPC message size limits for query service clients
/// - `port` - The port the query service listens on. Defaults to 50051.
#[derive(Deserialize, Clone, Serialize, Debug)]
pub struct DistributedExecutorConfig {
    pub connections_per_node: usize,
    pub replication_factor: usize,
    pub connect_timeout_ms: u64,
    pub request_timeout_ms: u64,
    #[serde(default = "RetryConfig::default")]
    pub retry: RetryConfig,
    pub assignment: chroma_config::assignment::config::AssignmentPolicyConfig,
    pub memberlist_provider: chroma_memberlist::config::MemberlistProviderConfig,
    /// The gRPC client configuration used for requests to query service nodes.
    #[serde(default)]
    pub grpc: GrpcConfig,
    /// Deprecated override for `grpc.max_decoding_message_size`.
    #[serde(default)]
    pub max_query_service_response_size_bytes: Option<usize>,
    #[serde(default = "ClientSelectionConfig::default")]
    pub client_selection: ClientSelectionConfig,
    #[serde(default = "default_query_service_port")]
    pub port: u16,
    /// Tier configuration with capacities and routing rules
    #[serde(default)]
    pub tiers: TiersConfig,
}

#[derive(Deserialize, Clone, Serialize, Debug)]
pub struct LocalExecutorConfig {
    /// Collections whose configuration or schema asks for SPANN get a SPANN index, as on distributed Chroma and Chroma
    /// Cloud, instead of HNSW; the other collections get HNSW. On by default; off, a SPANN request gets HNSW, as on
    /// single-node Chroma. Without a persistent data path, every collection gets HNSW.
    #[serde(default = "default_spann")]
    pub spann: bool,
    /// How a read of a SPANN collection reads again after an error that distributed Chroma retries, as the retry of the
    /// distributed executor: by default the same.
    #[serde(default = "RetryConfig::default")]
    pub retry: RetryConfig,
    /// The maximum number of records of the log after the last flush that a count of a SPANN collection reads at the read
    /// level `IndexAndBoundedWal`, as the `bounded_wal_limit` of the query service of distributed Chroma
    /// (rust/worker/src/config.rs): by default the same.
    #[serde(default = "default_bounded_wal_limit")]
    pub bounded_wal_limit: u32,
}

// SPANN for the collections that ask for it, as on distributed Chroma.
fn default_spann() -> bool {
    true
}

// The default of the bounded_wal_limit of the query service of distributed Chroma (rust/worker/src/config.rs).
fn default_bounded_wal_limit() -> u32 {
    250
}

impl Default for LocalExecutorConfig {
    fn default() -> Self {
        LocalExecutorConfig {
            spann: default_spann(),
            retry: RetryConfig::default(),
            bounded_wal_limit: default_bounded_wal_limit(),
        }
    }
}

#[allow(clippy::large_enum_variant)]
#[derive(Deserialize, Clone, Serialize, Debug)]
pub enum ExecutorConfig {
    #[serde(alias = "distributed")]
    Distributed(DistributedExecutorConfig),
    #[serde(alias = "local")]
    Local(LocalExecutorConfig),
}

#[async_trait]
impl Configurable<(ExecutorConfig, System)> for Executor {
    async fn try_from_config(
        (config, system): &(ExecutorConfig, System),
        registry: &Registry,
    ) -> Result<Self, Box<dyn ChromaError>> {
        match config {
            ExecutorConfig::Distributed(distributed_config) => {
                let distributed_executor = DistributedExecutor::try_from_config(
                    &(distributed_config.clone(), system.clone()),
                    registry,
                )
                .await?;
                Ok(Executor::Distributed(distributed_executor))
            }
            // TODO(hammadb): WE cannot use this since we cannot inject the sysdb into the local executor
            // use ::new() instead for now
            ExecutorConfig::Local(local_config) => {
                let local_executor = LocalExecutor::try_from_config(local_config, registry).await?;
                Ok(Executor::Local(local_executor))
            }
        }
    }
}

//////////////////////// Tiers Config ////////////////////////

/// Pattern for matching requests to tiers
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TierPattern {
    /// Match specific tenant ID
    TenantId(String),
    /// Match specific database ID
    DatabaseId(String),
    /// Match specific collection ID
    CollectionId(String),
    /// Match collection size range [min, max) - max is exclusive
    CollectionSize { min: u64, max: u64 },
    /// All sub-patterns must match (AND logic). Empty list never matches.
    AllOf(Vec<TierPattern>),
    /// Any sub-pattern must match (OR logic). Empty list never matches.
    AnyOf(Vec<TierPattern>),
}

impl TierPattern {
    fn matches(&self, collection: &Collection) -> bool {
        match self {
            TierPattern::TenantId(id) => &collection.tenant == id,
            TierPattern::DatabaseId(id) => collection.database_id.to_string() == *id,
            TierPattern::CollectionId(id) => collection.collection_id.to_string() == *id,
            TierPattern::CollectionSize { min, max } => {
                let size = collection.total_records_post_compaction;
                size >= *min && size < *max
            }
            TierPattern::AllOf(patterns) => {
                !patterns.is_empty() && patterns.iter().all(|p| p.matches(collection))
            }
            TierPattern::AnyOf(patterns) => patterns.iter().any(|p| p.matches(collection)),
        }
    }
}

/// Error type for invalid tiers configuration
#[derive(Error, Debug)]
pub enum TiersConfigError {
    #[error("Tier {0} has zero capacity")]
    ZeroCapacity(usize),
    #[error("Duplicate tier number: {0}")]
    DuplicateTier(usize),
    #[error("Tier numbers must be contiguous starting from 0. Expected tier {expected}, found tier {actual}")]
    NonContiguousTiers { expected: usize, actual: usize },
}

impl ChromaError for TiersConfigError {
    fn code(&self) -> ErrorCodes {
        ErrorCodes::Internal
    }
}

/// Configuration for tier-based routing.
/// Each entry specifies a tier's capacity and routing patterns.
/// Tiers are evaluated in order; the first matching tier wins.
#[derive(Clone, Debug, Deserialize, Serialize, Default)]
pub struct TiersConfig(#[serde(default)] pub Vec<TierEntry>);

/// A single tier entry with its capacity and routing patterns
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct TierEntry {
    pub tier: usize,
    pub capacity: usize,
    #[serde(default)]
    pub patterns: Vec<TierPattern>,
}

impl TiersConfig {
    /// Validate the tiers configuration.
    /// Returns an error if:
    /// - Tier numbers are not contiguous starting from 0
    /// - Any capacity is 0
    /// - Duplicate tier numbers exist
    pub fn validate(&self) -> Result<(), TiersConfigError> {
        if self.0.is_empty() {
            return Ok(());
        }

        // Check for zero capacities
        for entry in &self.0 {
            if entry.capacity == 0 {
                return Err(TiersConfigError::ZeroCapacity(entry.tier));
            }
        }

        // Collect and sort tier numbers
        let mut tier_numbers: Vec<usize> = self.0.iter().map(|e| e.tier).collect();
        tier_numbers.sort();

        // Check for duplicates
        for window in tier_numbers.windows(2) {
            if window[0] == window[1] {
                return Err(TiersConfigError::DuplicateTier(window[0]));
            }
        }

        // Check for contiguous sequence starting from 0
        for (expected, &actual) in tier_numbers.iter().enumerate() {
            if expected != actual {
                return Err(TiersConfigError::NonContiguousTiers { expected, actual });
            }
        }

        Ok(())
    }

    /// Get capacities ordered by tier number for ClientAssigner.
    /// Returns a Vec where index i contains the capacity for tier i.
    pub fn capacities(&self) -> Vec<usize> {
        if self.0.is_empty() {
            return vec![];
        }

        let max_tier = self.0.iter().map(|t| t.tier).max().unwrap_or(0);
        let mut capacities = vec![0; max_tier + 1];
        for entry in &self.0 {
            capacities[entry.tier] = entry.capacity;
        }
        capacities
    }

    /// Resolve the tier for a given collection based on configured patterns.
    /// Entries with empty patterns are skipped (use Tier::default() for catch-all).
    /// A tier matches if ANY of its patterns match (OR logic).
    /// Returns the first matching tier, or Tier::default() if no patterns match.
    pub fn resolve_tier(&self, collection: &Collection) -> Tier {
        for entry in &self.0 {
            // Skip entries with no patterns - they can't match anything specific
            if entry.patterns.is_empty() {
                continue;
            }
            if entry.patterns.iter().any(|p| p.matches(collection)) {
                return Tier::new(entry.tier);
            }
        }
        Tier::default()
    }
}

//////////////////////// Retry Config ////////////////////////
/// Configuration for the retry policy.
/// # Fields
/// - `factor` - The factor to multiply the delay by
/// - `min_delay_ms` - The minimum delay in milliseconds
/// - `max_delay_ms` - The maximum delay in milliseconds
/// - `max_attempts` - The maximum number of attempts
#[derive(Deserialize, Clone, Serialize, Debug)]
pub struct RetryConfig {
    pub factor: f32,
    pub min_delay_ms: u64,
    pub max_delay_ms: u64,
    pub max_attempts: usize,
    pub jitter: bool,
}

impl Default for RetryConfig {
    fn default() -> Self {
        RetryConfig {
            factor: 2.0,
            min_delay_ms: 100,
            max_delay_ms: 5000,
            max_attempts: 5,
            jitter: true,
        }
    }
}

impl From<&RetryConfig> for ExponentialBuilder {
    fn from(config: &RetryConfig) -> Self {
        let b = ExponentialBuilder::default()
            .with_factor(config.factor)
            .with_min_delay(Duration::from_millis(config.min_delay_ms))
            .with_max_delay(Duration::from_millis(config.max_delay_ms))
            .with_max_times(config.max_attempts);
        if config.jitter {
            b.with_jitter()
        } else {
            b
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chroma_types::{CollectionUuid, DatabaseUuid};

    fn test_collection(
        tenant: &str,
        database_id: &str,
        collection_id: &str,
        size: u64,
    ) -> Collection {
        Collection {
            tenant: tenant.to_string(),
            database_id: database_id.parse().unwrap_or(DatabaseUuid::new()),
            collection_id: collection_id.parse().unwrap_or(CollectionUuid::new()),
            total_records_post_compaction: size,
            ..Default::default()
        }
    }

    // ==================== TiersConfig::capacities() tests ====================

    #[test]
    fn test_capacities_empty() {
        let config = TiersConfig::default();
        assert_eq!(config.capacities(), Vec::<usize>::new());
    }

    #[test]
    fn test_capacities_single_tier() {
        let config = TiersConfig(vec![TierEntry {
            tier: 0,
            capacity: 4,
            patterns: vec![],
        }]);
        assert_eq!(config.capacities(), vec![4]);
    }

    #[test]
    fn test_capacities_multiple_tiers() {
        let config = TiersConfig(vec![
            TierEntry {
                tier: 0,
                capacity: 4,
                patterns: vec![],
            },
            TierEntry {
                tier: 1,
                capacity: 5,
                patterns: vec![],
            },
            TierEntry {
                tier: 2,
                capacity: 3,
                patterns: vec![],
            },
        ]);
        assert_eq!(config.capacities(), vec![4, 5, 3]);
    }

    // This should not happen and upstream should validate this.
    #[test]
    fn test_capacities_non_sequential_tiers() {
        // Tier 0 and tier 2, but no tier 1 - should fill with 0
        let config = TiersConfig(vec![
            TierEntry {
                tier: 0,
                capacity: 4,
                patterns: vec![],
            },
            TierEntry {
                tier: 2,
                capacity: 6,
                patterns: vec![],
            },
        ]);
        assert_eq!(config.capacities(), vec![4, 0, 6]);
    }

    // ==================== TiersConfig::resolve_tier() tests ====================

    #[test]
    fn test_resolve_tier_empty_config() {
        let config = TiersConfig::default();
        let collection = test_collection("tenant1", "", "", 100);
        assert_eq!(config.resolve_tier(&collection), Tier::default());
    }

    #[test]
    fn test_resolve_tier_tenant_match() {
        let config = TiersConfig(vec![TierEntry {
            tier: 0,
            capacity: 4,
            patterns: vec![TierPattern::TenantId("premium".to_string())],
        }]);

        let premium = test_collection("premium", "", "", 0);
        let regular = test_collection("regular", "", "", 0);

        assert_eq!(config.resolve_tier(&premium), Tier::new(0));
        assert_eq!(config.resolve_tier(&regular), Tier::default());
    }

    #[test]
    fn test_resolve_tier_collection_size_match() {
        let config = TiersConfig(vec![
            TierEntry {
                tier: 0,
                capacity: 4,
                patterns: vec![TierPattern::CollectionSize { min: 0, max: 1000 }],
            },
            TierEntry {
                tier: 1,
                capacity: 5,
                patterns: vec![TierPattern::CollectionSize {
                    min: 1000,
                    max: 10000,
                }],
            },
        ]);

        let small = test_collection("t", "", "", 500);
        let medium = test_collection("t", "", "", 5000);
        let large = test_collection("t", "", "", 50000);

        assert_eq!(config.resolve_tier(&small), Tier::new(0));
        assert_eq!(config.resolve_tier(&medium), Tier::new(1));
        assert_eq!(config.resolve_tier(&large), Tier::default()); // No match
    }

    #[test]
    fn test_resolve_tier_first_match_wins() {
        let config = TiersConfig(vec![
            TierEntry {
                tier: 0,
                capacity: 4,
                patterns: vec![TierPattern::TenantId("vip".to_string())],
            },
            TierEntry {
                tier: 1,
                capacity: 5,
                patterns: vec![TierPattern::TenantId("vip".to_string())], // Same pattern, different tier
            },
        ]);

        let collection = test_collection("vip", "", "", 0);
        // First match wins - should be tier 0, not tier 1
        assert_eq!(config.resolve_tier(&collection), Tier::new(0));
    }

    #[test]
    fn test_resolve_tier_empty_patterns_skipped() {
        let config = TiersConfig(vec![
            TierEntry {
                tier: 0,
                capacity: 4,
                patterns: vec![TierPattern::TenantId("premium".to_string())],
            },
            TierEntry {
                tier: 1,
                capacity: 5,
                patterns: vec![], // Empty patterns are skipped
            },
        ]);

        let premium = test_collection("premium", "", "", 0);
        let anyone = test_collection("anyone", "", "", 0);

        assert_eq!(config.resolve_tier(&premium), Tier::new(0));
        // Empty patterns are skipped, falls through to Tier::default()
        assert_eq!(config.resolve_tier(&anyone), Tier::default());
    }

    #[test]
    fn test_resolve_tier_multiple_patterns_any_must_match() {
        let config = TiersConfig(vec![TierEntry {
            tier: 0,
            capacity: 4,
            patterns: vec![
                TierPattern::TenantId("premium".to_string()),
                TierPattern::CollectionSize { min: 0, max: 1000 },
            ],
        }]);

        let premium_small = test_collection("premium", "", "", 500);
        let premium_large = test_collection("premium", "", "", 5000);
        let regular_small = test_collection("regular", "", "", 500);
        let regular_large = test_collection("regular", "", "", 5000);

        // OR logic: match if ANY pattern matches
        assert_eq!(config.resolve_tier(&premium_small), Tier::new(0)); // Both patterns match
        assert_eq!(config.resolve_tier(&premium_large), Tier::new(0)); // TenantId matches
        assert_eq!(config.resolve_tier(&regular_small), Tier::new(0)); // CollectionSize matches
        assert_eq!(config.resolve_tier(&regular_large), Tier::default()); // Neither matches
    }

    #[test]
    fn test_resolve_tier_database_id_match() {
        // Use valid UUIDs since database_id is a UUID type
        let prod_db_uuid = "00000000-0000-0000-0000-000000000001";
        let dev_db_uuid = "00000000-0000-0000-0000-000000000002";

        let config = TiersConfig(vec![TierEntry {
            tier: 0,
            capacity: 4,
            patterns: vec![TierPattern::DatabaseId(prod_db_uuid.to_string())],
        }]);

        let prod = test_collection("tenant", prod_db_uuid, "", 100);
        let dev = test_collection("tenant", dev_db_uuid, "", 100);

        assert_eq!(config.resolve_tier(&prod), Tier::new(0));
        assert_eq!(config.resolve_tier(&dev), Tier::default());
    }

    #[test]
    fn test_resolve_tier_collection_id_match() {
        // Use valid UUIDs since collection_id is a UUID type
        let important_uuid = "00000000-0000-0000-0000-000000000001";
        let other_uuid = "00000000-0000-0000-0000-000000000002";

        let config = TiersConfig(vec![TierEntry {
            tier: 0,
            capacity: 4,
            patterns: vec![TierPattern::CollectionId(important_uuid.to_string())],
        }]);

        let important = test_collection("tenant", "", important_uuid, 100);
        let other = test_collection("tenant", "", other_uuid, 100);

        assert_eq!(config.resolve_tier(&important), Tier::new(0));
        assert_eq!(config.resolve_tier(&other), Tier::default());
    }

    #[test]
    fn test_resolve_tier_or_across_all_pattern_types() {
        // Use valid UUIDs for database_id and collection_id
        let priority_db_uuid = "00000000-0000-0000-0000-000000000001";
        let hot_collection_uuid = "00000000-0000-0000-0000-000000000002";
        let other_db_uuid = "00000000-0000-0000-0000-000000000099";
        let other_col_uuid = "00000000-0000-0000-0000-000000000098";

        // A tier with all four pattern types - any match should route to tier 0
        let config = TiersConfig(vec![TierEntry {
            tier: 0,
            capacity: 4,
            patterns: vec![
                TierPattern::TenantId("vip_tenant".to_string()),
                TierPattern::DatabaseId(priority_db_uuid.to_string()),
                TierPattern::CollectionId(hot_collection_uuid.to_string()),
                TierPattern::CollectionSize { min: 0, max: 100 },
            ],
        }]);

        // Each of these matches exactly one pattern
        let by_tenant = test_collection("vip_tenant", other_db_uuid, other_col_uuid, 5000);
        let by_database = test_collection("other", priority_db_uuid, other_col_uuid, 5000);
        let by_collection = test_collection("other", other_db_uuid, hot_collection_uuid, 5000);
        let by_size = test_collection("other", other_db_uuid, other_col_uuid, 50);
        let no_match = test_collection("other", other_db_uuid, other_col_uuid, 5000);

        assert_eq!(config.resolve_tier(&by_tenant), Tier::new(0));
        assert_eq!(config.resolve_tier(&by_database), Tier::new(0));
        assert_eq!(config.resolve_tier(&by_collection), Tier::new(0));
        assert_eq!(config.resolve_tier(&by_size), Tier::new(0));
        assert_eq!(config.resolve_tier(&no_match), Tier::default());
    }

    // ==================== AllOf / AnyOf compound pattern tests ====================

    #[test]
    fn test_all_of_tenant_and_size() {
        let pattern = TierPattern::AllOf(vec![
            TierPattern::TenantId("premium".to_string()),
            TierPattern::CollectionSize {
                min: 1000,
                max: u64::MAX,
            },
        ]);

        let premium_large = test_collection("premium", "", "", 5000);
        let premium_small = test_collection("premium", "", "", 500);
        let regular_large = test_collection("regular", "", "", 5000);
        let regular_small = test_collection("regular", "", "", 500);

        assert!(pattern.matches(&premium_large));
        assert!(!pattern.matches(&premium_small));
        assert!(!pattern.matches(&regular_large));
        assert!(!pattern.matches(&regular_small));
    }

    #[test]
    fn test_all_of_empty_never_matches() {
        let pattern = TierPattern::AllOf(vec![]);
        let collection = test_collection("t", "", "", 100);
        assert!(!pattern.matches(&collection));
    }

    #[test]
    fn test_any_of_matches_either() {
        let pattern = TierPattern::AnyOf(vec![
            TierPattern::TenantId("alpha".to_string()),
            TierPattern::TenantId("beta".to_string()),
        ]);

        let alpha = test_collection("alpha", "", "", 0);
        let beta = test_collection("beta", "", "", 0);
        let gamma = test_collection("gamma", "", "", 0);

        assert!(pattern.matches(&alpha));
        assert!(pattern.matches(&beta));
        assert!(!pattern.matches(&gamma));
    }

    #[test]
    fn test_any_of_empty_never_matches() {
        let pattern = TierPattern::AnyOf(vec![]);
        let collection = test_collection("t", "", "", 100);
        assert!(!pattern.matches(&collection));
    }

    #[test]
    fn test_nested_all_of_inside_any_of() {
        let pattern = TierPattern::AnyOf(vec![
            TierPattern::AllOf(vec![
                TierPattern::TenantId("premium".to_string()),
                TierPattern::CollectionSize {
                    min: 1000,
                    max: u64::MAX,
                },
            ]),
            TierPattern::TenantId("vip".to_string()),
        ]);

        let premium_large = test_collection("premium", "", "", 5000);
        let premium_small = test_collection("premium", "", "", 100);
        let vip_any = test_collection("vip", "", "", 0);
        let regular = test_collection("regular", "", "", 5000);

        assert!(pattern.matches(&premium_large));
        assert!(!pattern.matches(&premium_small));
        assert!(pattern.matches(&vip_any));
        assert!(!pattern.matches(&regular));
    }

    #[test]
    fn test_resolve_tier_with_all_of() {
        let config = TiersConfig(vec![TierEntry {
            tier: 0,
            capacity: 15,
            patterns: vec![TierPattern::AllOf(vec![
                TierPattern::TenantId("premium".to_string()),
                TierPattern::CollectionSize {
                    min: 1000001,
                    max: u64::MAX,
                },
            ])],
        }]);

        let premium_huge = test_collection("premium", "", "", 2_000_000);
        let premium_small = test_collection("premium", "", "", 500);
        let regular_huge = test_collection("regular", "", "", 2_000_000);

        assert_eq!(config.resolve_tier(&premium_huge), Tier::new(0));
        assert_eq!(config.resolve_tier(&premium_small), Tier::default());
        assert_eq!(config.resolve_tier(&regular_huge), Tier::default());
    }

    // ==================== TierPattern::matches() boundary tests ====================

    #[test]
    fn test_collection_size_boundaries() {
        let pattern = TierPattern::CollectionSize { min: 100, max: 200 };

        let below = test_collection("t", "", "", 99);
        let at_min = test_collection("t", "", "", 100);
        let middle = test_collection("t", "", "", 150);
        let at_max_minus_one = test_collection("t", "", "", 199);
        let at_max = test_collection("t", "", "", 200);
        let above = test_collection("t", "", "", 201);

        assert!(!pattern.matches(&below));
        assert!(pattern.matches(&at_min)); // min is inclusive
        assert!(pattern.matches(&middle));
        assert!(pattern.matches(&at_max_minus_one));
        assert!(!pattern.matches(&at_max)); // max is exclusive
        assert!(!pattern.matches(&above));
    }

    // ==================== Deserialization tests ====================

    #[test]
    fn test_tiers_config_deserialization() {
        let json = r#"[
            {
                "tier": 0,
                "capacity": 4,
                "patterns": [{"tenant_id": "premium"}]
            },
            {
                "tier": 1,
                "capacity": 5,
                "patterns": [{"collection_size": {"min": 0, "max": 10000}}]
            }
        ]"#;
        let config: TiersConfig = serde_json::from_str(json).unwrap();

        assert_eq!(config.0.len(), 2);
        assert_eq!(config.0[0].tier, 0);
        assert_eq!(config.0[0].capacity, 4);
        assert_eq!(config.0[0].patterns.len(), 1);
        assert_eq!(config.0[1].tier, 1);
        assert_eq!(config.0[1].capacity, 5);
        assert_eq!(config.0[1].patterns.len(), 1);
    }

    #[test]
    fn test_tier_pattern_tenant_id_deserialization() {
        let json = r#"{"tenant_id": "my_tenant"}"#;
        let pattern: TierPattern = serde_json::from_str(json).unwrap();
        assert!(matches!(pattern, TierPattern::TenantId(ref id) if id == "my_tenant"));
    }

    #[test]
    fn test_tier_pattern_database_id_deserialization() {
        let json = r#"{"database_id": "db-123"}"#;
        let pattern: TierPattern = serde_json::from_str(json).unwrap();
        assert!(matches!(pattern, TierPattern::DatabaseId(ref id) if id == "db-123"));
    }

    #[test]
    fn test_tier_pattern_collection_id_deserialization() {
        let json = r#"{"collection_id": "col-456"}"#;
        let pattern: TierPattern = serde_json::from_str(json).unwrap();
        assert!(matches!(pattern, TierPattern::CollectionId(ref id) if id == "col-456"));
    }

    #[test]
    fn test_tier_pattern_collection_size_deserialization() {
        let json = r#"{"collection_size": {"min": 100, "max": 500}}"#;
        let pattern: TierPattern = serde_json::from_str(json).unwrap();
        assert!(matches!(
            pattern,
            TierPattern::CollectionSize { min: 100, max: 500 }
        ));
    }

    #[test]
    fn test_tier_pattern_all_of_deserialization() {
        let json = r#"{"all_of": [{"tenant_id": "premium"}, {"collection_size": {"min": 1000, "max": 9999999}}]}"#;
        let pattern: TierPattern = serde_json::from_str(json).unwrap();
        match pattern {
            TierPattern::AllOf(ref sub) => {
                assert_eq!(sub.len(), 2);
                assert!(matches!(sub[0], TierPattern::TenantId(ref id) if id == "premium"));
                assert!(matches!(
                    sub[1],
                    TierPattern::CollectionSize {
                        min: 1000,
                        max: 9999999
                    }
                ));
            }
            _ => panic!("Expected AllOf"),
        }
    }

    #[test]
    fn test_tier_pattern_any_of_deserialization() {
        let json = r#"{"any_of": [{"tenant_id": "a"}, {"tenant_id": "b"}]}"#;
        let pattern: TierPattern = serde_json::from_str(json).unwrap();
        match pattern {
            TierPattern::AnyOf(ref sub) => {
                assert_eq!(sub.len(), 2);
            }
            _ => panic!("Expected AnyOf"),
        }
    }

    #[test]
    fn test_tiers_config_with_all_of_deserialization() {
        let json = r#"[
            {
                "tier": 0,
                "capacity": 15,
                "patterns": [{"all_of": [{"tenant_id": "y"}, {"collection_size": {"min": 1000001, "max": 18446744073709551615}}]}]
            }
        ]"#;
        let config: TiersConfig = serde_json::from_str(json).unwrap();
        assert_eq!(config.0.len(), 1);
        assert_eq!(config.0[0].tier, 0);
        assert_eq!(config.0[0].capacity, 15);
        assert_eq!(config.0[0].patterns.len(), 1);
        assert!(matches!(config.0[0].patterns[0], TierPattern::AllOf(_)));
    }

    #[test]
    fn test_empty_tiers_config_deserialization() {
        let json = "[]";
        let config: TiersConfig = serde_json::from_str(json).unwrap();
        assert!(config.0.is_empty());
    }

    #[test]
    fn test_tier_entry_with_empty_patterns_deserialization() {
        let json = r#"[{"tier": 0, "capacity": 10}]"#;
        let config: TiersConfig = serde_json::from_str(json).unwrap();
        assert_eq!(config.0.len(), 1);
        assert_eq!(config.0[0].tier, 0);
        assert_eq!(config.0[0].capacity, 10);
        assert!(config.0[0].patterns.is_empty()); // Default empty
    }

    // ==================== Validation tests ====================

    #[test]
    fn test_validate_empty_config() {
        let config = TiersConfig::default();
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_validate_valid_contiguous_tiers() {
        let config = TiersConfig(vec![
            TierEntry {
                tier: 0,
                capacity: 4,
                patterns: vec![],
            },
            TierEntry {
                tier: 1,
                capacity: 5,
                patterns: vec![],
            },
            TierEntry {
                tier: 2,
                capacity: 3,
                patterns: vec![],
            },
        ]);
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_validate_zero_capacity_error() {
        let config = TiersConfig(vec![TierEntry {
            tier: 0,
            capacity: 0,
            patterns: vec![],
        }]);
        assert!(matches!(
            config.validate(),
            Err(TiersConfigError::ZeroCapacity(0))
        ));
    }

    #[test]
    fn test_validate_non_contiguous_tiers_error() {
        let config = TiersConfig(vec![
            TierEntry {
                tier: 0,
                capacity: 4,
                patterns: vec![],
            },
            TierEntry {
                tier: 2, // Gap: missing tier 1
                capacity: 6,
                patterns: vec![],
            },
        ]);
        assert!(matches!(
            config.validate(),
            Err(TiersConfigError::NonContiguousTiers {
                expected: 1,
                actual: 2
            })
        ));
    }

    #[test]
    fn test_validate_not_starting_from_zero_error() {
        let config = TiersConfig(vec![TierEntry {
            tier: 1, // Should start from 0
            capacity: 4,
            patterns: vec![],
        }]);
        assert!(matches!(
            config.validate(),
            Err(TiersConfigError::NonContiguousTiers {
                expected: 0,
                actual: 1
            })
        ));
    }

    #[test]
    fn test_validate_duplicate_tier_error() {
        let config = TiersConfig(vec![
            TierEntry {
                tier: 0,
                capacity: 4,
                patterns: vec![],
            },
            TierEntry {
                tier: 0, // Duplicate
                capacity: 5,
                patterns: vec![],
            },
        ]);
        assert!(matches!(
            config.validate(),
            Err(TiersConfigError::DuplicateTier(0))
        ));
    }

    // The local executor reads its retry as the distributed one does: by default the same.
    #[test]
    fn the_local_executor_reads_its_retry_as_the_distributed_one() {
        let retry = |config: &str| {
            let ExecutorConfig::Local(config) = serde_json::from_str(config).unwrap() else {
                panic!("not a local executor: {config}");
            };
            let retry = config.retry;
            (
                retry.factor,
                retry.min_delay_ms,
                retry.max_delay_ms,
                retry.max_attempts,
                retry.jitter,
            )
        };
        let default = RetryConfig::default();
        assert_eq!(
            retry(r#"{"local": {"spann": true}}"#),
            (
                default.factor,
                default.min_delay_ms,
                default.max_delay_ms,
                default.max_attempts,
                default.jitter
            )
        );
        assert_eq!(
            retry(
                r#"{"local": {"spann": true, "retry": {"factor": 3.0, "min_delay_ms": 10, "max_delay_ms": 20, "max_attempts": 2, "jitter": false}}}"#
            ),
            (3.0, 10, 20, 2, false)
        );
    }

    // The local executor reads its bounded_wal_limit as the query service of distributed Chroma does: by default the same,
    // 250 (rust/worker/src/config.rs).
    #[test]
    fn the_local_executor_reads_its_bounded_wal_limit_as_the_distributed_one() {
        let limit = |config: &str| {
            let ExecutorConfig::Local(config) = serde_json::from_str(config).unwrap() else {
                panic!("not a local executor: {config}");
            };
            config.bounded_wal_limit
        };
        assert_eq!(limit(r#"{"local": {"spann": true}}"#), 250);
        assert_eq!(LocalExecutorConfig::default().bounded_wal_limit, 250);
        assert_eq!(
            limit(r#"{"local": {"spann": true, "bounded_wal_limit": 7}}"#),
            7
        );
    }

    // SPANN is on by default, for the collections that ask for it; a configuration turns it off.
    #[test]
    fn the_local_executor_gives_spann_by_default() {
        let spann = |config: &str| {
            let ExecutorConfig::Local(config) = serde_json::from_str(config).unwrap() else {
                panic!("not a local executor: {config}");
            };
            config.spann
        };
        assert!(spann(r#"{"local": {}}"#));
        assert!(!spann(r#"{"local": {"spann": false}}"#));
        assert!(LocalExecutorConfig::default().spann);
    }
}
