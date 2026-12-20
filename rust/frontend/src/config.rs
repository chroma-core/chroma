use crate::{
    executor::config::{ExecutorConfig, LocalExecutorConfig},
    CollectionsWithSegmentsProviderConfig,
};
use chroma_log::{config::LogConfig, LocalCompactionManagerConfig};
use chroma_segment::local_segment_manager::LocalSegmentManagerConfig;
use chroma_sqlite::config::SqliteDBConfig;
use chroma_sysdb::{GrpcSysDbConfig, SysDbConfig};
use chroma_types::{default_default_knn_index, KnnIndex, ServerInfo};
use figment::providers::{Format, Yaml};
use mdac::CircuitBreakerConfig;
use rust_embed::Embed;
use serde::{Deserialize, Serialize};

// Re-export generic scaffolding config types from frontend-core so that
// downstream consumers of `chroma_frontend::config` keep working.
pub use frontend_core::config::{OpenTelemetryConfig, ScorecardRule};

fn default_sysdb_config() -> SysDbConfig {
    SysDbConfig::Sqlite(Default::default())
}

fn default_log_config() -> LogConfig {
    LogConfig::Sqlite(Default::default())
}

fn default_executor_config() -> ExecutorConfig {
    ExecutorConfig::Local(LocalExecutorConfig::default())
}

fn default_sqlitedb() -> Option<SqliteDBConfig> {
    Some(SqliteDBConfig::default())
}

fn default_segment_manager_config() -> Option<LocalSegmentManagerConfig> {
    Some(LocalSegmentManagerConfig {
        hnsw_index_pool_cache_config: chroma_cache::CacheConfig::Memory(
            chroma_cache::FoyerCacheConfig {
                capacity: 65536,
                ..Default::default()
            },
        ),
        persist_path: None,
        hnsw_min_save_interval_seconds: None,
        spann_block_cache_mib: None,
    })
}

#[derive(Deserialize, Serialize, Clone, Debug)]
pub struct FrontendConfig {
    #[serde(default)]
    pub allow_reset: bool,
    #[serde(default = "default_sqlitedb")]
    pub sqlitedb: Option<SqliteDBConfig>,
    #[serde(default = "default_segment_manager_config")]
    pub segment_manager: Option<LocalSegmentManagerConfig>,
    #[serde(default = "default_sysdb_config")]
    pub sysdb: SysDbConfig,
    #[serde(default)]
    pub mcmr_sysdb: Option<GrpcSysDbConfig>,
    #[serde(default)]
    pub collections_with_segments_provider: CollectionsWithSegmentsProviderConfig,
    #[serde(default = "default_log_config")]
    pub log: LogConfig,
    /// When the SPANN collections of the single node flush their log to their files.
    #[serde(default)]
    pub local_compaction_manager: LocalCompactionManagerConfig,
    #[serde(default = "default_executor_config")]
    pub executor: ExecutorConfig,
    #[serde(default = "default_default_knn_index")]
    pub default_knn_index: KnnIndex,
    #[serde(default = "Default::default")]
    pub tenants_to_migrate_immediately: Vec<String>,
    #[serde(default = "Default::default")]
    pub tenants_to_migrate_immediately_threshold: Option<String>,
    #[serde(default = "default_enable_schema")]
    pub enable_schema: bool,
    #[serde(default = "default_min_records_for_invocation")]
    pub min_records_for_invocation: u64,
    #[serde(default = "Default::default")]
    pub tenants_with_quantization_enabled: Vec<String>,
    #[serde(default = "Default::default")]
    pub tenants_with_maxscore_enabled: Vec<String>,
    #[serde(default = "Default::default")]
    pub tenants_with_token_bitmap_fts_enabled: Vec<String>,
    #[serde(default = "Default::default")]
    pub tenants_with_transactions_enabled: Vec<String>,
    #[serde(default = "default_enable_log_scouting")]
    pub enable_log_scouting: bool,
    #[serde(default = "default_enable_transactions")]
    pub enable_transactions: bool,
}

impl FrontendConfig {
    pub fn sqlite_in_memory() -> Self {
        Self {
            allow_reset: false,
            sqlitedb: Some(SqliteDBConfig {
                url: None,
                ..Default::default()
            }),
            segment_manager: default_segment_manager_config(),
            sysdb: default_sysdb_config(),
            collections_with_segments_provider: Default::default(),
            mcmr_sysdb: None,
            log: default_log_config(),
            local_compaction_manager: Default::default(),
            executor: default_executor_config(),
            default_knn_index: default_default_knn_index(),
            tenants_to_migrate_immediately: vec![],
            tenants_to_migrate_immediately_threshold: None,
            enable_schema: default_enable_schema(),
            min_records_for_invocation: default_min_records_for_invocation(),
            tenants_with_quantization_enabled: vec![],
            tenants_with_maxscore_enabled: vec![],
            tenants_with_token_bitmap_fts_enabled: vec![],
            tenants_with_transactions_enabled: vec![],
            // The single node takes conditional transactions: only a conditional read looks at the log.
            enable_log_scouting: true,
            enable_transactions: true,
        }
    }
}

fn default_persist_path() -> String {
    "./chroma".to_string()
}

fn default_sqlite_filename() -> String {
    "chroma.sqlite3".to_string()
}

fn default_port() -> u16 {
    8000
}

fn default_listen_address() -> String {
    "0.0.0.0".to_string()
}

fn default_max_payload_size_bytes() -> usize {
    40 * 1024 * 1024 // 40 MB
}

fn default_enable_span_indexing() -> bool {
    false
}

fn default_enable_schema() -> bool {
    true
}

// Off unless a configuration turns them on. The configurations of the single node do (sample_configs/single_node.yaml
// and docker_single_node.yaml, FrontendConfig::sqlite_in_memory and the Python bindings): there only a conditional
// read looks at the log.
fn default_enable_log_scouting() -> bool {
    false
}

fn default_enable_transactions() -> bool {
    false
}

pub fn default_min_records_for_invocation() -> u64 {
    100
}

fn default_region() -> String {
    String::new()
}

#[derive(Deserialize, Serialize, Clone, Debug)]
pub struct FrontendServerConfig {
    #[serde(flatten)]
    pub frontend: FrontendConfig,
    #[serde(default = "default_port")]
    pub port: u16,
    #[serde(default = "default_listen_address")]
    pub listen_address: String,
    #[serde(default = "default_max_payload_size_bytes")]
    pub max_payload_size_bytes: usize,
    #[serde(default = "CircuitBreakerConfig::default")]
    pub circuit_breaker: CircuitBreakerConfig,
    #[serde(default)]
    pub scorecard_enabled: bool,
    #[serde(default)]
    pub scorecard: Vec<ScorecardRule>,
    pub open_telemetry: Option<OpenTelemetryConfig>,
    #[serde(default)]
    pub stdout_tracing: bool,
    #[serde(default = "default_persist_path")]
    pub persist_path: String,
    /// The shortest time, in seconds, between two saves of a local HNSW index after its first one, whatever
    /// `sync_threshold` says: 0 without it, which saves at every threshold, in the background.
    #[serde(default)]
    pub hnsw_min_save_interval_seconds: Option<u64>,
    /// The limit, in MiB, of the memory that the cache of the blocks of the SPANN indexes holds: 256 without it.
    #[serde(default)]
    pub spann_block_cache_mib: Option<usize>,
    #[serde(default = "default_sqlite_filename")]
    pub sqlite_filename: String,
    #[serde(default)]
    pub cors_allow_origins: Option<Vec<String>>,
    #[serde(default = "default_enable_span_indexing")]
    pub enable_span_indexing: bool,
    #[serde(default = "default_region")]
    pub region: String,
    /// The users and their API keys, in the file format of the Python server (`chroma_server_authn_credentials_file`).
    /// Without it, and without `server_authn_credentials`, every request is allowed.
    #[serde(default)]
    pub server_authn_credentials_file: Option<String>,
    /// A single API key, for every tenant (`chroma_server_authn_credentials` in the Python server).
    #[serde(default)]
    pub server_authn_credentials: Option<String>,
    /// The header of the API key (`chroma_auth_token_transport_header` in the Python server): `X-Chroma-Token`, as on
    /// Chroma Cloud, or `Authorization` for `Bearer <key>`, and then only that one. Without it, either header.
    #[serde(default)]
    pub auth_token_transport_header: Option<String>,
    /// The `server` block of `/api/v2/pre-flight-checks`, set by `chroma run` and never read from the file.
    #[serde(skip)]
    pub server_info: Option<ServerInfo>,
}

const DEFAULT_CONFIG_PATH: &str = "sample_configs/distributed.yaml";
const DEFAULT_SINGLE_NODE_CONFIG_FILENAME: &str = "sample_configs/single_node.yaml";

#[derive(Embed)]
#[folder = "./"]
#[include = "*.yaml"]
struct DefaultConfigurationsFolder;

impl FrontendServerConfig {
    pub fn load() -> Self {
        Self::load_from_path(DEFAULT_CONFIG_PATH)
    }

    pub fn load_from_path(path: &str) -> Self {
        frontend_core::config::load_yaml_with_env(path)
    }

    pub fn single_node_default() -> Self {
        // TOOD: unify this with load_from_path to get the env overrides
        let config = DefaultConfigurationsFolder::get(DEFAULT_SINGLE_NODE_CONFIG_FILENAME)
            .expect("Failed to load default single node frontend config");
        let config_data = config.data;
        let config_str = std::str::from_utf8(&config_data).expect("Failed to parse config data");
        let f = figment::Figment::from(Yaml::string(config_str));
        let res = f.extract();
        match res {
            Ok(config) => config,
            Err(e) => panic!("Error loading config: {}", e),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::{config::FrontendServerConfig, executor::config::ExecutorConfig};
    use chroma_cache::CacheConfig;

    #[test]
    fn test_load_config() {
        let config = FrontendServerConfig::load();
        let sysdb_config = config.frontend.sysdb;
        let sysdb_config = match sysdb_config {
            chroma_sysdb::SysDbConfig::Grpc(grpc_sys_db_config) => grpc_sys_db_config,
            chroma_sysdb::SysDbConfig::Sqlite(_) => {
                panic!("Expected grpc sysdb config, got sqlite sysdb config")
            }
        };
        assert_eq!(sysdb_config.host, "sysdb.chroma");
        assert_eq!(sysdb_config.port, 50051);
        assert_eq!(sysdb_config.connect_timeout_ms, 60000);
        assert_eq!(sysdb_config.request_timeout_ms, 60000);
        assert_eq!(sysdb_config.num_channels, 5);
        assert_eq!(
            config
                .frontend
                .collections_with_segments_provider
                .permitted_parallelism,
            180
        );
        match config.frontend.collections_with_segments_provider.cache {
            CacheConfig::Memory(c) => {
                assert_eq!(c.capacity, 1000);
            }
            CacheConfig::Disk(c) => {
                assert_eq!(c.capacity, 1000);
            }
            CacheConfig::Nop => {}
            _ => {}
        }
        assert!(config.frontend.enable_schema);
        assert!(!config.frontend.enable_transactions);
        assert_eq!(
            config.frontend.tenants_with_transactions_enabled,
            vec!["default_tenant"]
        );
        match &config.frontend.executor {
            ExecutorConfig::Distributed(distributed_config) => {
                assert_eq!(
                    distributed_config.grpc.max_encoding_message_size,
                    40 * 1024 * 1024
                );
                assert_eq!(
                    distributed_config.grpc.max_decoding_message_size,
                    40 * 1024 * 1024
                );
                assert_eq!(distributed_config.grpc.max_concurrent_streams, 100);
                assert!(distributed_config
                    .max_query_service_response_size_bytes
                    .is_none());
            }
            ExecutorConfig::Local(_) => panic!("Expected distributed executor config"),
        }
    }

    // The timer of the flushes of SPANN collections reads local_compaction_manager, with the defaults of distributed
    // Chroma for what it leaves out. max_compaction_size has a test of its own: its default is not that of distributed
    // Chroma.
    #[test]
    fn local_compaction_manager_takes_the_defaults_of_distributed_chroma() {
        use figment::providers::{Format, Yaml};
        let read = |yaml: &str| {
            let config = figment::Figment::from(Yaml::string(yaml))
                .extract::<super::FrontendConfig>()
                .unwrap()
                .local_compaction_manager;
            (
                config.compaction_interval_sec,
                config.min_compaction_size,
                config.timeout_us,
                config.max_partition_size,
                config.max_concurrent_jobs,
            )
        };
        assert_eq!(
            read("allow_reset: false\n"),
            (10, 10, 86_400_000_000, 5_000, 50)
        );
        assert_eq!(
            read("local_compaction_manager:\n  compaction_interval_sec: 30\n"),
            (30, 10, 86_400_000_000, 5_000, 50)
        );
    }

    // The single node flushes up to 50,000 records at a time, as a flush of the timer that takes them all is followed
    // by the next at once; distributed Chroma takes 10,000 (rust/worker/chroma_config.yaml).
    #[test]
    fn local_compaction_manager_takes_50_000_records_a_flush_on_the_single_node() {
        use figment::providers::{Format, Yaml};
        let read = |yaml: &str| {
            figment::Figment::from(Yaml::string(yaml))
                .extract::<super::FrontendConfig>()
                .unwrap()
                .local_compaction_manager
                .max_compaction_size
        };
        assert_eq!(read("allow_reset: false\n"), 50_000);
        assert_eq!(
            read("local_compaction_manager:\n  max_compaction_size: 500\n"),
            500
        );
    }

    // hnsw_min_save_interval_seconds of the server reaches the segment manager, which takes 0 seconds without it; a
    // value in the block of the segment manager (segment_manager, at the top of the file: the frontend block is flattened
    // into the server one) wins, as persist_path does.
    #[test]
    fn the_min_save_interval_of_the_server_reaches_the_segment_manager() {
        use figment::providers::{Format, Yaml};
        let read = |yaml: &str| {
            let default =
                super::DefaultConfigurationsFolder::get(super::DEFAULT_SINGLE_NODE_CONFIG_FILENAME)
                    .unwrap()
                    .data;
            let config: FrontendServerConfig =
                figment::Figment::from(Yaml::string(std::str::from_utf8(&default).unwrap()))
                    .merge(Yaml::string(yaml))
                    .extract()
                    .unwrap();
            crate::local_frontend_config(&config)
                .segment_manager
                .unwrap()
                .hnsw_min_save_interval_seconds
        };
        assert_eq!(read("port: 8000\n"), None);
        assert_eq!(read("hnsw_min_save_interval_seconds: 0\n"), Some(0));
        assert_eq!(read("hnsw_min_save_interval_seconds: 45\n"), Some(45));
        assert_eq!(
            read("hnsw_min_save_interval_seconds: 45\nsegment_manager:\n  hnsw_min_save_interval_seconds: 5\n"),
            Some(5)
        );
    }

    // spann_block_cache_mib of the server reaches the segment manager; a value in the block of the segment manager wins.
    #[test]
    fn the_block_cache_limit_of_the_server_reaches_the_segment_manager() {
        use figment::providers::{Format, Yaml};
        let read = |yaml: &str| {
            let default =
                super::DefaultConfigurationsFolder::get(super::DEFAULT_SINGLE_NODE_CONFIG_FILENAME)
                    .unwrap()
                    .data;
            let config: FrontendServerConfig =
                figment::Figment::from(Yaml::string(std::str::from_utf8(&default).unwrap()))
                    .merge(Yaml::string(yaml))
                    .extract()
                    .unwrap();
            crate::local_frontend_config(&config)
                .segment_manager
                .unwrap()
                .spann_block_cache_mib
        };
        assert_eq!(read("port: 8000\n"), None);
        assert_eq!(read("spann_block_cache_mib: 512\n"), Some(512));
        assert_eq!(
            read("spann_block_cache_mib: 512\nsegment_manager:\n  spann_block_cache_mib: 64\n"),
            Some(64)
        );
    }

    #[test]
    fn single_node_full_config_valid() {
        let config = FrontendServerConfig::load_from_path("sample_configs/single_node_full.yaml");
        assert_eq!(config.port, 8000);
        assert!(config.frontend.enable_transactions);
        assert!(config.frontend.enable_log_scouting);
        assert!(config.frontend.tenants_with_transactions_enabled.is_empty());
    }

    // Conditional transactions are off unless a configuration turns them on, as in distributed Chroma; the
    // configurations of the single node turn them on.
    #[test]
    fn conditional_transactions_are_on_where_a_configuration_turns_them_on() {
        use figment::providers::{Format, Yaml};
        let without: FrontendServerConfig =
            figment::Figment::from(Yaml::string("persist_path: \"./chroma\"\n"))
                .extract()
                .unwrap();
        assert!(!without.frontend.enable_transactions);
        assert!(!without.frontend.enable_log_scouting);
        for config in [
            FrontendServerConfig::single_node_default(),
            FrontendServerConfig::load_from_path("sample_configs/docker_single_node.yaml"),
            FrontendServerConfig::load_from_path("sample_configs/single_node_full.yaml"),
        ] {
            assert!(config.frontend.enable_transactions);
            assert!(config.frontend.enable_log_scouting);
        }
        let in_memory = crate::config::FrontendConfig::sqlite_in_memory();
        assert!(in_memory.enable_transactions && in_memory.enable_log_scouting);
    }

    #[test]
    fn tilt_dev_configs_use_short_cache_ttl() {
        for path in [
            "sample_configs/distributed.yaml",
            "sample_configs/distributed_mcmr.yaml",
            "sample_configs/distributed2.yaml",
        ] {
            let config = FrontendServerConfig::load_from_path(path);
            assert_eq!(
                config
                    .frontend
                    .collections_with_segments_provider
                    .cache_ttl_secs,
                2,
                "{path}"
            );
            assert!(!config.frontend.enable_transactions, "{path}");
            assert_eq!(
                config.frontend.tenants_with_transactions_enabled,
                vec!["default_tenant"],
                "{path}"
            );
        }
    }
}
