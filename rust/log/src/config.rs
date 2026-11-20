use chroma_memberlist::config::CustomResourceMemberlistProviderConfig;
use serde::{Deserialize, Serialize};

#[derive(Deserialize, Clone, Serialize, Debug)]
pub struct GrpcLogConfig {
    #[serde(default = "GrpcLogConfig::default_connect_timeout_ms")]
    pub connect_timeout_ms: u64,
    #[serde(default = "GrpcLogConfig::default_request_timeout_ms")]
    pub request_timeout_ms: u64,
    /// Largest `PushLogsRequest` this client will put on the wire.
    ///
    /// Must stay at or below the log service's decode limit, otherwise an oversized batch leaves
    /// the client fine and is rejected on arrival, with nothing in the error naming the request
    /// that caused it.
    #[serde(default = "GrpcLogConfig::default_max_encoding_message_size")]
    pub max_encoding_message_size: usize,
    #[serde(default = "GrpcLogConfig::default_max_decoding_message_size")]
    pub max_decoding_message_size: usize,
    #[serde(default = "GrpcLogConfig::default_memberlist_provider")]
    pub memberlist_provider: chroma_memberlist::config::MemberlistProviderConfig,
    #[serde(default = "GrpcLogConfig::default_assignment")]
    pub assignment: chroma_config::assignment::config::AssignmentPolicyConfig,
    #[serde(default = "GrpcLogConfig::default_port")]
    pub port: u16,
}

impl GrpcLogConfig {
    fn default_connect_timeout_ms() -> u64 {
        5000
    }

    fn default_request_timeout_ms() -> u64 {
        5000
    }

    /// Matches the log service's default decode limit.
    fn default_max_encoding_message_size() -> usize {
        32_000_000
    }

    fn default_max_decoding_message_size() -> usize {
        32_000_000
    }

    fn default_memberlist_provider() -> chroma_memberlist::config::MemberlistProviderConfig {
        chroma_memberlist::config::MemberlistProviderConfig::CustomResource(
            CustomResourceMemberlistProviderConfig {
                kube_namespace: "chroma".to_string(),
                memberlist_name: "rust-log-service-memberlist".to_string(),
                queue_size: 100,
            },
        )
    }

    fn default_assignment() -> chroma_config::assignment::config::AssignmentPolicyConfig {
        chroma_config::assignment::config::AssignmentPolicyConfig::RendezvousHashing(
            chroma_config::assignment::config::RendezvousHashingAssignmentPolicyConfig {
                hasher: chroma_config::assignment::config::HasherType::Murmur3,
            },
        )
    }

    fn default_port() -> u16 {
        50051
    }
}

impl Default for GrpcLogConfig {
    fn default() -> Self {
        GrpcLogConfig {
            connect_timeout_ms: GrpcLogConfig::default_connect_timeout_ms(),
            request_timeout_ms: GrpcLogConfig::default_request_timeout_ms(),
            max_encoding_message_size: GrpcLogConfig::default_max_encoding_message_size(),
            max_decoding_message_size: GrpcLogConfig::default_max_decoding_message_size(),
            memberlist_provider: GrpcLogConfig::default_memberlist_provider(),
            assignment: GrpcLogConfig::default_assignment(),
            port: GrpcLogConfig::default_port(),
        }
    }
}

#[derive(Deserialize, Clone, Serialize, Debug)]
pub struct SqliteLogConfig {
    pub tenant_id: String,
    pub topic_namespace: String,
    /// The records of the log of a SPANN collection after its last flush from which a write to it is refused, until a
    /// flush takes them, as num_records_before_backpressure of the log service of distributed Chroma, with the value of
    /// rust/worker/chroma_config.yaml.
    #[serde(default = "SqliteLogConfig::default_num_records_before_backpressure")]
    pub num_records_before_backpressure: u64,
    /// How long the records of a collection that conditional transactions use stay in the log after they are written, so
    /// that a commit can still check the records written after its reads: as the garbage collector of distributed Chroma
    /// keeps the log down to the versions of the last relative_cutoff_time_seconds, with the value of
    /// rust/garbage_collector/garbage_collector_config.yaml (12 hours). The other collections purge what they applied at
    /// once, as Chroma 1.5.9.
    #[serde(default = "SqliteLogConfig::default_purge_cutoff_time_seconds")]
    pub purge_cutoff_time_seconds: u64,
}

impl SqliteLogConfig {
    pub fn default_num_records_before_backpressure() -> u64 {
        100_000
    }

    pub fn default_purge_cutoff_time_seconds() -> u64 {
        43_200
    }
}

impl Default for SqliteLogConfig {
    fn default() -> Self {
        SqliteLogConfig {
            tenant_id: "default".to_string(),
            topic_namespace: "default".to_string(),
            num_records_before_backpressure:
                SqliteLogConfig::default_num_records_before_backpressure(),
            purge_cutoff_time_seconds: SqliteLogConfig::default_purge_cutoff_time_seconds(),
        }
    }
}

#[derive(Deserialize, Clone, Serialize, Debug)]
pub enum LogConfig {
    #[serde(alias = "grpc")]
    Grpc(GrpcLogConfig),
    #[serde(alias = "sqlite")]
    Sqlite(SqliteLogConfig),
}

impl Default for LogConfig {
    fn default() -> Self {
        LogConfig::Grpc(GrpcLogConfig::default())
    }
}
