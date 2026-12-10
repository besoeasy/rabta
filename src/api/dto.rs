//! Wire-shape types used by the generated OpenAPI document.
//!
//! Every JSON response is either built from these types or, where the body is
//! streamed raw (the event list and stored envelopes), described by them.
//! Tests validate real handler payloads against the generated schemas, which
//! keeps the document honest without changing the bytes on the wire.

use serde::Serialize;
use utoipa::ToSchema;
use utoipa::openapi::schema::{KnownFormat, ObjectBuilder, SchemaFormat, Type};

use crate::types::{BlobHash, EventId, OwnerKey, Timestamp};

// ---------------------------------------------------------------------------
// Typed wire primitives from `crate::types` get schemas here instead of
// adding documentation derives to that module.
// ---------------------------------------------------------------------------

/// The primitives are opaque: their composite schema is just their own.
macro_rules! wire_primitive {
    ($ty:ty, $schema:expr) => {
        impl utoipa::__dev::ComposeSchema for $ty {
            fn compose(
                _: Vec<utoipa::openapi::RefOr<utoipa::openapi::schema::Schema>>,
            ) -> utoipa::openapi::RefOr<utoipa::openapi::schema::Schema> {
                ($schema).into()
            }
        }

        impl ToSchema for $ty {}
    };
}

wire_primitive!(
    EventId,
    ObjectBuilder::new()
        .schema_type(Type::String)
        .pattern(Some("^[0-9a-f]{64}$"))
        .description(Some(
            "Lowercase hex SHA-256 of the canonical envelope digest."
        ))
);

wire_primitive!(
    BlobHash,
    ObjectBuilder::new()
        .schema_type(Type::String)
        .pattern(Some("^[0-9a-f]{64}$"))
        .description(Some("Lowercase hex SHA-256 of the raw blob body."))
);

wire_primitive!(
    OwnerKey,
    ObjectBuilder::new()
        .schema_type(Type::String)
        .pattern(Some("^ed25519:[0-9a-fA-F]{64}$"))
        .description(Some(
            "Ed25519 public key as `ed25519:<64 hex>`. The server stores it lowercase."
        ))
);

wire_primitive!(
    Timestamp,
    ObjectBuilder::new()
        .schema_type(Type::Integer)
        .format(Some(SchemaFormat::KnownFormat(KnownFormat::Int64)))
        .description(Some("Unix seconds."))
);

// ---------------------------------------------------------------------------
// Ops and meta
// ---------------------------------------------------------------------------

/// `GET /api/v1/health` success body.
#[derive(Debug, Serialize, ToSchema)]
pub struct HealthResponse {
    /// Always `ok` on a 200.
    pub status: HealthStatus,
    /// Lowercase hex SHA-256 of the node's Ed25519 public key.
    #[schema(pattern = "^[0-9a-f]{64}$")]
    pub node_id: String,
    /// Live, unexpired events.
    #[schema(minimum = 0)]
    pub live_events: i64,
    /// Live blobs.
    #[schema(minimum = 0)]
    pub live_blobs: i64,
}

/// Liveness outcome.
#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum HealthStatus {
    Ok,
    Error,
}

/// `GET /api/v1/health` failure body.
#[derive(Debug, Serialize, ToSchema)]
pub struct HealthError {
    /// Always `error`.
    pub status: HealthStatus,
}

/// `GET /api/v1/` route index.
#[derive(Debug, Serialize, ToSchema)]
pub struct ApiIndex {
    pub service: String,
    pub version: String,
    pub api_version: String,
    pub base_path: String,
    pub description: String,
    #[schema(pattern = "^[0-9a-f]{64}$")]
    pub node_id: String,
    #[schema(pattern = "^ed25519:[0-9a-f]{64}$")]
    pub public_key: String,
    /// `"METHOD /api/v1/path"` to a short description.
    pub routes: std::collections::BTreeMap<String, String>,
}

/// `GET /api/v1/node` identity and runtime snapshot.
#[derive(Debug, Serialize, ToSchema)]
pub struct NodeIdentity {
    /// Lowercase hex SHA-256 of the node's raw Ed25519 public key.
    #[schema(pattern = "^[0-9a-f]{64}$")]
    pub node_id: String,
    /// The node's Ed25519 public key.
    #[schema(pattern = "^ed25519:[0-9a-f]{64}$")]
    pub public_key: String,
    /// Always `ed25519`.
    pub algorithm: String,
    /// Always `generated` (ephemeral identity created at process boot).
    #[schema(example = "generated")]
    pub source: String,
    /// Peer node base URLs configured in `SYNC`, in configured order.
    #[schema(max_items = 4)]
    pub sync: Vec<String>,
    /// The operator's optional on-chain donation address; null when unset.
    #[schema(max_length = 90)]
    pub donate: Option<String>,
    pub started_at: i64,
    #[schema(minimum = 0)]
    pub uptime_s: i64,
    pub version: String,
    pub api_version: String,
    pub events: StatsEvents,
    pub limits: StatsLimits,
    pub blobs: StatsBlobs,
    pub storage: StatsStorage,
    pub reaper: StatsReaper,
    pub eviction: StatsEviction,
    pub upload: StatsUpload,
    pub peers: StatsPeers,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct StatsLimits {
    /// Minimum event TTL in seconds. There is no maximum TTL: how long an
    /// event lives is the publisher's choice, not the relay's.
    #[schema(minimum = 0)]
    pub min_ttl_s: i64,
    pub battery: StatsBatteryLimits,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct StatsBatteryLimits {
    #[schema(minimum = 0)]
    pub event_cost: f64,
    #[schema(minimum = 0)]
    pub blob_cost: f64,
    #[schema(minimum = 0)]
    pub push_multiplier: f64,
    #[schema(minimum = 0)]
    pub regen_per_sec: f64,
    #[schema(minimum = 0)]
    pub sync_floor: f64,
    #[schema(minimum = 0)]
    pub read_only_floor: f64,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct StatsEvents {
    #[schema(minimum = 0)]
    pub live: i64,
    /// Charged live envelope bytes.
    #[schema(minimum = 0)]
    pub bytes: i64,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct StatsBlobs {
    #[schema(minimum = 0)]
    pub live: i64,
    #[schema(minimum = 0)]
    pub bytes: i64,
    #[schema(minimum = 0)]
    pub claimed_bytes: i64,
    #[schema(minimum = 0)]
    pub unclaimed: i64,
    #[schema(minimum = 0)]
    pub unclaimed_bytes: i64,
    #[schema(minimum = 0)]
    pub unclaimed_limit_bytes: u64,
    /// Blob-count ceiling for the unclaimed plane.
    #[schema(minimum = 1)]
    pub unclaimed_max_blobs: u64,
    #[schema(minimum = 0)]
    pub max_single_bytes: u64,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct StatsStorage {
    /// Effective storage budget (STORAGE after any boot-time clamp).
    pub store_bytes: u64,
    /// Eviction target: 95% of the effective budget.
    pub target_bytes: u64,
    /// Charged bytes: live envelopes plus claimed blobs.
    pub used_bytes: i64,
    pub configured_bytes: u64,
    pub clamped_to_free: bool,
    #[schema(minimum = 0)]
    pub free_bytes: u64,
    pub data_dir: String,
    /// Number of configured POLICY rules.
    #[schema(minimum = 0)]
    pub policy_rules: usize,
    #[schema(minimum = 0)]
    pub policy_event_bytes: i64,
    #[schema(minimum = 0)]
    pub policy_blob_bytes: i64,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct StatsReaper {
    #[schema(minimum = 0)]
    pub interval_s: u64,
    /// Unix seconds of the last completed sweep, or null before the first one.
    pub last_sweep_at: Option<i64>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct StatsEviction {
    #[schema(minimum = 0)]
    pub events_evicted: u64,
    #[schema(minimum = 0)]
    pub blobs_evicted: u64,
    #[schema(minimum = 0)]
    pub bytes_reclaimed: u64,
    #[schema(minimum = 0)]
    pub unclaimed_blobs_evicted: u64,
    #[schema(minimum = 0)]
    pub unclaimed_bytes_reclaimed: u64,
    pub candidates: StatsEvictionCandidates,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct StatsEvictionCandidates {
    /// Live events pressure eviction could delete now.
    #[schema(minimum = 0)]
    pub events: i64,
    #[schema(minimum = 0)]
    pub envelope_bytes: i64,
    /// Blob bytes only the candidate events claim.
    #[schema(minimum = 0)]
    pub blob_bytes: i64,
    #[schema(minimum = 0)]
    pub reclaimable_bytes: i64,
    /// The first event pressure eviction would consider, or null.
    pub largest_event: Option<StatsLargestEvent>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct StatsLargestEvent {
    pub id: EventId,
    pub collection: String,
    #[schema(minimum = 0)]
    pub envelope_bytes: i64,
    #[schema(minimum = 0)]
    pub blob_bytes: i64,
    #[schema(minimum = 0)]
    pub reclaimable_bytes: i64,
    /// Event creation time.
    pub created_at: Timestamp,
    /// Event expiry time.
    pub expires_at: Timestamp,
    /// Remaining lifetime in whole hours at snapshot time (minimum 1).
    #[schema(minimum = 1)]
    pub remaining_hours: i64,
    /// Pressure-eviction ranking key: reclaimable_bytes * remaining_hours.
    #[schema(minimum = 0)]
    pub weight: i64,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct StatsUpload {
    #[schema(minimum = 0)]
    pub inflight_bytes: i64,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct StatsPeers {
    /// This node's battery, lazily regenerated; null before the first sync.
    pub local_battery: Option<StatsLocalBattery>,
    pub items: Vec<StatsPeer>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct StatsLocalBattery {
    #[schema(minimum = 0)]
    pub remaining: f64,
    #[schema(minimum = 0)]
    pub max: f64,
    #[schema(minimum = 0)]
    pub regen_per_sec: f64,
    /// The enforced tier.
    pub mode: BatteryMode,
}

/// The enforced battery tier.
#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum BatteryMode {
    Readwrite,
    SyncDisabled,
    ReadOnly,
}

/// One row of persisted peer sync state, keyed by URL.
#[derive(Debug, Serialize, ToSchema)]
pub struct StatsPeer {
    pub url: String,
    /// Unix seconds of the last clean sync, or null.
    pub last_success_at: Option<i64>,
    /// Most recent transport or verification error, or null.
    pub last_error: Option<String>,
    /// Unix seconds of the last error, or null.
    pub last_error_at: Option<i64>,
    /// Battery reported by the peer's last sync response, or null.
    pub battery: Option<StatsPeerBattery>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct StatsPeerBattery {
    #[schema(minimum = 0)]
    pub remaining: f64,
    #[schema(minimum = 0)]
    pub max: f64,
    /// Unix seconds when this battery reading was stored.
    pub updated_at: i64,
}

// ---------------------------------------------------------------------------
// Events
// ---------------------------------------------------------------------------

/// Canonical signed envelope.
#[derive(Debug, Serialize, ToSchema)]
pub struct EventEnvelope {
    #[schema(pattern = "^[a-z0-9/_-]{1,32}$")]
    pub collection: String,
    /// Unix seconds. Must not be in the server's future.
    pub created_at: Timestamp,
    /// Unix seconds. Must be in the future, more than 60 seconds after
    /// `created_at`, and no later than 9999-12-31T23:59:59Z. There is no
    /// maximum TTL: lifetime is the publisher's choice.
    pub expires_at: Timestamp,
    pub owner: OwnerKey,
    #[schema(max_items = 10)]
    pub labels: Vec<String>,
    /// Blob hashes this event claims; empty means none.
    #[schema(max_items = 8)]
    pub blobs: Vec<BlobHash>,
    /// Opaque JSON object owned by the client.
    pub data: serde_json::Map<String, serde_json::Value>,
    pub id: EventId,
    /// Ed25519 signature over the 32-byte digest.
    #[schema(pattern = "^[0-9a-f]{128}$")]
    pub sig: String,
}

/// Outcome of a publish.
#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum PublishStatus {
    Stored,
    Duplicate,
}

/// `POST /api/v1/events` response body.
#[derive(Debug, Serialize, ToSchema)]
pub struct PublishResponse {
    pub status: PublishStatus,
    pub id: EventId,
}

/// `GET /api/v1/events` page.
#[derive(Debug, Serialize, ToSchema)]
pub struct EventList {
    #[schema(minimum = 0)]
    pub count: usize,
    pub events: Vec<EventEnvelope>,
    /// Opaque cursor for the next page, or null when the page was not full.
    pub next_cursor: Option<String>,
}

/// `GET /api/v1/events/count` body.
#[derive(Debug, Serialize, ToSchema)]
pub struct EventCount {
    /// Live, unexpired events matching the filters.
    #[schema(minimum = 0)]
    pub count: i64,
}

/// `GET /api/v1/events/{id}/size` body.
#[derive(Debug, Serialize, ToSchema)]
pub struct EventSize {
    pub id: EventId,
    /// Stored canonical envelope size in bytes.
    #[schema(minimum = 0)]
    pub envelope_size: i64,
    /// Envelope size plus live attached blob bytes.
    #[schema(minimum = 0)]
    pub total_size: i64,
}

// ---------------------------------------------------------------------------
// Blobs
// ---------------------------------------------------------------------------

/// `PUT /api/v1/blobs` response body.
#[derive(Debug, Serialize, ToSchema)]
pub struct BlobUploadResponse {
    pub hash: BlobHash,
    #[schema(minimum = 0)]
    pub size: u64,
    /// Versioned download path for this blob.
    pub url: String,
    /// Unix seconds when the blob expires unless a live event extends it.
    pub expires_at: Timestamp,
}
