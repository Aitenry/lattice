//! Account-scoped data platform API (`/v1/data`, client RFC §5).
//!
//! This is the server half of the desktop client's data platform: the client keeps local datasets
//! and reconciles them with its account through a **dense change stream** plus a per-entity
//! snapshot. Everything here is scoped to the authenticated account (`AuthUser::user_id`); there
//! is no operator/global view.
//!
//! Endpoints
//! ---------
//! - `GET    /v1/data/capabilities` — `{ data_api_version: 1 }` (the client's feature gate);
//! - `POST   /v1/data/changes:push` — apply one device batch, ack/duplicate/conflict per change;
//! - `GET    /v1/data/changes` — global (per-account) change stream ordered by `seq`;
//! - `GET    /v1/data/snapshot` — current live heads per dataset;
//! - `DELETE /v1/data/entities/{dataset}/{entity_id}` — forget one entity forever;
//! - `GET    /v1/data/key-record` — the account's one opaque vault key escrow record (`404` unset);
//! - `PUT    /v1/data/key-record` — store that record (opaque, already-encrypted, at most 4 KiB).
//!
//! Contract invariants (client `ports/cloud.ts` / `sync-engine.ts`)
//! ---------------------------------------------------------------
//! - `payload` and `payload_hash` are **opaque**: the server stores and returns them verbatim and
//!   never decodes, parses, compares or logs them. Client payloads are end-to-end encrypted
//!   envelopes (`v1.<nonce>.<ciphertext>`); only the client can read them.
//! - `seq` is **dense per account**: a pull page must start at `cursor + 1` and be contiguous, so
//!   every applied change consumes exactly the next sequence number (see `data_account_seq`).
//! - `device_seq` is **consecutive per (account, device)**: a batch must arrive with
//!   `device_seq == last_device_seq + 1`, otherwise `409 { code: "device_sequence_gap", expected }`.
//! - Replaying an already-processed `device_seq` returns the **stored outcome** (acked,
//!   duplicates and conflicts), so a response lost after commit cannot lose a conflict.
//! - A change whose `op_id` was already applied is a `duplicate`; a change against an entity whose
//!   current head has `head.seq > base_cursor` is a `conflict` (the head is returned, not applied);
//!   otherwise the change is applied with the next account `seq`.
//! - A forgotten entity never comes back: its history is rewritten to empty placeholders (so `seq`
//!   stays dense), one tombstone is appended as the new head, snapshots omit it, and a re-push from
//!   an old client is acknowledged without touching the head.
//! - The vault key escrow record is **opaque**: one row per account, returned verbatim by `GET` and
//!   never decoded, parsed, compared or logged. `PUT` replaces it (the client guarantees it never
//!   overwrites an existing escrow without an explicit user action).
//!
//! Device epoch (device DB wipe)
//! -----------------------------
//! The client persists `device_seq` locally. If its database is wiped the sequence restarts at 1
//! while the server still remembers a larger `last_seq`. The server handles that deliberately:
//!
//! > When a batch arrives with `device_seq == 1` and the account already has `last_seq > 0`, and
//! > **every** `op_id` in the batch is unknown, the device starts a **new epoch**: `last_seq` is
//! > reset to 0 (the epoch counter is incremented so old stored outcomes keep their namespace) and
//! > the batch is applied normally.
//!
//! A batch that fails that test is treated as a replay/out-of-order batch: the stored outcome for
//! that `device_seq` is returned when present, otherwise the request is answered with
//! `device_sequence_gap`. This avoids silently accepting a rewound or forged sequence.
//!
//! Storage
//! -------
//! Tables and indexes are defined in `migrations/0013_data_platform.sql`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::{PgConnection, PgPool, Row};

use crate::auth::rbac::AuthUser;
use crate::error::{self, ApiErr, ApiResult, LatticeError};
use crate::state::AppState;

// ---------------------------------------------------------------------------
// Contract constants (RFC §5 / client registry)
// ---------------------------------------------------------------------------

/// Version advertised through `GET /v1/data/capabilities`; the client requires `>= 1`.
pub const DATA_API_VERSION: u32 = 1;

/// The 13 dataset ids of the client registry (`src/shared/data-platform/datasets.ts`).
pub const DATASETS: [&str; 13] = [
    "notes.documents",
    "notes.document-links",
    "notes.images",
    "notes.wikis",
    "notes.todos",
    "notes.todo-dependencies",
    "assistant.topics",
    "assistant.messages",
    "assistant.usage",
    "assistant.schedules",
    "assistant.schedule-runs",
    "settings.app",
    "plugins.state",
];

/// Maximum number of changes in one push batch.
pub const MAX_CHANGES_PER_PUSH: usize = 500;
/// Maximum opaque payload size (UTF-8 bytes of the wire string).
pub const MAX_PAYLOAD_BYTES: usize = 1024 * 1024;
/// Maximum pull page size.
pub const MAX_PULL_LIMIT: i64 = 500;
/// Default pull page size (the client asks explicitly; this keeps bare requests bounded).
pub const DEFAULT_PULL_LIMIT: i64 = 200;
/// Maximum length of the client device id ("uuid-ish string", not required to be a UUID).
const MAX_DEVICE_ID_BYTES: usize = 128;
/// Maximum length of the HLC string (`<wall_ms>:<counter>:<device>`).
const MAX_HLC_BYTES: usize = 128;
/// Maximum size of the account's vault key escrow record (bytes; the real record is ~400 bytes).
pub const MAX_KEY_RECORD_BYTES: usize = 4096;
/// Whole-request cap for the key-record body: the record plus JSON envelope overhead.
const MAX_KEY_RECORD_BODY_BYTES: usize = MAX_KEY_RECORD_BYTES + 1024;
/// Whole-request body cap. A full 500 × 1MiB batch is theoretically 500MiB, which is not a
/// reasonable amount to buffer in node memory; the real client batches far below that. Per-change
/// payloads are still validated against [`MAX_PAYLOAD_BYTES`].
const MAX_PUSH_BODY_BYTES: usize = 64 * 1024 * 1024;

/// `sha256:` digest of the empty string: the wire hash of a server-generated tombstone payload.
/// (`payload`/`payload_hash` stay opaque; this constant is only used for rows the server creates
/// itself — the client must treat an empty payload with `op = delete` as a tombstone.)
const EMPTY_PAYLOAD_HASH: &str =
    "sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

// ---------------------------------------------------------------------------
// Routes
// ---------------------------------------------------------------------------

/// `/v1/data` routes, mounted next to the hub routes by [`crate::transport::http::router`].
pub fn routes() -> Router<Arc<AppState>> {
    Router::new()
        .route("/v1/data/capabilities", get(capabilities))
        // `changes:push` is a literal segment (the colon is part of the name, not a path parameter).
        .route(
            "/v1/data/changes:push",
            post(push)
                .layer(DefaultBodyLimit::max(MAX_PUSH_BODY_BYTES))
                .layer(axum::middleware::from_fn(push_body_guard)),
        )
        .route("/v1/data/changes", get(pull))
        .route("/v1/data/snapshot", get(snapshot))
        .route("/v1/data/entities/:dataset/:entity_id", delete(forget))
        .route(
            "/v1/data/key-record",
            get(get_key_record).put(put_key_record).layer(DefaultBodyLimit::max(
                MAX_KEY_RECORD_BODY_BYTES,
            )),
        )
}

/// Structured 413 for oversized push bodies (the `DefaultBodyLimit` fallback only emits plain text).
async fn push_body_guard(req: axum::extract::Request, next: axum::middleware::Next) -> Response {
    if let Some(len) = req
        .headers()
        .get(axum::http::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<usize>().ok())
    {
        if len > MAX_PUSH_BODY_BYTES {
            let e = LatticeError::too_large(format!(
                "push body {len} bytes exceeds {MAX_PUSH_BODY_BYTES}"
            ))
            .with_reason("push_body")
            .with_detail("max_bytes", json!(MAX_PUSH_BODY_BYTES));
            return ApiErr(e).into_response();
        }
    }
    next.run(req).await
}

// ---------------------------------------------------------------------------
// Handlers
// ---------------------------------------------------------------------------

/// `GET /v1/data/capabilities` — data-API version negotiation.
async fn capabilities(_user: AuthUser) -> ApiResult<Response> {
    Ok(Json(CapabilitiesResponse {
        data_api_version: DATA_API_VERSION,
    })
    .into_response())
}

/// `POST /v1/data/changes:push` — apply one device batch (idempotent per `device_seq`).
async fn push(
    State(st): State<Arc<AppState>>,
    user: AuthUser,
    Json(req): Json<PushRequest>,
) -> ApiResult<Response> {
    // Shape/limit validation must happen before any database work so a malformed batch never
    // advances the device sequence.
    validate_push(&req)?;
    match store_push(&st.db, &user.user_id, &req).await {
        Ok((outcome, cursor)) => {
            let body = PushResponse { outcome, cursor };
            Ok(Json(body).into_response())
        }
        // The client branch on this exact body to replay the persisted batch.
        Err(DataError::DeviceSequenceGap { expected }) => Ok((
            StatusCode::CONFLICT,
            Json(DeviceSequenceGapResponse {
                code: "device_sequence_gap",
                expected,
            }),
        )
            .into_response()),
        Err(e) => Err(e.into_api_err()),
    }
}

/// `GET /v1/data/changes?cursor=&limit=` — dense per-account change stream.
async fn pull(
    State(st): State<Arc<AppState>>,
    user: AuthUser,
    Query(q): Query<PullQuery>,
) -> ApiResult<Response> {
    let (cursor, limit) = parse_pull_query(&q)?;
    let page = store_pull(&st.db, &user.user_id, cursor, limit)
        .await
        .map_err(DataError::into_api_err)?;
    Ok(Json(PullResponse {
        changes: page.changes,
        cursor: page.cursor,
        has_more: page.has_more,
        min_cursor: page.min_cursor,
    })
    .into_response())
}

/// `GET /v1/data/snapshot?datasets=a,b` — current live heads (deleted entities omitted).
async fn snapshot(
    State(st): State<Arc<AppState>>,
    user: AuthUser,
    Query(q): Query<SnapshotQuery>,
) -> ApiResult<Response> {
    let datasets = parse_snapshot_datasets(q.datasets.as_deref())?;
    let snapshot = store_snapshot(&st.db, &user.user_id, datasets.as_deref())
        .await
        .map_err(DataError::into_api_err)?;
    Ok(Json(SnapshotResponse {
        entities: snapshot.entities,
        cursor: snapshot.cursor,
    })
    .into_response())
}

/// `DELETE /v1/data/entities/{dataset}/{entity_id}` — forget one entity forever.
///
/// `204` when the entity was purged (or was already forgotten: the call is idempotent); `404` when
/// the account never had that entity (the client treats 404 as success).
async fn forget(
    State(st): State<Arc<AppState>>,
    user: AuthUser,
    Path((dataset, entity_id)): Path<(String, String)>,
) -> ApiResult<Response> {
    if !is_known_dataset(&dataset) {
        return Err(ApiErr(unknown_dataset(&dataset)));
    }
    if !is_uuid(&entity_id) {
        return Err(ApiErr(invalid_field("entity_id", "must be a UUID")));
    }
    let purged = store_forget(&st.db, &user.user_id, &dataset, &entity_id)
        .await
        .map_err(DataError::into_api_err)?;
    if purged {
        Ok(StatusCode::NO_CONTENT.into_response())
    } else {
        Err(ApiErr(LatticeError::not_found("entity not found")))
    }
}

/// `GET /v1/data/key-record` — the account's vault key escrow record.
///
/// `404` when the account has none yet (the client maps that to `null` and may create one after a
/// sign-in). The body is returned exactly as stored; the server never inspects it.
async fn get_key_record(
    State(st): State<Arc<AppState>>,
    user: AuthUser,
) -> ApiResult<Response> {
    match store_get_key_record(&st.db, &user.user_id)
        .await
        .map_err(DataError::into_api_err)?
    {
        Some(record) => Ok(Json(KeyRecordResponse { record }).into_response()),
        None => Err(ApiErr(LatticeError::not_found("key record not set"))),
    }
}

/// `PUT /v1/data/key-record` — store/replace the account's one vault key escrow record.
///
/// The value is opaque authenticated ciphertext produced by the client; the server only enforces
/// the non-empty and 4 KiB limits. `204` on success.
async fn put_key_record(
    State(st): State<Arc<AppState>>,
    user: AuthUser,
    Json(req): Json<PutKeyRecordRequest>,
) -> ApiResult<Response> {
    validate_key_record(&req.record)?;
    store_put_key_record(&st.db, &user.user_id, &req.record)
        .await
        .map_err(DataError::into_api_err)?;
    Ok(StatusCode::NO_CONTENT.into_response())
}

// ---------------------------------------------------------------------------
// Wire types (JSON field names are snake_case, exactly the client contract)
// ---------------------------------------------------------------------------

#[derive(Debug, Serialize)]
struct CapabilitiesResponse {
    data_api_version: u32,
}

#[derive(Debug, Clone, Deserialize)]
struct PushRequest {
    device_id: String,
    device_seq: i64,
    changes: Vec<PushChange>,
}

#[derive(Debug, Clone, Deserialize)]
struct PushChange {
    op_id: String,
    dataset: String,
    entity_id: String,
    op: ChangeOp,
    base_cursor: i64,
    hlc: String,
    payload: String,
    payload_hash: String,
}

/// Change operation as stored and as sent on the wire (`upsert` / `delete`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChangeOp {
    Upsert,
    Delete,
}

impl ChangeOp {
    fn as_str(self) -> &'static str {
        match self {
            ChangeOp::Upsert => "upsert",
            ChangeOp::Delete => "delete",
        }
    }

    fn from_db(raw: &str) -> Option<Self> {
        match raw {
            "upsert" => Some(ChangeOp::Upsert),
            "delete" => Some(ChangeOp::Delete),
            _ => None,
        }
    }
}

/// One stored change (also the snapshot entity shape).
#[derive(Debug, Clone, Serialize, Deserialize)]
struct RemoteChange {
    seq: i64,
    dataset: String,
    entity_id: String,
    op: ChangeOp,
    hlc: String,
    payload: String,
    payload_hash: String,
}

/// One conflict: the change was not applied and the account's current head is returned so the
/// client can resolve it with the dataset merge policy.
///
/// `server_cursor` is the head's `seq` (the client uses it as the new `base_cursor`); `remote` is
/// the full head, same shape as a pulled change.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Conflict {
    op_id: String,
    dataset: String,
    entity_id: String,
    server_cursor: i64,
    remote: RemoteChange,
}

/// Per-batch outcome; persisted verbatim in `data_batches.outcome` and replayed on a lost ack.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct PushOutcome {
    acked: Vec<String>,
    duplicates: Vec<String>,
    conflicts: Vec<Conflict>,
}

#[derive(Debug, Serialize)]
struct PushResponse {
    #[serde(flatten)]
    outcome: PushOutcome,
    cursor: i64,
}

/// Exact `409` body the client branches on (`code == "device_sequence_gap"`).
#[derive(Debug, Serialize)]
struct DeviceSequenceGapResponse {
    code: &'static str,
    expected: i64,
}

#[derive(Debug, Serialize)]
struct PullResponse {
    changes: Vec<RemoteChange>,
    cursor: i64,
    has_more: bool,
    min_cursor: i64,
}

#[derive(Debug, Serialize)]
struct SnapshotResponse {
    entities: BTreeMap<String, Vec<RemoteChange>>,
    cursor: i64,
}

/// `PUT /v1/data/key-record` body: the client's opaque, already-encrypted record string.
#[derive(Debug, Deserialize)]
struct PutKeyRecordRequest {
    record: String,
}

/// `GET /v1/data/key-record` body: the stored record, returned verbatim.
#[derive(Debug, Serialize)]
struct KeyRecordResponse {
    record: String,
}

/// Query parameters are parsed as strings so a malformed value becomes a structured `400`
/// (instead of axum's plain-text extractor rejection).
#[derive(Debug, Deserialize)]
struct PullQuery {
    cursor: Option<String>,
    limit: Option<String>,
}

#[derive(Debug, Deserialize)]
struct SnapshotQuery {
    datasets: Option<String>,
}

// ---------------------------------------------------------------------------
// Pure decision helper (unit-tested without a database)
// ---------------------------------------------------------------------------

/// The only entity state the push decision needs. Kept database-free so the rule is testable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EntityState {
    /// `seq` of the current head.
    pub seq: i64,
    /// Whether a forget marker exists for this entity.
    pub forgotten: bool,
}

/// What the server does with one pushed change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeDecision {
    /// `op_id` was already applied for this account: answer `duplicates`.
    Duplicate,
    /// The entity was forgotten: acknowledge it, but never write a new head.
    Forgotten,
    /// A newer head exists (`head.seq > base_cursor`): answer `conflicts` with the head.
    Conflict,
    /// Apply the change with the next account `seq`.
    Apply,
}

/// Decide exactly one change. Order matters and mirrors the contract:
/// duplicate `op_id` → forgotten entity → newer head conflicts → apply.
pub fn decide_change(
    head: Option<EntityState>,
    base_cursor: i64,
    op_id_known: bool,
) -> ChangeDecision {
    if op_id_known {
        return ChangeDecision::Duplicate;
    }
    match head {
        Some(state) if state.forgotten => ChangeDecision::Forgotten,
        Some(state) if state.seq > base_cursor => ChangeDecision::Conflict,
        _ => ChangeDecision::Apply,
    }
}

// ---------------------------------------------------------------------------
// Validation (pure)
// ---------------------------------------------------------------------------

fn unknown_dataset(dataset: &str) -> LatticeError {
    LatticeError::protocol(format!("unknown dataset `{dataset}`"))
        .with_reason("dataset")
        .with_detail("dataset", json!(dataset))
}

fn invalid_field(field: &str, message: &str) -> LatticeError {
    LatticeError::protocol(format!("invalid {field}: {message}"))
        .with_reason("validation")
        .with_detail("field", json!(field))
}

/// Whether `dataset` is one of the 13 registered dataset ids.
pub fn is_known_dataset(dataset: &str) -> bool {
    DATASETS.contains(&dataset)
}

/// Canonical UUID shape (`8-4-4-4-12` hexadecimal, case-insensitive). The registry ids are UUIDs;
/// the version/variant nibbles are not enforced so any UUID flavour the client generates is valid.
pub fn is_uuid(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.len() != 36 {
        return false;
    }
    for (index, byte) in bytes.iter().enumerate() {
        let ok = match index {
            8 | 13 | 18 | 23 => *byte == b'-',
            _ => byte.is_ascii_hexdigit(),
        };
        if !ok {
            return false;
        }
    }
    true
}

/// `sha256:<64 hex>` shape. Only the shape is checked: the digest itself is opaque.
pub fn is_payload_hash(value: &str) -> bool {
    let Some(hex) = value.strip_prefix("sha256:") else {
        return false;
    };
    hex.len() == 64 && hex.bytes().all(|byte| byte.is_ascii_hexdigit())
}

/// Shape and limit validation of a push batch; returns the first violation as a `400`/`413`.
fn validate_push(req: &PushRequest) -> Result<(), LatticeError> {
    if req.device_id.is_empty() || req.device_id.len() > MAX_DEVICE_ID_BYTES {
        return Err(invalid_field(
            "device_id",
            "must be a non-empty string of at most 128 bytes",
        ));
    }
    if req.device_seq < 1 {
        return Err(invalid_field("device_seq", "must be >= 1"));
    }
    if req.changes.len() > MAX_CHANGES_PER_PUSH {
        return Err(LatticeError::protocol(format!(
            "too many changes: {} exceeds {MAX_CHANGES_PER_PUSH}",
            req.changes.len()
        ))
        .with_reason("changes")
        .with_detail("max_changes", json!(MAX_CHANGES_PER_PUSH)));
    }
    for change in &req.changes {
        if !is_uuid(&change.op_id) {
            return Err(invalid_field("op_id", "must be a UUID"));
        }
        if !is_known_dataset(&change.dataset) {
            return Err(unknown_dataset(&change.dataset));
        }
        if !is_uuid(&change.entity_id) {
            return Err(invalid_field("entity_id", "must be a UUID"));
        }
        if change.base_cursor < 0 {
            return Err(invalid_field("base_cursor", "must be >= 0"));
        }
        if change.hlc.is_empty() || change.hlc.len() > MAX_HLC_BYTES {
            return Err(invalid_field(
                "hlc",
                "must be a non-empty string of at most 128 bytes",
            ));
        }
        if change.payload.len() > MAX_PAYLOAD_BYTES {
            return Err(LatticeError::too_large(format!(
                "payload {} bytes exceeds {MAX_PAYLOAD_BYTES}",
                change.payload.len()
            ))
            .with_reason("payload")
            .with_detail("max_bytes", json!(MAX_PAYLOAD_BYTES)));
        }
        if !is_payload_hash(&change.payload_hash) {
            return Err(invalid_field(
                "payload_hash",
                "must look like `sha256:<hex>`",
            ));
        }
    }
    Ok(())
}

/// Shape/limit validation of the key escrow record; empty is a `400` and oversize a `413`.
///
/// The server deliberately has no opinion about the content: the record is the client's
/// authenticated ciphertext and any structural validation would duplicate client-only knowledge.
fn validate_key_record(record: &str) -> Result<(), LatticeError> {
    if record.is_empty() {
        return Err(invalid_field("record", "must be a non-empty string"));
    }
    if record.len() > MAX_KEY_RECORD_BYTES {
        return Err(LatticeError::too_large(format!(
            "key record {} bytes exceeds {MAX_KEY_RECORD_BYTES}",
            record.len()
        ))
        .with_reason("record")
        .with_detail("max_bytes", json!(MAX_KEY_RECORD_BYTES)));
    }
    Ok(())
}

fn parse_pull_query(q: &PullQuery) -> Result<(i64, i64), LatticeError> {
    let cursor = match q.cursor.as_deref() {
        None => 0,
        Some(raw) => raw
            .trim()
            .parse::<i64>()
            .map_err(|_| invalid_field("cursor", "must be a non-negative integer"))?,
    };
    if cursor < 0 {
        return Err(invalid_field("cursor", "must be >= 0"));
    }
    let limit = match q.limit.as_deref() {
        None => DEFAULT_PULL_LIMIT,
        Some(raw) => raw
            .trim()
            .parse::<i64>()
            .map_err(|_| invalid_field("limit", "must be an integer in 1..=500"))?,
    };
    if !(1..=MAX_PULL_LIMIT).contains(&limit) {
        return Err(invalid_field("limit", "must be in 1..=500"));
    }
    Ok((cursor, limit))
}

/// `?datasets=a,b` → `None` (all datasets) or the validated list. Unknown ids are a `400`.
fn parse_snapshot_datasets(raw: Option<&str>) -> Result<Option<Vec<String>>, LatticeError> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    let mut datasets: Vec<String> = Vec::new();
    for part in raw.split(',') {
        let dataset = part.trim();
        if dataset.is_empty() {
            continue;
        }
        if !is_known_dataset(dataset) {
            return Err(unknown_dataset(dataset));
        }
        if !datasets.iter().any(|known| known == dataset) {
            datasets.push(dataset.to_string());
        }
    }
    if datasets.is_empty() {
        Ok(None)
    } else {
        Ok(Some(datasets))
    }
}

// ---------------------------------------------------------------------------
// Database access layer
// ---------------------------------------------------------------------------

/// Storage errors mapped to API errors by the handlers.
#[derive(Debug)]
enum DataError {
    /// Device batch is not the next one (or a replay whose stored outcome is gone).
    DeviceSequenceGap { expected: i64 },
    /// Storage failure.
    Db(sqlx::Error),
    /// Stored JSON could not be decoded (corruption, not a client error).
    Corrupt(String),
}

impl From<sqlx::Error> for DataError {
    fn from(error: sqlx::Error) -> Self {
        DataError::Db(error)
    }
}

impl DataError {
    fn into_api_err(self) -> ApiErr {
        match self {
            DataError::Db(error) => ApiErr(error::db(error)),
            DataError::Corrupt(message) => ApiErr(LatticeError::internal(message)),
            // Only the push handler can see this variant; it renders the contract `409` body.
            DataError::DeviceSequenceGap { expected } => ApiErr(
                LatticeError::conflict("device sequence gap")
                    .with_detail("expected", json!(expected)),
            ),
        }
    }
}

type DbResult<T> = std::result::Result<T, DataError>;

/// Current head of one entity.
#[derive(Debug, Clone)]
struct HeadRow {
    seq: i64,
    op: ChangeOp,
    hlc: String,
    payload: String,
    payload_hash: String,
}

impl HeadRow {
    fn remote(&self, dataset: &str, entity_id: &str) -> RemoteChange {
        RemoteChange {
            seq: self.seq,
            dataset: dataset.to_string(),
            entity_id: entity_id.to_string(),
            op: self.op,
            hlc: self.hlc.clone(),
            payload: self.payload.clone(),
            payload_hash: self.payload_hash.clone(),
        }
    }
}

/// Result of a pull page.
struct PullPage {
    changes: Vec<RemoteChange>,
    cursor: i64,
    has_more: bool,
    min_cursor: i64,
}

/// Result of a snapshot.
struct SnapshotPage {
    entities: BTreeMap<String, Vec<RemoteChange>>,
    cursor: i64,
}

/// Insert the account sequence row if missing and lock it. Holding this row lock serialises all
/// writes of one account (push/forget), which is what keeps `seq` dense and the head checks
/// race-free; it also fixes the lock order (account row, then device row).
async fn lock_account_seq(conn: &mut PgConnection, account: &str) -> DbResult<i64> {
    sqlx::query(
        "insert into data_account_seq (account_id, next_seq) values ($1, 0) \
         on conflict (account_id) do nothing",
    )
    .bind(account)
    .execute(&mut *conn)
    .await?;
    let next_seq: i64 = sqlx::query_scalar(
        "select next_seq from data_account_seq where account_id = $1 for update",
    )
    .bind(account)
    .fetch_one(&mut *conn)
    .await?;
    Ok(next_seq)
}

/// Insert the device row if missing and lock it; returns `(epoch, last_seq)`.
async fn lock_device(
    conn: &mut PgConnection,
    account: &str,
    device_id: &str,
) -> DbResult<(i32, i64)> {
    sqlx::query(
        "insert into data_devices (account_id, device_id, epoch, last_seq) values ($1, $2, 0, 0) \
         on conflict (account_id, device_id) do nothing",
    )
    .bind(account)
    .bind(device_id)
    .execute(&mut *conn)
    .await?;
    let (epoch, last_seq): (i32, i64) = sqlx::query_as(
        "select epoch, last_seq from data_devices where account_id = $1 and device_id = $2 \
         for update",
    )
    .bind(account)
    .bind(device_id)
    .fetch_one(&mut *conn)
    .await?;
    Ok((epoch, last_seq))
}

/// `op_id`s of this account that were already stored (applied change or a server tombstone).
async fn load_known_op_ids(
    conn: &mut PgConnection,
    account: &str,
    op_ids: &[String],
) -> DbResult<HashSet<String>> {
    if op_ids.is_empty() {
        return Ok(HashSet::new());
    }
    let rows: Vec<String> = sqlx::query_scalar(
        "select op_id from data_changes where account_id = $1 and op_id = any($2::text[])",
    )
    .bind(account)
    .bind(op_ids.to_vec())
    .fetch_all(&mut *conn)
    .await?;
    Ok(rows.into_iter().collect())
}

/// Batch-load the current heads for the entities touched by one push.
async fn load_heads(
    conn: &mut PgConnection,
    account: &str,
    keys: &[(String, String)],
) -> DbResult<HashMap<(String, String), HeadRow>> {
    let mut heads = HashMap::new();
    if keys.is_empty() {
        return Ok(heads);
    }
    let datasets: Vec<String> = keys.iter().map(|key| key.0.clone()).collect();
    let entities: Vec<String> = keys.iter().map(|key| key.1.clone()).collect();
    let rows = sqlx::query(
        "select dataset, entity_id, seq, op, hlc, payload, payload_hash \
         from data_entity_heads \
         where account_id = $1 \
           and (dataset, entity_id) in (select * from unnest($2::text[], $3::text[]))",
    )
    .bind(account)
    .bind(datasets)
    .bind(entities)
    .fetch_all(&mut *conn)
    .await?;
    for row in rows {
        let dataset: String = row.try_get("dataset")?;
        let entity_id: String = row.try_get("entity_id")?;
        let op_raw: String = row.try_get("op")?;
        let op = ChangeOp::from_db(&op_raw)
            .ok_or_else(|| DataError::Corrupt(format!("unexpected head op `{op_raw}`")))?;
        heads.insert(
            (dataset, entity_id),
            HeadRow {
                seq: row.try_get("seq")?,
                op,
                hlc: row.try_get("hlc")?,
                payload: row.try_get("payload")?,
                payload_hash: row.try_get("payload_hash")?,
            },
        );
    }
    Ok(heads)
}

/// Batch-load the forget markers for the entities touched by one push.
async fn load_forgotten(
    conn: &mut PgConnection,
    account: &str,
    keys: &[(String, String)],
) -> DbResult<HashSet<(String, String)>> {
    let mut forgotten = HashSet::new();
    if keys.is_empty() {
        return Ok(forgotten);
    }
    let datasets: Vec<String> = keys.iter().map(|key| key.0.clone()).collect();
    let entities: Vec<String> = keys.iter().map(|key| key.1.clone()).collect();
    let rows = sqlx::query(
        "select dataset, entity_id from data_forgotten_entities \
         where account_id = $1 \
           and (dataset, entity_id) in (select * from unnest($2::text[], $3::text[]))",
    )
    .bind(account)
    .bind(datasets)
    .bind(entities)
    .fetch_all(&mut *conn)
    .await?;
    for row in rows {
        forgotten.insert((row.try_get("dataset")?, row.try_get("entity_id")?));
    }
    Ok(forgotten)
}

async fn load_stored_outcome(
    conn: &mut PgConnection,
    account: &str,
    device_id: &str,
    epoch: i32,
    device_seq: i64,
) -> DbResult<Option<PushOutcome>> {
    let raw: Option<serde_json::Value> = sqlx::query_scalar(
        "select outcome from data_batches \
         where account_id = $1 and device_id = $2 and epoch = $3 and device_seq = $4",
    )
    .bind(account)
    .bind(device_id)
    .bind(epoch)
    .bind(device_seq)
    .fetch_optional(&mut *conn)
    .await?;
    match raw {
        None => Ok(None),
        Some(value) => serde_json::from_value(value)
            .map(Some)
            .map_err(|error| DataError::Corrupt(format!("stored batch outcome: {error}"))),
    }
}

/// Pure mapping from the loaded entity state to the decision helper input.
fn entity_state(
    heads: &HashMap<(String, String), HeadRow>,
    forgotten: &HashSet<(String, String)>,
    key: &(String, String),
) -> Option<EntityState> {
    let is_forgotten = forgotten.contains(key);
    match heads.get(key) {
        Some(head) => Some(EntityState {
            seq: head.seq,
            forgotten: is_forgotten,
        }),
        None if is_forgotten => Some(EntityState {
            seq: 0,
            forgotten: true,
        }),
        None => None,
    }
}

/// Apply one device batch (all-or-nothing) and return the outcome plus the account cursor.
async fn store_push(db: &PgPool, account: &str, req: &PushRequest) -> DbResult<(PushOutcome, i64)> {
    let mut tx = db.begin().await.map_err(DataError::Db)?;

    // 1) Lock the account (dense seq + head consistency) and this device (batch order).
    let mut current_seq = lock_account_seq(&mut tx, account).await?;
    let (mut epoch, mut last_seq) = lock_device(&mut tx, account, &req.device_id).await?;

    let op_ids: Vec<String> = req
        .changes
        .iter()
        .map(|change| change.op_id.clone())
        .collect();
    let known_op_ids = load_known_op_ids(&mut tx, account, &op_ids).await?;

    // 2) Replay / epoch restart / gap.
    if req.device_seq <= last_seq {
        // A device-DB wipe restarts `device_seq` at 1 while the server remembers a larger one.
        // Accept it as a new epoch only when every op is unknown (a genuine fresh outbox); a
        // replayed old batch falls through to the stored-outcome path below.
        if req.device_seq == 1 && last_seq > 0 && known_op_ids.is_empty() {
            epoch += 1;
            last_seq = 0;
            sqlx::query(
                "update data_devices set epoch = $3, last_seq = 0, updated_at = now() \
                 where account_id = $1 and device_id = $2",
            )
            .bind(account)
            .bind(&req.device_id)
            .bind(epoch)
            .execute(&mut *tx)
            .await?;
            tracing::info!(
                account,
                device = %req.device_id,
                epoch,
                "data: device sequence restarted at 1; opened a new device epoch"
            );
        } else if let Some(outcome) =
            load_stored_outcome(&mut tx, account, &req.device_id, epoch, req.device_seq).await?
        {
            // Lost acknowledgement: replay the exact stored outcome (acks, duplicates, conflicts).
            tx.rollback().await.map_err(DataError::Db)?;
            return Ok((outcome, current_seq));
        } else {
            return Err(DataError::DeviceSequenceGap {
                expected: last_seq + 1,
            });
        }
    }
    if req.device_seq != last_seq + 1 {
        return Err(DataError::DeviceSequenceGap {
            expected: last_seq + 1,
        });
    }

    // 3) Pre-load the entity state for the entities touched by this batch.
    let mut keys: Vec<(String, String)> = Vec::with_capacity(req.changes.len());
    for change in &req.changes {
        let key = (change.dataset.clone(), change.entity_id.clone());
        if !keys.contains(&key) {
            keys.push(key);
        }
    }
    let mut heads = load_heads(&mut tx, account, &keys).await?;
    let forgotten = load_forgotten(&mut tx, account, &keys).await?;

    // 4) Decide and apply each change in order.
    let mut outcome = PushOutcome::default();
    let mut applied_in_batch: HashSet<String> = HashSet::new();
    for change in &req.changes {
        let key = (change.dataset.clone(), change.entity_id.clone());
        let op_id_known =
            known_op_ids.contains(&change.op_id) || applied_in_batch.contains(&change.op_id);
        let decision = decide_change(
            entity_state(&heads, &forgotten, &key),
            change.base_cursor,
            op_id_known,
        );
        match decision {
            ChangeDecision::Duplicate => outcome.duplicates.push(change.op_id.clone()),
            // Forgotten entities are acknowledged but never resurrected (no new head, no new seq).
            ChangeDecision::Forgotten => outcome.acked.push(change.op_id.clone()),
            ChangeDecision::Conflict => {
                let head = heads
                    .get(&key)
                    .expect("a conflict decision always has a head");
                outcome.conflicts.push(Conflict {
                    op_id: change.op_id.clone(),
                    dataset: change.dataset.clone(),
                    entity_id: change.entity_id.clone(),
                    server_cursor: head.seq,
                    remote: head.remote(&change.dataset, &change.entity_id),
                });
            }
            ChangeDecision::Apply => {
                current_seq += 1;
                let seq = current_seq;
                sqlx::query(
                    "insert into data_changes \
                       (account_id, seq, op_id, dataset, entity_id, op, base_cursor, hlc, \
                        payload, payload_hash, device_id, device_seq) \
                     values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)",
                )
                .bind(account)
                .bind(seq)
                .bind(&change.op_id)
                .bind(&change.dataset)
                .bind(&change.entity_id)
                .bind(change.op.as_str())
                .bind(change.base_cursor)
                .bind(&change.hlc)
                .bind(&change.payload)
                .bind(&change.payload_hash)
                .bind(&req.device_id)
                .bind(req.device_seq)
                .execute(&mut *tx)
                .await?;
                sqlx::query(
                    "insert into data_entity_heads \
                       (account_id, dataset, entity_id, seq, op, hlc, payload, payload_hash) \
                     values ($1, $2, $3, $4, $5, $6, $7, $8) \
                     on conflict (account_id, dataset, entity_id) do update set \
                       seq = excluded.seq, op = excluded.op, hlc = excluded.hlc, \
                       payload = excluded.payload, payload_hash = excluded.payload_hash, \
                       updated_at = now()",
                )
                .bind(account)
                .bind(&change.dataset)
                .bind(&change.entity_id)
                .bind(seq)
                .bind(change.op.as_str())
                .bind(&change.hlc)
                .bind(&change.payload)
                .bind(&change.payload_hash)
                .execute(&mut *tx)
                .await?;
                heads.insert(
                    key,
                    HeadRow {
                        seq,
                        op: change.op,
                        hlc: change.hlc.clone(),
                        payload: change.payload.clone(),
                        payload_hash: change.payload_hash.clone(),
                    },
                );
                applied_in_batch.insert(change.op_id.clone());
                outcome.acked.push(change.op_id.clone());
            }
        }
    }

    // 5) Commit the watermark, the sequence counter and the replayable outcome atomically.
    sqlx::query(
        "update data_account_seq set next_seq = $2, updated_at = now() where account_id = $1",
    )
    .bind(account)
    .bind(current_seq)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "update data_devices set last_seq = $3, updated_at = now() \
         where account_id = $1 and device_id = $2",
    )
    .bind(account)
    .bind(&req.device_id)
    .bind(req.device_seq)
    .execute(&mut *tx)
    .await?;
    let outcome_json = serde_json::to_value(&outcome)
        .map_err(|error| DataError::Corrupt(format!("batch outcome: {error}")))?;
    sqlx::query(
        "insert into data_batches (account_id, device_id, epoch, device_seq, outcome) \
         values ($1, $2, $3, $4, $5) \
         on conflict (account_id, device_id, epoch, device_seq) do update set \
           outcome = excluded.outcome, created_at = now()",
    )
    .bind(account)
    .bind(&req.device_id)
    .bind(epoch)
    .bind(req.device_seq)
    .bind(outcome_json)
    .execute(&mut *tx)
    .await?;

    tx.commit().await.map_err(DataError::Db)?;
    Ok((outcome, current_seq))
}

/// One page of the dense per-account change stream.
async fn store_pull(db: &PgPool, account: &str, cursor: i64, limit: i64) -> DbResult<PullPage> {
    let rows = sqlx::query(
        "select seq, dataset, entity_id, op, hlc, payload, payload_hash \
         from data_changes where account_id = $1 and seq > $2 \
         order by seq asc limit $3",
    )
    .bind(account)
    .bind(cursor)
    .bind(limit + 1) // one extra row answers `has_more` without a second count query
    .fetch_all(db)
    .await?;

    let mut changes: Vec<RemoteChange> = Vec::with_capacity(rows.len().min(limit as usize));
    for row in &rows {
        changes.push(remote_change_from_row(row)?);
    }
    let has_more = changes.len() as i64 > limit;
    if has_more {
        changes.truncate(limit as usize);
    }
    let page_cursor = changes.last().map(|change| change.seq).unwrap_or(cursor);

    // Oldest retained change; 0 when the account has no changes yet. Retention/pruning is not
    // implemented, so this is normally 1 and the client never has to fall back to a snapshot.
    let oldest: Option<i64> = sqlx::query_scalar(
        "select seq from data_changes where account_id = $1 order by seq asc limit 1",
    )
    .bind(account)
    .fetch_optional(db)
    .await?;
    Ok(PullPage {
        changes,
        cursor: page_cursor,
        has_more,
        min_cursor: oldest.unwrap_or(0),
    })
}

/// Current live heads, optionally restricted to `datasets`; deleted and forgotten entities are
/// omitted because a snapshot has no history to convey the deletion.
async fn store_snapshot(
    db: &PgPool,
    account: &str,
    datasets: Option<&[String]>,
) -> DbResult<SnapshotPage> {
    let rows = match datasets {
        Some(datasets) => {
            sqlx::query(
                "select h.dataset, h.entity_id, h.seq, h.op, h.hlc, h.payload, h.payload_hash \
                 from data_entity_heads h \
                 where h.account_id = $1 and h.op = 'upsert' \
                   and h.dataset = any($2::text[]) \
                   and not exists ( \
                     select 1 from data_forgotten_entities f \
                     where f.account_id = h.account_id and f.dataset = h.dataset \
                       and f.entity_id = h.entity_id) \
                 order by h.dataset, h.entity_id",
            )
            .bind(account)
            .bind(datasets.to_vec())
            .fetch_all(db)
            .await?
        }
        None => {
            sqlx::query(
                "select h.dataset, h.entity_id, h.seq, h.op, h.hlc, h.payload, h.payload_hash \
                 from data_entity_heads h \
                 where h.account_id = $1 and h.op = 'upsert' \
                   and not exists ( \
                     select 1 from data_forgotten_entities f \
                     where f.account_id = h.account_id and f.dataset = h.dataset \
                       and f.entity_id = h.entity_id) \
                 order by h.dataset, h.entity_id",
            )
            .bind(account)
            .fetch_all(db)
            .await?
        }
    };

    let mut entities: BTreeMap<String, Vec<RemoteChange>> = BTreeMap::new();
    for row in &rows {
        let change = remote_change_from_row(row)?;
        entities
            .entry(change.dataset.clone())
            .or_default()
            .push(change);
    }
    let cursor: Option<i64> =
        sqlx::query_scalar("select next_seq from data_account_seq where account_id = $1")
            .bind(account)
            .fetch_optional(db)
            .await?;
    Ok(SnapshotPage {
        entities,
        cursor: cursor.unwrap_or(0),
    })
}

fn remote_change_from_row(row: &sqlx::postgres::PgRow) -> DbResult<RemoteChange> {
    let op_raw: String = row.try_get("op")?;
    let op = ChangeOp::from_db(&op_raw)
        .ok_or_else(|| DataError::Corrupt(format!("unexpected change op `{op_raw}`")))?;
    Ok(RemoteChange {
        seq: row.try_get("seq")?,
        dataset: row.try_get("dataset")?,
        entity_id: row.try_get("entity_id")?,
        op,
        hlc: row.try_get("hlc")?,
        payload: row.try_get("payload")?,
        payload_hash: row.try_get("payload_hash")?,
    })
}

/// Purge one entity forever.
///
/// History rows are rewritten to empty `op = delete` placeholders instead of being removed so the
/// account `seq` stays dense; one tombstone change is appended as the new head so every device
/// eventually sees the deletion; the forget marker keeps the entity out of snapshots and makes a
/// re-push from an old client an ack. Returns `false` when the account never had the entity.
async fn store_forget(
    db: &PgPool,
    account: &str,
    dataset: &str,
    entity_id: &str,
) -> DbResult<bool> {
    let mut tx = db.begin().await.map_err(DataError::Db)?;
    // Same account lock as push: the appended tombstone consumes the next dense seq.
    let mut current_seq = lock_account_seq(&mut tx, account).await?;

    let already_forgotten: bool = sqlx::query_scalar(
        "select exists(select 1 from data_forgotten_entities \
         where account_id = $1 and dataset = $2 and entity_id = $3)",
    )
    .bind(account)
    .bind(dataset)
    .bind(entity_id)
    .fetch_one(&mut *tx)
    .await?;
    if already_forgotten {
        // Idempotent: a retried forget must succeed without consuming a new sequence number.
        tx.rollback().await.map_err(DataError::Db)?;
        return Ok(true);
    }

    let had_head: bool = sqlx::query_scalar(
        "select exists(select 1 from data_entity_heads \
         where account_id = $1 and dataset = $2 and entity_id = $3)",
    )
    .bind(account)
    .bind(dataset)
    .bind(entity_id)
    .fetch_one(&mut *tx)
    .await?;
    let had_history: bool = sqlx::query_scalar(
        "select exists(select 1 from data_changes \
         where account_id = $1 and dataset = $2 and entity_id = $3)",
    )
    .bind(account)
    .bind(dataset)
    .bind(entity_id)
    .fetch_one(&mut *tx)
    .await?;
    if !had_head && !had_history {
        tx.rollback().await.map_err(DataError::Db)?;
        return Ok(false);
    }

    // 1) Purge the payloads: the entity's history becomes empty delete placeholders. The rows (and
    //    therefore their `seq` values) stay, so other devices' cursors keep working.
    sqlx::query(
        "update data_changes set op = 'delete', payload = '', payload_hash = $4 \
         where account_id = $1 and dataset = $2 and entity_id = $3",
    )
    .bind(account)
    .bind(dataset)
    .bind(entity_id)
    .bind(EMPTY_PAYLOAD_HASH)
    .execute(&mut *tx)
    .await?;

    // 2) Append one tombstone as the new head: devices already past the old head still receive a
    //    delete for this entity.
    current_seq += 1;
    let tombstone_seq = current_seq;
    let tombstone_hlc = format!("{}:0:server", chrono::Utc::now().timestamp_millis());
    let tombstone_op_id = lattice_core::ids::new_id();
    sqlx::query(
        "insert into data_changes \
           (account_id, seq, op_id, dataset, entity_id, op, base_cursor, hlc, payload, \
            payload_hash, device_id, device_seq) \
         values ($1, $2, $3, $4, $5, 'delete', 0, $6, '', $7, null, null)",
    )
    .bind(account)
    .bind(tombstone_seq)
    .bind(&tombstone_op_id)
    .bind(dataset)
    .bind(entity_id)
    .bind(&tombstone_hlc)
    .bind(EMPTY_PAYLOAD_HASH)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "insert into data_entity_heads \
           (account_id, dataset, entity_id, seq, op, hlc, payload, payload_hash) \
         values ($1, $2, $3, $4, 'delete', $5, '', $6) \
         on conflict (account_id, dataset, entity_id) do update set \
           seq = excluded.seq, op = excluded.op, hlc = excluded.hlc, \
           payload = excluded.payload, payload_hash = excluded.payload_hash, updated_at = now()",
    )
    .bind(account)
    .bind(dataset)
    .bind(entity_id)
    .bind(tombstone_seq)
    .bind(&tombstone_hlc)
    .bind(EMPTY_PAYLOAD_HASH)
    .execute(&mut *tx)
    .await?;

    // 3) The permanent marker: snapshots omit the entity and re-pushes are acknowledged only.
    sqlx::query(
        "insert into data_forgotten_entities (account_id, dataset, entity_id, seq) \
         values ($1, $2, $3, $4) \
         on conflict (account_id, dataset, entity_id) do update set \
           seq = excluded.seq, forgotten_at = now()",
    )
    .bind(account)
    .bind(dataset)
    .bind(entity_id)
    .bind(tombstone_seq)
    .execute(&mut *tx)
    .await?;

    sqlx::query(
        "update data_account_seq set next_seq = $2, updated_at = now() where account_id = $1",
    )
    .bind(account)
    .bind(current_seq)
    .execute(&mut *tx)
    .await?;
    tx.commit().await.map_err(DataError::Db)?;
    Ok(true)
}

/// Upsert the account's one opaque vault key escrow record.
///
/// The row is keyed by the account id, so a `PUT` replaces the previous record; the client only
/// sends a replacement after an explicit re-escrow decision. No account sequence is involved: the
/// record is not part of the change stream and devices never reconcile it.
async fn store_put_key_record(db: &PgPool, account: &str, record: &str) -> DbResult<()> {
    sqlx::query(
        "insert into data_key_records (account_id, record) values ($1, $2) \
         on conflict (account_id) do update set record = excluded.record, updated_at = now()",
    )
    .bind(account)
    .bind(record)
    .execute(db)
    .await?;
    Ok(())
}

/// Read the account's vault key escrow record (`None` when unset).
async fn store_get_key_record(db: &PgPool, account: &str) -> DbResult<Option<String>> {
    let record: Option<String> =
        sqlx::query_scalar("select record from data_key_records where account_id = $1")
            .bind(account)
            .fetch_optional(db)
            .await?;
    Ok(record)
}

// ---------------------------------------------------------------------------
// Unit tests (no database)
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn uid(n: u128) -> String {
        format!("00000000-0000-4000-8000-{n:012}")
    }

    fn sample_change(op_id: &str, dataset: &str, entity_id: &str) -> PushChange {
        PushChange {
            op_id: op_id.into(),
            dataset: dataset.into(),
            entity_id: entity_id.into(),
            op: ChangeOp::Upsert,
            base_cursor: 0,
            hlc: "1700000000000:0:device".into(),
            payload: "cGF5bG9hZA==".into(),
            payload_hash: format!("sha256:{}", "a".repeat(64)),
        }
    }

    fn sample_push(changes: Vec<PushChange>) -> PushRequest {
        PushRequest {
            device_id: "device-1".into(),
            device_seq: 1,
            changes,
        }
    }

    #[test]
    fn decision_priority_duplicate_then_forgotten_then_conflict() {
        let head = Some(EntityState {
            seq: 7,
            forgotten: false,
        });
        // An already-applied op_id is a duplicate even when the entity also has a newer head.
        assert_eq!(decide_change(head, 0, true), ChangeDecision::Duplicate);
        // A forgotten entity is acknowledged, even when its tombstone is newer than base_cursor.
        let forgotten = Some(EntityState {
            seq: 7,
            forgotten: true,
        });
        assert_eq!(
            decide_change(forgotten, 0, false),
            ChangeDecision::Forgotten
        );
        // A head newer than base_cursor conflicts.
        assert_eq!(decide_change(head, 6, false), ChangeDecision::Conflict);
    }

    #[test]
    fn decision_applies_when_head_is_not_newer() {
        // Equal cursor: the change is based on this very head, so it may apply.
        assert_eq!(
            decide_change(
                Some(EntityState {
                    seq: 7,
                    forgotten: false
                }),
                7,
                false
            ),
            ChangeDecision::Apply
        );
        // Head behind base cursor (the client is ahead, e.g. after its own local merge).
        assert_eq!(
            decide_change(
                Some(EntityState {
                    seq: 3,
                    forgotten: false
                }),
                9,
                false
            ),
            ChangeDecision::Apply
        );
        // No head at all: a brand new entity always applies.
        assert_eq!(decide_change(None, 0, false), ChangeDecision::Apply);
        assert_eq!(decide_change(None, 42, false), ChangeDecision::Apply);
    }

    #[test]
    fn push_request_deserialises_the_wire_contract() {
        let wire = json!({
            "device_id": "f47ac10b-58cc-4372-a567-0e02b2c3d479",
            "device_seq": 3,
            "changes": [{
                "op_id": "6f9619ff-8b86-d011-b42d-00cf4fc964ff",
                "dataset": "notes.documents",
                "entity_id": "550e8400-e29b-41d4-a716-446655440000",
                "op": "upsert",
                "base_cursor": 12,
                "hlc": "1700000000000:0:device",
                "payload": "b3BhcXVl",
                "payload_hash": format!("sha256:{}", "b".repeat(64))
            }]
        });
        let req: PushRequest = serde_json::from_value(wire).expect("wire request must deserialize");
        assert_eq!(req.device_id, "f47ac10b-58cc-4372-a567-0e02b2c3d479");
        assert_eq!(req.device_seq, 3);
        assert_eq!(req.changes.len(), 1);
        let change = &req.changes[0];
        assert_eq!(change.op, ChangeOp::Upsert);
        assert_eq!(change.base_cursor, 12);
        assert_eq!(change.dataset, "notes.documents");
        assert!(validate_push(&req).is_ok());
    }

    #[test]
    fn push_request_rejects_camel_case_and_delete_op_parses() {
        // The wire is snake_case: a camelCase body must not silently deserialize.
        let camel = json!({
            "deviceId": "d", "deviceSeq": 1, "changes": []
        });
        assert!(serde_json::from_value::<PushRequest>(camel).is_err());

        let value = json!({
            "op_id": "6f9619ff-8b86-d011-b42d-00cf4fc964ff",
            "dataset": "notes.todos",
            "entity_id": "550e8400-e29b-41d4-a716-446655440000",
            "op": "delete",
            "base_cursor": 0,
            "hlc": "1:0:d",
            "payload": "e30=",
            "payload_hash": format!("sha256:{}", "c".repeat(64))
        });
        let change: PushChange = serde_json::from_value(value).expect("delete change parses");
        assert_eq!(change.op, ChangeOp::Delete);
    }

    #[test]
    fn response_serialises_snake_case_keys() {
        let response = PushResponse {
            outcome: PushOutcome {
                acked: vec!["a".into()],
                duplicates: vec![],
                conflicts: vec![Conflict {
                    op_id: "a".into(),
                    dataset: "notes.documents".into(),
                    entity_id: uid(1),
                    server_cursor: 4,
                    remote: RemoteChange {
                        seq: 4,
                        dataset: "notes.documents".into(),
                        entity_id: uid(1),
                        op: ChangeOp::Upsert,
                        hlc: "1:0:d".into(),
                        payload: "cA==".into(),
                        payload_hash: format!("sha256:{}", "d".repeat(64)),
                    },
                }],
            },
            cursor: 4,
        };
        let value = serde_json::to_value(&response).unwrap();
        assert_eq!(value["cursor"], 4);
        assert_eq!(value["acked"][0], "a");
        assert_eq!(value["conflicts"][0]["server_cursor"], 4);
        assert_eq!(
            value["conflicts"][0]["remote"]["payload_hash"],
            "sha256:".to_string() + &"d".repeat(64)
        );
        assert_eq!(value["conflicts"][0]["remote"]["entity_id"], uid(1));
        // No camelCase leaked into the wire.
        assert!(value.get("hasMore").is_none());
        assert!(value["conflicts"][0].get("serverCursor").is_none());
    }

    #[test]
    fn gap_body_is_exact() {
        let body = serde_json::to_value(DeviceSequenceGapResponse {
            code: "device_sequence_gap",
            expected: 7,
        })
        .unwrap();
        assert_eq!(
            body,
            json!({ "code": "device_sequence_gap", "expected": 7 })
        );
    }

    #[test]
    fn uuid_and_hash_shapes() {
        assert!(is_uuid("550e8400-e29b-41d4-a716-446655440000"));
        assert!(is_uuid("550E8400-E29B-41D4-A716-446655440000"));
        assert!(!is_uuid("not-a-uuid"));
        assert!(!is_uuid("550e8400-e29b-41d4-a716-44665544000")); // too short
        assert!(!is_uuid("550e8400xe29b-41d4-a716-446655440000")); // wrong separator
        assert!(is_payload_hash(&format!("sha256:{}", "0".repeat(64))));
        assert!(!is_payload_hash(&format!("sha256:{}", "0".repeat(63))));
        assert!(!is_payload_hash(&format!("sha1:{}", "0".repeat(40))));
        assert!(!is_payload_hash(&format!("sha256:{}", "g".repeat(64))));
    }

    #[test]
    fn validation_rejects_unknown_dataset_and_limits() {
        for dataset in DATASETS {
            assert!(is_known_dataset(dataset));
        }
        let mut change = sample_change(&uid(1), "notes.documents", &uid(2));
        change.dataset = "notes.graph".into();
        let error = validate_push(&sample_push(vec![change])).unwrap_err();
        assert_eq!(error.http_status(), 400);

        // More than 500 changes.
        let too_many: Vec<PushChange> = (0..=MAX_CHANGES_PER_PUSH)
            .map(|index| sample_change(&uid(1000 + index as u128), "notes.documents", &uid(2)))
            .collect();
        assert_eq!(
            validate_push(&sample_push(too_many))
                .unwrap_err()
                .http_status(),
            400
        );

        // Payload over 1MiB is a size violation (413, matching the platform's TOO_LARGE convention).
        let mut oversized = sample_change(&uid(3), "notes.documents", &uid(2));
        oversized.payload = "x".repeat(MAX_PAYLOAD_BYTES + 1);
        assert_eq!(
            validate_push(&sample_push(vec![oversized]))
                .unwrap_err()
                .http_status(),
            413
        );

        // Malformed ids / cursor / hash / device sequence are protocol errors (400).
        let cases: Vec<fn(&mut PushChange)> = vec![
            |change| change.op_id = "nope".into(),
            |change| change.entity_id = "nope".into(),
            |change| change.base_cursor = -1,
            |change| change.hlc = String::new(),
            |change| change.payload_hash = "md5:abc".into(),
        ];
        for mutate in cases {
            let mut change = sample_change(&uid(4), "notes.documents", &uid(2));
            mutate(&mut change);
            assert_eq!(
                validate_push(&sample_push(vec![change]))
                    .unwrap_err()
                    .http_status(),
                400
            );
        }
        let mut req = sample_push(vec![]);
        req.device_seq = 0;
        assert_eq!(validate_push(&req).unwrap_err().http_status(), 400);
        req.device_seq = 1;
        req.device_id = String::new();
        assert_eq!(validate_push(&req).unwrap_err().http_status(), 400);
    }

    #[test]
    fn routes_register_without_conflicts() {
        // `changes:push` is a literal segment: building the router catches an invalid/duplicate
        // route syntax at registration time (axum panics here rather than at request time).
        let _ = routes();
    }

    #[test]
    fn key_record_validation_bounds() {
        // Empty is a protocol error (400).
        assert_eq!(
            validate_key_record("").unwrap_err().http_status(),
            400
        );
        // Exactly the cap is accepted; one byte more is 413 (client size cap is 4 KiB).
        assert!(validate_key_record(&"x".repeat(MAX_KEY_RECORD_BYTES)).is_ok());
        assert_eq!(
            validate_key_record(&"x".repeat(MAX_KEY_RECORD_BYTES + 1))
                .unwrap_err()
                .http_status(),
            413
        );
        // The limit is measured in UTF-8 bytes, not characters.
        let multibyte = "é".repeat(MAX_KEY_RECORD_BYTES / 2 + 1);
        assert!(multibyte.chars().count() <= MAX_KEY_RECORD_BYTES);
        assert!(multibyte.len() > MAX_KEY_RECORD_BYTES);
        assert_eq!(
            validate_key_record(&multibyte).unwrap_err().http_status(),
            413
        );
    }

    #[test]
    fn key_record_wire_shapes() {
        let request: PutKeyRecordRequest =
            serde_json::from_value(json!({ "record": "opaque-record" })).expect("PUT body parses");
        assert_eq!(request.record, "opaque-record");
        // The field is required.
        assert!(serde_json::from_value::<PutKeyRecordRequest>(json!({})).is_err());

        let response = KeyRecordResponse {
            record: "opaque-record".into(),
        };
        assert_eq!(
            serde_json::to_value(&response).unwrap(),
            json!({ "record": "opaque-record" })
        );
    }

    #[test]
    fn pull_and_snapshot_query_validation() {
        // Defaults.
        let (cursor, limit) = parse_pull_query(&PullQuery {
            cursor: None,
            limit: None,
        })
        .unwrap();
        assert_eq!((cursor, limit), (0, DEFAULT_PULL_LIMIT));
        // Numeric strings are accepted; bounds enforced.
        assert_eq!(
            parse_pull_query(&PullQuery {
                cursor: Some("7".into()),
                limit: Some("500".into())
            })
            .unwrap(),
            (7, 500)
        );
        for (cursor, limit) in [
            (Some("x"), None),
            (Some("-1"), None),
            (None, Some("0")),
            (None, Some("501")),
            (None, Some("x")),
        ] {
            let query = PullQuery {
                cursor: cursor.map(str::to_string),
                limit: limit.map(str::to_string),
            };
            assert_eq!(
                parse_pull_query(&query).unwrap_err().http_status(),
                400,
                "cursor={cursor:?} limit={limit:?}"
            );
        }

        assert!(parse_snapshot_datasets(None).unwrap().is_none());
        assert!(parse_snapshot_datasets(Some("")).unwrap().is_none());
        assert_eq!(
            parse_snapshot_datasets(Some("notes.documents, notes.todos,notes.documents")).unwrap(),
            Some(vec![
                "notes.documents".to_string(),
                "notes.todos".to_string()
            ])
        );
        assert_eq!(
            parse_snapshot_datasets(Some("notes.documents,nope"))
                .unwrap_err()
                .http_status(),
            400
        );
    }
}

// ---------------------------------------------------------------------------
// Database integration tests
//
// They use `#[sqlx::test]`, which creates a throwaway database, runs `migrations/` and hands the
// test a pool. They are `#[ignore]`d because the default `cargo test` run (and CI) has no
// Postgres; run them with:
//
//     $env:DATABASE_URL = "postgres://lattice_app:lattice_dev_pw@127.0.0.1:5432/lattice"
//     cargo test -p lattice-node data::db_tests -- --ignored --nocapture
// ---------------------------------------------------------------------------

#[cfg(test)]
mod db_tests {
    use super::*;
    use sha2::{Digest, Sha256};

    fn uid(n: u128) -> String {
        format!("00000000-0000-4000-8000-{n:012}")
    }

    fn hash_payload(payload: &str) -> String {
        format!("sha256:{}", hex::encode(Sha256::digest(payload.as_bytes())))
    }

    async fn seed_account(pool: &PgPool) -> String {
        let id = lattice_core::ids::new_id();
        sqlx::query("insert into users (id, username, password_hash) values ($1, $2, 'test')")
            .bind(&id)
            .bind(format!("user-{id}"))
            .execute(pool)
            .await
            .expect("seed user");
        id
    }

    fn change(
        op_id: &str,
        dataset: &str,
        entity_id: &str,
        op: ChangeOp,
        base_cursor: i64,
        n: u32,
    ) -> PushChange {
        let payload = format!("payload-{n}");
        PushChange {
            op_id: op_id.into(),
            dataset: dataset.into(),
            entity_id: entity_id.into(),
            op,
            base_cursor,
            hlc: format!("17000000{:05}:0:device", n),
            payload_hash: hash_payload(&payload),
            payload,
        }
    }

    fn push(device: &str, device_seq: i64, changes: Vec<PushChange>) -> PushRequest {
        PushRequest {
            device_id: device.into(),
            device_seq,
            changes,
        }
    }

    async fn count_changes(pool: &PgPool, account: &str) -> i64 {
        sqlx::query_scalar("select count(*) from data_changes where account_id = $1")
            .bind(account)
            .fetch_one(pool)
            .await
            .expect("count changes")
    }

    // -- push: ack, duplicate, replay -----------------------------------------------------------

    #[sqlx::test]
    #[ignore = "requires Postgres (set DATABASE_URL)"]
    async fn push_acks_dedups_and_replays_the_stored_outcome(pool: PgPool) {
        let account = seed_account(&pool).await;
        let device = "device-a";
        let first = push(
            device,
            1,
            vec![
                change(
                    &uid(1),
                    "notes.documents",
                    &uid(101),
                    ChangeOp::Upsert,
                    0,
                    1,
                ),
                change(&uid(2), "notes.todos", &uid(102), ChangeOp::Upsert, 0, 2),
            ],
        );
        let (outcome, cursor) = store_push(&pool, &account, &first).await.unwrap();
        assert_eq!(outcome.acked, vec![uid(1), uid(2)]);
        assert!(outcome.duplicates.is_empty() && outcome.conflicts.is_empty());
        assert_eq!(cursor, 2);

        // Lost acknowledgement: replaying device_seq 1 returns exactly the stored outcome and does
        // not allocate new sequence numbers.
        let (replay, replay_cursor) = store_push(&pool, &account, &first).await.unwrap();
        assert_eq!(replay.acked, outcome.acked);
        assert!(replay.duplicates.is_empty() && replay.conflicts.is_empty());
        assert_eq!(replay_cursor, 2);
        assert_eq!(count_changes(&pool, &account).await, 2);

        // Batch 2 repeats an already applied op_id and adds a new one.
        let second = push(
            device,
            2,
            vec![
                change(
                    &uid(1),
                    "notes.documents",
                    &uid(101),
                    ChangeOp::Upsert,
                    0,
                    3,
                ),
                change(&uid(3), "notes.wikis", &uid(103), ChangeOp::Upsert, 0, 4),
            ],
        );
        let (outcome, cursor) = store_push(&pool, &account, &second).await.unwrap();
        assert_eq!(outcome.duplicates, vec![uid(1)]);
        assert_eq!(outcome.acked, vec![uid(3)]);
        assert_eq!(cursor, 3);
    }

    #[sqlx::test]
    #[ignore = "requires Postgres (set DATABASE_URL)"]
    async fn push_detects_conflicts_and_replays_them(pool: PgPool) {
        let account = seed_account(&pool).await;
        let device = "device-a";
        let entity = uid(201);
        let first = push(
            device,
            1,
            vec![change(
                &uid(11),
                "notes.documents",
                &entity,
                ChangeOp::Upsert,
                0,
                1,
            )],
        );
        store_push(&pool, &account, &first).await.unwrap();

        // base_cursor 0 < head.seq 1 → conflict; the head version is returned without applying.
        let conflicting = push(
            device,
            2,
            vec![change(
                &uid(12),
                "notes.documents",
                &entity,
                ChangeOp::Upsert,
                0,
                2,
            )],
        );
        let (outcome, cursor) = store_push(&pool, &account, &conflicting).await.unwrap();
        assert_eq!(
            cursor, 1,
            "a conflicted change must not consume a sequence number"
        );
        assert_eq!(outcome.conflicts.len(), 1);
        let conflict = &outcome.conflicts[0];
        assert_eq!(conflict.op_id, uid(12));
        assert_eq!(conflict.server_cursor, 1);
        assert_eq!(conflict.remote.seq, 1);
        assert_eq!(conflict.remote.payload, "payload-1");
        assert_eq!(conflict.remote.payload_hash, hash_payload("payload-1"));
        assert_eq!(count_changes(&pool, &account).await, 1);

        // The stored outcome (including the conflict) replays verbatim.
        let (replay, _) = store_push(&pool, &account, &conflicting).await.unwrap();
        assert_eq!(replay.conflicts.len(), 1);
        assert_eq!(replay.conflicts[0].remote.payload, "payload-1");

        // Retrying with the head as the new base cursor applies.
        let retried = push(
            device,
            3,
            vec![change(
                &uid(12),
                "notes.documents",
                &entity,
                ChangeOp::Upsert,
                1,
                3,
            )],
        );
        let (outcome, cursor) = store_push(&pool, &account, &retried).await.unwrap();
        assert_eq!(outcome.acked, vec![uid(12)]);
        assert_eq!(cursor, 2);
    }

    // -- push: ordering, gap, device epoch ------------------------------------------------------

    #[sqlx::test]
    #[ignore = "requires Postgres (set DATABASE_URL)"]
    async fn device_sequence_gap_is_rejected_with_the_expected_next(pool: PgPool) {
        let account = seed_account(&pool).await;
        let device = "device-a";
        let skipped = push(
            device,
            2,
            vec![change(
                &uid(21),
                "notes.documents",
                &uid(301),
                ChangeOp::Upsert,
                0,
                1,
            )],
        );
        match store_push(&pool, &account, &skipped).await {
            Err(DataError::DeviceSequenceGap { expected }) => assert_eq!(expected, 1),
            other => panic!("expected a device sequence gap, got {other:?}"),
        }
        assert_eq!(
            count_changes(&pool, &account).await,
            0,
            "a rejected batch must not apply"
        );

        let first = push(
            device,
            1,
            vec![change(
                &uid(22),
                "notes.documents",
                &uid(301),
                ChangeOp::Upsert,
                0,
                1,
            )],
        );
        store_push(&pool, &account, &first).await.unwrap();
        let ahead = push(
            device,
            3,
            vec![change(
                &uid(23),
                "notes.documents",
                &uid(302),
                ChangeOp::Upsert,
                0,
                2,
            )],
        );
        match store_push(&pool, &account, &ahead).await {
            Err(DataError::DeviceSequenceGap { expected }) => assert_eq!(expected, 2),
            other => panic!("expected a device sequence gap, got {other:?}"),
        }
    }

    #[sqlx::test]
    #[ignore = "requires Postgres (set DATABASE_URL)"]
    async fn device_epoch_restart_accepts_seq_one_with_all_unknown_ops(pool: PgPool) {
        let account = seed_account(&pool).await;
        let device = "device-a";
        store_push(
            &pool,
            &account,
            &push(
                device,
                1,
                vec![change(
                    &uid(31),
                    "notes.documents",
                    &uid(401),
                    ChangeOp::Upsert,
                    0,
                    1,
                )],
            ),
        )
        .await
        .unwrap();
        store_push(
            &pool,
            &account,
            &push(
                device,
                2,
                vec![change(
                    &uid(32),
                    "notes.documents",
                    &uid(402),
                    ChangeOp::Upsert,
                    0,
                    2,
                )],
            ),
        )
        .await
        .unwrap();

        // Device DB wiped: device_seq restarts at 1 with a brand-new outbox → new epoch accepted.
        let restarted = push(
            device,
            1,
            vec![change(
                &uid(33),
                "notes.todos",
                &uid(403),
                ChangeOp::Upsert,
                0,
                3,
            )],
        );
        let (outcome, cursor) = store_push(&pool, &account, &restarted).await.unwrap();
        assert_eq!(outcome.acked, vec![uid(33)]);
        assert_eq!(
            cursor, 3,
            "the restart continues the dense account sequence"
        );
        let epoch: i32 = sqlx::query_scalar(
            "select epoch from data_devices where account_id = $1 and device_id = $2",
        )
        .bind(&account)
        .bind(device)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(epoch, 1);

        // The new epoch continues from 2 normally.
        store_push(
            &pool,
            &account,
            &push(
                device,
                2,
                vec![change(
                    &uid(34),
                    "notes.todos",
                    &uid(404),
                    ChangeOp::Upsert,
                    0,
                    4,
                )],
            ),
        )
        .await
        .unwrap();
        assert_eq!(count_changes(&pool, &account).await, 4);
    }

    #[sqlx::test]
    #[ignore = "requires Postgres (set DATABASE_URL)"]
    async fn seq_one_with_a_known_op_is_not_accepted_as_a_new_epoch(pool: PgPool) {
        let account = seed_account(&pool).await;
        let device = "device-a";
        store_push(
            &pool,
            &account,
            &push(
                device,
                1,
                vec![change(
                    &uid(41),
                    "notes.documents",
                    &uid(501),
                    ChangeOp::Upsert,
                    0,
                    1,
                )],
            ),
        )
        .await
        .unwrap();
        // Rewound batch 1 (same op_id) is a replay, not a new epoch.
        let replay = push(
            device,
            1,
            vec![change(
                &uid(41),
                "notes.documents",
                &uid(501),
                ChangeOp::Upsert,
                0,
                1,
            )],
        );
        let (outcome, _) = store_push(&pool, &account, &replay).await.unwrap();
        assert_eq!(outcome.acked, vec![uid(41)]);
        assert_eq!(count_changes(&pool, &account).await, 1);
    }

    // -- pull -----------------------------------------------------------------------------------

    #[sqlx::test]
    #[ignore = "requires Postgres (set DATABASE_URL)"]
    async fn pull_pages_are_dense_and_min_cursor_is_reported(pool: PgPool) {
        let account = seed_account(&pool).await;
        let changes: Vec<PushChange> = (0..5)
            .map(|index| {
                change(
                    &uid(600 + index),
                    "notes.documents",
                    &uid(700 + index),
                    ChangeOp::Upsert,
                    0,
                    index as u32 + 1,
                )
            })
            .collect();
        store_push(&pool, &account, &push("device-a", 1, changes))
            .await
            .unwrap();

        let page = store_pull(&pool, &account, 0, 2).await.unwrap();
        assert_eq!(
            page.changes.iter().map(|c| c.seq).collect::<Vec<_>>(),
            vec![1, 2]
        );
        assert_eq!(page.cursor, 2);
        assert!(page.has_more);
        assert_eq!(page.min_cursor, 1);

        let page = store_pull(&pool, &account, 2, 2).await.unwrap();
        assert_eq!(
            page.changes.iter().map(|c| c.seq).collect::<Vec<_>>(),
            vec![3, 4]
        );
        assert_eq!(page.cursor, 4);
        assert!(page.has_more);

        let page = store_pull(&pool, &account, 4, 10).await.unwrap();
        assert_eq!(
            page.changes.iter().map(|c| c.seq).collect::<Vec<_>>(),
            vec![5]
        );
        assert_eq!(page.cursor, 5);
        assert!(!page.has_more);

        // An empty page must keep the cursor unchanged (the client rejects an empty page that moves it).
        let page = store_pull(&pool, &account, 5, 10).await.unwrap();
        assert!(page.changes.is_empty());
        assert_eq!(page.cursor, 5);
        assert!(!page.has_more);
    }

    // -- snapshot -------------------------------------------------------------------------------

    #[sqlx::test]
    #[ignore = "requires Postgres (set DATABASE_URL)"]
    async fn snapshot_contains_only_live_heads(pool: PgPool) {
        let account = seed_account(&pool).await;
        let device = "device-a";
        store_push(
            &pool,
            &account,
            &push(
                device,
                1,
                vec![
                    change(
                        &uid(801),
                        "notes.documents",
                        &uid(901),
                        ChangeOp::Upsert,
                        0,
                        1,
                    ),
                    change(&uid(802), "notes.todos", &uid(902), ChangeOp::Upsert, 0, 2),
                    change(&uid(803), "notes.todos", &uid(903), ChangeOp::Upsert, 0, 3),
                ],
            ),
        )
        .await
        .unwrap();
        // Delete one todo: it must disappear from the snapshot.
        store_push(
            &pool,
            &account,
            &push(
                device,
                2,
                vec![change(
                    &uid(804),
                    "notes.todos",
                    &uid(903),
                    ChangeOp::Delete,
                    3,
                    4,
                )],
            ),
        )
        .await
        .unwrap();

        let snapshot = store_snapshot(&pool, &account, None).await.unwrap();
        assert_eq!(snapshot.cursor, 4);
        assert_eq!(snapshot.entities.len(), 2);
        let documents = &snapshot.entities["notes.documents"];
        assert_eq!(documents.len(), 1);
        assert_eq!(documents[0].entity_id, uid(901));
        let todos = &snapshot.entities["notes.todos"];
        assert_eq!(todos.len(), 1, "the deleted entity must be omitted");
        assert_eq!(todos[0].entity_id, uid(902));

        // Dataset filter.
        let filtered = store_snapshot(&pool, &account, Some(&["notes.todos".to_string()]))
            .await
            .unwrap();
        assert_eq!(
            filtered.entities.keys().collect::<Vec<_>>(),
            vec!["notes.todos"]
        );
    }

    // -- forget ---------------------------------------------------------------------------------

    #[sqlx::test]
    #[ignore = "requires Postgres (set DATABASE_URL)"]
    async fn forget_purges_history_keeps_seq_dense_and_blocks_resurrection(pool: PgPool) {
        let account = seed_account(&pool).await;
        let device = "device-a";
        let entity = uid(1001);
        store_push(
            &pool,
            &account,
            &push(
                device,
                1,
                vec![
                    change(
                        &uid(1101),
                        "notes.documents",
                        &entity,
                        ChangeOp::Upsert,
                        0,
                        1,
                    ),
                    change(
                        &uid(1102),
                        "notes.documents",
                        &entity,
                        ChangeOp::Upsert,
                        1,
                        2,
                    ),
                ],
            ),
        )
        .await
        .unwrap();
        assert_eq!(count_changes(&pool, &account).await, 2);

        // Unknown entity → not purged (the handler maps this to 404, which the client accepts).
        assert!(
            !store_forget(&pool, &account, "notes.documents", &uid(9999))
                .await
                .unwrap()
        );

        assert!(store_forget(&pool, &account, "notes.documents", &entity)
            .await
            .unwrap());
        // Two history rows rewritten in place + one appended tombstone: seq stays dense.
        assert_eq!(count_changes(&pool, &account).await, 3);
        let payloads: Vec<(i64, String, String, String)> = sqlx::query_as(
            "select seq, op, payload, payload_hash from data_changes \
             where account_id = $1 and dataset = 'notes.documents' and entity_id = $2 order by seq",
        )
        .bind(&account)
        .bind(&entity)
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(payloads.len(), 3);
        for (index, (seq, op, payload, hash)) in payloads.iter().enumerate() {
            assert_eq!(*seq, index as i64 + 1);
            assert_eq!(op, "delete");
            assert!(payload.is_empty(), "history payloads must be purged");
            assert_eq!(hash, EMPTY_PAYLOAD_HASH);
        }

        // Snapshot omits the forgotten entity.
        let snapshot = store_snapshot(&pool, &account, None).await.unwrap();
        assert!(snapshot.entities.is_empty());

        // Pull still yields a dense stream (all delete placeholders).
        let page = store_pull(&pool, &account, 0, 100).await.unwrap();
        assert_eq!(page.changes.len(), 3);
        assert!(page
            .changes
            .iter()
            .all(|change| change.op == ChangeOp::Delete));

        // A stale client re-pushes the entity: acknowledged, but the head must not come back.
        let re_push = push(
            device,
            2,
            vec![change(
                &uid(1103),
                "notes.documents",
                &entity,
                ChangeOp::Upsert,
                0,
                3,
            )],
        );
        let (outcome, cursor) = store_push(&pool, &account, &re_push).await.unwrap();
        assert_eq!(outcome.acked, vec![uid(1103)]);
        assert!(outcome.conflicts.is_empty());
        assert_eq!(
            cursor, 3,
            "a forgotten re-push must not consume a sequence number"
        );
        let head_op: String = sqlx::query_scalar(
            "select op from data_entity_heads where account_id = $1 and dataset = $2 and entity_id = $3",
        )
        .bind(&account)
        .bind("notes.documents")
        .bind(&entity)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(head_op, "delete");
        assert_eq!(count_changes(&pool, &account).await, 3);

        // Forgetting again is idempotent and does not consume another sequence number.
        assert!(store_forget(&pool, &account, "notes.documents", &entity)
            .await
            .unwrap());
        assert_eq!(count_changes(&pool, &account).await, 3);
        let page = store_pull(&pool, &account, 3, 100).await.unwrap();
        assert!(page.changes.is_empty());
    }

    // -- account isolation ----------------------------------------------------------------------

    #[sqlx::test]
    #[ignore = "requires Postgres (set DATABASE_URL)"]
    async fn accounts_are_isolated(pool: PgPool) {
        let account_a = seed_account(&pool).await;
        let account_b = seed_account(&pool).await;
        let entity = uid(1201);
        // Same op_id, dataset and entity id pushed by two accounts: each account has its own stream.
        let request = push(
            "device-a",
            1,
            vec![change(
                &uid(1301),
                "notes.documents",
                &entity,
                ChangeOp::Upsert,
                0,
                1,
            )],
        );
        let (a, a_cursor) = store_push(&pool, &account_a, &request).await.unwrap();
        let (b, b_cursor) = store_push(&pool, &account_b, &request).await.unwrap();
        assert_eq!(a.acked, vec![uid(1301)]);
        assert_eq!(b.acked, vec![uid(1301)]);
        assert_eq!(a_cursor, 1);
        assert_eq!(b_cursor, 1, "dedup is per account");

        assert_eq!(count_changes(&pool, &account_a).await, 1);
        assert_eq!(count_changes(&pool, &account_b).await, 1);

        // A forget in one account never touches the other.
        assert!(store_forget(&pool, &account_a, "notes.documents", &entity)
            .await
            .unwrap());
        let snapshot_b = store_snapshot(&pool, &account_b, None).await.unwrap();
        assert_eq!(snapshot_b.entities["notes.documents"].len(), 1);
        let snapshot_a = store_snapshot(&pool, &account_a, None).await.unwrap();
        assert!(snapshot_a.entities.is_empty());

        // Pulls never cross accounts.
        let page_a = store_pull(&pool, &account_a, 0, 100).await.unwrap();
        let page_b = store_pull(&pool, &account_b, 0, 100).await.unwrap();
        assert_eq!(page_a.changes.len(), 2);
        assert_eq!(page_b.changes.len(), 1);
    }

    // -- vault key escrow record ----------------------------------------------------------------

    #[sqlx::test]
    #[ignore = "requires Postgres (set DATABASE_URL)"]
    async fn key_record_round_trip_is_per_account_and_replaceable(pool: PgPool) {
        let account_a = seed_account(&pool).await;
        let account_b = seed_account(&pool).await;

        // Unset accounts read as `None` (the handler maps this to 404).
        assert_eq!(store_get_key_record(&pool, &account_a).await.unwrap(), None);

        store_put_key_record(&pool, &account_a, "record-1")
            .await
            .unwrap();
        assert_eq!(
            store_get_key_record(&pool, &account_a).await.unwrap(),
            Some("record-1".to_string())
        );
        // The record is opaque and account-scoped.
        assert_eq!(store_get_key_record(&pool, &account_b).await.unwrap(), None);

        // A second PUT replaces the record (one row per account).
        store_put_key_record(&pool, &account_a, "record-2")
            .await
            .unwrap();
        assert_eq!(
            store_get_key_record(&pool, &account_a).await.unwrap(),
            Some("record-2".to_string())
        );
        let rows: i64 = sqlx::query_scalar("select count(*) from data_key_records where account_id = $1")
            .bind(&account_a)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(rows, 1);

        // Records are independent per account.
        store_put_key_record(&pool, &account_b, "b-record")
            .await
            .unwrap();
        assert_eq!(
            store_get_key_record(&pool, &account_b).await.unwrap(),
            Some("b-record".to_string())
        );

        // Deleting the account cascades to its record.
        sqlx::query("delete from users where id = $1")
            .bind(&account_a)
            .execute(&pool)
            .await
            .unwrap();
        assert_eq!(store_get_key_record(&pool, &account_a).await.unwrap(), None);
    }
}
