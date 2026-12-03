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
//! - `GET    /v1/data/heads` — every entity head (including delete tombstones) for reconciliation;
//! - `DELETE /v1/data/entities/{dataset}/{entity_id}` — forget one entity forever;
//! - `GET    /v1/data/key-record` — the account's one opaque vault key escrow record (`404` unset);
//! - `PUT    /v1/data/key-record` — store that record (opaque, already-encrypted, at most 4 KiB);
//! - `GET    /v1/data/backups` — the account's backup catalog, newest `created_at` first (max 200);
//! - `PUT    /v1/data/backups/{backup_id}` — register/replace one backup summary (`204`, idempotent);
//! - `DELETE /v1/data/backups/{backup_id}` — remove one catalog entry (`404` when unknown).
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
//! - The backup catalog is **metadata only**: each row is the backup manifest summary the client
//!   computes (dataset list with entity counts and byte sizes, totals, timestamp, device). The server
//!   never receives payloads, hashes or key material; it validates shape/limits, stores the summary
//!   and returns it. Registering the same `backup_id` again replaces the row (idempotent), and the
//!   catalog is strictly account-scoped (another account's `backup_id` is invisible/deletable).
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
//! Tables and indexes are defined in `migrations/0013_data_platform.sql` (change stream, heads,
//! devices, batches, forget markers), `0014_data_key_escrow.sql` (vault key escrow record),
//! `0015_data_backups.sql` (backup catalog) and `0016_data_retention.sql` (`min_cursor` floor and
//! the retention scan indexes).
//!
//! Retention and pruning (bounded growth)
//! --------------------------------------
//! `[data] retention_days` (default 30; `0` = keep forever) bounds `data_changes` and
//! `data_batches`. A daily maintenance job (`jobs.rs` `data-prune`, also once shortly after startup)
//! calls [`prune_history_once`], which walks every account and
//! [`prune_account`]s it in bounded batches.
//!
//! **Invariant: pruning deletes one contiguous prefix of the dense account stream, never a hole.**
//! The client verifies that a pulled page starts at `cursor + 1` and is dense, so per-entity row
//! deletion is not allowed. Let `floor` be the last deleted `seq` for an account. Pruning deletes
//! exactly the rows with `seq <= floor`; the retained rows are `floor + 1..next_seq` and stay dense.
//! The account's `min_cursor` becomes `floor + 1` (monotonic, never above `next_seq` because the
//! newest row is always retained).
//!
//! `floor` is chosen conservatively: it is the last `seq` before the first row whose `created_at` is
//! inside the retention window, clamped so the newest row survives (`floor <= next_seq - 1`). Rows
//! are therefore only deleted when the whole prefix up to them is older than the window; nothing
//! recent is ever pruned. Heads (`data_entity_heads`, the authoritative current state and the only
//! source of snapshots) are never touched.
//!
//! How a client converges:
//! - A client with `cursor >= floor` has already applied every deleted row, so it keeps pulling
//!   contiguous pages (`seq = cursor + 1, ...`); `min_cursor = floor + 1` is not a fallback signal
//!   for it (`min_cursor <= cursor + 1`).
//! - A client with `cursor < floor` is behind the retained prefix. The pull response carries
//!   `min_cursor > cursor + 1` and an empty page (`has_more = false`, cursor unchanged); the client
//!   rebuilds from `GET /v1/data/snapshot`, whose per-dataset `replace` applies the snapshot's
//!   omissions as deletes. What it can lose is only its own local edit history before the retention
//!   window (old superseded values); the current state it rebuilds is complete because heads are
//!   authoritative and snapshots read heads only.
//! - Pulling changes is not the only reader of `data_changes`: `op_id` dedup and stored batch
//!   outcomes live there / in `data_batches`. After > `retention_days` a lost-ack replay of a very
//!   old `device_seq` no longer finds its stored outcome and is answered with the contract `409`
//!   `device_sequence_gap` (the client must reset that device's sequence); an `op_id` older than the
//!   window is no longer recognized as a duplicate (the head/`base_cursor` conflict check still
//!   prevents it from overwriting newer state). One documented corner: a lost-ack replay of the
//!   *first* batch of the current device epoch (`device_seq = 1`) whose `op_id`s were all pruned
//!   looks like a wiped-device outbox and opens a new epoch; its changes are then re-applied (the
//!   per-entity `base_cursor` conflict check still protects newer heads).
//!
//! `GET /v1/data/heads` supports incremental reconciliation (client RFC guarantee 5): it returns the
//! same `RemoteChange` shape as snapshot entities but for **every** head, including
//! `op = delete` tombstones (a snapshot omits deletes because it replaces whole datasets; a
//! reconciler needs the explicit tombstones).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post, put};
use axum::{Json, Router};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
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

/// Maximum number of dataset entries in one backup manifest summary.
pub const MAX_BACKUP_DATASETS: usize = 32;
/// Maximum `format_version` accepted for a backup manifest summary.
pub const MAX_BACKUP_FORMAT_VERSION: i64 = 100;
/// Maximum length of a backup label (characters, not bytes).
pub const MAX_BACKUP_LABEL_CHARS: usize = 200;
/// Upper bound of every backup count / byte value (2^62); keeps signed 64-bit aggregation safe.
pub const MAX_BACKUP_COUNT: i64 = 1 << 62;
/// Maximum number of backups returned by `GET /v1/data/backups` (newest first).
pub const MAX_BACKUP_LIST: i64 = 200;
/// Whole-request cap for the register body: the summary plus JSON envelope overhead. A maximal
/// 32-entry manifest is a few KiB, so 64 KiB is generous while still bounding per-request buffering.
const MAX_BACKUP_BODY_BYTES: usize = 64 * 1024;

/// `sha256:` digest of the empty string: the wire hash of a server-generated tombstone payload.
/// (`payload`/`payload_hash` stay opaque; this constant is only used for rows the server creates
/// itself — the client must treat an empty payload with `op = delete` as a tombstone.)
const EMPTY_PAYLOAD_HASH: &str =
    "sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

// ---------------------------------------------------------------------------
// Retention constants (see the module docs "Retention and pruning")
// ---------------------------------------------------------------------------

/// Change rows (`data_changes`) deleted per pruning statement. A bounded batch keeps the DELETE and
/// the `min_cursor` update short, so a maintenance round never holds long locks or hits the PG
/// statement timeout; the rest of the prefix is pruned by the next batch / next daily run.
pub const DATA_PRUNE_BATCH_ROWS: i64 = 10_000;
/// Maximum number of change-row batches pruned per account per round (10 × 10k = 100k rows). A
/// backlog beyond that is pruned over subsequent daily rounds; the account stream remains bounded
/// for any write rate below ~100k changes/day/account.
pub const DATA_PRUNE_MAX_BATCHES_PER_ACCOUNT: usize = 10;
/// Stored batch outcomes (`data_batches`) deleted per pruning statement (same rationale as
/// [`DATA_PRUNE_BATCH_ROWS`]).
pub const DATA_PRUNE_BATCH_OUTCOMES: i64 = 10_000;
/// Maximum number of batch-outcome batches pruned per account per round.
pub const DATA_PRUNE_MAX_BATCH_OUTCOME_BATCHES: usize = 10;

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
        .route("/v1/data/heads", get(heads))
        .route("/v1/data/entities/:dataset/:entity_id", delete(forget))
        .route(
            "/v1/data/key-record",
            get(get_key_record)
                .put(put_key_record)
                .layer(DefaultBodyLimit::max(MAX_KEY_RECORD_BODY_BYTES)),
        )
        .route("/v1/data/backups", get(list_backups))
        .route(
            "/v1/data/backups/:backup_id",
            put(put_backup)
                .delete(delete_backup)
                .layer(DefaultBodyLimit::max(MAX_BACKUP_BODY_BYTES))
                .layer(axum::middleware::from_fn(backup_body_guard)),
        )
}

/// Structured 413 for oversized request bodies (the `DefaultBodyLimit` fallback only emits plain text).
async fn body_limit_guard(
    req: axum::extract::Request,
    next: axum::middleware::Next,
    max: usize,
    reason: &'static str,
) -> Response {
    if let Some(len) = req
        .headers()
        .get(axum::http::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<usize>().ok())
    {
        if len > max {
            let e = LatticeError::too_large(format!("request body {len} bytes exceeds {max}"))
                .with_reason(reason)
                .with_detail("max_bytes", json!(max));
            return ApiErr(e).into_response();
        }
    }
    next.run(req).await
}

/// Structured 413 for an oversized push body (the `DefaultBodyLimit` fallback only emits plain text).
async fn push_body_guard(req: axum::extract::Request, next: axum::middleware::Next) -> Response {
    body_limit_guard(req, next, MAX_PUSH_BODY_BYTES, "push_body").await
}

/// Structured 413 for an oversized backup-register body.
async fn backup_body_guard(req: axum::extract::Request, next: axum::middleware::Next) -> Response {
    body_limit_guard(req, next, MAX_BACKUP_BODY_BYTES, "backup_body").await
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
        min_cursor: snapshot.min_cursor,
    })
    .into_response())
}

/// `GET /v1/data/heads?datasets=a,b` — every entity head, including delete tombstones.
///
/// Same `RemoteChange` item shape as the snapshot (and the pull stream), so an incremental
/// reconciler can compare `seq`/`payload_hash` per `(dataset, entity_id)`. Unlike the snapshot it
/// also returns `op = delete` heads: a reconciler needs the explicit tombstones (a snapshot conveys
/// deletes only implicitly, by replacing whole datasets and omitting them).
async fn heads(
    State(st): State<Arc<AppState>>,
    user: AuthUser,
    Query(q): Query<SnapshotQuery>,
) -> ApiResult<Response> {
    let datasets = parse_snapshot_datasets(q.datasets.as_deref())?;
    let heads = store_heads(&st.db, &user.user_id, datasets.as_deref())
        .await
        .map_err(DataError::into_api_err)?;
    Ok(Json(HeadsResponse { heads }).into_response())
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
async fn get_key_record(State(st): State<Arc<AppState>>, user: AuthUser) -> ApiResult<Response> {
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

/// `GET /v1/data/backups` — the account's backup catalog, newest `created_at` first (max 200).
///
/// Metadata only: dataset ids with entity counts and byte sizes. The server never sees or returns a
/// backup payload/hash; the client computed the summary from its local manifest.
async fn list_backups(State(st): State<Arc<AppState>>, user: AuthUser) -> ApiResult<Response> {
    let items = store_list_backups(&st.db, &user.user_id)
        .await
        .map_err(DataError::into_api_err)?;
    Ok(Json(BackupListResponse { items }).into_response())
}

/// `PUT /v1/data/backups/{backup_id}` — register/replace one metadata-only backup summary.
///
/// Idempotent: the row is keyed by `(account, backup_id)`, so registering the same backup again
/// replaces it (`registered_at` is refreshed) instead of creating a duplicate. `204` on success.
/// Validation runs before any database work so a malformed summary never reaches storage.
async fn put_backup(
    State(st): State<Arc<AppState>>,
    user: AuthUser,
    Path(backup_id): Path<String>,
    Json(req): Json<PutBackupRequest>,
) -> ApiResult<Response> {
    let backup = validate_backup(&backup_id, &req)?;
    store_put_backup(&st.db, &user.user_id, &backup)
        .await
        .map_err(DataError::into_api_err)?;
    Ok(StatusCode::NO_CONTENT.into_response())
}

/// `DELETE /v1/data/backups/{backup_id}` — remove one catalog entry.
///
/// `204` when deleted, `404` when the account has no such backup (the client treats 404 as success).
/// The delete is account-scoped: another account's `backup_id` is unknown here and therefore `404`.
async fn delete_backup(
    State(st): State<Arc<AppState>>,
    user: AuthUser,
    Path(backup_id): Path<String>,
) -> ApiResult<Response> {
    if !is_uuid(&backup_id) {
        return Err(ApiErr(invalid_field("backup_id", "must be a UUID")));
    }
    let deleted = store_delete_backup(&st.db, &user.user_id, &backup_id)
        .await
        .map_err(DataError::into_api_err)?;
    if deleted {
        Ok(StatusCode::NO_CONTENT.into_response())
    } else {
        Err(ApiErr(LatticeError::not_found("backup not found")))
    }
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
    /// Retention floor (oldest retained `seq`; `0` when nothing was ever pruned). Informational for
    /// the snapshot fallback (the client sets its cursor from `cursor`), served for contract symmetry
    /// with the pull page.
    min_cursor: i64,
}

/// `GET /v1/data/heads` body: flat list of every entity head (upserts **and** delete tombstones).
#[derive(Debug, Serialize)]
struct HeadsResponse {
    heads: Vec<RemoteChange>,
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

/// One dataset entry of a backup manifest summary (`{dataset, entities, bytes}`).
///
/// Counts/sizes only: the backup payload, file names and content hashes stay on the device.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct BackupDataset {
    pub(crate) dataset: String,
    pub(crate) entities: i64,
    pub(crate) bytes: i64,
}

/// `PUT /v1/data/backups/{backup_id}` body: the metadata-only manifest summary.
///
/// `created_at` is parsed as a string (not `DateTime`) so a malformed timestamp becomes the platform's
/// structured `400` body instead of axum's plain-text extractor rejection.
#[derive(Debug, Deserialize)]
struct PutBackupRequest {
    device_id: String,
    created_at: String,
    format_version: i64,
    label: Option<String>,
    entity_count: i64,
    total_bytes: i64,
    datasets: Vec<BackupDataset>,
}

/// One backup catalog row (`GET /v1/data/backups` item; also the admin-plane base shape).
#[derive(Debug, Clone, Serialize)]
pub(crate) struct BackupItem {
    pub(crate) backup_id: String,
    pub(crate) device_id: String,
    pub(crate) created_at: DateTime<Utc>,
    pub(crate) registered_at: DateTime<Utc>,
    pub(crate) format_version: i32,
    pub(crate) label: Option<String>,
    pub(crate) entity_count: i64,
    pub(crate) total_bytes: i64,
    pub(crate) datasets: Vec<BackupDataset>,
}

/// `GET /v1/data/backups` body (`{ "items": [...] }`, newest `created_at` first).
#[derive(Debug, Serialize)]
struct BackupListResponse {
    items: Vec<BackupItem>,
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

/// Validated backup-register payload (shape/limits checked, `created_at` normalized to UTC).
#[derive(Debug)]
struct ValidBackup {
    backup_id: String,
    device_id: String,
    created_at: DateTime<Utc>,
    format_version: i32,
    label: Option<String>,
    entity_count: i64,
    total_bytes: i64,
    datasets: Vec<BackupDataset>,
}

/// Shape/limit validation of a backup manifest summary.
///
/// The summary is metadata only, but it still must be a real manifest: a UUID backup id, 1..=32
/// entries from the 13 registered datasets, non-negative counts/sizes bounded by 2^62, a
/// `format_version` in 1..=100, an optional label of at most 200 characters, and a `created_at` no
/// more than one day in the future. Counts/totals are stored exactly as the client computed them.
fn validate_backup(backup_id: &str, req: &PutBackupRequest) -> Result<ValidBackup, LatticeError> {
    if !is_uuid(backup_id) {
        return Err(invalid_field("backup_id", "must be a UUID"));
    }
    if req.device_id.is_empty() || req.device_id.len() > MAX_DEVICE_ID_BYTES {
        return Err(invalid_field(
            "device_id",
            "must be a non-empty string of at most 128 bytes",
        ));
    }
    let created_at = DateTime::parse_from_rfc3339(req.created_at.trim())
        .map_err(|_| invalid_field("created_at", "must be an RFC3339 timestamp"))?
        .with_timezone(&Utc);
    if created_at > Utc::now() + ChronoDuration::days(1) {
        return Err(invalid_field(
            "created_at",
            "must not be more than 1 day in the future",
        ));
    }
    if !(1..=MAX_BACKUP_FORMAT_VERSION).contains(&req.format_version) {
        return Err(invalid_field("format_version", "must be in 1..=100"));
    }
    if let Some(label) = &req.label {
        if label.chars().count() > MAX_BACKUP_LABEL_CHARS {
            return Err(invalid_field("label", "must be at most 200 characters"));
        }
    }
    if !(0..=MAX_BACKUP_COUNT).contains(&req.entity_count) {
        return Err(invalid_field("entity_count", "must be in 0..=2^62"));
    }
    if !(0..=MAX_BACKUP_COUNT).contains(&req.total_bytes) {
        return Err(invalid_field("total_bytes", "must be in 0..=2^62"));
    }
    if req.datasets.is_empty() || req.datasets.len() > MAX_BACKUP_DATASETS {
        return Err(LatticeError::protocol(format!(
            "invalid datasets: {} entries is not within 1..={MAX_BACKUP_DATASETS}",
            req.datasets.len()
        ))
        .with_reason("datasets")
        .with_detail("max_datasets", json!(MAX_BACKUP_DATASETS)));
    }
    for entry in &req.datasets {
        if !is_known_dataset(&entry.dataset) {
            return Err(unknown_dataset(&entry.dataset));
        }
        if !(0..=MAX_BACKUP_COUNT).contains(&entry.entities) {
            return Err(invalid_field("datasets[].entities", "must be in 0..=2^62"));
        }
        if !(0..=MAX_BACKUP_COUNT).contains(&entry.bytes) {
            return Err(invalid_field("datasets[].bytes", "must be in 0..=2^62"));
        }
    }
    Ok(ValidBackup {
        backup_id: backup_id.to_string(),
        device_id: req.device_id.clone(),
        created_at,
        format_version: req.format_version as i32,
        label: req.label.clone(),
        entity_count: req.entity_count,
        total_bytes: req.total_bytes,
        datasets: req.datasets.clone(),
    })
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
///
/// Visible to the admin data module, which reuses [`BackupItem::from_row`] for its read models.
#[derive(Debug)]
pub(crate) enum DataError {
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
    pub(crate) fn into_api_err(self) -> ApiErr {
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
    min_cursor: i64,
}

/// Retention budget for one [`prune_account`] round: bounded DELETE statements (see
/// [`DATA_PRUNE_BATCH_ROWS`] and the other retention constants). Tests use a tiny budget to prove
/// the per-round bound; the jobs use [`PruneBudget::default`].
#[derive(Debug, Clone, Copy)]
struct PruneBudget {
    /// Maximum `data_changes` rows deleted per DELETE statement.
    change_batch_rows: i64,
    /// Maximum number of change batches per account per round.
    change_batches: usize,
    /// Maximum `data_batches` rows deleted per DELETE statement.
    outcome_batch_rows: i64,
    /// Maximum number of batch-outcome batches per account per round.
    outcome_batches: usize,
}

impl Default for PruneBudget {
    fn default() -> Self {
        PruneBudget {
            change_batch_rows: DATA_PRUNE_BATCH_ROWS,
            change_batches: DATA_PRUNE_MAX_BATCHES_PER_ACCOUNT,
            outcome_batch_rows: DATA_PRUNE_BATCH_OUTCOMES,
            outcome_batches: DATA_PRUNE_MAX_BATCH_OUTCOME_BATCHES,
        }
    }
}

/// What one retention pruning round did (logged by the job; also the test assertion surface).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PruneSummary {
    /// Accounts whose sequence row was inspected.
    pub accounts_scanned: u64,
    /// Accounts where at least one change row or stored batch outcome was deleted.
    pub accounts_pruned: u64,
    /// `data_changes` rows deleted.
    pub changes_deleted: u64,
    /// `data_batches` rows deleted.
    pub batches_deleted: u64,
    /// Accounts whose `min_cursor` floor advanced.
    pub min_cursors_advanced: u64,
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

/// Account sequence state: `(next_seq, min_cursor)`, `(0, 0)` for an account with no sequence row.
async fn load_account_cursor(conn: &mut PgConnection, account: &str) -> DbResult<(i64, i64)> {
    let row: Option<(i64, i64)> =
        sqlx::query_as("select next_seq, min_cursor from data_account_seq where account_id = $1")
            .bind(account)
            .fetch_optional(&mut *conn)
            .await?;
    Ok(row.unwrap_or((0, 0)))
}

/// Effective retention floor of an account: the oldest `seq` a client may still pull incrementally.
///
/// It is the larger of the stored `min_cursor` (written by pruning) and the oldest row that actually
/// exists. The stored value alone could lag behind reality if rows disappeared by another path;
/// taking the oldest present row keeps the fallback signal sound. `0` when the account has no
/// changes at all.
async fn effective_min_cursor(conn: &mut PgConnection, account: &str) -> DbResult<i64> {
    let (next_seq, stored_min) = load_account_cursor(conn, account).await?;
    if next_seq == 0 {
        return Ok(0);
    }
    let oldest: Option<i64> =
        sqlx::query_scalar("select min(seq) from data_changes where account_id = $1")
            .bind(account)
            .fetch_one(&mut *conn)
            .await?;
    Ok(stored_min.max(oldest.unwrap_or(stored_min)))
}

/// One page of the dense per-account change stream.
///
/// When the client's cursor is behind the retention floor (`cursor + 1 < min_cursor`) the page is
/// intentionally empty and only carries the floor: the client detects `min_cursor > cursor + 1` and
/// rebuilds from `/v1/data/snapshot` (returning rows would start after a hole and violate the
/// client's contiguity check). Clients at or above the floor get the normal contiguous page.
async fn store_pull(db: &PgPool, account: &str, cursor: i64, limit: i64) -> DbResult<PullPage> {
    // The floor and the page must come from one point in time: a prune that commits between two
    // separate reads could otherwise delete rows below the page start while the floor still reads
    // old, leaking a page with a hole to a client that expects it to be contiguous.
    let mut tx = db.begin().await.map_err(DataError::Db)?;
    sqlx::query("set transaction isolation level repeatable read")
        .execute(&mut *tx)
        .await?;
    let min_cursor = effective_min_cursor(&mut *tx, account).await?;
    if min_cursor > 0 && cursor + 1 < min_cursor {
        tx.commit().await.map_err(DataError::Db)?;
        return Ok(PullPage {
            changes: Vec::new(),
            cursor,
            has_more: false,
            min_cursor,
        });
    }

    let rows = sqlx::query(
        "select seq, dataset, entity_id, op, hlc, payload, payload_hash \
         from data_changes where account_id = $1 and seq > $2 \
         order by seq asc limit $3",
    )
    .bind(account)
    .bind(cursor)
    .bind(limit + 1) // one extra row answers `has_more` without a second count query
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await.map_err(DataError::Db)?;

    let mut changes: Vec<RemoteChange> = Vec::with_capacity(rows.len().min(limit as usize));
    for row in &rows {
        changes.push(remote_change_from_row(row)?);
    }
    let has_more = changes.len() as i64 > limit;
    if has_more {
        changes.truncate(limit as usize);
    }
    let page_cursor = changes.last().map(|change| change.seq).unwrap_or(cursor);
    Ok(PullPage {
        changes,
        cursor: page_cursor,
        has_more,
        min_cursor,
    })
}

/// Current live heads, optionally restricted to `datasets`; deleted and forgotten entities are
/// omitted because a snapshot has no history to convey the deletion.
///
/// The entity rows and the cursor/floor are read in one repeatable-read transaction so the
/// snapshot is internally consistent: after a retention fallback the client sets its cursor to
/// `cursor`, and a change committed between the two reads would otherwise be skipped (applied
/// before it was read). `min_cursor` is served for contract symmetry; the client uses `cursor`.
async fn store_snapshot(
    db: &PgPool,
    account: &str,
    datasets: Option<&[String]>,
) -> DbResult<SnapshotPage> {
    let mut tx = db.begin().await.map_err(DataError::Db)?;
    // The snapshot must be a point-in-time view: repeatable read pins both SELECTs to one snapshot.
    sqlx::query("set transaction isolation level repeatable read")
        .execute(&mut *tx)
        .await?;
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
            .fetch_all(&mut *tx)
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
            .fetch_all(&mut *tx)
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
    let (cursor, _) = load_account_cursor(&mut *tx, account).await?;
    let min_cursor = effective_min_cursor(&mut *tx, account).await?;
    tx.commit().await.map_err(DataError::Db)?;
    Ok(SnapshotPage {
        entities,
        cursor,
        min_cursor,
    })
}

/// Every entity head, optionally restricted to `datasets`; unlike the snapshot this includes
/// `op = delete` tombstones (forgotten entities' heads are tombstones too), which is what an
/// incremental reconciler needs to converge without replacing whole datasets.
async fn store_heads(
    db: &PgPool,
    account: &str,
    datasets: Option<&[String]>,
) -> DbResult<Vec<RemoteChange>> {
    let rows = match datasets {
        Some(datasets) => {
            sqlx::query(
                "select h.dataset, h.entity_id, h.seq, h.op, h.hlc, h.payload, h.payload_hash \
                 from data_entity_heads h \
                 where h.account_id = $1 and h.dataset = any($2::text[]) \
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
                 where h.account_id = $1 \
                 order by h.dataset, h.entity_id",
            )
            .bind(account)
            .fetch_all(db)
            .await?
        }
    };
    rows.iter().map(remote_change_from_row).collect()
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

/// What one account's pruning round did.
#[derive(Debug, Clone, Copy, Default)]
struct PruneAccountOutcome {
    pub changes_deleted: u64,
    pub batches_deleted: u64,
    pub min_cursor_advanced: bool,
}

/// Last `seq` that may be deleted from one account's dense stream.
///
/// `max_seq` is the newest row present and `first_recent` is the smallest `seq` whose `created_at`
/// is inside the retention window (`None` = every row is old). The result is the last `seq` of the
/// prunable prefix; the newest row is always kept (`<= max_seq - 1`), which guarantees
/// `min_cursor = floor + 1 <= next_seq` and gives clients at `cursor = floor` a contiguous next
/// page instead of an empty one.
fn prune_floor(max_seq: i64, first_recent: Option<i64>) -> i64 {
    debug_assert!(max_seq >= 1);
    let keep_newest = max_seq - 1;
    match first_recent {
        Some(first) => (first - 1).clamp(0, keep_newest),
        None => keep_newest,
    }
}

/// Prune one account in bounded batches: a contiguous prefix of the change stream plus expired
/// stored batch outcomes. Never fails the caller: the returned `Result` only surfaces a database
/// error for this account, which [`prune_history_once`] logs and skips.
async fn prune_account(
    db: &PgPool,
    account: &str,
    cutoff: DateTime<Utc>,
    budget: PruneBudget,
) -> DbResult<PruneAccountOutcome> {
    let mut outcome = PruneAccountOutcome::default();

    // 1) Change history: delete the contiguous prefix that is entirely older than the window.
    //    `first_recent` is the first row still inside the window; everything before it may go.
    let (max_seq, first_recent): (Option<i64>, Option<i64>) = sqlx::query_as(
        "select max(seq), min(seq) filter (where created_at >= $2) \
         from data_changes where account_id = $1",
    )
    .bind(account)
    .bind(cutoff)
    .fetch_one(db)
    .await?;
    if let Some(max_seq) = max_seq {
        let (_, stored_min) = {
            let mut conn = db.acquire().await.map_err(DataError::Db)?;
            load_account_cursor(&mut conn, account).await?
        };
        // `min_cursor = floor + 1`; the previously pruned-through seq is `stored_min - 1`
        // (`0` when nothing has ever been pruned).
        let mut current_floor = stored_min.saturating_sub(1);
        let floor = prune_floor(max_seq, first_recent);
        for _ in 0..budget.change_batches {
            if floor <= current_floor {
                break;
            }
            // One bounded DELETE plus the floor update in one transaction: the floor only ever
            // describes rows that are already gone, so a crash cannot make a client skip changes.
            let mut tx = db.begin().await.map_err(DataError::Db)?;
            // Same lock order as push/forget (account row first, then change rows): a prune that
            // deleted rows first could deadlock with a concurrent forget, which locks the account
            // row and then rewrites that entity's history rows.
            sqlx::query("select 1 from data_account_seq where account_id = $1 for update")
                .bind(account)
                .execute(&mut *tx)
                .await?;
            let deleted: Vec<i64> = sqlx::query_scalar(
                "delete from data_changes \
                 where account_id = $1 and seq in ( \
                   select seq from data_changes \
                   where account_id = $1 and seq <= $2 order by seq limit $3) \
                 returning seq",
            )
            .bind(account)
            .bind(floor)
            .bind(budget.change_batch_rows)
            .fetch_all(&mut *tx)
            .await?;
            if deleted.is_empty() {
                tx.rollback().await.map_err(DataError::Db)?;
                break;
            }
            let through = deleted.iter().copied().max().unwrap_or(current_floor);
            // `through <= max_seq - 1 <= next_seq - 1`, so the floor never passes the sequence.
            sqlx::query(
                "update data_account_seq set min_cursor = greatest(min_cursor, $2) \
                 where account_id = $1",
            )
            .bind(account)
            .bind(through + 1)
            .execute(&mut *tx)
            .await?;
            tx.commit().await.map_err(DataError::Db)?;
            outcome.changes_deleted += deleted.len() as u64;
            outcome.min_cursor_advanced = true;
            current_floor = through;
        }
    }

    // 2) Stored batch outcomes: a replayed `device_seq` this old is answered with the contract
    //    `409 device_sequence_gap` (the client must reset that device's sequence).
    for _ in 0..budget.outcome_batches {
        let deleted = sqlx::query(
            "delete from data_batches where ctid in ( \
               select ctid from data_batches \
               where account_id = $1 and created_at < $2 limit $3)",
        )
        .bind(account)
        .bind(cutoff)
        .bind(budget.outcome_batch_rows)
        .execute(db)
        .await?
        .rows_affected();
        outcome.batches_deleted += deleted;
        if deleted < budget.outcome_batch_rows as u64 {
            break;
        }
    }
    Ok(outcome)
}

/// One retention round over every account: called by the daily `data-prune` maintenance job (and
/// once shortly after startup). Deletion is idempotent and bounded per account, so a round that is
/// interrupted or hits the batch budget simply continues on the next run.
///
/// `retention_days <= 0` disables pruning (returns an empty summary immediately). Per-account
/// failures are logged and skipped so one broken account can never fail the round or the process.
pub(crate) async fn prune_history_once(db: &PgPool, retention_days: i64) -> DbResult<PruneSummary> {
    let mut summary = PruneSummary::default();
    if retention_days <= 0 {
        return Ok(summary);
    }
    // `chrono::Duration::days` panics on overflow; retention values are days and a saturated
    // i64::MAX would only mean "never prune anything", so clamp to ~1000 years first.
    let days = retention_days.min(365_000);
    let cutoff = Utc::now() - ChronoDuration::days(days);
    let accounts: Vec<String> = sqlx::query_scalar(
        "select account_id from data_account_seq where next_seq > 0 \
         union \
         select distinct account_id from data_batches where created_at < $1 \
         order by account_id",
    )
    .bind(cutoff)
    .fetch_all(db)
    .await?;
    for account in &accounts {
        summary.accounts_scanned += 1;
        match prune_account(db, account, cutoff, PruneBudget::default()).await {
            Ok(outcome) => {
                if outcome.changes_deleted > 0 || outcome.batches_deleted > 0 {
                    summary.accounts_pruned += 1;
                }
                summary.changes_deleted += outcome.changes_deleted;
                summary.batches_deleted += outcome.batches_deleted;
                if outcome.min_cursor_advanced {
                    summary.min_cursors_advanced += 1;
                }
            }
            Err(error) => {
                // Retention is a side channel: never fail the maintenance round for one account.
                tracing::warn!(account, error = ?error, "data retention: account prune failed; continuing");
            }
        }
    }
    Ok(summary)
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

/// Upsert one backup catalog entry.
///
/// The primary key is `(account_id, backup_id)`, so registering the same backup again replaces the
/// summary (and refreshes `registered_at`) instead of creating a duplicate row. `backup_id` is bound
/// as text and cast to `uuid`: the crate does not enable sqlx's `uuid` feature, and the wire id is
/// already validated as a UUID shape by [`validate_backup`].
async fn store_put_backup(db: &PgPool, account: &str, backup: &ValidBackup) -> DbResult<()> {
    let datasets = serde_json::to_value(&backup.datasets)
        .map_err(|error| DataError::Corrupt(format!("backup datasets: {error}")))?;
    sqlx::query(
        "insert into data_backups \
           (account_id, backup_id, device_id, created_at, format_version, label, \
            entity_count, total_bytes, datasets) \
         values ($1, $2::text::uuid, $3, $4, $5, $6, $7, $8, $9) \
         on conflict (account_id, backup_id) do update set \
           device_id = excluded.device_id, created_at = excluded.created_at, \
           format_version = excluded.format_version, label = excluded.label, \
           entity_count = excluded.entity_count, total_bytes = excluded.total_bytes, \
           datasets = excluded.datasets, registered_at = now()",
    )
    .bind(account)
    .bind(&backup.backup_id)
    .bind(&backup.device_id)
    .bind(backup.created_at)
    .bind(backup.format_version)
    .bind(backup.label.as_deref())
    .bind(backup.entity_count)
    .bind(backup.total_bytes)
    .bind(datasets)
    .execute(db)
    .await?;
    Ok(())
}

/// The account's backup catalog, newest `created_at` first (at most [`MAX_BACKUP_LIST`] rows).
///
/// `backup_id` is selected as text because sqlx's `uuid` feature is not enabled; the tie-break keeps
/// the order deterministic for equal timestamps.
async fn store_list_backups(db: &PgPool, account: &str) -> DbResult<Vec<BackupItem>> {
    let rows = sqlx::query(
        "select backup_id::text as backup_id, device_id, created_at, registered_at, \
                format_version, label, entity_count, total_bytes, datasets \
         from data_backups where account_id = $1 \
         order by created_at desc, backup_id asc \
         limit $2",
    )
    .bind(account)
    .bind(MAX_BACKUP_LIST)
    .fetch_all(db)
    .await?;
    rows.iter().map(BackupItem::from_row).collect()
}

/// Delete one account-scoped catalog entry; `false` when the account has no such backup.
async fn store_delete_backup(db: &PgPool, account: &str, backup_id: &str) -> DbResult<bool> {
    let result = sqlx::query(
        "delete from data_backups where account_id = $1 and backup_id = $2::text::uuid",
    )
    .bind(account)
    .bind(backup_id)
    .execute(db)
    .await?;
    Ok(result.rows_affected() > 0)
}

impl BackupItem {
    /// Decode one row selected with the backup catalog columns
    /// (`backup_id::text`, `device_id`, `created_at`, `registered_at`, `format_version`, `label`,
    /// `entity_count`, `total_bytes`, `datasets`).
    ///
    /// Shared with the admin data plane: a decode failure is storage corruption (`500`), never a
    /// client error, because the API validated the JSON before writing it.
    pub(crate) fn from_row(row: &sqlx::postgres::PgRow) -> DbResult<Self> {
        let datasets_json: serde_json::Value = row.try_get("datasets")?;
        let datasets = serde_json::from_value(datasets_json)
            .map_err(|error| DataError::Corrupt(format!("backup datasets: {error}")))?;
        Ok(BackupItem {
            backup_id: row.try_get("backup_id")?,
            device_id: row.try_get("device_id")?,
            created_at: row.try_get("created_at")?,
            registered_at: row.try_get("registered_at")?,
            format_version: row.try_get("format_version")?,
            label: row.try_get("label")?,
            entity_count: row.try_get("entity_count")?,
            total_bytes: row.try_get("total_bytes")?,
            datasets,
        })
    }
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
        assert_eq!(validate_key_record("").unwrap_err().http_status(), 400);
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

    // -- backup catalog: wire + validation ------------------------------------------------------

    fn sample_backup() -> PutBackupRequest {
        PutBackupRequest {
            device_id: "dev-1".into(),
            created_at: "2025-01-01T00:00:00Z".into(),
            format_version: 1,
            label: Some("before upgrade".into()),
            entity_count: 12,
            total_bytes: 4096,
            datasets: vec![
                BackupDataset {
                    dataset: "notes.documents".into(),
                    entities: 9,
                    bytes: 3000,
                },
                BackupDataset {
                    dataset: "settings.app".into(),
                    entities: 3,
                    bytes: 1096,
                },
            ],
        }
    }

    #[test]
    fn backup_request_deserialises_the_wire_contract() {
        // Exactly the documented request body (client contract). `created_at` is parsed by the
        // validator, not by serde, so this also covers the wire shape independently of the clock.
        let wire = json!({
            "device_id": "dev-...",
            "created_at": "2026-12-03T09:00:00Z",
            "format_version": 1,
            "label": "before upgrade",
            "entity_count": 12,
            "total_bytes": 4096,
            "datasets": [ { "dataset": "notes.documents", "entities": 9, "bytes": 3000 } ]
        });
        let req: PutBackupRequest =
            serde_json::from_value(wire).expect("backup register body must deserialize");
        assert_eq!(req.device_id, "dev-...");
        assert_eq!(req.created_at, "2026-12-03T09:00:00Z");
        assert_eq!(req.format_version, 1);
        assert_eq!(req.label.as_deref(), Some("before upgrade"));
        assert_eq!((req.entity_count, req.total_bytes), (12, 4096));
        assert_eq!(req.datasets.len(), 1);
        assert_eq!(req.datasets[0].dataset, "notes.documents");
        assert_eq!(req.datasets[0].entities, 9);
        assert_eq!(req.datasets[0].bytes, 3000);
        // Unknown fields are tolerated (forward compatibility for additive client fields).
        let with_extra = json!({
            "device_id": "dev-1", "created_at": "2026-12-03T09:00:00Z", "format_version": 1,
            "label": null, "entity_count": 1, "total_bytes": 1,
            "datasets": [ { "dataset": "notes.documents", "entities": 1, "bytes": 1 } ],
            "future_field": true
        });
        assert!(serde_json::from_value::<PutBackupRequest>(with_extra).is_ok());
    }

    #[test]
    fn backup_validation_accepts_a_valid_summary_and_normalizes_time() {
        let valid = validate_backup(&uid(1), &sample_backup()).expect("valid summary");
        assert_eq!(valid.backup_id, uid(1));
        assert_eq!(valid.format_version, 1);
        assert_eq!(valid.created_at.to_rfc3339(), "2025-01-01T00:00:00+00:00");
        // Offset timestamps are accepted and normalized to UTC.
        let mut offset = sample_backup();
        offset.created_at = "2025-01-01T08:00:00+08:00".into();
        assert_eq!(
            validate_backup(&uid(2), &offset)
                .expect("offset timestamp")
                .created_at
                .to_rfc3339(),
            "2025-01-01T00:00:00+00:00"
        );
        // Exactly the caps are accepted.
        let mut capped = sample_backup();
        capped.label = Some("é".repeat(MAX_BACKUP_LABEL_CHARS));
        capped.entity_count = MAX_BACKUP_COUNT;
        capped.total_bytes = MAX_BACKUP_COUNT;
        capped.datasets = (0..MAX_BACKUP_DATASETS)
            .map(|index| BackupDataset {
                dataset: DATASETS[index % DATASETS.len()].to_string(),
                entities: MAX_BACKUP_COUNT,
                bytes: MAX_BACKUP_COUNT,
            })
            .collect();
        assert!(validate_backup(&uid(3), &capped).is_ok());
        // A missing label is valid, and a timestamp less than a day ahead is still accepted.
        let mut optional = sample_backup();
        optional.label = None;
        optional.created_at = (Utc::now() + ChronoDuration::hours(23)).to_rfc3339();
        assert!(validate_backup(&uid(4), &optional).is_ok());
    }

    #[test]
    fn backup_validation_rejects_contract_violations() {
        let cases: Vec<(&str, Box<dyn Fn(&mut PutBackupRequest)>, &str)> = vec![
            (
                "empty datasets",
                Box::new(|req| req.datasets.clear()),
                "reason=datasets",
            ),
            (
                "too many datasets",
                Box::new(|req| {
                    req.datasets = (0..=MAX_BACKUP_DATASETS)
                        .map(|_| BackupDataset {
                            dataset: "notes.documents".into(),
                            entities: 1,
                            bytes: 1,
                        })
                        .collect()
                }),
                "reason=datasets",
            ),
            (
                "unknown dataset",
                Box::new(|req| req.datasets[0].dataset = "notes.graph".into()),
                "reason=dataset",
            ),
            (
                "future created_at",
                Box::new(|req| {
                    req.created_at = (Utc::now() + ChronoDuration::days(2)).to_rfc3339()
                }),
                "reason=validation",
            ),
            (
                "malformed created_at",
                Box::new(|req| req.created_at = "yesterday".into()),
                "reason=validation",
            ),
            (
                "oversized label",
                Box::new(|req| req.label = Some("x".repeat(MAX_BACKUP_LABEL_CHARS + 1))),
                "reason=validation",
            ),
            (
                "format_version too low",
                Box::new(|req| req.format_version = 0),
                "reason=validation",
            ),
            (
                "format_version too high",
                Box::new(|req| req.format_version = MAX_BACKUP_FORMAT_VERSION + 1),
                "reason=validation",
            ),
            (
                "negative entity_count",
                Box::new(|req| req.entity_count = -1),
                "reason=validation",
            ),
            (
                "entity_count above 2^62",
                Box::new(|req| req.entity_count = MAX_BACKUP_COUNT + 1),
                "reason=validation",
            ),
            (
                "total_bytes above 2^62",
                Box::new(|req| req.total_bytes = MAX_BACKUP_COUNT + 1),
                "reason=validation",
            ),
            (
                "dataset entities above 2^62",
                Box::new(|req| req.datasets[0].entities = MAX_BACKUP_COUNT + 1),
                "reason=validation",
            ),
            (
                "dataset bytes above 2^62",
                Box::new(|req| req.datasets[0].bytes = MAX_BACKUP_COUNT + 1),
                "reason=validation",
            ),
            (
                "empty device_id",
                Box::new(|req| req.device_id.clear()),
                "reason=validation",
            ),
            (
                "oversized device_id",
                Box::new(|req| req.device_id = "d".repeat(MAX_DEVICE_ID_BYTES + 1)),
                "reason=validation",
            ),
        ];
        for (name, mutate, expected_reason) in cases {
            let mut req = sample_backup();
            mutate(&mut req);
            let error = validate_backup(&uid(10), &req)
                .err()
                .unwrap_or_else(|| panic!("{name} must be rejected"));
            assert_eq!(error.http_status(), 400, "{name}");
            assert_eq!(
                error
                    .details
                    .as_ref()
                    .and_then(|details| details.get("reason"))
                    .and_then(|value| value.as_str()),
                Some(expected_reason.trim_start_matches("reason=")),
                "{name}"
            );
        }
        // The path id itself must be a UUID.
        assert_eq!(
            validate_backup("not-a-uuid", &sample_backup())
                .unwrap_err()
                .http_status(),
            400
        );
    }

    #[test]
    fn backup_label_limit_is_characters_not_bytes() {
        // 200 multibyte characters are within the contract even though they exceed 200 bytes.
        let mut req = sample_backup();
        req.label = Some("é".repeat(MAX_BACKUP_LABEL_CHARS));
        assert!(validate_backup(&uid(1), &req).is_ok());
        req.label = Some("é".repeat(MAX_BACKUP_LABEL_CHARS + 1));
        assert_eq!(
            validate_backup(&uid(1), &req).unwrap_err().http_status(),
            400
        );
    }

    #[test]
    fn backup_list_item_serialises_snake_case_contract() {
        let item = BackupItem {
            backup_id: uid(1),
            device_id: "dev-1".into(),
            created_at: DateTime::parse_from_rfc3339("2026-12-03T09:00:00Z")
                .unwrap()
                .with_timezone(&Utc),
            registered_at: DateTime::parse_from_rfc3339("2026-12-03T10:00:00Z")
                .unwrap()
                .with_timezone(&Utc),
            format_version: 1,
            label: Some("before upgrade".into()),
            entity_count: 12,
            total_bytes: 4096,
            datasets: vec![BackupDataset {
                dataset: "notes.documents".into(),
                entities: 9,
                bytes: 3000,
            }],
        };
        let value = serde_json::to_value(&item).expect("serialize backup item");
        assert_eq!(value["backup_id"], uid(1));
        assert_eq!(value["device_id"], "dev-1");
        assert_eq!(value["created_at"], "2026-12-03T09:00:00Z");
        assert_eq!(value["registered_at"], "2026-12-03T10:00:00Z");
        assert_eq!(value["format_version"], 1);
        assert_eq!(value["label"], "before upgrade");
        assert_eq!(value["entity_count"], 12);
        assert_eq!(value["total_bytes"], 4096);
        assert_eq!(
            value["datasets"],
            json!([{ "dataset": "notes.documents", "entities": 9, "bytes": 3000 }])
        );
        // A missing label stays an explicit null (the console renders "no label").
        let mut unlabeled = item;
        unlabeled.label = None;
        assert!(serde_json::to_value(&unlabeled).unwrap()["label"].is_null());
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

    // ---- retention floor computation (no database) ----

    #[test]
    fn prune_floor_keeps_recent_rows_and_the_newest_row() {
        // Nothing recent: every row is old, so the whole prefix except the newest row may go.
        assert_eq!(prune_floor(10, None), 9);
        assert_eq!(prune_floor(1, None), 0, "the newest (only) row is retained");
        // The first row inside the window bounds the prefix: `first_recent - 1`.
        assert_eq!(prune_floor(10, Some(6)), 5);
        assert_eq!(prune_floor(10, Some(10)), 9);
        assert_eq!(prune_floor(10, Some(2)), 1);
        // A window that already starts at the first change prunes nothing.
        assert_eq!(prune_floor(3, Some(1)), 0);
        // The newest row is never included even when it is the only recent row.
        assert_eq!(prune_floor(7, Some(7)), 6);
    }

    #[test]
    fn prune_floor_never_reaches_the_current_sequence() {
        // Invariant: `min_cursor = floor + 1 <= next_seq` (the newest row survives), so a client at
        // `cursor = floor` can still pull a contiguous next page.
        for max_seq in 1..=50i64 {
            for first_recent in [None, Some(1), Some(max_seq / 2 + 1), Some(max_seq)] {
                let floor = prune_floor(max_seq, first_recent);
                assert!(floor < max_seq, "max_seq={max_seq} first={first_recent:?}");
                assert!(floor >= 0);
                assert!(floor + 1 <= max_seq);
            }
        }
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

    /// Backdate every change row with `seq <= through` so it falls outside a 30-day window.
    async fn backdate_changes(pool: &PgPool, account: &str, through: i64, days: i64) {
        sqlx::query(
            "update data_changes set created_at = now() - make_interval(days => $3) \
             where account_id = $1 and seq <= $2",
        )
        .bind(account)
        .bind(through)
        .bind(days as i32)
        .execute(pool)
        .await
        .expect("backdate changes");
    }

    /// Backdate the stored outcome of one device batch (so retention considers it expired).
    async fn backdate_batch(
        pool: &PgPool,
        account: &str,
        device: &str,
        device_seq: i64,
        days: i64,
    ) {
        sqlx::query(
            "update data_batches set created_at = now() - make_interval(days => $4) \
             where account_id = $1 and device_id = $2 and device_seq = $3",
        )
        .bind(account)
        .bind(device)
        .bind(device_seq)
        .bind(days as i32)
        .execute(pool)
        .await
        .expect("backdate batch outcome");
    }

    async fn account_min_cursor(pool: &PgPool, account: &str) -> i64 {
        sqlx::query_scalar("select min_cursor from data_account_seq where account_id = $1")
            .bind(account)
            .fetch_one(pool)
            .await
            .expect("read min_cursor")
    }

    async fn account_next_seq(pool: &PgPool, account: &str) -> i64 {
        sqlx::query_scalar("select next_seq from data_account_seq where account_id = $1")
            .bind(account)
            .fetch_one(pool)
            .await
            .expect("read next_seq")
    }

    /// 30-day pruning cutoff used by the retention tests.
    fn retention_cutoff() -> DateTime<Utc> {
        Utc::now() - ChronoDuration::days(30)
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
        let rows: i64 =
            sqlx::query_scalar("select count(*) from data_key_records where account_id = $1")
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

    // -- backup catalog -------------------------------------------------------------------------

    /// One valid register payload for the direct store-layer tests.
    fn catalog_entry(
        backup_id: &str,
        created_at: DateTime<Utc>,
        label: Option<&str>,
        entity_count: i64,
        total_bytes: i64,
    ) -> ValidBackup {
        ValidBackup {
            backup_id: backup_id.into(),
            device_id: "device-a".into(),
            created_at,
            format_version: 1,
            label: label.map(str::to_string),
            entity_count,
            total_bytes,
            datasets: vec![BackupDataset {
                dataset: "notes.documents".into(),
                entities: entity_count,
                bytes: total_bytes,
            }],
        }
    }

    async fn count_backups(pool: &PgPool, account: &str) -> i64 {
        sqlx::query_scalar("select count(*) from data_backups where account_id = $1")
            .bind(account)
            .fetch_one(pool)
            .await
            .expect("count backups")
    }

    /// One structurally valid register body (the cases below mutate exactly one field).
    fn register_request() -> PutBackupRequest {
        PutBackupRequest {
            device_id: "device-a".into(),
            created_at: "2025-01-01T00:00:00Z".into(),
            format_version: 1,
            label: Some("label".into()),
            entity_count: 12,
            total_bytes: 4096,
            datasets: vec![BackupDataset {
                dataset: "notes.documents".into(),
                entities: 9,
                bytes: 3000,
            }],
        }
    }

    #[sqlx::test]
    #[ignore = "requires Postgres (set DATABASE_URL)"]
    async fn backup_validation_rejections_never_write_a_row(pool: PgPool) {
        let account = seed_account(&pool).await;
        let mut cases: Vec<(&str, PutBackupRequest)> = Vec::new();

        let mut unknown_dataset = register_request();
        unknown_dataset.datasets[0].dataset = "notes.graph".into();
        cases.push(("unknown dataset", unknown_dataset));

        let mut too_many = register_request();
        too_many.datasets = (0..=MAX_BACKUP_DATASETS)
            .map(|_| BackupDataset {
                dataset: "notes.documents".into(),
                entities: 1,
                bytes: 1,
            })
            .collect();
        cases.push(("too many datasets", too_many));

        let mut future = register_request();
        future.created_at = (Utc::now() + ChronoDuration::days(2)).to_rfc3339();
        cases.push(("future created_at", future));

        let mut oversized_label = register_request();
        oversized_label.label = Some("é".repeat(MAX_BACKUP_LABEL_CHARS + 1));
        cases.push(("oversized label", oversized_label));

        for (name, req) in cases {
            let error = validate_backup(&uid(7200), &req)
                .err()
                .unwrap_or_else(|| panic!("{name} must be rejected"));
            assert_eq!(error.http_status(), 400, "{name}");
            // Validation runs before any database work: nothing was written.
            assert_eq!(count_backups(&pool, &account).await, 0, "{name}");
        }

        // The same account can still register a valid summary afterwards.
        let valid = validate_backup(&uid(7200), &register_request()).expect("valid summary");
        store_put_backup(&pool, &account, &valid).await.unwrap();
        assert_eq!(count_backups(&pool, &account).await, 1);
    }

    #[sqlx::test]
    #[ignore = "requires Postgres (set DATABASE_URL)"]
    async fn backup_register_list_replace_and_delete_round_trip(pool: PgPool) {
        let account = seed_account(&pool).await;
        let now = Utc::now();

        // Register → list.
        let older = catalog_entry(
            &uid(7001),
            now - ChronoDuration::hours(2),
            Some("older"),
            12,
            4096,
        );
        store_put_backup(&pool, &account, &older).await.unwrap();
        assert_eq!(count_backups(&pool, &account).await, 1);
        let items = store_list_backups(&pool, &account).await.unwrap();
        assert_eq!(items.len(), 1);
        let item = &items[0];
        assert_eq!(item.backup_id, uid(7001));
        assert_eq!(item.device_id, "device-a");
        assert_eq!(item.format_version, 1);
        assert_eq!(item.label.as_deref(), Some("older"));
        assert_eq!((item.entity_count, item.total_bytes), (12, 4096));
        assert_eq!(item.datasets, older.datasets);
        assert!(item.registered_at >= item.created_at);

        // Registering the same backup id again replaces the row: still exactly one row.
        let replacement = catalog_entry(&uid(7001), now - ChronoDuration::hours(1), None, 7, 2048);
        store_put_backup(&pool, &account, &replacement)
            .await
            .unwrap();
        assert_eq!(count_backups(&pool, &account).await, 1);
        let items = store_list_backups(&pool, &account).await.unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].label, None);
        assert_eq!((items[0].entity_count, items[0].total_bytes), (7, 2048));
        assert_eq!(
            items[0].created_at.timestamp_millis(),
            replacement.created_at.timestamp_millis()
        );

        // Newest `created_at` first, regardless of registration order.
        let newest = catalog_entry(&uid(7002), now, Some("newest"), 1, 10);
        store_put_backup(&pool, &account, &newest).await.unwrap();
        let items = store_list_backups(&pool, &account).await.unwrap();
        assert_eq!(
            items
                .iter()
                .map(|item| item.backup_id.as_str())
                .collect::<Vec<_>>(),
            vec![uid(7002).as_str(), uid(7001).as_str()]
        );

        // Real wire sample for the client/console contract (visible with --nocapture).
        println!(
            "backup list: {}",
            serde_json::to_string_pretty(&BackupListResponse { items })
                .expect("serialize backup list")
        );

        // Delete: unknown → false (handler 404), known → true (handler 204), repeat → false.
        assert!(!store_delete_backup(&pool, &account, &uid(9999))
            .await
            .unwrap());
        assert!(store_delete_backup(&pool, &account, &uid(7002))
            .await
            .unwrap());
        assert_eq!(count_backups(&pool, &account).await, 1);
        assert!(!store_delete_backup(&pool, &account, &uid(7002))
            .await
            .unwrap());
    }

    #[sqlx::test]
    #[ignore = "requires Postgres (set DATABASE_URL)"]
    async fn backup_catalog_is_account_scoped(pool: PgPool) {
        let alice = seed_account(&pool).await;
        let bob = seed_account(&pool).await;
        store_put_backup(
            &pool,
            &alice,
            &catalog_entry(
                &uid(7101),
                Utc::now() - ChronoDuration::minutes(5),
                Some("alice"),
                2,
                20,
            ),
        )
        .await
        .unwrap();

        // Bob neither sees nor can delete Alice's backup (the handler maps both to 404).
        assert!(store_list_backups(&pool, &bob).await.unwrap().is_empty());
        assert!(!store_delete_backup(&pool, &bob, &uid(7101)).await.unwrap());
        assert_eq!(store_list_backups(&pool, &alice).await.unwrap().len(), 1);

        // The same backup id under another account is an independent row.
        store_put_backup(
            &pool,
            &bob,
            &catalog_entry(&uid(7101), Utc::now(), None, 1, 1),
        )
        .await
        .unwrap();
        assert_eq!(count_backups(&pool, &alice).await, 1);
        assert_eq!(count_backups(&pool, &bob).await, 1);
        assert_eq!(store_list_backups(&pool, &alice).await.unwrap().len(), 1);
        assert_eq!(store_list_backups(&pool, &bob).await.unwrap().len(), 1);

        // Deleting Alice's row (she still owns it) leaves Bob's row untouched.
        assert!(store_delete_backup(&pool, &alice, &uid(7101))
            .await
            .unwrap());
        assert!(store_list_backups(&pool, &alice).await.unwrap().is_empty());
        assert_eq!(store_list_backups(&pool, &bob).await.unwrap().len(), 1);

        // Purging the account cascades its catalog away.
        sqlx::query("delete from users where id = $1")
            .bind(&bob)
            .execute(&pool)
            .await
            .unwrap();
        assert_eq!(count_backups(&pool, &bob).await, 0);
    }

    // -- retention / pruning --------------------------------------------------------------------

    #[sqlx::test]
    #[ignore = "requires Postgres (set DATABASE_URL)"]
    async fn retention_prunes_only_the_old_prefix_and_keeps_heads_and_snapshot(pool: PgPool) {
        let account = seed_account(&pool).await;
        let old: Vec<PushChange> = (0..4)
            .map(|index| {
                change(
                    &uid(3000 + index),
                    "notes.documents",
                    &uid(4000 + index),
                    ChangeOp::Upsert,
                    0,
                    index as u32 + 1,
                )
            })
            .collect();
        store_push(&pool, &account, &push("device-a", 1, old))
            .await
            .unwrap();
        let recent: Vec<PushChange> = (0..3)
            .map(|index| {
                change(
                    &uid(3100 + index),
                    "notes.todos",
                    &uid(4100 + index),
                    ChangeOp::Upsert,
                    0,
                    index as u32 + 10,
                )
            })
            .collect();
        store_push(&pool, &account, &push("device-a", 2, recent))
            .await
            .unwrap();
        assert_eq!(count_changes(&pool, &account).await, 7);
        assert_eq!(account_min_cursor(&pool, &account).await, 0);

        // Everything through seq 4 is older than the window; seq 5..7 are recent.
        backdate_changes(&pool, &account, 4, 40).await;
        let summary = prune_history_once(&pool, 30).await.unwrap();
        assert_eq!(summary.changes_deleted, 4, "only the old prefix is pruned");
        assert_eq!(summary.batches_deleted, 0);
        assert_eq!(count_changes(&pool, &account).await, 3);
        assert_eq!(account_min_cursor(&pool, &account).await, 5);
        assert!(
            account_min_cursor(&pool, &account).await <= account_next_seq(&pool, &account).await
        );
        let seqs: Vec<i64> =
            sqlx::query_scalar("select seq from data_changes where account_id = $1 order by seq")
                .bind(&account)
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(seqs, vec![5, 6, 7], "the retained stream stays dense");

        // Heads are authoritative and untouched: all 7 entities still exist, including the 4 whose
        // only history row was just pruned.
        let head_count: i64 =
            sqlx::query_scalar("select count(*) from data_entity_heads where account_id = $1")
                .bind(&account)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(head_count, 7);
        let snapshot = store_snapshot(&pool, &account, None).await.unwrap();
        assert_eq!(snapshot.cursor, 7);
        assert_eq!(snapshot.min_cursor, 5);
        let snapshotted: usize = snapshot.entities.values().map(Vec::len).sum();
        assert_eq!(snapshotted, 7, "the snapshot stays complete");
        assert_eq!(snapshot.entities["notes.documents"].len(), 4);
        assert_eq!(snapshot.entities["notes.todos"].len(), 3);
    }

    #[sqlx::test]
    #[ignore = "requires Postgres (set DATABASE_URL)"]
    async fn retention_fallback_signal_and_contiguous_page_for_retained_clients(pool: PgPool) {
        let account = seed_account(&pool).await;
        let old: Vec<PushChange> = (0..5)
            .map(|index| {
                change(
                    &uid(3200 + index),
                    "notes.documents",
                    &uid(4200 + index),
                    ChangeOp::Upsert,
                    0,
                    index as u32 + 1,
                )
            })
            .collect();
        store_push(&pool, &account, &push("device-a", 1, old))
            .await
            .unwrap();
        let recent: Vec<PushChange> = (0..5)
            .map(|index| {
                change(
                    &uid(3300 + index),
                    "notes.todos",
                    &uid(4300 + index),
                    ChangeOp::Upsert,
                    0,
                    index as u32 + 10,
                )
            })
            .collect();
        store_push(&pool, &account, &push("device-a", 2, recent))
            .await
            .unwrap();
        backdate_changes(&pool, &account, 5, 40).await;
        prune_history_once(&pool, 30).await.unwrap();
        assert_eq!(account_min_cursor(&pool, &account).await, 6);

        // Below the floor: the exact client condition `min_cursor > cursor + 1` holds, the page is
        // empty, the cursor does not move, and no (non-contiguous) rows are leaked.
        for cursor in [0i64, 4] {
            let page = store_pull(&pool, &account, cursor, 100).await.unwrap();
            assert!(page.changes.is_empty());
            assert_eq!(page.cursor, cursor);
            assert!(!page.has_more);
            assert_eq!(page.min_cursor, 6);
            assert!(
                page.min_cursor > cursor + 1,
                "cursor={cursor} must trigger the snapshot fallback"
            );
        }

        // At the floor: a normal dense page starts at `floor + 1` and is not a fallback signal.
        let page = store_pull(&pool, &account, 5, 3).await.unwrap();
        assert_eq!(
            page.changes
                .iter()
                .map(|change| change.seq)
                .collect::<Vec<_>>(),
            vec![6, 7, 8]
        );
        assert_eq!(page.cursor, 8);
        assert!(page.has_more);
        assert_eq!(page.min_cursor, 6);
        assert!(
            page.min_cursor <= 5 + 1,
            "at or above the floor: no fallback"
        );

        let page = store_pull(&pool, &account, 8, 100).await.unwrap();
        let seqs: Vec<i64> = page.changes.iter().map(|change| change.seq).collect();
        assert_eq!(seqs, vec![9, 10]);
        // Contiguity: every retained page is `previous + 1`.
        let mut previous = 8;
        for seq in seqs {
            assert_eq!(seq, previous + 1);
            previous = seq;
        }

        // Fully caught up: empty page, cursor unchanged, still no fallback.
        let page = store_pull(&pool, &account, 10, 100).await.unwrap();
        assert!(page.changes.is_empty());
        assert_eq!(page.cursor, 10);
        assert_eq!(page.min_cursor, 6);
    }

    #[sqlx::test]
    #[ignore = "requires Postgres (set DATABASE_URL)"]
    async fn retention_is_idempotent_and_min_cursor_only_advances(pool: PgPool) {
        let account = seed_account(&pool).await;
        let old: Vec<PushChange> = (0..6)
            .map(|index| {
                change(
                    &uid(3400 + index),
                    "notes.documents",
                    &uid(4400 + index),
                    ChangeOp::Upsert,
                    0,
                    index as u32 + 1,
                )
            })
            .collect();
        store_push(&pool, &account, &push("device-a", 1, old))
            .await
            .unwrap();
        backdate_changes(&pool, &account, 6, 40).await;
        prune_history_once(&pool, 30).await.unwrap();
        // All rows are old, but the newest row is always retained.
        assert_eq!(count_changes(&pool, &account).await, 1);
        let first_min = account_min_cursor(&pool, &account).await;
        assert_eq!(first_min, 6);
        assert!(first_min <= account_next_seq(&pool, &account).await);

        // Repeated runs are no-ops (idempotent, never regress the floor).
        for _ in 0..3 {
            let summary = prune_history_once(&pool, 30).await.unwrap();
            assert_eq!(summary.changes_deleted, 0);
            assert_eq!(summary.batches_deleted, 0);
            assert_eq!(account_min_cursor(&pool, &account).await, first_min);
        }

        // New recent changes extend the stream; a later prune advances the floor monotonically.
        let more: Vec<PushChange> = (0..2)
            .map(|index| {
                change(
                    &uid(3500 + index),
                    "notes.todos",
                    &uid(4500 + index),
                    ChangeOp::Upsert,
                    0,
                    index as u32 + 20,
                )
            })
            .collect();
        store_push(&pool, &account, &push("device-a", 2, more))
            .await
            .unwrap();
        backdate_changes(&pool, &account, 7, 40).await;
        prune_history_once(&pool, 30).await.unwrap();
        let next_min = account_min_cursor(&pool, &account).await;
        assert!(next_min > first_min, "the floor only advances");
        assert_eq!(next_min, 8);
        assert!(next_min <= account_next_seq(&pool, &account).await);
        assert_eq!(count_changes(&pool, &account).await, 1);
    }

    #[sqlx::test]
    #[ignore = "requires Postgres (set DATABASE_URL)"]
    async fn retention_prunes_in_bounded_batches(pool: PgPool) {
        let account = seed_account(&pool).await;
        let old: Vec<PushChange> = (0..20)
            .map(|index| {
                change(
                    &uid(3600 + index),
                    "notes.documents",
                    &uid(4600 + index),
                    ChangeOp::Upsert,
                    0,
                    index as u32 + 1,
                )
            })
            .collect();
        store_push(&pool, &account, &push("device-a", 1, old))
            .await
            .unwrap();
        backdate_changes(&pool, &account, 20, 40).await;

        let budget = PruneBudget {
            change_batch_rows: 3,
            change_batches: 2,
            outcome_batch_rows: 5,
            outcome_batches: 2,
        };
        let cutoff = retention_cutoff();
        let mut total = 0;
        // 20 old rows, newest kept → 19 prunable rows; the tiny budget needs several rounds.
        for round in 0..8 {
            let outcome = prune_account(&pool, &account, cutoff, budget)
                .await
                .unwrap();
            total += outcome.changes_deleted;
            assert!(
                outcome.changes_deleted <= 6,
                "round {round} must stay within 2 batches × 3 rows"
            );
            if outcome.changes_deleted == 0 {
                break;
            }
        }
        assert_eq!(total, 19, "every prunable row is eventually removed");
        assert_eq!(
            count_changes(&pool, &account).await,
            1,
            "the newest row survives"
        );
        assert_eq!(account_min_cursor(&pool, &account).await, 20);
        assert!(
            account_min_cursor(&pool, &account).await <= account_next_seq(&pool, &account).await
        );
        // No late batch deletes anything.
        let outcome = prune_account(&pool, &account, cutoff, budget)
            .await
            .unwrap();
        assert_eq!(outcome.changes_deleted, 0);
    }

    #[sqlx::test]
    #[ignore = "requires Postgres (set DATABASE_URL)"]
    async fn retention_drops_expired_batch_outcomes_and_keeps_recent_replay(pool: PgPool) {
        let account = seed_account(&pool).await;
        let device = "device-a";
        let first = push(
            device,
            1,
            vec![
                change(
                    &uid(3700),
                    "notes.documents",
                    &uid(4700),
                    ChangeOp::Upsert,
                    0,
                    1,
                ),
                change(
                    &uid(3701),
                    "notes.documents",
                    &uid(4701),
                    ChangeOp::Upsert,
                    0,
                    2,
                ),
            ],
        );
        store_push(&pool, &account, &first).await.unwrap();
        let second = push(
            device,
            2,
            vec![change(
                &uid(3702),
                "notes.todos",
                &uid(4702),
                ChangeOp::Upsert,
                0,
                3,
            )],
        );
        store_push(&pool, &account, &second).await.unwrap();
        // Only the old outcome expires: the change rows themselves stay inside the window.
        backdate_batch(&pool, &account, device, 1, 40).await;
        let summary = prune_history_once(&pool, 30).await.unwrap();
        assert_eq!(summary.changes_deleted, 0);
        assert_eq!(summary.batches_deleted, 1);
        assert_eq!(count_changes(&pool, &account).await, 3);

        // The expired replay is now indetectable → contract 409 gap (expected = last_seq + 1).
        match store_push(&pool, &account, &first).await {
            Err(DataError::DeviceSequenceGap { expected }) => assert_eq!(expected, 3),
            other => panic!("expected a device_sequence_gap, got {other:?}"),
        }
        // The recent outcome still replays exactly (acked, duplicates, conflicts) and writes nothing.
        let (replay, cursor) = store_push(&pool, &account, &second).await.unwrap();
        assert_eq!(replay.acked, vec![uid(3702)]);
        assert_eq!(cursor, 3);
        assert_eq!(count_changes(&pool, &account).await, 3);
    }

    #[sqlx::test]
    #[ignore = "requires Postgres (set DATABASE_URL)"]
    async fn heads_return_every_head_including_tombstones_and_filter_by_dataset(pool: PgPool) {
        let account = seed_account(&pool).await;
        let other = seed_account(&pool).await;
        let document = uid(4800);
        let todo = uid(4801);
        let wiki = uid(4802);
        store_push(
            &pool,
            &account,
            &push(
                "device-a",
                1,
                vec![
                    change(
                        &uid(3800),
                        "notes.documents",
                        &document,
                        ChangeOp::Upsert,
                        0,
                        1,
                    ),
                    change(&uid(3801), "notes.todos", &todo, ChangeOp::Upsert, 0, 2),
                    change(&uid(3802), "notes.wikis", &wiki, ChangeOp::Upsert, 0, 3),
                ],
            ),
        )
        .await
        .unwrap();
        // Delete one entity, then forget another: both heads are delete tombstones.
        store_push(
            &pool,
            &account,
            &push(
                "device-a",
                2,
                vec![change(
                    &uid(3803),
                    "notes.todos",
                    &todo,
                    ChangeOp::Delete,
                    2,
                    4,
                )],
            ),
        )
        .await
        .unwrap();
        assert!(store_forget(&pool, &account, "notes.wikis", &wiki)
            .await
            .unwrap());

        let heads = store_heads(&pool, &account, None).await.unwrap();
        assert_eq!(
            heads.len(),
            3,
            "every head is returned, tombstones included"
        );
        let by_entity: HashMap<&str, &RemoteChange> = heads
            .iter()
            .map(|head| (head.entity_id.as_str(), head))
            .collect();
        assert_eq!(by_entity[document.as_str()].op, ChangeOp::Upsert);
        assert_eq!(by_entity[todo.as_str()].op, ChangeOp::Delete);
        assert_eq!(by_entity[todo.as_str()].seq, 4);
        assert_eq!(by_entity[wiki.as_str()].op, ChangeOp::Delete);
        assert_eq!(by_entity[wiki.as_str()].seq, 5);
        // Ordered by dataset then entity id (a stable reconciler input).
        let datasets: Vec<&str> = heads.iter().map(|head| head.dataset.as_str()).collect();
        assert_eq!(
            datasets,
            vec!["notes.documents", "notes.todos", "notes.wikis"]
        );

        // Dataset filter + account isolation.
        let filtered = store_heads(&pool, &account, Some(&["notes.todos".to_string()]))
            .await
            .unwrap();
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].entity_id, todo);
        assert!(store_heads(&pool, &other, None).await.unwrap().is_empty());

        // Wire shape: `{ "heads": [ <RemoteChange>... ] }`.
        let body = serde_json::to_value(HeadsResponse { heads }).unwrap();
        let list = body["heads"].as_array().expect("heads array");
        assert_eq!(list.len(), 3);
        for item in list {
            for field in [
                "seq",
                "dataset",
                "entity_id",
                "op",
                "hlc",
                "payload",
                "payload_hash",
            ] {
                assert!(item.get(field).is_some(), "missing field {field}");
            }
        }
    }
}
