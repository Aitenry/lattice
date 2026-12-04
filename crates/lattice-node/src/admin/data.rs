//! Data-platform admin read API (`/v1/admin/data`, read-only).
//!
//! Operator/console view over the account-scoped data platform mounted at `/v1/data`
//! (see [`crate::data`]): account/dataset/device aggregates plus ciphertext sizes and
//! timestamps. **Payload contents are never returned.** The wire types carry
//! `bytes = sum(octet_length(payload))` over *live* heads plus counts/timestamps; the opaque
//! `payload` / `payload_hash` columns never leave the database through this plane.
//!
//! Endpoints
//! ---------
//! - `GET /v1/admin/data/overview` — platform totals + top-10 accounts by bytes + live datasets;
//! - `GET /v1/admin/data/accounts` — paged account list (`q` filters username/display_name);
//! - `GET /v1/admin/data/accounts/{user_id}` — one account: totals/datasets/devices/key-record/backups;
//! - `GET /v1/admin/data/datasets` — every dataset that has data on the platform;
//! - `GET /v1/admin/data/backups` — paged backup catalog, newest first (`q` filters account);
//! - `GET /v1/admin/data/forgotten` — paged per-entity forget markers (`data_forgotten_entities`).
//!
//! Authorization
//! -------------
//! Every handler requires `admin` or `ops` ([`crate::auth::Role::Ops`]); the least-privileged
//! `user` role gets `403 FORBIDDEN` because this is a global operator view, not account-scoped
//! content (the `/v1/data` client plane is where an account reads its own data).
//!
//! Storage / semantics
//! -------------------
//! Tables: `data_entity_heads` (live head state), `data_changes` (activity stream),
//! `data_devices` (per-device sync watermark), `data_forgotten_entities`, `data_key_records` and
//! `data_backups` (migrations `0013_data_platform.sql` / `0014_data_key_escrow.sql` /
//! `0015_data_backups.sql`). Aggregation is done in SQL (one query per block, no N+1); every
//! list/detail query joins `users` and drops `status = 'deleted'` accounts (purged accounts are
//! hard-deleted and cascade their data away).
//!
//! Definitions used by the console contract:
//! - `entities` = live heads (`data_entity_heads.op = 'upsert'`);
//! - `bytes` = `sum(octet_length(payload))` over those live heads (ciphertext size);
//! - `devices` = rows in `data_devices` (accounts that ever pushed a batch);
//! - `changes` = rows in `data_changes` (every applied change/tombstone);
//! - `backups` = rows in `data_backups`; `backup_bytes` = `sum(total_bytes)` over them. These are the
//!   **client-computed manifest totals**, not payloads stored on the platform: the catalog holds
//!   metadata only (dataset ids with entity counts and byte sizes);
//! - `last_activity_at` = newest change `created_at` when the account has changes, otherwise the
//!   newest device/head update (the first push of a conflicts-only batch creates a device without
//!   a change, so the fallback keeps the timestamp non-null for every listed account);
//! - a device's `cursor` = highest account `seq` written by that device (`0` for none), i.e. how
//!   far the device's own changes have reached the stream; `device_seq` = `data_devices.last_seq`;
//! - `deleted` (detail dataset rows) = heads whose current `op` is `'delete'` (tombstones,
//!   including forgotten entities, whose head is rewritten to a tombstone).

use std::sync::Arc;

use axum::extract::{Path, State};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::postgres::PgRow;
use sqlx::{PgPool, Postgres, Row};

use crate::auth::{AuthUser, Role};
use crate::data::{BackupItem, DataError as DataStoreError};
use crate::state::AppState;
use crate::transport::http::{require_role, ApiErr, ApiResult, Q};

/// Default page size of the paged endpoints (console contract).
const DEFAULT_PAGE_SIZE: i64 = 20;
/// Upper bound of `page_size` (matches the admin-plane convention).
const MAX_PAGE_SIZE: i64 = 200;

// ---------------------------------------------------------------------------
// Routes
// ---------------------------------------------------------------------------

/// `/v1/admin/data` routes; merged into [`crate::admin::routes`].
pub fn routes() -> Router<Arc<AppState>> {
    Router::new()
        .route("/v1/admin/data/overview", get(overview))
        .route("/v1/admin/data/accounts", get(accounts))
        .route("/v1/admin/data/accounts/:user_id", get(account_detail))
        .route("/v1/admin/data/datasets", get(datasets))
        .route("/v1/admin/data/backups", get(backups))
        .route("/v1/admin/data/forgotten", get(forgotten))
}

// ---------------------------------------------------------------------------
// Handlers
// ---------------------------------------------------------------------------

/// `GET /v1/admin/data/overview` — platform totals, top-10 accounts by bytes, live datasets.
async fn overview(State(st): State<Arc<AppState>>, user: AuthUser) -> ApiResult<Response> {
    require_data_read(&user)?;
    let body = load_overview(&st.admin_db).await?;
    Ok(Json(body).into_response())
}

/// `GET /v1/admin/data/accounts?q=&page=&page_size=` — paged account rows.
async fn accounts(
    State(st): State<Arc<AppState>>,
    user: AuthUser,
    Q(q): Q<ListQuery>,
) -> ApiResult<Response> {
    require_data_read(&user)?;
    let (page, page_size) = clamp_page(q.page, q.page_size);
    let body = load_accounts(&st.admin_db, q.q.as_deref(), page, page_size).await?;
    Ok(Json(body).into_response())
}

/// `GET /v1/admin/data/accounts/{user_id}` — one account's data-platform state.
///
/// `404 NOT_FOUND` when the account does not exist or is deleted (soft-deleted users stay in
/// `users` until the hard-delete window, but must not be visible in the console).
async fn account_detail(
    State(st): State<Arc<AppState>>,
    user: AuthUser,
    Path(user_id): Path<String>,
) -> ApiResult<Response> {
    require_data_read(&user)?;
    let body = load_account_detail(&st.admin_db, &user_id).await?;
    Ok(Json(body).into_response())
}

/// `GET /v1/admin/data/datasets` — every dataset present on the platform.
async fn datasets(State(st): State<Arc<AppState>>, user: AuthUser) -> ApiResult<Response> {
    require_data_read(&user)?;
    let body = load_datasets(&st.admin_db).await?;
    Ok(Json(body).into_response())
}

/// `GET /v1/admin/data/backups?q=&page=&page_size=` — paged backup catalog, newest first.
async fn backups(
    State(st): State<Arc<AppState>>,
    user: AuthUser,
    Q(q): Q<ListQuery>,
) -> ApiResult<Response> {
    require_data_read(&user)?;
    let (page, page_size) = clamp_page(q.page, q.page_size);
    let body = load_backups(&st.admin_db, q.q.as_deref(), page, page_size).await?;
    Ok(Json(body).into_response())
}

/// `GET /v1/admin/data/forgotten?page=&page_size=` — paged permanent forget markers.
async fn forgotten(
    State(st): State<Arc<AppState>>,
    user: AuthUser,
    Q(q): Q<PaginationQuery>,
) -> ApiResult<Response> {
    require_data_read(&user)?;
    let (page, page_size) = clamp_page(q.page, q.page_size);
    let body = load_forgotten(&st.admin_db, page, page_size).await?;
    Ok(Json(body).into_response())
}

// ---------------------------------------------------------------------------
// Authorization + pagination helpers (pure; unit-tested without a database)
// ---------------------------------------------------------------------------

/// The admin/ops gate shared by every handler in this module.
///
/// `Role::Ops` is the operator tier: `admin` and `ops` pass, `user` is `403 FORBIDDEN`
/// (`details.reason = "rbac"` from [`AuthUser::require_act`]).
fn require_data_read(user: &AuthUser) -> ApiResult<()> {
    require_role(user, Role::Ops).map_err(ApiErr)
}

/// Normalize `?page=&page_size=`: page starts at 1, page size defaults to 20 and is clamped to
/// `1..=200` (out-of-range values converge instead of failing, like the other admin lists).
fn clamp_page(page: Option<i64>, page_size: Option<i64>) -> (i64, i64) {
    (
        page.unwrap_or(1).max(1),
        page_size
            .unwrap_or(DEFAULT_PAGE_SIZE)
            .clamp(1, MAX_PAGE_SIZE),
    )
}

// ---------------------------------------------------------------------------
// Wire types (JSON field names are snake_case, exactly the console contract)
// ---------------------------------------------------------------------------

/// Overview totals (whole platform, deleted accounts excluded).
#[derive(Debug, Serialize)]
struct OverviewTotals {
    accounts: i64,
    entities: i64,
    bytes: i64,
    devices: i64,
    changes: i64,
    /// Rows in `data_backups` (metadata-only catalog entries).
    backups: i64,
    /// `sum(data_backups.total_bytes)` over those rows (client-computed manifest bytes).
    backup_bytes: i64,
}

/// One account row (overview top-10 and paged list share this shape).
#[derive(Debug, Serialize)]
struct AccountRow {
    user_id: String,
    username: String,
    display_name: Option<String>,
    /// Account avatar (https URL or data URL); null falls back to the name initial in the console.
    avatar: Option<String>,
    /// Distinct datasets with at least one live head.
    datasets: i64,
    /// Live heads (`op = 'upsert'`).
    entities: i64,
    /// `sum(octet_length(payload))` over live heads (ciphertext bytes; never the payload).
    bytes: i64,
    /// Rows in `data_devices`.
    devices: i64,
    /// Rows in `data_backups` (metadata-only catalog entries).
    backups: i64,
    /// `sum(data_backups.total_bytes)` over this account's catalog entries.
    backup_bytes: i64,
    /// Newest change `created_at` (fallback: newest device/head update).
    last_activity_at: Option<DateTime<Utc>>,
}

/// One dataset row of the overview (live data only).
#[derive(Debug, Serialize)]
struct OverviewDatasetRow {
    dataset: String,
    entities: i64,
    bytes: i64,
    accounts: i64,
}

#[derive(Debug, Serialize)]
struct OverviewResponse {
    totals: OverviewTotals,
    accounts: Vec<AccountRow>,
    datasets: Vec<OverviewDatasetRow>,
}

/// Offset-pagination envelope (`{items, total, page, page_size}`).
#[derive(Debug, Serialize)]
struct Page<T> {
    items: Vec<T>,
    total: i64,
    page: i64,
    page_size: i64,
}

/// Identity block of the account detail (no role/status/quota: other admin endpoints own those).
#[derive(Debug, Serialize)]
struct DetailUser {
    user_id: String,
    username: String,
    display_name: Option<String>,
    /// Account avatar (https URL or data URL); null falls back to the name initial.
    avatar: Option<String>,
}

#[derive(Debug, Serialize)]
struct DetailTotals {
    entities: i64,
    bytes: i64,
    devices: i64,
    changes: i64,
    forgotten: i64,
}

/// One dataset of one account. `last_activity_at` falls back to the newest head update for
/// datasets whose changes were pruned; currently every head has a change, so it is non-null.
#[derive(Debug, Serialize)]
struct DetailDataset {
    dataset: String,
    entities: i64,
    bytes: i64,
    /// Heads whose current `op` is `'delete'` (tombstones, including forgotten entities).
    deleted: i64,
    last_activity_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Serialize)]
struct DetailDevice {
    device_id: String,
    /// Last applied device batch (`data_devices.last_seq`).
    device_seq: i64,
    /// Highest account `seq` written by this device (`0` when none).
    cursor: i64,
    last_activity_at: Option<DateTime<Utc>>,
}

/// Vault key escrow presence; the record itself is opaque and never returned by the admin plane.
#[derive(Debug, Serialize)]
struct KeyRecordState {
    present: bool,
    updated_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Serialize)]
struct AccountDetail {
    user: DetailUser,
    totals: DetailTotals,
    datasets: Vec<DetailDataset>,
    devices: Vec<DetailDevice>,
    key_record: KeyRecordState,
    /// Backup catalog summary of this account (count/total bytes + the newest 10 entries).
    backups: AccountBackups,
}

/// Catalog summary block of the account detail (`count`/`total_bytes` are SQL aggregates over all
/// rows; `items` is the newest 10, newest `created_at` first).
#[derive(Debug, Serialize)]
struct AccountBackups {
    count: i64,
    total_bytes: i64,
    items: Vec<BackupItem>,
}

/// One row of the operator backup catalog (`GET /v1/admin/data/backups`).
///
/// Account identity plus the same metadata item the account plane returns: dataset ids with entity
/// counts and byte sizes only — the platform never stores backup payloads or hashes.
#[derive(Debug, Serialize)]
struct AdminBackupRow {
    user_id: String,
    username: String,
    #[serde(flatten)]
    backup: BackupItem,
}

#[derive(Debug, Serialize)]
struct DatasetRow {
    dataset: String,
    /// Distinct non-deleted accounts with live heads in this dataset.
    accounts: i64,
    entities: i64,
    bytes: i64,
    last_activity_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Serialize)]
struct DatasetsResponse {
    items: Vec<DatasetRow>,
}

/// One permanent forget marker (`data_forgotten_entities`).
#[derive(Debug, Serialize)]
struct ForgottenRow {
    user_id: String,
    username: String,
    dataset: String,
    entity_id: String,
    forgot_at: DateTime<Utc>,
}

/// Query parameters are parsed as `Option<i64>` strings-friendly scalars (no `serde(flatten)`, so
/// `serde_urlencoded` parses numeric query values directly, like [`crate::transport::http::CursorQuery`]).
#[derive(Debug, Deserialize)]
struct ListQuery {
    q: Option<String>,
    page: Option<i64>,
    page_size: Option<i64>,
}

#[derive(Debug, Deserialize)]
struct PaginationQuery {
    page: Option<i64>,
    page_size: Option<i64>,
}

// ---------------------------------------------------------------------------
// Database access layer (aggregated in SQL; one query per block, never N+1)
// ---------------------------------------------------------------------------

fn db_err(error: sqlx::Error) -> ApiErr {
    ApiErr(crate::error::db(error))
}

/// Typed column access (`?`-friendly): `col::<i64>(&row, "bytes")?`.
fn col<T>(row: &PgRow, name: &str) -> ApiResult<T>
where
    for<'a> T: sqlx::Decode<'a, Postgres> + sqlx::Type<Postgres>,
{
    row.try_get(name).map_err(db_err)
}

/// `GET /v1/admin/data/overview` body.
async fn load_overview(db: &PgPool) -> ApiResult<OverviewResponse> {
    let totals_row = sqlx::query(
        "select \
           (select count(*) from ( \
              select h.account_id from data_entity_heads h \
                join users u on u.id = h.account_id and u.status <> 'deleted' \
              union \
              select c.account_id from data_changes c \
                join users u on u.id = c.account_id and u.status <> 'deleted' \
              union \
              select d.account_id from data_devices d \
                join users u on u.id = d.account_id and u.status <> 'deleted' \
              union \
              select b.account_id from data_backups b \
                join users u on u.id = b.account_id and u.status <> 'deleted' \
            ) a) as accounts, \
           (select count(*) from data_entity_heads h \
              join users u on u.id = h.account_id and u.status <> 'deleted' \
            where h.op = 'upsert') as entities, \
           (select coalesce(sum(octet_length(h.payload)), 0)::bigint from data_entity_heads h \
              join users u on u.id = h.account_id and u.status <> 'deleted' \
            where h.op = 'upsert') as bytes, \
           (select count(*) from data_devices d \
              join users u on u.id = d.account_id and u.status <> 'deleted') as devices, \
           (select count(*) from data_changes c \
              join users u on u.id = c.account_id and u.status <> 'deleted') as changes, \
           (select count(*) from data_backups b \
              join users u on u.id = b.account_id and u.status <> 'deleted') as backups, \
           (select coalesce(sum(b.total_bytes), 0)::bigint from data_backups b \
              join users u on u.id = b.account_id and u.status <> 'deleted') as backup_bytes",
    )
    .fetch_one(db)
    .await
    .map_err(db_err)?;
    let totals = OverviewTotals {
        accounts: col(&totals_row, "accounts")?,
        entities: col(&totals_row, "entities")?,
        bytes: col(&totals_row, "bytes")?,
        devices: col(&totals_row, "devices")?,
        changes: col(&totals_row, "changes")?,
        backups: col(&totals_row, "backups")?,
        backup_bytes: col(&totals_row, "backup_bytes")?,
    };

    // Top 10 accounts by bytes (desc); `u.id` keeps the order stable for equal sizes. Accounts whose
    // only data-platform footprint is a backup catalog entry are listed too (`data_accounts` union).
    let account_rows = sqlx::query(
        "with data_accounts as ( \
           select account_id from data_entity_heads \
           union select account_id from data_changes \
           union select account_id from data_devices \
           union select account_id from data_backups \
         ), head_stats as ( \
           select account_id, count(distinct dataset) as datasets, count(*) as entities, \
                  coalesce(sum(octet_length(payload)), 0)::bigint as bytes, \
                  max(updated_at) as last_head_activity \
           from data_entity_heads where op = 'upsert' group by account_id \
         ), change_stats as ( \
           select account_id, max(created_at) as last_change_activity \
           from data_changes group by account_id \
         ), device_stats as ( \
           select account_id, count(*) as devices, max(updated_at) as last_device_activity \
           from data_devices group by account_id \
         ), backup_stats as ( \
           select account_id, count(*) as backups, \
                  coalesce(sum(total_bytes), 0)::bigint as backup_bytes \
           from data_backups group by account_id \
         ) \
         select u.id as user_id, u.username, u.display_name, u.avatar, \
                coalesce(hs.datasets, 0) as datasets, \
                coalesce(hs.entities, 0) as entities, \
                coalesce(hs.bytes, 0) as bytes, \
                coalesce(ds.devices, 0) as devices, \
                coalesce(bs.backups, 0) as backups, \
                coalesce(bs.backup_bytes, 0) as backup_bytes, \
                coalesce(cs.last_change_activity, ds.last_device_activity, \
                         hs.last_head_activity) as last_activity_at \
         from data_accounts a \
           join users u on u.id = a.account_id and u.status <> 'deleted' \
           left join head_stats hs on hs.account_id = a.account_id \
           left join change_stats cs on cs.account_id = a.account_id \
           left join device_stats ds on ds.account_id = a.account_id \
           left join backup_stats bs on bs.account_id = a.account_id \
         order by coalesce(hs.bytes, 0) desc, u.id asc \
         limit $1",
    )
    .bind(10i64)
    .fetch_all(db)
    .await
    .map_err(db_err)?;
    let mut accounts = Vec::with_capacity(account_rows.len());
    for row in &account_rows {
        accounts.push(account_row(row)?);
    }

    // Datasets with live data (the overview only reports datasets that hold entities/bytes).
    let dataset_rows = sqlx::query(
        "select h.dataset, \
                count(*) as entities, \
                coalesce(sum(octet_length(h.payload)), 0)::bigint as bytes, \
                count(distinct h.account_id) as accounts \
         from data_entity_heads h \
           join users u on u.id = h.account_id and u.status <> 'deleted' \
         where h.op = 'upsert' \
         group by h.dataset \
         order by bytes desc, h.dataset asc",
    )
    .fetch_all(db)
    .await
    .map_err(db_err)?;
    let mut datasets = Vec::with_capacity(dataset_rows.len());
    for row in &dataset_rows {
        datasets.push(OverviewDatasetRow {
            dataset: col(row, "dataset")?,
            entities: col(row, "entities")?,
            bytes: col(row, "bytes")?,
            accounts: col(row, "accounts")?,
        });
    }

    Ok(OverviewResponse {
        totals,
        accounts,
        datasets,
    })
}

fn account_row(row: &PgRow) -> ApiResult<AccountRow> {
    Ok(AccountRow {
        user_id: col(row, "user_id")?,
        username: col(row, "username")?,
        display_name: col(row, "display_name")?,
        avatar: col(row, "avatar")?,
        datasets: col(row, "datasets")?,
        entities: col(row, "entities")?,
        bytes: col(row, "bytes")?,
        devices: col(row, "devices")?,
        backups: col(row, "backups")?,
        backup_bytes: col(row, "backup_bytes")?,
        last_activity_at: col(row, "last_activity_at")?,
    })
}

/// `GET /v1/admin/data/accounts` body.
async fn load_accounts(
    db: &PgPool,
    q: Option<&str>,
    page: i64,
    page_size: i64,
) -> ApiResult<Page<AccountRow>> {
    // `%pattern%` for ILIKE; the `q` value is only ever bound, never interpolated into SQL.
    let pattern = q.map(|raw| format!("%{raw}%"));

    let total: i64 = sqlx::query_scalar(
        "with data_accounts as ( \
           select account_id from data_entity_heads \
           union select account_id from data_changes \
           union select account_id from data_devices \
           union select account_id from data_backups \
         ) \
         select count(*)::bigint from data_accounts a \
           join users u on u.id = a.account_id and u.status <> 'deleted' \
         where ($1::text is null or u.username ilike $1 \
                or coalesce(u.display_name, '') ilike $1)",
    )
    .bind(pattern.as_deref())
    .fetch_one(db)
    .await
    .map_err(db_err)?;

    let rows = sqlx::query(
        "with data_accounts as ( \
           select account_id from data_entity_heads \
           union select account_id from data_changes \
           union select account_id from data_devices \
           union select account_id from data_backups \
         ), head_stats as ( \
           select account_id, count(distinct dataset) as datasets, count(*) as entities, \
                  coalesce(sum(octet_length(payload)), 0)::bigint as bytes, \
                  max(updated_at) as last_head_activity \
           from data_entity_heads where op = 'upsert' group by account_id \
         ), change_stats as ( \
           select account_id, max(created_at) as last_change_activity \
           from data_changes group by account_id \
         ), device_stats as ( \
           select account_id, count(*) as devices, max(updated_at) as last_device_activity \
           from data_devices group by account_id \
         ), backup_stats as ( \
           select account_id, count(*) as backups, \
                  coalesce(sum(total_bytes), 0)::bigint as backup_bytes \
           from data_backups group by account_id \
         ) \
         select u.id as user_id, u.username, u.display_name, u.avatar, \
                coalesce(hs.datasets, 0) as datasets, \
                coalesce(hs.entities, 0) as entities, \
                coalesce(hs.bytes, 0) as bytes, \
                coalesce(ds.devices, 0) as devices, \
                coalesce(bs.backups, 0) as backups, \
                coalesce(bs.backup_bytes, 0) as backup_bytes, \
                coalesce(cs.last_change_activity, ds.last_device_activity, \
                         hs.last_head_activity) as last_activity_at \
         from data_accounts a \
           join users u on u.id = a.account_id and u.status <> 'deleted' \
           left join head_stats hs on hs.account_id = a.account_id \
           left join change_stats cs on cs.account_id = a.account_id \
           left join device_stats ds on ds.account_id = a.account_id \
           left join backup_stats bs on bs.account_id = a.account_id \
         where ($1::text is null or u.username ilike $1 \
                or coalesce(u.display_name, '') ilike $1) \
         order by coalesce(hs.bytes, 0) desc, u.id asc \
         limit $2 offset $3",
    )
    .bind(pattern.as_deref())
    .bind(page_size)
    .bind((page - 1) * page_size)
    .fetch_all(db)
    .await
    .map_err(db_err)?;
    let mut items = Vec::with_capacity(rows.len());
    for row in &rows {
        items.push(account_row(row)?);
    }

    Ok(Page {
        items,
        total,
        page,
        page_size,
    })
}

/// `GET /v1/admin/data/accounts/{user_id}` body; `404` when the user does not exist / is deleted.
async fn load_account_detail(db: &PgPool, user_id: &str) -> ApiResult<AccountDetail> {
    // Identity + key-record presence in one query (left join: the escrow record is optional).
    let identity = sqlx::query(
        "select u.id as user_id, u.username, u.display_name, u.avatar, \
                k.updated_at as key_updated_at \
         from users u \
           left join data_key_records k on k.account_id = u.id \
         where u.id = $1 and u.status <> 'deleted'",
    )
    .bind(user_id)
    .fetch_optional(db)
    .await
    .map_err(db_err)?
    .ok_or_else(|| ApiErr(crate::error::not_found("user not found")))?;
    let key_updated_at: Option<DateTime<Utc>> = col(&identity, "key_updated_at")?;
    let user = DetailUser {
        user_id: col(&identity, "user_id")?,
        username: col(&identity, "username")?,
        display_name: col(&identity, "display_name")?,
        avatar: col(&identity, "avatar")?,
    };

    let totals_row = sqlx::query(
        "select \
           (select count(*) from data_entity_heads where account_id = $1 and op = 'upsert') \
             as entities, \
           (select coalesce(sum(octet_length(payload)), 0)::bigint from data_entity_heads \
             where account_id = $1 and op = 'upsert') as bytes, \
           (select count(*) from data_devices where account_id = $1) as devices, \
           (select count(*) from data_changes where account_id = $1) as changes, \
           (select count(*) from data_forgotten_entities where account_id = $1) as forgotten",
    )
    .bind(user_id)
    .fetch_one(db)
    .await
    .map_err(db_err)?;
    let totals = DetailTotals {
        entities: col(&totals_row, "entities")?,
        bytes: col(&totals_row, "bytes")?,
        devices: col(&totals_row, "devices")?,
        changes: col(&totals_row, "changes")?,
        forgotten: col(&totals_row, "forgotten")?,
    };

    // Datasets present in this account's heads or changes (deleted/forgotten-only datasets stay
    // visible with `entities = 0`, so the console can explain where the bytes went).
    let dataset_rows = sqlx::query(
        "with acct_datasets as ( \
           select dataset from data_entity_heads where account_id = $1 \
           union \
           select dataset from data_changes where account_id = $1 \
         ), head_stats as ( \
           select dataset, \
                  count(*) filter (where op = 'upsert') as entities, \
                  coalesce(sum(octet_length(payload)) filter (where op = 'upsert'), 0)::bigint \
                    as bytes, \
                  count(*) filter (where op = 'delete') as deleted, \
                  max(updated_at) as last_head_activity \
           from data_entity_heads where account_id = $1 group by dataset \
         ), change_stats as ( \
           select dataset, max(created_at) as last_change_activity \
           from data_changes where account_id = $1 group by dataset \
         ) \
         select d.dataset, \
                coalesce(hs.entities, 0) as entities, \
                coalesce(hs.bytes, 0) as bytes, \
                coalesce(hs.deleted, 0) as deleted, \
                coalesce(cs.last_change_activity, hs.last_head_activity) as last_activity_at \
         from acct_datasets d \
           left join head_stats hs on hs.dataset = d.dataset \
           left join change_stats cs on cs.dataset = d.dataset \
         order by coalesce(hs.bytes, 0) desc, d.dataset asc",
    )
    .bind(user_id)
    .fetch_all(db)
    .await
    .map_err(db_err)?;
    let mut datasets = Vec::with_capacity(dataset_rows.len());
    for row in &dataset_rows {
        datasets.push(DetailDataset {
            dataset: col(row, "dataset")?,
            entities: col(row, "entities")?,
            bytes: col(row, "bytes")?,
            deleted: col(row, "deleted")?,
            last_activity_at: col(row, "last_activity_at")?,
        });
    }

    // Per-device sync state. `cursor` is derived from the changes the device itself wrote; the
    // server does not store an account cursor per device (the client keeps it locally).
    let device_rows = sqlx::query(
        "select d.device_id, \
                d.last_seq as device_seq, \
                coalesce(c.cursor, 0) as cursor, \
                coalesce(c.last_activity_at, d.updated_at) as last_activity_at \
         from data_devices d \
           left join ( \
             select device_id, max(seq) as cursor, max(created_at) as last_activity_at \
             from data_changes \
             where account_id = $1 and device_id is not null \
             group by device_id \
           ) c on c.device_id = d.device_id \
         where d.account_id = $1 \
         order by coalesce(c.last_activity_at, d.updated_at) desc, d.device_id asc",
    )
    .bind(user_id)
    .fetch_all(db)
    .await
    .map_err(db_err)?;
    let mut devices = Vec::with_capacity(device_rows.len());
    for row in &device_rows {
        devices.push(DetailDevice {
            device_id: col(row, "device_id")?,
            device_seq: col(row, "device_seq")?,
            cursor: col(row, "cursor")?,
            last_activity_at: col(row, "last_activity_at")?,
        });
    }

    // Backup catalog summary: aggregates over every row plus the newest 10 entries. The catalog is
    // metadata only (client-computed counts/sizes); the operator plane never sees payloads.
    let backup_totals = sqlx::query(
        "select count(*)::bigint as count, \
                coalesce(sum(total_bytes), 0)::bigint as total_bytes \
         from data_backups where account_id = $1",
    )
    .bind(user_id)
    .fetch_one(db)
    .await
    .map_err(db_err)?;
    let backup_rows = sqlx::query(
        "select backup_id::text as backup_id, device_id, created_at, registered_at, \
                format_version, label, entity_count, total_bytes, datasets \
         from data_backups where account_id = $1 \
         order by created_at desc, backup_id asc \
         limit 10",
    )
    .bind(user_id)
    .fetch_all(db)
    .await
    .map_err(db_err)?;
    let mut backup_items = Vec::with_capacity(backup_rows.len());
    for row in &backup_rows {
        backup_items.push(BackupItem::from_row(row).map_err(DataStoreError::into_api_err)?);
    }
    let backups = AccountBackups {
        count: col(&backup_totals, "count")?,
        total_bytes: col(&backup_totals, "total_bytes")?,
        items: backup_items,
    };

    Ok(AccountDetail {
        user,
        totals,
        datasets,
        devices,
        key_record: KeyRecordState {
            present: key_updated_at.is_some(),
            updated_at: key_updated_at,
        },
        backups,
    })
}

/// `GET /v1/admin/data/backups` body: paged catalog rows, newest `created_at` first.
///
/// `q` filters `username` / `display_name` with ILIKE (the value is only ever bound, never
/// interpolated into SQL). Deleted accounts are excluded; rows are metadata summaries only.
async fn load_backups(
    db: &PgPool,
    q: Option<&str>,
    page: i64,
    page_size: i64,
) -> ApiResult<Page<AdminBackupRow>> {
    let pattern = q.map(|raw| format!("%{raw}%"));

    let total: i64 = sqlx::query_scalar(
        "select count(*)::bigint from data_backups b \
           join users u on u.id = b.account_id and u.status <> 'deleted' \
         where ($1::text is null or u.username ilike $1 \
                or coalesce(u.display_name, '') ilike $1)",
    )
    .bind(pattern.as_deref())
    .fetch_one(db)
    .await
    .map_err(db_err)?;

    let rows = sqlx::query(
        "select b.backup_id::text as backup_id, b.device_id, b.created_at, b.registered_at, \
                b.format_version, b.label, b.entity_count, b.total_bytes, b.datasets, \
                u.id as user_id, u.username \
         from data_backups b \
           join users u on u.id = b.account_id and u.status <> 'deleted' \
         where ($1::text is null or u.username ilike $1 \
                or coalesce(u.display_name, '') ilike $1) \
         order by b.created_at desc, b.account_id asc, b.backup_id asc \
         limit $2 offset $3",
    )
    .bind(pattern.as_deref())
    .bind(page_size)
    .bind((page - 1) * page_size)
    .fetch_all(db)
    .await
    .map_err(db_err)?;
    let mut items = Vec::with_capacity(rows.len());
    for row in &rows {
        items.push(AdminBackupRow {
            user_id: col(row, "user_id")?,
            username: col(row, "username")?,
            backup: BackupItem::from_row(row).map_err(DataStoreError::into_api_err)?,
        });
    }
    Ok(Page {
        items,
        total,
        page,
        page_size,
    })
}

/// `GET /v1/admin/data/datasets` body: every dataset present in `data_entity_heads` or
/// `data_changes` (not the full 13-id client registry), aggregated over non-deleted accounts.
async fn load_datasets(db: &PgPool) -> ApiResult<DatasetsResponse> {
    let rows = sqlx::query(
        "with platform_datasets as ( \
           select h.dataset from data_entity_heads h \
             join users u on u.id = h.account_id and u.status <> 'deleted' \
           union \
           select c.dataset from data_changes c \
             join users u on u.id = c.account_id and u.status <> 'deleted' \
         ), live_stats as ( \
           select h.dataset, \
                  count(distinct h.account_id) as accounts, \
                  count(*) as entities, \
                  coalesce(sum(octet_length(h.payload)), 0)::bigint as bytes, \
                  max(h.updated_at) as last_head_activity \
           from data_entity_heads h \
             join users u on u.id = h.account_id and u.status <> 'deleted' \
           where h.op = 'upsert' \
           group by h.dataset \
         ), change_stats as ( \
           select c.dataset, max(c.created_at) as last_change_activity \
           from data_changes c \
             join users u on u.id = c.account_id and u.status <> 'deleted' \
           group by c.dataset \
         ) \
         select d.dataset, \
                coalesce(ls.accounts, 0) as accounts, \
                coalesce(ls.entities, 0) as entities, \
                coalesce(ls.bytes, 0) as bytes, \
                coalesce(cs.last_change_activity, ls.last_head_activity) as last_activity_at \
         from platform_datasets d \
           left join live_stats ls on ls.dataset = d.dataset \
           left join change_stats cs on cs.dataset = d.dataset \
         order by coalesce(ls.bytes, 0) desc, d.dataset asc",
    )
    .fetch_all(db)
    .await
    .map_err(db_err)?;
    let mut items = Vec::with_capacity(rows.len());
    for row in &rows {
        items.push(DatasetRow {
            dataset: col(row, "dataset")?,
            accounts: col(row, "accounts")?,
            entities: col(row, "entities")?,
            bytes: col(row, "bytes")?,
            last_activity_at: col(row, "last_activity_at")?,
        });
    }
    Ok(DatasetsResponse { items })
}

/// `GET /v1/admin/data/forgotten` body: paged `data_forgotten_entities` markers.
async fn load_forgotten(db: &PgPool, page: i64, page_size: i64) -> ApiResult<Page<ForgottenRow>> {
    let total: i64 = sqlx::query_scalar(
        "select count(*)::bigint from data_forgotten_entities f \
           join users u on u.id = f.account_id and u.status <> 'deleted'",
    )
    .fetch_one(db)
    .await
    .map_err(db_err)?;

    let rows = sqlx::query(
        "select f.account_id as user_id, u.username, f.dataset, f.entity_id, \
                f.forgotten_at as forgot_at \
         from data_forgotten_entities f \
           join users u on u.id = f.account_id and u.status <> 'deleted' \
         order by f.forgotten_at desc, f.account_id asc, f.dataset asc, f.entity_id asc \
         limit $1 offset $2",
    )
    .bind(page_size)
    .bind((page - 1) * page_size)
    .fetch_all(db)
    .await
    .map_err(db_err)?;
    let mut items = Vec::with_capacity(rows.len());
    for row in &rows {
        items.push(ForgottenRow {
            user_id: col(row, "user_id")?,
            username: col(row, "username")?,
            dataset: col(row, "dataset")?,
            entity_id: col(row, "entity_id")?,
            forgot_at: col(row, "forgot_at")?,
        });
    }
    Ok(Page {
        items,
        total,
        page,
        page_size,
    })
}

// ---------------------------------------------------------------------------
// Unit tests (no database): auth gate + query-shape helpers
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn auth(role: Role) -> AuthUser {
        AuthUser {
            user_id: "00000000-0000-4000-8000-000000000001".into(),
            device_id: "test-device".into(),
            role,
        }
    }

    /// The console data plane is an operator view: `user` must be rejected with `403 FORBIDDEN`,
    /// while `ops` and `admin` pass.
    #[test]
    fn role_gate_rejects_user_and_accepts_ops_admin() {
        let denied = require_data_read(&auth(Role::User)).unwrap_err();
        assert_eq!(denied.0.code, lattice_core::ErrorCode::Forbidden);
        assert_eq!(denied.0.http_status(), 403);
        assert_eq!(
            denied
                .0
                .details
                .as_ref()
                .and_then(|d| d.get("reason"))
                .and_then(|v| v.as_str()),
            Some("rbac")
        );

        for role in [Role::Ops, Role::Admin] {
            assert!(
                require_data_read(&auth(role.clone())).is_ok(),
                "role {role:?} must pass"
            );
        }
    }

    /// Pagination defaults/`clamp`: 1-based page, default size 20, size capped at 200.
    #[test]
    fn pagination_clamps_to_contract_bounds() {
        assert_eq!(clamp_page(None, None), (1, DEFAULT_PAGE_SIZE));
        assert_eq!(clamp_page(Some(0), Some(0)), (1, 1));
        assert_eq!(clamp_page(Some(-5), Some(-1)), (1, 1));
        assert_eq!(clamp_page(Some(3), Some(999)), (3, MAX_PAGE_SIZE));
        assert_eq!(clamp_page(Some(2), Some(2)), (2, 2));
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
//     cargo test -p lattice-node admin::data -- --ignored --nocapture
// ---------------------------------------------------------------------------

#[cfg(test)]
mod db_tests {
    use super::*;

    async fn seed_user(pool: &PgPool, username: &str, display_name: Option<&str>) -> String {
        let id = lattice_core::ids::new_id();
        sqlx::query(
            "insert into users (id, username, password_hash, display_name) values ($1, $2, 'test', $3)",
        )
        .bind(&id)
        .bind(format!("{username}-{id}"))
        .bind(display_name)
        .execute(pool)
        .await
        .expect("seed user");
        id
    }

    /// Seed one applied change plus its head (the normal result of a `/v1/data` push).
    async fn seed_change(
        pool: &PgPool,
        account: &str,
        seq: i64,
        dataset: &str,
        entity_id: &str,
        op: &str,
        payload: &str,
        device: Option<&str>,
    ) {
        sqlx::query(
            "insert into data_changes \
               (account_id, seq, op_id, dataset, entity_id, op, hlc, payload, payload_hash, \
                device_id) \
             values ($1, $2, $3, $4, $5, $6, '1700000000000:0:test', $7, 'sha256:test', $8)",
        )
        .bind(account)
        .bind(seq)
        .bind(format!("{account}-{seq}"))
        .bind(dataset)
        .bind(entity_id)
        .bind(op)
        .bind(payload)
        .bind(device)
        .execute(pool)
        .await
        .expect("seed change");
        sqlx::query(
            "insert into data_entity_heads \
               (account_id, dataset, entity_id, seq, op, hlc, payload, payload_hash) \
             values ($1, $2, $3, $4, $5, '1700000000000:0:test', $6, 'sha256:test') \
             on conflict (account_id, dataset, entity_id) do update set \
               seq = excluded.seq, op = excluded.op, payload = excluded.payload, \
               payload_hash = excluded.payload_hash, updated_at = now()",
        )
        .bind(account)
        .bind(dataset)
        .bind(entity_id)
        .bind(seq)
        .bind(op)
        .bind(payload)
        .execute(pool)
        .await
        .expect("seed head");
    }

    async fn seed_device(pool: &PgPool, account: &str, device_id: &str, last_seq: i64) {
        sqlx::query(
            "insert into data_devices (account_id, device_id, last_seq) values ($1, $2, $3)",
        )
        .bind(account)
        .bind(device_id)
        .bind(last_seq)
        .execute(pool)
        .await
        .expect("seed device");
    }

    async fn seed_forgotten(pool: &PgPool, account: &str, dataset: &str, entity_id: &str) {
        sqlx::query(
            "insert into data_forgotten_entities (account_id, dataset, entity_id, seq) \
             values ($1, $2, $3, 1)",
        )
        .bind(account)
        .bind(dataset)
        .bind(entity_id)
        .execute(pool)
        .await
        .expect("seed forgotten");
    }

    async fn seed_key_record(pool: &PgPool, account: &str) {
        sqlx::query(
            "insert into data_key_records (account_id, record) values ($1, 'opaque-record')",
        )
        .bind(account)
        .execute(pool)
        .await
        .expect("seed key record");
    }

    /// Seed one metadata-only backup catalog entry (what a client registers after a backup).
    async fn seed_backup(
        pool: &PgPool,
        account: &str,
        backup_id: &str,
        created_at: DateTime<Utc>,
        label: Option<&str>,
        total_bytes: i64,
    ) {
        let datasets = serde_json::json!([
            { "dataset": "notes.documents", "entities": 2, "bytes": total_bytes }
        ]);
        sqlx::query(
            "insert into data_backups \
               (account_id, backup_id, device_id, created_at, format_version, label, \
                entity_count, total_bytes, datasets) \
             values ($1, $2::text::uuid, 'dev-a', $3, 1, $4, 2, $5, $6)",
        )
        .bind(account)
        .bind(backup_id)
        .bind(created_at)
        .bind(label)
        .bind(total_bytes)
        .bind(datasets)
        .execute(pool)
        .await
        .expect("seed backup");
    }

    fn uid(n: u128) -> String {
        format!("00000000-0000-4000-8000-{n:012}")
    }

    // -- empty platform ------------------------------------------------------------------------

    #[sqlx::test]
    #[ignore = "requires Postgres (set DATABASE_URL)"]
    async fn empty_platform_reports_zeros_and_empty_arrays(pool: PgPool) {
        let overview = load_overview(&pool).await.expect("overview");
        assert_eq!(overview.totals.accounts, 0);
        assert_eq!(overview.totals.entities, 0);
        assert_eq!(overview.totals.bytes, 0);
        assert_eq!(overview.totals.devices, 0);
        assert_eq!(overview.totals.changes, 0);
        assert_eq!(overview.totals.backups, 0);
        assert_eq!(overview.totals.backup_bytes, 0);
        assert!(overview.accounts.is_empty());
        assert!(overview.datasets.is_empty());

        let accounts = load_accounts(&pool, None, 1, DEFAULT_PAGE_SIZE)
            .await
            .expect("accounts");
        assert_eq!(accounts.total, 0);
        assert!(accounts.items.is_empty());
        assert_eq!((accounts.page, accounts.page_size), (1, DEFAULT_PAGE_SIZE));

        let datasets = load_datasets(&pool).await.expect("datasets");
        assert!(datasets.items.is_empty());

        let forgotten = load_forgotten(&pool, 1, DEFAULT_PAGE_SIZE)
            .await
            .expect("forgotten");
        assert_eq!(forgotten.total, 0);
        assert!(forgotten.items.is_empty());

        // A user without data is not an account of the data platform.
        seed_user(&pool, "idle-user", None).await;
        let overview = load_overview(&pool).await.expect("overview");
        assert_eq!(overview.totals.accounts, 0);
        assert!(overview.accounts.is_empty());
    }

    // -- two accounts, dataset isolation -------------------------------------------------------

    #[sqlx::test]
    #[ignore = "requires Postgres (set DATABASE_URL)"]
    async fn two_accounts_isolate_and_overview_aggregates(pool: PgPool) {
        let alice = seed_user(&pool, "alice", Some("Alice")).await;
        let bob = seed_user(&pool, "bob", None).await;

        // Alice: two live documents (4 + 8 = 12 bytes), one device.
        seed_change(
            &pool,
            &alice,
            1,
            "notes.documents",
            &uid(1),
            "upsert",
            "abcd",
            Some("dev-a"),
        )
        .await;
        seed_change(
            &pool,
            &alice,
            2,
            "notes.documents",
            &uid(2),
            "upsert",
            "abcdefgh",
            Some("dev-a"),
        )
        .await;
        seed_device(&pool, &alice, "dev-a", 1).await;
        // Bob: one settings entity (2 bytes), one device.
        seed_change(
            &pool,
            &bob,
            1,
            "settings.app",
            &uid(3),
            "upsert",
            "xy",
            Some("dev-b"),
        )
        .await;
        seed_device(&pool, &bob, "dev-b", 1).await;

        let overview = load_overview(&pool).await.expect("overview");
        assert_eq!(overview.totals.accounts, 2);
        assert_eq!(overview.totals.entities, 3);
        assert_eq!(overview.totals.bytes, 14);
        assert_eq!(overview.totals.devices, 2);
        assert_eq!(overview.totals.changes, 3);

        // Top-10 accounts by bytes desc: Alice (12) before Bob (2).
        assert_eq!(overview.accounts.len(), 2);
        assert_eq!(overview.accounts[0].user_id, alice);
        assert_eq!(overview.accounts[0].datasets, 1);
        assert_eq!(overview.accounts[0].entities, 2);
        assert_eq!(overview.accounts[0].bytes, 12);
        assert_eq!(overview.accounts[0].devices, 1);
        assert!(overview.accounts[0].last_activity_at.is_some());
        assert_eq!(overview.accounts[1].user_id, bob);
        assert_eq!(overview.accounts[1].display_name, None);
        assert_eq!(overview.accounts[1].bytes, 2);

        // Overview datasets: only datasets with live data, ordered by bytes desc.
        assert_eq!(overview.datasets.len(), 2);
        assert_eq!(overview.datasets[0].dataset, "notes.documents");
        assert_eq!(overview.datasets[0].entities, 2);
        assert_eq!(overview.datasets[0].bytes, 12);
        assert_eq!(overview.datasets[0].accounts, 1);
        assert_eq!(overview.datasets[1].dataset, "settings.app");
        assert_eq!(overview.datasets[1].accounts, 1);

        // Detail: each account only sees its own datasets/devices.
        let detail = load_account_detail(&pool, &alice)
            .await
            .expect("alice detail");
        assert_eq!(detail.user.user_id, alice);
        assert_eq!(detail.user.username, format!("alice-{alice}"));
        assert_eq!(detail.totals.entities, 2);
        assert_eq!(detail.totals.bytes, 12);
        assert_eq!(detail.totals.devices, 1);
        assert_eq!(detail.totals.changes, 2);
        assert_eq!(detail.totals.forgotten, 0);
        assert_eq!(detail.datasets.len(), 1);
        assert_eq!(detail.datasets[0].dataset, "notes.documents");
        assert_eq!(detail.datasets[0].entities, 2);
        assert_eq!(detail.datasets[0].bytes, 12);
        assert_eq!(detail.datasets[0].deleted, 0);
        assert_eq!(detail.devices.len(), 1);
        assert_eq!(detail.devices[0].device_id, "dev-a");
        assert_eq!(detail.devices[0].device_seq, 1);
        assert_eq!(detail.devices[0].cursor, 2);
        assert!(!detail.key_record.present);

        let bob_detail = load_account_detail(&pool, &bob).await.expect("bob detail");
        assert_eq!(bob_detail.datasets.len(), 1);
        assert_eq!(bob_detail.datasets[0].dataset, "settings.app");
        assert_eq!(bob_detail.totals.bytes, 2);

        // Platform-wide dataset list has both, with the account counts.
        let datasets = load_datasets(&pool).await.expect("datasets");
        assert_eq!(datasets.items.len(), 2);
        assert_eq!(datasets.items[0].dataset, "notes.documents");
        assert_eq!(datasets.items[0].accounts, 1);
        assert_eq!(datasets.items[0].entities, 2);
        assert_eq!(datasets.items[0].bytes, 12);
        assert_eq!(datasets.items[1].dataset, "settings.app");

        // Real wire sample for the console contract (visible with --nocapture).
        println!(
            "overview: {}",
            serde_json::to_string_pretty(&overview).expect("serialize overview")
        );
        println!(
            "detail: {}",
            serde_json::to_string_pretty(&detail).expect("serialize detail")
        );
    }

    // -- bytes = octet length of live heads ----------------------------------------------------

    #[sqlx::test]
    #[ignore = "requires Postgres (set DATABASE_URL)"]
    async fn bytes_are_octet_length_of_live_heads_only(pool: PgPool) {
        let account = seed_user(&pool, "bytes", None).await;
        // "héllo" is 6 UTF-8 bytes (é is two bytes), not 5 chars.
        seed_change(
            &pool,
            &account,
            1,
            "notes.documents",
            &uid(11),
            "upsert",
            "héllo",
            Some("d"),
        )
        .await;
        // Tombstones are not live heads: their payload must not add to the ciphertext size.
        seed_change(
            &pool,
            &account,
            2,
            "notes.documents",
            &uid(12),
            "delete",
            "ignored-payload",
            Some("d"),
        )
        .await;
        seed_device(&pool, &account, "d", 1).await;

        let overview = load_overview(&pool).await.expect("overview");
        assert_eq!(overview.totals.entities, 1);
        assert_eq!(overview.totals.bytes, 6);

        let detail = load_account_detail(&pool, &account).await.expect("detail");
        assert_eq!(detail.totals.entities, 1);
        assert_eq!(detail.totals.bytes, 6);
        assert_eq!(detail.datasets[0].entities, 1);
        assert_eq!(detail.datasets[0].bytes, 6);
        assert_eq!(detail.datasets[0].deleted, 1);
    }

    // -- pagination + q filter -----------------------------------------------------------------

    #[sqlx::test]
    #[ignore = "requires Postgres (set DATABASE_URL)"]
    async fn accounts_paginate_and_filter_by_q(pool: PgPool) {
        let alice = seed_user(&pool, "alice", Some("Alice A")).await;
        let bob = seed_user(&pool, "bob", Some("Bob B")).await;
        let carol = seed_user(&pool, "carol", Some("Carol C")).await;
        // Distinct byte sizes fix the order: carol (30) > bob (20) > alice (10).
        for (account, seq, bytes) in [(&alice, 1i64, 10usize), (&bob, 1, 20), (&carol, 1, 30)] {
            let payload = "x".repeat(bytes);
            seed_change(
                &pool,
                account,
                seq,
                "notes.documents",
                &uid(seq as u128),
                "upsert",
                &payload,
                Some("d"),
            )
            .await;
        }

        let first = load_accounts(&pool, None, 1, 2).await.expect("page 1");
        assert_eq!(first.total, 3);
        assert_eq!(first.items.len(), 2);
        assert_eq!(first.items[0].user_id, carol);
        assert_eq!(first.items[1].user_id, bob);

        let second = load_accounts(&pool, None, 2, 2).await.expect("page 2");
        assert_eq!(second.total, 3);
        assert_eq!(second.items.len(), 1);
        assert_eq!(second.items[0].user_id, alice);

        let beyond = load_accounts(&pool, None, 9, 2).await.expect("page 9");
        assert_eq!(beyond.total, 3);
        assert!(beyond.items.is_empty());

        // `q` matches the username part and the display name (ILIKE).
        let by_username = load_accounts(&pool, Some("bob"), 1, 20)
            .await
            .expect("q bob");
        assert_eq!(by_username.total, 1);
        assert_eq!(by_username.items[0].user_id, bob);

        let by_display = load_accounts(&pool, Some("carol c"), 1, 20)
            .await
            .expect("q display");
        assert_eq!(by_display.total, 1);
        assert_eq!(by_display.items[0].user_id, carol);

        let no_match = load_accounts(&pool, Some("zzz"), 1, 20)
            .await
            .expect("q zzz");
        assert_eq!(no_match.total, 0);
        assert!(no_match.items.is_empty());
    }

    // -- detail 404 ----------------------------------------------------------------------------

    #[sqlx::test]
    #[ignore = "requires Postgres (set DATABASE_URL)"]
    async fn detail_is_404_for_unknown_and_deleted_users(pool: PgPool) {
        let missing = load_account_detail(&pool, &uid(999)).await.unwrap_err();
        assert_eq!(missing.0.code, lattice_core::ErrorCode::NotFound);
        assert_eq!(missing.0.http_status(), 404);

        // Soft-deleted users stay in `users` until the hard-delete window but must be invisible.
        let deleted = seed_user(&pool, "gone", None).await;
        seed_change(
            &pool,
            &deleted,
            1,
            "notes.documents",
            &uid(1),
            "upsert",
            "abc",
            Some("d"),
        )
        .await;
        sqlx::query("update users set status = 'deleted' where id = $1")
            .bind(&deleted)
            .execute(&pool)
            .await
            .expect("soft delete user");
        let error = load_account_detail(&pool, &deleted).await.unwrap_err();
        assert_eq!(error.0.code, lattice_core::ErrorCode::NotFound);
        assert_eq!(error.0.http_status(), 404);
        // ... and their data is not counted either.
        let overview = load_overview(&pool).await.expect("overview");
        assert_eq!(overview.totals.accounts, 0);
        assert_eq!(overview.totals.entities, 0);
        assert!(load_datasets(&pool)
            .await
            .expect("datasets")
            .items
            .is_empty());
    }

    // -- key record presence -------------------------------------------------------------------

    #[sqlx::test]
    #[ignore = "requires Postgres (set DATABASE_URL)"]
    async fn key_record_presence_is_reported_without_content(pool: PgPool) {
        let with_record = seed_user(&pool, "vault-a", None).await;
        let without = seed_user(&pool, "vault-b", None).await;
        seed_change(
            &pool,
            &with_record,
            1,
            "notes.documents",
            &uid(1),
            "upsert",
            "a",
            Some("d"),
        )
        .await;
        seed_change(
            &pool,
            &without,
            1,
            "notes.documents",
            &uid(2),
            "upsert",
            "b",
            Some("d"),
        )
        .await;
        seed_key_record(&pool, &with_record).await;

        let present = load_account_detail(&pool, &with_record)
            .await
            .expect("detail");
        assert!(present.key_record.present);
        assert!(present.key_record.updated_at.is_some());

        let absent = load_account_detail(&pool, &without).await.expect("detail");
        assert!(!absent.key_record.present);
        assert!(absent.key_record.updated_at.is_none());
        // The opaque record never appears in the detail JSON.
        let json = serde_json::to_string(&absent).expect("serialize");
        assert!(!json.contains("opaque-record"));
    }

    // -- forgotten list ------------------------------------------------------------------------

    #[sqlx::test]
    #[ignore = "requires Postgres (set DATABASE_URL)"]
    async fn forgotten_markers_are_paged_with_username(pool: PgPool) {
        let alice = seed_user(&pool, "alice", None).await;
        let bob = seed_user(&pool, "bob", None).await;
        for (account, n) in [(&alice, 1u128), (&alice, 2), (&bob, 3)] {
            seed_change(
                &pool,
                account,
                n as i64,
                "notes.documents",
                &uid(n + 100),
                "delete",
                "",
                Some("d"),
            )
            .await;
            seed_forgotten(&pool, account, "notes.documents", &uid(n + 100)).await;
        }

        let page = load_forgotten(&pool, 1, 2).await.expect("forgotten");
        assert_eq!(page.total, 3);
        assert_eq!(page.items.len(), 2);
        assert_eq!(page.items[0].user_id, bob);
        assert_eq!(page.items[0].username, format!("bob-{bob}"));
        assert_eq!(page.items[0].dataset, "notes.documents");
        assert_eq!(page.items[0].entity_id, uid(103));
        assert!(page.items[0].forgot_at.timestamp() > 0);

        let page2 = load_forgotten(&pool, 2, 2).await.expect("forgotten page 2");
        assert_eq!(page2.items.len(), 1);
        assert_eq!(page2.items[0].user_id, alice);
    }

    // -- backup catalog (metadata-only manifest summaries) --------------------------------------

    #[sqlx::test]
    #[ignore = "requires Postgres (set DATABASE_URL)"]
    async fn backup_catalog_lists_paginates_filters_and_aggregates(pool: PgPool) {
        let alice = seed_user(&pool, "alice", Some("Alice A")).await;
        let bob = seed_user(&pool, "bob", Some("Bob B")).await;
        let carol = seed_user(&pool, "carol", None).await;
        let dave = seed_user(&pool, "dave", None).await;
        let now = Utc::now();
        seed_backup(
            &pool,
            &alice,
            &uid(7201),
            now - chrono::Duration::minutes(10),
            Some("older"),
            100,
        )
        .await;
        seed_backup(
            &pool,
            &alice,
            &uid(7202),
            now - chrono::Duration::minutes(5),
            None,
            50,
        )
        .await;
        seed_backup(
            &pool,
            &bob,
            &uid(7203),
            now - chrono::Duration::minutes(1),
            Some("nightly"),
            300,
        )
        .await;
        // Dave has a data-platform footprint but no backup; Carol has nothing at all.
        seed_change(
            &pool,
            &dave,
            1,
            "notes.documents",
            &uid(1),
            "upsert",
            "abcdefghij",
            Some("d"),
        )
        .await;

        // Overview totals aggregate the catalog; accounts with only a catalog entry are listed.
        let overview = load_overview(&pool).await.expect("overview");
        assert_eq!(overview.totals.backups, 3);
        assert_eq!(overview.totals.backup_bytes, 450);
        assert_eq!(
            overview.totals.accounts, 3,
            "alice/bob have backups, dave has a head; carol has no data"
        );
        let find = |account: &str| {
            overview
                .accounts
                .iter()
                .find(|row| row.user_id == account)
                .expect("account row in overview")
        };
        assert_eq!((find(&alice).backups, find(&alice).backup_bytes), (2, 150));
        assert_eq!((find(&bob).backups, find(&bob).backup_bytes), (1, 300));
        assert_eq!((find(&dave).backups, find(&dave).backup_bytes), (0, 0));
        assert!(overview.accounts.iter().all(|row| row.user_id != carol));

        // The paged account list reports the same aggregates (SQL aggregates, no N+1).
        let all = load_accounts(&pool, None, 1, 10)
            .await
            .expect("account list");
        assert_eq!(all.total, 3);
        let alice_row = all
            .items
            .iter()
            .find(|row| row.user_id == alice)
            .expect("alice row");
        assert_eq!((alice_row.backups, alice_row.backup_bytes), (2, 150));
        let dave_row = all
            .items
            .iter()
            .find(|row| row.user_id == dave)
            .expect("dave row");
        assert_eq!((dave_row.backups, dave_row.backup_bytes), (0, 0));

        let page1 = load_accounts(&pool, None, 1, 2).await.expect("page 1");
        assert_eq!(page1.total, 3);
        assert_eq!(page1.items.len(), 2);
        let page2 = load_accounts(&pool, None, 2, 2).await.expect("page 2");
        assert_eq!(page2.total, 3);
        assert_eq!(page2.items.len(), 1);

        // `q` filters the account list by username/display_name.
        let filtered = load_accounts(&pool, Some("alice a"), 1, 10)
            .await
            .expect("filtered accounts");
        assert_eq!(filtered.total, 1);
        assert_eq!(filtered.items[0].user_id, alice);

        // Catalog list: newest `created_at` first, offset-paginated.
        let catalog = load_backups(&pool, None, 1, 2).await.expect("backups p1");
        assert_eq!(catalog.total, 3);
        assert_eq!((catalog.page, catalog.page_size), (1, 2));
        assert_eq!(catalog.items.len(), 2);
        assert_eq!(catalog.items[0].user_id, bob);
        assert_eq!(catalog.items[0].username, format!("bob-{bob}"));
        assert_eq!(catalog.items[0].backup.backup_id, uid(7203));
        assert_eq!(catalog.items[0].backup.label.as_deref(), Some("nightly"));
        assert_eq!(
            (
                catalog.items[0].backup.entity_count,
                catalog.items[0].backup.total_bytes
            ),
            (2, 300)
        );
        assert_eq!(catalog.items[0].backup.datasets.len(), 1);
        assert_eq!(
            catalog.items[0].backup.datasets[0].dataset,
            "notes.documents"
        );
        assert_eq!(catalog.items[0].backup.datasets[0].entities, 2);
        assert_eq!(catalog.items[0].backup.datasets[0].bytes, 300);
        assert_eq!(catalog.items[1].backup.backup_id, uid(7202));

        let catalog2 = load_backups(&pool, None, 2, 2).await.expect("backups p2");
        assert_eq!(catalog2.total, 3);
        assert_eq!(catalog2.items.len(), 1);
        assert_eq!(catalog2.items[0].backup.backup_id, uid(7201));

        let alice_catalog = load_backups(&pool, Some("alice"), 1, 20)
            .await
            .expect("filtered backups");
        assert_eq!(alice_catalog.total, 2);
        assert!(alice_catalog.items.iter().all(|row| row.user_id == alice));
        assert_eq!(
            load_backups(&pool, Some("zzz"), 1, 20)
                .await
                .expect("no match")
                .total,
            0
        );

        // Account detail carries the catalog block (aggregates + newest items).
        let detail = load_account_detail(&pool, &alice)
            .await
            .expect("alice detail");
        assert_eq!(detail.backups.count, 2);
        assert_eq!(detail.backups.total_bytes, 150);
        assert_eq!(detail.backups.items.len(), 2);
        assert_eq!(detail.backups.items[0].backup_id, uid(7202));
        assert_eq!(detail.backups.items[1].backup_id, uid(7201));
        let dave_detail = load_account_detail(&pool, &dave)
            .await
            .expect("dave detail");
        assert_eq!(dave_detail.backups.count, 0);
        assert_eq!(dave_detail.backups.total_bytes, 0);
        assert!(dave_detail.backups.items.is_empty());

        // Real wire sample for the console contract (visible with --nocapture).
        println!(
            "admin backup page: {}",
            serde_json::to_string_pretty(&catalog).expect("serialize backup page")
        );
        println!(
            "account detail backups: {}",
            serde_json::to_string_pretty(&detail.backups).expect("serialize backups block")
        );
    }

    #[sqlx::test]
    #[ignore = "requires Postgres (set DATABASE_URL)"]
    async fn account_detail_backup_block_keeps_newest_ten(pool: PgPool) {
        let account = seed_user(&pool, "many-backups", None).await;
        let now = Utc::now();
        for index in 0..11i64 {
            seed_backup(
                &pool,
                &account,
                &uid(7300 + index as u128),
                now - chrono::Duration::minutes(index),
                None,
                10 + index,
            )
            .await;
        }

        let detail = load_account_detail(&pool, &account).await.expect("detail");
        assert_eq!(detail.backups.count, 11, "the block counts every row");
        assert_eq!(detail.backups.total_bytes, 165);
        assert_eq!(detail.backups.items.len(), 10, "items are capped at 10");
        assert_eq!(detail.backups.items[0].backup_id, uid(7300));
        assert_eq!(detail.backups.items[9].backup_id, uid(7309));

        // The overview/account aggregates still see all 11 rows.
        let overview = load_overview(&pool).await.expect("overview");
        assert_eq!(overview.totals.backups, 11);
        assert_eq!(overview.totals.backup_bytes, 165);
        let accounts = load_accounts(&pool, None, 1, 10).await.expect("accounts");
        assert_eq!(accounts.items.len(), 1);
        assert_eq!(
            (accounts.items[0].backups, accounts.items[0].backup_bytes),
            (11, 165)
        );
    }
}
