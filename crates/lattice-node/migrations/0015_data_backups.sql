-- 0015_data_backups.sql — account-scoped backup catalog (`/v1/data/backups`, metadata only)
--
-- Backups themselves live on the device that created them; the platform only keeps the **manifest
-- summary** so the web console can show what each account has backed up and how much space it
-- occupies. After creating a backup the desktop client registers one row per backup
-- (`PUT /v1/data/backups/{backup_id}`), may replace it (idempotent upsert), list its own rows and
-- delete them. The operator plane (`/v1/admin/data/*`) reads the same table.
--
-- Never stored here: backup payloads, file names, content hashes or key material. `datasets` is the
-- manifest summary the client computes (`[{"dataset":"notes.documents","entities":3,"bytes":1234},
-- ...]`); the API validates it (1..32 known dataset ids, counts/sizes bounded) before writing.
--
-- Migration discipline (⑥ §8): forward only; idempotent and re-entrant (IF NOT EXISTS).

create table if not exists data_backups (
  account_id     text not null references users(id) on delete cascade,
  -- Client-generated backup id; the catalog is unique per account (the same backup id under another
  -- account is a different row and must not be addressable from the first account).
  backup_id      uuid not null,
  device_id      text not null,                 -- device that created the backup
  created_at     timestamptz not null,          -- client-supplied backup time (API caps the future at 1 day)
  registered_at  timestamptz not null default now(),
  format_version integer not null,
  label          text,                          -- optional user label (API cap: 200 characters)
  entity_count   bigint not null,               -- total entities over the manifest (client-computed)
  total_bytes    bigint not null,               -- total bytes over the manifest (client-computed)
  -- Metadata-only manifest summary (counts/sizes per dataset); never payloads or hashes.
  datasets       jsonb not null,
  primary key (account_id, backup_id),
  -- Defense in depth for the API validation limits (0015 contract): signed 64-bit aggregation stays
  -- safe because every count/byte value is capped at 2^62.
  constraint data_backups_format_ck check (format_version between 1 and 100),
  constraint data_backups_label_ck check (label is null or char_length(label) <= 200),
  constraint data_backups_entity_count_ck check (entity_count between 0 and 4611686018427387904),
  constraint data_backups_total_bytes_ck check (total_bytes between 0 and 4611686018427387904),
  constraint data_backups_datasets_ck check (
    jsonb_typeof(datasets) = 'array' and jsonb_array_length(datasets) between 1 and 32
  )
);

-- Catalog read path: one account's backups, newest `created_at` first.
create index if not exists data_backups_account_idx
  on data_backups (account_id, created_at desc);
