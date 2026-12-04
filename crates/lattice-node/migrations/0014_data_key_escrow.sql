-- 0014_data_key_escrow.sql — one account-scoped vault key escrow record (`/v1/data/key-record`)
--
-- A vault master key (MK) normally exists only on the device that created the vault. To let a
-- second computer decrypt the account's synced payloads after signing in, the client wraps the MK
-- under a key derived from the **account password** and stores the resulting opaque record here
-- (client: `src/main/data-platform/vault/key-escrow.ts`).
--
-- Invariants:
--   * at most one record per account (primary key on `account_id`);
--   * the value is **opaque** to the server: it is the client's authenticated ciphertext
--     (`rytenbench.vault-escrow` JSON) and is stored/returned verbatim, never decoded, parsed,
--     compared or logged;
--   * the size cap (4 KiB) matches the client contract; the real record is ~400 bytes.
--
-- Migration discipline (⑥ §8): forward only; idempotent and re-entrant (IF NOT EXISTS).

create table if not exists data_key_records (
  account_id text primary key references users(id) on delete cascade,
  -- Opaque, already-encrypted client record (see the module comment above).
  record     text not null,
  updated_at timestamptz not null default now(),
  constraint data_key_records_size_ck check (octet_length(record) between 1 and 4096)
);
