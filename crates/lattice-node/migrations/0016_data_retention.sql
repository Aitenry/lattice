-- 0016_data_retention.sql — change-history retention (pruning + `min_cursor` floor)
--
-- `data_changes` grew forever (one row per applied change per account) and `data_batches` kept every
-- stored batch outcome forever. This migration adds the storage needed by the retention job:
--
--   * `data_account_seq.min_cursor` — the per-account retention floor. It is the oldest `seq` a
--     client may still pull incrementally without rebuilding from a snapshot (`0` = nothing has ever
--     been pruned). A pull with `cursor + 1 < min_cursor` returns that floor so the client falls back
--     to `GET /v1/data/snapshot` (client `sync-engine.ts` already implements the fallback).
--   * retention scan indexes — the per-account pruning job looks up the first change row inside the
--     retention window (`created_at >= cutoff`) and expired stored batch outcomes.
--
-- **Why a prefix, not per-entity rows.** The client verifies that a returned page starts at
-- `cursor + 1` and is dense (`sync-engine.ts` rejects any hole as a protocol error). Deleting
-- individual superseded rows would therefore break every client whose cursor is behind the hole.
-- Pruning deletes one contiguous prefix per account (`seq <= floor`) and publishes `min_cursor =
-- floor + 1`; the retained suffix `floor + 1..next_seq` stays dense. Heads (`data_entity_heads`)
-- are the authoritative current state and are never pruned, so snapshots stay complete. A client at
-- or above the floor keeps pulling contiguously; a client below it rebuilds from the snapshot,
-- whose per-dataset replace applies omissions as deletes.
--
-- Migration discipline (⑥ §8): forward only; idempotent and re-entrant (IF NOT EXISTS). Never edit
-- an already-applied migration (`_sqlx_migrations` checksums); add a new file instead.

-- ---------- per-account retention floor ----------
alter table data_account_seq
  add column if not exists min_cursor bigint not null default 0 check (min_cursor >= 0);

-- ---------- retention scans ----------
-- Pruning needs "the first row still inside the retention window" per account and "expired stored
-- batch outcomes" per account.
create index if not exists data_changes_retention_idx
  on data_changes (account_id, created_at);
create index if not exists data_batches_retention_idx
  on data_batches (account_id, created_at);
