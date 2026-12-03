-- 0013_data_platform.sql — account-scoped data platform change log (`/v1/data` contract)
--
-- The desktop client (RytenBench) keeps its local datasets and reconciles them through the
-- `/v1/data` endpoints (client RFC §5). This migration stores the server half:
--
--   * `data_changes`          — the account-scoped change stream (ordered by a per-account `seq`);
--   * `data_entity_heads`     — the current version of every entity (conflict detection + snapshot);
--   * `data_account_seq`      — the per-account sequence allocator (see "dense seq" below);
--   * `data_devices`          — per (account, device) batch watermark + device epoch;
--   * `data_batches`          — the stored outcome of an already-processed device batch (replay);
--   * `data_forgotten_entities` — per-entity "forget" markers (purged entities must never come back).
--
-- **Dense `seq`.** The client requires a pull page to start at `cursor + 1` and be contiguous
-- (`sync-engine.ts` rejects a hole as a protocol error), i.e. every account's change sequence must
-- be dense. A global `bigserial` cannot provide that: the values of different accounts interleave,
-- so each account would see holes. `seq` is therefore a 64-bit value allocated from
-- `data_account_seq.next_seq` inside the same transaction that writes the change rows. A rolled
-- back push rolls the counter back too, so the stream stays dense; the column is the per-account
-- equivalent of a bigserial.
--
-- **Payloads are opaque.** `payload` / `payload_hash` are never decoded, parsed or logged by the
-- server: `payload` is the client's end-to-end encrypted envelope (or canonical JSON in plain mode)
-- and `payload_hash` is its `sha256:<hex>` integrity digest. The only server-generated payload is
-- the empty tombstone written by a forget (see `data_forgotten_entities`).
--
-- Migration discipline (⑥ §8): forward only; idempotent and re-entrant (IF NOT EXISTS).
--
-- The 13 dataset ids are enforced here as well as in `data.rs` (defense in depth). Adding a
-- dataset to the registry therefore needs a follow-up migration that widens these constraints.

-- ---------- per-account change sequence allocator (last allocated seq; 0 = no changes yet) ----------
create table if not exists data_account_seq (
  account_id text primary key references users(id) on delete cascade,
  next_seq   bigint not null default 0 check (next_seq >= 0),
  updated_at timestamptz not null default now()
);

-- ---------- account-scoped change log (dense seq, opaque payload) ----------
create table if not exists data_changes (
  account_id   text not null references users(id) on delete cascade,
  seq          bigint not null,                 -- dense per account, allocated from data_account_seq
  op_id        text not null,                   -- client idempotency key; unique per account
  dataset      text not null check (dataset in (
                 'notes.documents','notes.document-links','notes.images','notes.wikis',
                 'notes.todos','notes.todo-dependencies','assistant.topics','assistant.messages',
                 'assistant.usage','assistant.schedules','assistant.schedule-runs',
                 'settings.app','plugins.state')),
  entity_id    text not null,
  op           text not null check (op in ('upsert','delete')),
  base_cursor  bigint not null default 0 check (base_cursor >= 0),
  hlc          text not null,                   -- hybrid logical clock "<wall_ms>:<counter>:<device>"
  payload      text not null,                   -- opaque: client ciphertext / canonical JSON
  payload_hash text not null,                   -- opaque: "sha256:<hex>" of the payload
  device_id    text,                            -- producing device (null for server-generated tombstones)
  device_seq   bigint,                          -- producing device batch (null for server tombstones)
  created_at   timestamptz not null default now(),
  primary key (account_id, seq),
  constraint data_changes_op_id_uk unique (account_id, op_id)
);

-- Entity history scans (forget purges every row of an entity; diagnostics).
create index if not exists data_changes_entity_idx
  on data_changes (account_id, dataset, entity_id, seq desc);
-- Device attribution / replay diagnostics (the push path itself reads `data_devices` by PK).
create index if not exists data_changes_device_idx
  on data_changes (account_id, device_id);

-- ---------- current head per entity (conflict detection + snapshot) ----------
create table if not exists data_entity_heads (
  account_id   text not null references users(id) on delete cascade,
  dataset      text not null check (dataset in (
                 'notes.documents','notes.document-links','notes.images','notes.wikis',
                 'notes.todos','notes.todo-dependencies','assistant.topics','assistant.messages',
                 'assistant.usage','assistant.schedules','assistant.schedule-runs',
                 'settings.app','plugins.state')),
  entity_id    text not null,
  seq          bigint not null,                 -- seq of the change that produced this head
  op           text not null check (op in ('upsert','delete')),
  hlc          text not null,
  payload      text not null,                   -- opaque (same conventions as data_changes)
  payload_hash text not null,
  updated_at   timestamptz not null default now(),
  primary key (account_id, dataset, entity_id)  -- also the account+dataset+entity lookup index
);

-- Snapshot read path: "all live heads of this account, optionally one dataset".
create index if not exists data_heads_snapshot_idx
  on data_entity_heads (account_id, dataset)
  where op = 'upsert';

-- ---------- per (account, device) watermark + epoch ----------
create table if not exists data_devices (
  account_id text not null references users(id) on delete cascade,
  device_id  text not null,
  epoch      integer not null default 0 check (epoch >= 0),
  last_seq   bigint not null default 0 check (last_seq >= 0),
  updated_at timestamptz not null default now(),
  primary key (account_id, device_id)          -- also the account+device lookup index
);

-- ---------- stored outcome of a processed device batch (lost-ack replay) ----------
-- Keyed by (account, device, epoch, device_seq): after a device DB wipe the client restarts at
-- device_seq 1 and the server opens a new epoch, so the old epoch's stored outcomes stay intact.
-- The JSON body is the exact response (`acked` / `duplicates` / `conflicts`) the client received.
create table if not exists data_batches (
  account_id text not null references users(id) on delete cascade,
  device_id  text not null,
  epoch      integer not null,
  device_seq bigint not null check (device_seq > 0),
  outcome    jsonb not null,
  created_at timestamptz not null default now(),
  primary key (account_id, device_id, epoch, device_seq)
);

-- ---------- forgotten entities (purged; must never be resurrected) ----------
-- A forget rewrites the entity's history to empty `op='delete'` placeholders (keeping `seq`
-- dense) and appends one tombstone change; the marker is what makes the forget permanent: it
-- keeps the entity out of snapshots and turns a re-push from an old client into an ack instead of
-- a new head.
create table if not exists data_forgotten_entities (
  account_id   text not null references users(id) on delete cascade,
  dataset      text not null check (dataset in (
                 'notes.documents','notes.document-links','notes.images','notes.wikis',
                 'notes.todos','notes.todo-dependencies','assistant.topics','assistant.messages',
                 'assistant.usage','assistant.schedules','assistant.schedule-runs',
                 'settings.app','plugins.state')),
  entity_id    text not null,
  seq          bigint not null,                 -- seq of the tombstone that made the entity disappear
  forgotten_at timestamptz not null default now(),
  primary key (account_id, dataset, entity_id)
);
