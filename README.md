<p align="center">
  <img src="./assets/logo.png" alt="Lattice logo" width="128" />
</p>

<h1 align="center">Lattice</h1>

<p align="center">
  A multi-protocol, format-agnostic message transport platform — a stateless Rust node,
  a React operations console, and the deployment assets that run them.
</p>

<p align="center">
  <a href="https://github.com/Aitenry/lattice/actions/workflows/ci.yml"><img src="https://github.com/Aitenry/lattice/actions/workflows/ci.yml/badge.svg" alt="CI" /></a>
  <img src="https://img.shields.io/badge/rust-stable-dea584?logo=rust&amp;logoColor=white" alt="Rust" />
  <img src="https://img.shields.io/badge/postgresql-16-4169e1?logo=postgresql&amp;logoColor=white" alt="PostgreSQL" />
  <img src="https://img.shields.io/badge/redis-7-dc382d?logo=redis&amp;logoColor=white" alt="Redis" />
  <img src="https://img.shields.io/badge/NATS-JetStream-27aae1" alt="NATS" />
  <img src="https://img.shields.io/badge/MinIO-object%20storage-c72e49" alt="MinIO" />
  <img src="https://img.shields.io/badge/react-18.3-61dafb?logo=react&amp;logoColor=black" alt="React" />
  <img src="https://img.shields.io/badge/design-v0.19-8b5cf6" alt="Design version" />
  <img src="https://img.shields.io/badge/license-Apache--2.0-blue" alt="License" />
</p>

---

## Overview

Lattice carries **any payload over any supported protocol** — text, JSON, XML, Protobuf, MsgPack,
binary files, images, audio/video streams, or a plugin-defined format — and keeps carrying it when a
device is offline, a dependency degrades, or a download link expires.

The server is deliberately business-agnostic. Every accepted frame becomes a single **Envelope**
(id, type, content type, encoding, compression, encryption, chunks, route, metadata, payload,
sender, conversation, sequence, checksum); the pipeline validates and persists it, and the routing
layer delivers it point-to-point, to every device, or to a topic. By default the node runs
**zero-knowledge**: it routes opaque bytes and never parses payloads unless the deployment
explicitly enables `inspectable` mode.

Three cooperating pieces live in this repository:

- **Platform node** — `crates/lattice-node`, a stateless Rust service that owns protocol ingress,
  the message pipeline, routing, storage, the media plane, the admin API, and observability. The
  same crate also builds `lattice-transfer`, a separate stateless process for the download plane.
- **Operations console** — `web/`, a React + TypeScript + Ant Design single-page app. The data
  platform is its first-class area (account/dataset ciphertext footprint, sync cursors, forgotten
  entities, registered backups); the rest covers users, devices, conversations, queues, media,
  audit, plugins, formats, configuration and keys.
- **Delivery assets** — OpenAPI 3.1 and protobuf contracts, Docker Compose stacks (development,
  single-host production, HA drill), a Helm chart, production component templates, observability
  assets, and the E2E/drill scripts that verify all of it.

The shared design document is **v0.19** (draft). This repository is the **v0.1.1** implementation of
the platform side. The Tauri desktop client is specified in [`client/docs/`](client/docs/) but is
not implemented here.

---

## Features

### Protocol ingress

- **REST and SSE** under `/v1`, described by a hand-written OpenAPI 3.1 contract (115 operations
  across 97 paths) with a uniform error envelope, idempotency keys, and rate-limit headers.
- **WebSocket** at `GET /v1/ws` on the same port as REST: length-prefixed binary frames, 13
  commands, heartbeat/keepalive, per-connection bounded queues, and counted drops under backpressure.
- **MQTT 3.1.1/5 subset** for devices: QoS 0/1/2 with retransmission, persistent sessions, retained
  messages, WILL, wildcards, shared subscriptions, PSK/password authentication, TLS/mTLS, and
  per-device rate limiting.
- **Internal gRPC** (`NodeInternal`: Route, FetchChunks, Heartbeat, WatermarkSync, plus a
  `PluginSidecar` service) generated from [`proto/lattice.proto`](proto/lattice.proto), with optional
  mTLS.
- **QUIC and WebTransport** (HTTP/3) proxy ingress behind the off-by-default `quic` and
  `webtransport` features.

### Message pipeline

- One Envelope format shared by every protocol, with format detection, policy checks, deduplication,
  chunking, and checksums.
- Idempotent writes: an `Idempotency-Key` (ULID) replays the original response for 24 hours; the same
  key with a different body is a `409 CONFLICT`.
- Per-conversation sequence assignment and durable persistence in PostgreSQL, with monthly message
  partitions and scheduled maintenance.
- Large payloads are chunked into object storage (256 KiB network chunks, 8 MiB object chunks) and
  reassembled on download; multipart upload sessions have an explicit lifecycle and garbage
  collection.
- A local **WAL fallback**: when PostgreSQL rejects writes, small inline messages are appended to an
  fsync'd WAL and replayed idempotently instead of being lost.

### Delivery semantics

- Online fan-out to every registered device, cross-node forwarding through the bus, and delivery
  receipts.
- **Offline pending queues** per user, device, and topic; reconnect replays from the client's sequence
  watermark with no duplicates and no gaps.
- Topics with publish/subscribe, history replay (`before_seq` / `after_seq`), and read watermarks.
- Audit stream, dead-letter queue, purge, and a reconciliation job that cross-checks PostgreSQL,
  Redis, and object storage.
- Redis Pub/Sub by default; **NATS JetStream** can be the primary bus, with four idempotently created
  streams and automatic fallback to Redis when NATS is unreachable.

### Format adaptation and plugins

- Built-in conversions plus a gRPC sidecar protocol for external format processors.
- An optional **WASM host** (wasmtime, 64 MiB / fuel / 500 ms / concurrency 8 / circuit breaker), off
  by default and not yet wired into the request path.
- Signed plugin packages: Ed25519 verification, versioned manifests with limits, and an
  administrative review plane. Approved versions are immutable.

### Plugin hub

- A user-facing distribution plane at `/v1/hub/*` (17 operations): catalog, publish (metadata plus
  raw bytes), versions, source archives, downloads, install records, statistics, and admin review.
- SHA-256 verified packages, per-version source archives and cross-device install records (version,
  enabled state, device id). Plugin **data** is not exchanged here any more: the shipped desktop
  client syncs it through the data platform's `/v1/data` API as the `plugins.state` dataset, and the
  install-record handlers only send/receive install metadata from its point of view. The older
  `data` / `data_rev` / `include_data` install-record fields remain in the API for compatibility with
  clients that predate the retirement; they are not part of the current desktop flow.

### Data platform

- An account-scoped, zero-knowledge sync API at `/v1/data` (11 operations): capability negotiation,
  device-ordered push with persisted batch outcomes and device-epoch restart inference, a dense
  per-account pull stream with a `min_cursor` retention floor, snapshots, the full head set
  (`GET /v1/data/heads`, including delete tombstones), per-entity purge, plus two account services
  that carry no entity payloads — the vault key-escrow record (`/v1/data/key-record`) and the
  metadata-only backup catalog (`/v1/data/backups`).
- **Bounded change history.** `[data] retention_days` (default 30; `0` keeps forever) drives a daily
  `data-prune` maintenance job (its first loop iteration is the startup catch-up). It deletes one
  contiguous prefix of each account's dense change stream (`seq <= floor`), advances that account's
  `min_cursor` floor (`min_cursor = floor + 1`, monotonic, never above `next_seq`, newest row always
  kept) and drops expired stored batch outcomes. Entity heads are never pruned, so snapshots stay
  complete and a client below the floor rebuilds from `/v1/data/snapshot`. The backup **catalog** rows
  remain device-registered metadata with no server-side expiry.
- `payload`/`payload_hash` are opaque: the node stores and returns the desktop client's end-to-end
  ciphertext and never decodes, parses, compares or logs it. A purge appends an empty-payload
  tombstone, keeps `seq` dense, and a permanent forget marker blocks resurrection.
- An operator read plane at `/v1/admin/data/*` (6 operations, `admin`/`ops` only) aggregates the same
  tables: platform totals, per-account footprint and dataset breakdown, device cursors, forgotten
  markers and registered backup rows. It exposes counts, ciphertext sizes and timestamps only.
- A time-partition maintainer re-derives the `audit_log` (weekly) and `metric_snapshot` (daily)
  windows at startup and daily, so a long-running deployment never loses its hot partitions.

### Download transfer plane

- Every download endpoint answers `302 /t/{token}` — a short-lived HMAC capability bound to one
  bucket/key, filename, content type, size, and SHA-256.
- `lattice-transfer` verifies the token and **streams** the object with `Range`, `If-Range`,
  `206`/`416`, `ETag`, and `304`, endpoint failover, backpressure, and its own health/metrics.
- The node signs but never proxies object bytes, and clients never resolve object-storage addresses.
  With `[transfer] enabled = false` the legacy MinIO presigned redirect remains as the rollback path.

### Media plane

- Stream signalling as normal Envelopes, a WebSocket `stream-data` tunnel with session mapping and
  rate limits, and TURN credential issuing for direct WebRTC.
- Optional recording tee over the tunnel path into object storage, with searchable recordings and a
  manifest.

### Security

- RS256 access tokens with dual-key overlap rotation; rotating refresh tokens stored only as hashes;
  Argon2id password hashing.
- Device fingerprints bound at login and enforced on WebSocket `hello`.
- Roles `admin`, `ops`, and `user`, enforced server-side; the console only trims navigation.
- Zero-knowledge by default; `inspectable` mode requires an explicit deployment decision and a KEK.
- Secrets are injected through environment variables or a secret manager — never a TOML file,
  ConfigMap, image, or log.

### Operations and observability

- Prometheus metrics on an unauthenticated, read-only `/metrics` plus an RBAC-protected admin view;
  Grafana dashboard and alert rules ship in [`deploy/observability/`](deploy/observability/).
- A shared live-snapshot module feeds the console's SSE stream (`online` 1 s, `node` 2 s, `deps` 5 s)
  instead of per-connection polling.
- Optional OTLP/gRPC tracing (`otel` feature), structured logs, degradation decisions surfaced in
  `/v1/ready`, node drain, and partition/retention jobs.

### Console

- A **two-level navigation (area → page)** led by the **data platform**, so no destination is
  more than two clicks away: data overview (platform totals, dataset table, top accounts,
  backup counts/bytes), account data with per-account detail (dataset breakdown, device
  cursors, escrowed key-record presence, newest registered backups), datasets, device cursors,
  forgotten records, and a backup directory built from the device-registered manifests
  (per-dataset breakdown drawer, account/device/time/size columns).
- The other five areas cover messaging & delivery (conversations, message search, broadcast topics,
  offline queue, delivery failures), users & devices, plugins & formats (repository, review, server
  plugins, file formats), operations (live dashboard, server nodes, media recordings, audit log) and
  platform settings (dynamic config, key management). Plugin **data** snapshots are not browsable
  anywhere; the plugin pages keep install/version/review metadata only.
- A regular `user` lands on the plugin repository (`/hub`); operators/admins land on the data
  overview (`/data`), and the `/v1/admin/data/*` read plane is gated to `admin`/`ops` server-side.
- Single-flight JWT refresh, SSE with exponential backoff, role-aware navigation, English source plus
  a Simplified Chinese overlay, and light/dark themes.

---

## Architecture

```mermaid
flowchart LR
    Client["Clients<br/>desktop · web · devices"]
    Console["Operations console<br/>React + Ant Design"]
    Edge["Reverse proxy / load balancer<br/>nginx · ingress"]

    subgraph Node["lattice-node · stateless, horizontally scalable"]
        direction LR
        Ingress["Ingress<br/>REST · WS · MQTT · gRPC · QUIC"]
        Pipeline["Pipeline<br/>validate · dedup · chunk · persist"]
        Routing["Routing<br/>online · offline · topics · media"]
        Ingress --> Pipeline --> Routing
    end

    PG[("PostgreSQL 16<br/>users · messages · audit")]
    Redis[("Redis 7<br/>sessions · pending · sequence")]
    S3[("MinIO<br/>large · media · cold · plugins")]
    NATS[("NATS JetStream<br/>optional bus")]
    Transfer["lattice-transfer<br/>stateless download plane"]

    Client -->|"REST · SSE · WS · gRPC · MQTT · QUIC"| Edge
    Console -->|"REST /v1 · SSE /v1/admin/stream"| Edge
    Edge --> Ingress

    Pipeline --> PG
    Pipeline --> S3
    Routing --> PG
    Routing --> Redis
    Routing <-->|"route · broadcast"| NATS
    Routing -->|"302 /t/{token}"| Transfer
    Transfer -->|"Range streaming"| S3
```

### Request lifecycle

1. **Ingress** decodes the protocol into a frame or Envelope and authenticates the caller (JWT, MQTT
   credentials/PSK, or a QUIC/WebTransport token).
2. **Validation** enforces size and format policy, applies the zero-knowledge boundary, and
   deduplicates by message id or idempotency key.
3. **Persistence** commits the message, its dedup record, and the conversation sequence in one
   transaction; large payloads go to object storage and leave a chunk index behind.
4. **Routing** resolves online sessions through the local hub (or the bus for another node) and falls
   back to per-device/topic pending queues when nobody is connected.
5. **Acknowledgment** returns a receipt with the assigned sequence; failures surface as a typed error
   envelope, not a dropped frame.
6. **Replay** starts from the client's watermark after reconnect, and the reconciliation job compares
   PostgreSQL, Redis, and object storage afterwards.

### State and dependencies

| Component | Holds | Failure behavior |
| --- | --- | --- |
| PostgreSQL 16 | Users, devices, conversations, messages (monthly partitions), dedup, chunks index, delivery audit, watermarks, plugin hub tables | Writes fall back to the local WAL for small inline messages; `/v1/ready` reports the degradation |
| Redis 7 | Connection/session indices, online state, pending queues, sequence watermarks, dedup cache, media stream sessions | Reconnect paths degrade; the bus falls back to paused broadcast instead of dropping silently |
| MinIO (S3) | Four buckets: `lattice-large`, `lattice-media`, `lattice-cold`, `lattice-plugins` | Large uploads and downloads fail explicitly; the message plane keeps running |
| NATS JetStream | Optional cross-node `route` / `broadcast` streams, audit and media consumers | Automatic fallback to Redis Pub/Sub with a warning |
| coturn | TURN allocations for media | Direct WebRTC paths and the WS tunnel remain available |

Delivery is **at-least-once** on the wire and **effectively-once** at the application boundary:
server-side dedup, per-conversation sequence numbers, client acknowledgments, and watermark-based
replay remove duplicates and gaps. The replication and failover scripts in `scripts/` exercise the
degradation matrix rather than assuming it.

---

## Tech stack

| Layer | Technology |
| --- | --- |
| Language | Rust (edition 2021), stable toolchain |
| HTTP / API | [axum](https://github.com/tokio-rs/axum) 0.7, tower-http 0.5, hand-written OpenAPI 3.1 |
| Async runtime | [Tokio](https://tokio.rs/) 1 |
| Database | [PostgreSQL](https://www.postgresql.org/) 16 + [sqlx](https://github.com/launchbadge/sqlx) 0.8 (compile-time checked, embedded migrations) |
| Hot state | [Redis](https://redis.io/) 7 |
| Object storage | [MinIO](https://min.io/) / any S3-compatible store (SigV4) |
| Bus | Redis Pub/Sub, [NATS JetStream](https://nats.io/) (optional primary) |
| Internal RPC | [tonic](https://github.com/hyperium/tonic) 0.12 + prost 0.13, optional mTLS |
| MQTT | Hand-written 3.1.1/5 subset over tokio-rustls (PSK, TLS/mTLS, QoS 0/1/2) |
| QUIC / HTTP3 | [quinn](https://github.com/quinn-rs/quinn) 0.11, [wtransport](https://github.com/biagioT/wtransport) 0.7 (features) |
| Plugins | gRPC sidecar + optional [wasmtime](https://wasmtime.dev/) 49 host, Ed25519 signatures |
| Auth | RS256 JWT (`jsonwebtoken`), Argon2id, dual-key rotation |
| Metrics | `prometheus` 0.13, Grafana dashboard, alert rules, optional OTLP/gRPC |
| Console | [React](https://react.dev/) 18.3 + [TypeScript](https://www.typescriptlang.org/) 5.6 + [Ant Design](https://ant.design/) 5.21, [Vite](https://vite.dev/) 5.4, Axios |
| Packaging | Docker Compose (dev / prod / HA), multi-stage Dockerfiles, [Helm](https://helm.sh/) 3 chart |
| Verification | GitHub Actions (`cargo check`/`test`, web build, Helm lint/render, observability assets), 100+ E2E, chaos and drill scripts |

---

## Repository layout

```
.
├── crates/
│   ├── lattice-core/            Shared types: Envelope, frames, IDs, keys, protocol constants (no I/O)
│   ├── lattice-plugins/         Manifest, registry, sidecar client, conversion, signatures, WASM host
│   └── lattice-node/            Platform node runtime + the `lattice-transfer` binary
│       ├── migrations/          16 embedded SQL migrations, applied at startup under a lock
│       └── src/                 transport, pipeline, routing, store, auth, admin, hub, data, transfer, live, jobs
├── web/                         Operations console (React 18, TypeScript, Ant Design, Vite)
├── deploy/
│   ├── compose/                 dev.yaml, prod.yaml (single host), ha-dev.yaml (drills)
│   ├── config/                  dev.toml, prod.toml
│   ├── helm/lattice/            Chart: HPA, PDB, NetworkPolicy, ingress, TLS, backup, PITR, canary
│   ├── production/              Patroni/etcd, Redis Sentinel, NATS, MinIO, TLS, backup, runbooks
│   ├── observability/           Prometheus scrape config + alert rules, Grafana dashboard
│   ├── coturn/                  TURN deployment assets
│   └── Dockerfile.node, Dockerfile.web
├── openapi/                     OpenAPI 3.1 contract, coverage and conventions
├── proto/                       Internal gRPC contract
├── platform/docs/               Platform design docs ②⑤⑥
├── platform/plan/               18 implementation plans + REMAINING.md
├── client/docs/                 Client design docs ①③④ (client not implemented here)
├── perf/                        Load, offline, reconciliation and disaster-recovery reports
├── scripts/                     E2E, chaos, failover and drill scripts + local self-check
├── assets/logo.png
├── Lattice-Design.md            Overall design, v0.19
└── Lattice-Architecture.mermaid Layered architecture diagram
```

---

## Getting started

### Prerequisites

| Tool | Version | Needed for |
| --- | --- | --- |
| Rust | stable (edition 2021) | Node, transfer plane, tests |
| Node.js + npm | 22 / 10 | Console build, E2E scripts (Node 22 built-ins only) |
| Docker Engine + Compose v2 | current | Development and production stacks |
| Helm + Python | 3.16 / 3.12 | Chart rendering and observability validation |
| Cargo vendor tree | generated once | Offline node image build (`cargo-vendor2/`) |

### Full development stack

The node image builds offline from a generated vendor tree. On a fresh checkout, create it once
(network access or a populated Cargo cache is required):

```bash
cargo vendor cargo-vendor2
```

Then start the stack:

```bash
docker compose -f deploy/compose/dev.yaml up -d --build
```

| Entry point | Address |
| --- | --- |
| Console (nginx, proxies `/v1` and `/t/`) | http://127.0.0.1:8088 |
| Node REST and WebSocket | http://127.0.0.1:8080 |
| Internal gRPC (plaintext in development) | `127.0.0.1:9090` |
| Transfer plane (direct, for debugging) | http://127.0.0.1:8090 |
| MinIO S3 API / console | http://127.0.0.1:9000 / http://127.0.0.1:9001 |
| Metrics (node / transfer) | http://127.0.0.1:9100/metrics, http://127.0.0.1:9101/metrics |
| MQTT gateway | `127.0.0.1:1883` |
| NATS client / monitoring | `127.0.0.1:4222`, http://127.0.0.1:8222/healthz |
| TURN (optional profile) | `127.0.0.1:3478` (UDP/TCP) |

Health checks are `GET /v1/health` and `GET /v1/ready` on the node, and `GET /healthz` /
`GET /readyz` on the transfer plane. The stack creates its buckets on first start; no init container
is involved.

The development stack bootstraps an administrator account. The local default is `admin` /
`lattice_dev_admin_pw`, defined in [`deploy/config/dev.toml`](deploy/config/dev.toml). It is a local
development credential only: change the bootstrap password and rotate it before exposing any
environment. There is no self-registration; further accounts are created under **Users → New
account** (`POST /v1/admin/users`).

Download endpoints (`/v1/hub/.../download`, large messages, chunks, recordings) answer
`302 /t/{token}` — same-origin relative, or absolute when `[transfer] public_base_url` is configured.
The transfer service streams the object with `Range` support. With `[transfer] enabled = false` the
legacy MinIO presigned redirect is kept.

### Run the node on the host

```bash
# Middleware only
docker compose -f deploy/compose/dev.yaml up -d pg redis minio

# dev.toml uses compose service names, so point the overrides at localhost
export LATTICE__PG__URL='postgres://lattice_app:lattice_dev_pw@127.0.0.1:5432/lattice?sslmode=disable'
export LATTICE__REDIS__URL='redis://127.0.0.1:6379'
export LATTICE__S3__ENDPOINT='http://127.0.0.1:9000'
export LATTICE__AUTH__KEY_DIR="$PWD/.dev/keys"

cargo run -p lattice-node -- --config deploy/config/dev.toml

# The transfer plane is a separate, stateless process (same crate and image)
cargo run -p lattice-node --bin lattice-transfer -- --config deploy/config/dev.toml
```

The key directory is created on first start and receives an RS256 key pair. In production, mount the
key pair from a secret store instead of generating it in the container. Set
`LATTICE__TRANSFER__PUBLIC_BASE_URL` only when the transfer service is reached on a different origin
than the console.

### Console development

```bash
cd web
npm ci
npm run dev
```

The dev server listens on http://127.0.0.1:5173 and proxies `/v1` to `http://127.0.0.1:8080`.
Override the target with `VITE_API_TARGET`; see [`web/.env.example`](web/.env.example). For a
production build, serve `web/dist` behind a same-origin proxy that forwards `/v1` — including the
WebSocket upgrade on `/v1/ws` — and `/t/` to the transfer plane.

### Verify a running stack

```bash
docker compose -f deploy/compose/dev.yaml ps
curl -fsS http://127.0.0.1:8080/v1/health
curl -fsS http://127.0.0.1:8080/v1/ready
curl -fsS http://127.0.0.1:8090/readyz

# Downloads must redirect to the transfer plane; an invalid token must be 404, not 500
TOKEN=$(curl -fsS -X POST http://127.0.0.1:8088/v1/auth/login \
  -H 'Content-Type: application/json' \
  -d '{"username":"admin","password":"lattice_dev_admin_pw"}' \
  | python -c 'import json,sys; print(json.load(sys.stdin)["access_jwt"])')
curl -s -D- -o /dev/null -H "Authorization: Bearer $TOKEN" \
  http://127.0.0.1:8088/v1/hub/plugins/task-planner/versions/0.1.1/download | grep -i '^location:'
curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8088/t/not-a-token   # 404
```

---

## Configuration

The node reads a TOML file from `--config` or `LATTICE_CONFIG`, then applies environment overrides in
the form `LATTICE__{SECTION}__{FIELD}`. Environment variables take precedence and are the supported
way to inject production secrets.

| Source | Purpose |
| --- | --- |
| [`deploy/config/dev.toml`](deploy/config/dev.toml) | Development defaults; mirrors the embedded sample configuration |
| [`deploy/config/prod.toml`](deploy/config/prod.toml) | Single-host production profile |
| [`deploy/production/config/production.toml.example`](deploy/production/config/production.toml.example) | Production template with secret placeholders |
| `crates/lattice-node/migrations/` | Embedded migrations, applied at startup under an advisory lock |

`lattice-transfer` reads the same file and uses `[transfer]` (secret, listen address, limits, cache
policy) plus `[s3]`. Optional features are off by default and must be enabled at build time:

| Feature | Effect | Notes |
| --- | --- | --- |
| `quic` | QUIC listener and proxy relay | Pulls in `quinn` and `rcgen` |
| `webtransport` | WebTransport gateway over HTTP/3 | Implies `quic`; bridges browser streams |
| `wasm-host` | WASM plugin runtime | Host is usable; request-path integration is limited |
| `otel` | OTLP/gRPC trace export | No global tracer is registered without it |

```bash
cargo build -p lattice-node --features quic,webtransport
```

---

## Build and test

```bash
# Backend
cargo check --workspace --all-targets
cargo test --workspace

# Console
cd web
npm ci
npm run build     # TypeScript check + production bundle
npm run verify    # the same checks through scripts/verify.mjs
```

Documentation and contract gates (no services required):

```bash
python scripts/check-docs.py          # design doc set, links, version alignment
python scripts/openapi-diff.py        # routable API surface vs openapi/lattice.openapi.yaml
helm lint deploy/helm/lattice
helm template lattice deploy/helm/lattice -n lattice > /tmp/helm-rendered.yaml
python .tooling/helm-validate.py /tmp/helm-rendered.yaml
```

Windows/PowerShell users have a one-command local suite that runs the document gates, `cargo test`,
the web build, Helm/observability checks, and the E2E suites (including backup/restore and failover
drills) against the local stack:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\check-all.ps1
```

The E2E scripts under `scripts/` use only Node 22 built-ins (`fetch`, `WebSocket`) and Python 3's
standard library, so they need no npm or pip install. CI runs `cargo check`/`cargo test`, the console
build, Helm lint/render validation, and the observability asset assertions
([`.github/workflows/ci.yml`](.github/workflows/ci.yml)).

---

## Deployment

| Asset | Scope |
| --- | --- |
| [`deploy/compose/dev.yaml`](deploy/compose/dev.yaml) | Single-host development stack: PostgreSQL, Redis, MinIO, NATS, node, transfer, console, optional TURN profile |
| [`deploy/compose/prod.yaml`](deploy/compose/prod.yaml) | Isolated single-host production profile with generated secrets, password-protected middleware, NATS JetStream, writable WAL volume, and only the console published off loopback |
| [`deploy/compose/ha-dev.yaml`](deploy/compose/ha-dev.yaml) | Multi-node development stack behind a load balancer for failover drills |
| [`deploy/helm/lattice`](deploy/helm/lattice/README.md) | Helm chart: HPA, PodDisruptionBudget, NetworkPolicy, ingress, TLS/mTLS mounts, backup, PITR CronJob, ServiceMonitor, optional canary |
| [`deploy/production/`](deploy/production/README.md) | Component templates for Patroni/etcd, NATS JetStream, Redis Sentinel, MinIO erasure coding, TLS, backup and recovery, with runbooks |
| [`deploy/observability/`](deploy/observability/README.md) | Prometheus scrape configuration, alert rules, Grafana dashboard |
| `deploy/Dockerfile.node`, `deploy/Dockerfile.web` | Offline node image (builds both binaries, UID 10001) and static console image |

Seed the single-host profile with:

```powershell
pwsh -File deploy/migrate/init-prod.ps1   # secrets, images, stack, readiness
node deploy/migrate/seed.mjs              # users, latest plugin versions, install data
```

The production templates in `deploy/production/` are infrastructure **starting points**, not a
turnkey cluster. They are intentionally explicit about which topology properties and drills still
require validation in the target environment.

---

## API contracts

| Artifact | Scope |
| --- | --- |
| [`openapi/lattice.openapi.yaml`](openapi/lattice.openapi.yaml) | 115 HTTP operations across 97 paths, plus `x-ws` (13 commands), `x-mqtt-gateway`, `x-grpc-services`, and provenance extensions. Includes the device-facing `[data]` API (`/v1/data`, 11 operations incl. `GET /v1/data/heads`) and the operator data read model (`/v1/admin/data`, 6 operations) |
| [`proto/lattice.proto`](proto/lattice.proto) | Internal `NodeInternal` and `PluginSidecar` gRPC services |
| [`openapi/README.md`](openapi/README.md) | Coverage table, conventions, and validation notes |
| [`crates/README.md`](crates/README.md) | Crate layout, node modules, run and test notes |
| [`web/README.md`](web/README.md) | Console architecture, page-to-API mapping, and UI conventions |

Conventions enforced across the contract:

- **Authentication** — `Authorization: Bearer <access-jwt>`; probes, login, refresh, the WebSocket
  upgrade, and the internal metrics endpoint are the only unauthenticated operations.
- **Idempotency** — optional `Idempotency-Key` (ULID) on every write, 24-hour retention, replay
  marked with `Idempotent-Replay: true`.
- **Pagination** — cursor endpoints (`before_seq`, `after_seq`, `limit`) and offset endpoints
  (`page`, `page_size`), both wrapped as `{items, next_cursor?, total?}`.
- **Errors** — `{code, message, envelope_id?, details?, trace_id}` with the codes `AUTH_FAIL`,
  `FORBIDDEN`, `NOT_FOUND`, `CONFLICT`, `PROTOCOL`, `TOO_LARGE`, `FORMAT`, `RATE`, `QUOTA`,
  `PLUGIN`, `INTERNAL`.
- **Rate limits** — `X-RateLimit-*` and `X-Quota-Storage-*` headers, `Retry-After` on `429`/`503`.
- **Versioning** — the path carries the major version; additive changes stay on `/v1`.

---

## Performance and reliability

The committed reports in [`perf/`](perf/README.md) record what was actually executed, with raw
outputs, and list the scenarios that were **not** executed rather than fabricating numbers:

| Scenario | Measured result |
| --- | --- |
| Single-node WS/REST load (10 connections, 200 msg/s, 10 s, 256 B, 10-member group) | 2000/2000 receipts, 0 errors, ≈200 msg/s, p50 51 ms, p95 59 ms, p99 62–70 ms |
| Offline redelivery (40 queued messages, reconnect) | 40/40 replayed, sequences 1–50 contiguous, 0 duplicates, 0 gaps, pending depth 0 after ack |
| Downlink backpressure (1600 × 16 KiB into a non-reading socket) | Drops counted (906/936/902 across probes), link alive after the flood, no residual rows |
| PostgreSQL / Redis / object-storage reconciliation | `FAIL=0` (2 known historical warnings) |
| PostgreSQL backup/restore and WAL + PITR drills | Documented run IDs with per-check PASS counts |

These are single-node development-environment measurements on one Windows host (2026-11-21), not an
SLO certification. Large-scale scenarios — 50k connection storms, ≥10k msg/s, cluster linearity,
10 GB × 50 file transfers, 50k offline users — are explicitly listed as not executed in
[`perf/README.md`](perf/README.md).

---

## Project status

| Item | Value |
| --- | --- |
| Design document | **v0.19** draft |
| Platform implementation | `0.1.1` (node, transfer plane, console, deployment assets) |
| Platform plan ledger | 161 acceptance items — 123 complete, 32 partial, 6 open; 9 executable work packages remaining ([`platform/plan/`](platform/plan/README.md), [`REMAINING.md`](platform/plan/REMAINING.md)) |
| Desktop client | Specified in [`client/docs/`](client/docs/), not implemented in this repository |

Known boundaries, stated so they are not mistaken for missing documentation:

- **QUIC, WebTransport, WASM host, and OTLP tracing** are off by default and require feature flags;
  the WASM request path is not fully wired yet.
- The **transfer plane covers downloads only**. Multipart upload part URLs are still presigned
  object-storage URLs, so `[s3] public_endpoint` must remain client-reachable for uploads.
- **MQTT is a 3.1.1/5 subset** — topic mapping, QoS 0/1/2, sessions, retained messages, and WILL are
  supported; it is not a general-purpose broker.
- The **production templates** are reviewed starting points; multi-host validation remains an
  operator responsibility.
- The **data platform is account-scoped and metadata-light**: `/v1/data` stores the desktop client's
  opaque ciphertext, while the backup catalog registers only manifest summaries (datasets, counts,
  sizes, device, time) — backup content never leaves the device. The **change stream is bounded** by
  `[data] retention_days` (default 30; `0` = keep forever) and the daily `data-prune` job, which keeps
  a contiguous retained suffix and publishes a monotonic `min_cursor` floor; entity heads are never
  pruned. The **backup catalog has no server-side expiry** yet, so catalog rows (not change history)
  still grow with device registrations until the device unregisters them.
- `lattice_backpressure_dropped_total` only appears in `/v1/admin/metrics` after the first real drop.

---

## Security model

- **Zero-knowledge by default.** The service does not decrypt or parse message payloads. Content
  inspection requires an explicit `inspectable` deployment mode with a key-encryption key.
- **Tokens.** Access tokens are short-lived RS256 JWTs; refresh tokens rotate and are stored only as
  hashes. Signing keys support a dual-key overlap window during rotation, and production keys come
  from a secret store.
- **Devices.** A device fingerprint is bound at login and enforced on the WebSocket handshake.
- **Authorization.** Roles `admin`, `ops`, and `user` are enforced by the server; the least-privileged
  role is scoped to its own profile, devices, conversations, messages, topics, and plugin
  submissions.
- **Plugins.** Packages are signature-verifiable and SHA-256 checked. A user-published plugin becomes
  visible to others only after administrative approval, and approved versions are immutable.
- **Secrets.** Environment variables or a secret manager only — never a TOML file, ConfigMap, image,
  or log.

---

## Documentation

| Document | Scope |
| --- | --- |
| [`Lattice-Design.md`](Lattice-Design.md) | Overall design: architecture, domain model, Envelope, mechanisms, data model, SLOs, roadmap (**v0.19**) |
| [`Lattice-Architecture.mermaid`](Lattice-Architecture.mermaid) | Layered architecture diagram |
| [`client/docs/Lattice-Client-Implementation.md`](client/docs/Lattice-Client-Implementation.md) | ① How the Tauri client is implemented |
| [`client/docs/Lattice-Client-Interface.md`](client/docs/Lattice-Client-Interface.md) | ③ Client interface contract: SDK, commands/events, server subset, WebSocket usage |
| [`client/docs/Lattice-Client-Database-Design.md`](client/docs/Lattice-Client-Database-Design.md) | ④ Client local data model: SQLCipher schema, migrations, lifecycle |
| [`platform/docs/Lattice-Platform-Implementation.md`](platform/docs/Lattice-Platform-Implementation.md) | ② How the platform is implemented: node cluster, storage, bus, console |
| [`platform/docs/Lattice-Platform-Interface.md`](platform/docs/Lattice-Platform-Interface.md) | ⑤ Platform interface contract: REST, WS, gRPC, MQTT, SSE, errors, idempotency, pagination |
| [`platform/docs/Lattice-Platform-Database-Design.md`](platform/docs/Lattice-Platform-Database-Design.md) | ⑥ Platform data model: PostgreSQL DDL, Redis keys, MinIO layout, NATS streams |
| [`platform/plan/`](platform/plan/README.md) | 18 work plans with acceptance evidence, plus the remaining-work ledger |
| [`crates/README.md`](crates/README.md), [`web/README.md`](web/README.md), [`deploy/README.md`](deploy/README.md) | Module-level implementation and operations notes |

The cross-document authorities are explicit: values come from design §17, interfaces from ⑤,
data models from ⑥, and implementation from ①/②. `scripts/check-docs.py` enforces the document set,
relative links, and version alignment, and runs as part of the local self-check.

---

## License

[Apache-2.0](LICENSE) © [Aitenry](https://github.com/Aitenry)

Every artifact released from this repository — the Rust crates, the web console package, the Helm
chart, the OpenAPI contract and the container images — carries the same Apache-2.0 license; see
[`NOTICE`](NOTICE) for the attribution notice.
