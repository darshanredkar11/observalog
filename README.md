<div align="center">

# ObservaLog `v1.0`

**Deterministic Rust-native incident intelligence, semantic log root-cause analysis, and TimescaleDB forensics.**  
No Kafka. No Redis. No LLM required in the critical path.

[Product Site](https://darshanredkar11.github.io/observalog/) &nbsp;·&nbsp; [Live Console Demo](https://darshanredkar11.github.io/observalog/app/) &nbsp;·&nbsp; [Quickstart](#native-quickstart) &nbsp;·&nbsp; [Architecture](#five-gate-pipeline) &nbsp;·&nbsp; [Connectors](#single-active-connector-hub) &nbsp;·&nbsp; [Release v1.0.0](https://github.com/darshanredkar11/observalog/releases/tag/v1.0.0)

</div>

---

## Why ObservaLog v1.0

Production incidents rarely arrive as neat OpenTelemetry JSON with unbroken trace IDs. Services log unstructured `println` messages, wrap Java/Go error chains (`Caused by:`, `: `), emit negated health lines (`"error_rate=0, retry disabled"`), and cascade across three downstream tiers inside two seconds.

ObservaLog compiles ingestion, anomaly scoring, causal graph localization, native-language semantic parsing, and durable TimescaleDB persistence into a single native Rust binary (`observalog-brain`) paired with a Swiss Bento Forensics Console (`docs/lite/dashboard`).

---

## Five-Gate Pipeline

Every raw record is committed to PostgreSQL / TimescaleDB before acknowledgment (`HTTP 202`), then flows through five durable, `SKIP LOCKED`-leased worker gates with retry backoff and crash recovery:

```mermaid
flowchart LR
  C["Active Connector<br/>(Fluent Bit · OTLP · Prom · Splunk · Webhook)"] --> R["POST /ingest/*<br/>PostgreSQL Durable Journal"]
  R --> G1["01 Normalize<br/>Canonical + Provenance"]
  G1 --> G2["02 Quality<br/>Completeness & Mismatches"]
  G2 --> G3["03 Correlate<br/>64-Batch · 200k Ring · Prose IDs"]
  G3 --> G4["04 Detect<br/>Welford + EWMA · Semantic RCA"]
  G4 --> G5["05 Reason<br/>3-Hop Graph · Cascade Folding"]
  G5 --> UI["GraphQL + WebSocket Console<br/>(/graphql · /graphql/ws)"]
```

| Gate | Core Capabilities in v1.0 | Primary Modules |
| :--- | :--- | :--- |
| **01 · Normalize** | Accepts NDJSON, JSON objects/arrays, OTLP `ExportLogsServiceRequest`, Splunk HEC, Alertmanager, and plain text; NUL-sanitized; preserves `raw_text` & provenance. | `adapter.rs`, `connectors.rs` |
| **02 · Quality** | Scores mapping completeness and surfaces missing/conflicting metadata without dropping partial or uninstrumented logs. | `gates.rs` |
| **03 · Correlate** | Batched `claim_batch(64)` worker, `200,000`-entry `CompactEvent` window with microsecond `TIMESTAMPTZ` matching, SQL fallback on eviction, and regex-free prose fallback extraction (`trace=`, `req-`, `order-`). | `queue.rs`, `correlation.rs`, `semantic_log.rs` |
| **04 · Detect** | `PureRustBaselineProvider` (per-service Welford z-score + EWMA anomaly baseline + Drain structural `template_fingerprint`) + `semantic_log` negation-guarded classifier & retry/dependency extraction. | `ml_advisory.rs`, `semantic_log.rs`, `gates.rs` |
| **05 · Reason** | Bottom-up `Caused by:` / Go error-chain extraction, `InferredDependencyCall` edges, 3-hop upstream causal graph localization, `2s` reason debounce (`LITE_REASON_DEBOUNCE_SEC`), and downstream cascade folding onto the root `incident_key`. | `graph_diagnosis.rs`, `gates.rs`, `telemetry.rs` |

---

## Native TimescaleDB Forensics Scale

ObservaLog pairs PostgreSQL 16 with native **TimescaleDB** (while degrading gracefully to plain PostgreSQL 16 if the extension is absent):

| Table | Hypertable Chunk | Compression & Indexing | Query Behavior |
| :--- | :--- | :--- | :--- |
| `lite_event_index` | `1 day` (`event_ts`) | Compressed after `7 days` (`service, tenant_id`), chunk skipping on `id` | Fast trace/service/request lookups |
| `lite_signals` | `7 days` (`event_ts`) | Compressed after `7 days` (`signal_type`) | High-throughput detector signal history |
| `lite_findings` | `30 days` (`bucket_ts`) | Compressed after `180 days` (`category`), chunk skipping on `id` & `last_seen`, `pg_trgm` GIN on `title`/`likely_cause`, JSONB GIN on `affected_services` | Keyset cursor pagination + `approximate_row_count('lite_findings')` across 1M+ findings & multi-month ranges |

> Verified locally on Homebrew PostgreSQL 16.14 + native TimescaleDB 2.32.1 across **1,000,004 findings / 4.5 months** of history: keyset pagination holds millisecond-level database latency (`db_p50` `1.0 ms` on Page 1, `1.6 ms` 4 months deep, `9.2 ms` `pg_trgm` substring filtering).

---

## Single-Active Connector Hub

To guarantee deterministic telemetry accounting, ObservaLog enforces a **single-active connector** invariant (`HTTP 409 Conflict` when hitting an inactive endpoint, live hot-switching from the Console or GraphQL without exposing secrets in the browser):

| Connector ID | Mode | Ingest Route | Backend Env Config |
| :--- | :--- | :--- | :--- |
| `kubernetes_fluentbit` | Push | `POST /ingest/raw` | `LITE_INGEST_TOKEN` |
| `prometheus` | Push + Poll | `POST /ingest/prometheus/alerts` | `LITE_PROMETHEUS_URL`, `LITE_PROMETHEUS_QUERY` |
| `splunk` | Push + Poll | `POST /ingest/splunk/hec` | `LITE_SPLUNK_URL`, `LITE_SPLUNK_TOKEN`, `LITE_SPLUNK_QUERY` |
| `otlp_http` | Push | `POST /ingest/otlp/v1/logs` | `LITE_INGEST_TOKEN` |
| `generic_webhook` | Push + Poll | `POST /ingest/webhook/{name}` | `LITE_WEBHOOK_POLL_URL`, `LITE_WEBHOOK_POLL_HEADER` |

Default active connector at boot is controlled by `LITE_ACTIVE_CONNECTOR` (defaults to `kubernetes_fluentbit`), and pollers run at `LITE_POLL_INTERVAL_SEC`.

---

## Native Quickstart

Runs natively with PostgreSQL 16 (with optional TimescaleDB extension) and Node.js 22+ — **no Docker required**:

```bash
git clone https://github.com/darshanredkar11/observalog.git
cd observalog

# Build Rust release binary + production React Forensics Console
make build

# Run full validation (cargo clippy + 130 Rust tests + Vite build + 6 Playwright specs)
make test
```

Start the local runtime against your PostgreSQL / TimescaleDB instance:

```bash
export DATABASE_URL="postgres://$USER@localhost:5432/observalog"
export LITE_INGEST_TOKEN="replace-with-random-secret-at-least-24-chars"

# Terminal 1 — Brain HTTP/GraphQL server on 0.0.0.0:4000
make run-brain

# Terminal 2 — Forensics Console on http://127.0.0.1:4173
make run-ui
```

Send a sample multi-tier causal failure to verify ingestion and semantic RCA end-to-end:

```bash
curl -fsS -X POST http://127.0.0.1:4000/ingest/raw \
  -H "Content-Type: application/x-ndjson" \
  -H "X-ObservaLog-Token: $LITE_INGEST_TOKEN" \
  -H "X-ObservaLog-Source: checkout-service" \
  --data-binary '{"timestamp":"2026-11-29T12:00:00Z","level":"ERROR","service":"checkout","message":"order-9921 failed calling payment-db: Caused by: java.sql.SQLTransactionRollbackException: deadlock detected (SQLSTATE 40P01)"}'
```

---

## Live Surfaces & APIs

| Surface | Path / Route | Purpose |
| :--- | :--- | :--- |
| **GitHub Pages Site** | `/` | Product showcase, interactive pipeline/semantic-RCA explorer, connector matrix |
| **Forensics Console** | `/app/` (`#/`, `#/gates`, `#/incidents`, `#/connectors`) | Live GraphQL + WebSocket pipeline telemetry, interactive ReactFlow causal topology, keyset historical explorer |
| **GraphQL & Subscriptions** | `POST /graphql` · `GET /graphql/ws` | Typed queries (`findings`, `gates`, `connectors`, `systemTelemetry`) & live WebSocket streams |
| **Health Check** | `GET /health` | Liveness + database readiness check |
| **Docker Compose (Optional)** | `docker-compose.yml` | Containerized stack for isolated sandbox environments |

---

## Documentation & Lab

- Deep Gate Architecture & Schema Notes: [docs/lite/README.md](docs/lite/README.md)
- Reproducible Seeded Incident Lab: [tests/incident_lab/](tests/incident_lab/) (`mega_corpus.py`, `generate.py`)
- Development & Build Targets: [Makefile](Makefile)
