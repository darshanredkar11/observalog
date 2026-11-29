use anyhow::Result;
use sqlx::PgPool;
use tracing::warn;

pub const DDL: &str = r#"
CREATE TABLE IF NOT EXISTS lite_raw_records (
    id              TEXT PRIMARY KEY,
    raw_text        TEXT NOT NULL,
    source_metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    source_key      TEXT,
    received_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX IF NOT EXISTS lite_raw_source_key_uidx
    ON lite_raw_records (source_key) WHERE source_key IS NOT NULL;
CREATE INDEX IF NOT EXISTS lite_raw_received_idx ON lite_raw_records (received_at DESC);

CREATE TABLE IF NOT EXISTS lite_gate_work (
    id           BIGSERIAL PRIMARY KEY,
    raw_id       TEXT NOT NULL REFERENCES lite_raw_records(id) ON DELETE CASCADE,
    gate_name    TEXT NOT NULL,
    payload_id   BIGINT,
    event_ts     TIMESTAMPTZ,
    state        TEXT NOT NULL DEFAULT 'pending',
    attempts     INTEGER NOT NULL DEFAULT 0,
    available_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    lease_until  TIMESTAMPTZ,
    last_error   TEXT,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (raw_id, gate_name),
    CHECK (state IN ('pending','leased','done','dead'))
);
CREATE INDEX IF NOT EXISTS lite_gate_claim_idx
    ON lite_gate_work (gate_name, state, available_at, id);

CREATE TABLE IF NOT EXISTS lite_source_identity (
    source_key  TEXT PRIMARY KEY,
    payload_id  BIGINT NOT NULL,
    first_seen  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS lite_event_payload (
    id              BIGSERIAL PRIMARY KEY,
    raw_id          TEXT NOT NULL UNIQUE,
    raw_text        TEXT NOT NULL,
    source_metadata JSONB NOT NULL,
    canonical       JSONB NOT NULL,
    provenance      JSONB NOT NULL,
    quality         JSONB NOT NULL DEFAULT '{}'::jsonb,
    stored_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS lite_event_payload_gin
    ON lite_event_payload USING GIN (canonical jsonb_path_ops);

CREATE TABLE IF NOT EXISTS lite_event_index (
    id                 BIGINT NOT NULL,
    event_ts           TIMESTAMPTZ NOT NULL,
    observed_at        TIMESTAMPTZ NOT NULL,
    service            TEXT,
    instance           TEXT,
    version            TEXT,
    environment        TEXT,
    region             TEXT,
    tenant_id          TEXT,
    severity           TEXT,
    trace_id           TEXT,
    span_id            TEXT,
    parent_span_id     TEXT,
    request_id         TEXT,
    business_entity_id TEXT,
    message_id         TEXT,
    dependency_name    TEXT,
    event_name         TEXT,
    outcome            TEXT,
    duration_ms        DOUBLE PRECISION,
    error_code         TEXT,
    source_name        TEXT,
    quality_score      DOUBLE PRECISION NOT NULL DEFAULT 0,
    quality_flags      JSONB NOT NULL DEFAULT '[]'::jsonb,
    PRIMARY KEY (event_ts, id)
);

CREATE INDEX IF NOT EXISTS lite_event_trace_time_idx
    ON lite_event_index (trace_id, event_ts DESC);
CREATE INDEX IF NOT EXISTS lite_event_request_time_idx
    ON lite_event_index (request_id, event_ts DESC);
CREATE INDEX IF NOT EXISTS lite_event_entity_time_idx
    ON lite_event_index (business_entity_id, event_ts DESC);
CREATE INDEX IF NOT EXISTS lite_event_message_time_idx
    ON lite_event_index (message_id, event_ts DESC);
CREATE INDEX IF NOT EXISTS lite_event_dependency_time_idx
    ON lite_event_index (dependency_name, event_ts DESC);
CREATE INDEX IF NOT EXISTS lite_event_service_time_idx
    ON lite_event_index (service, event_ts DESC);
CREATE INDEX IF NOT EXISTS lite_event_id_time_idx
    ON lite_event_index (id, event_ts DESC);
CREATE INDEX IF NOT EXISTS lite_event_observed_idx
    ON lite_event_index (observed_at DESC);
CREATE INDEX IF NOT EXISTS lite_event_error_time_idx
    ON lite_event_index (severity, event_ts DESC)
    WHERE severity IN ('ERROR','FATAL');

CREATE TABLE IF NOT EXISTS lite_event_links (
    event_a       BIGINT NOT NULL,
    event_b       BIGINT NOT NULL,
    relation_type TEXT NOT NULL,
    confidence    DOUBLE PRECISION NOT NULL,
    evidence      JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (event_a, event_b, relation_type),
    CHECK (event_a <> event_b)
);
CREATE INDEX IF NOT EXISTS lite_event_links_b_idx ON lite_event_links (event_b);

CREATE TABLE IF NOT EXISTS lite_signals (
    id           BIGSERIAL,
    event_id     BIGINT NOT NULL,
    event_ts     TIMESTAMPTZ NOT NULL,
    signal_type  TEXT NOT NULL,
    severity     TEXT NOT NULL,
    evidence     JSONB NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (id, event_ts),
    UNIQUE (event_id, signal_type, event_ts)
);
CREATE INDEX IF NOT EXISTS lite_signals_time_idx ON lite_signals (event_ts DESC, severity);
CREATE INDEX IF NOT EXISTS lite_signals_event_idx ON lite_signals (event_id, event_ts DESC);

CREATE TABLE IF NOT EXISTS lite_findings (
    id                 BIGSERIAL,
    bucket_ts          TIMESTAMPTZ NOT NULL DEFAULT now(),
    incident_key       TEXT NOT NULL,
    category           TEXT NOT NULL,
    title              TEXT NOT NULL,
    likely_cause       TEXT NOT NULL,
    confidence         DOUBLE PRECISION NOT NULL,
    primary_event_id   BIGINT NOT NULL,
    evidence_event_ids JSONB NOT NULL DEFAULT '[]'::jsonb,
    affected_services  JSONB NOT NULL DEFAULT '[]'::jsonb,
    alternatives       JSONB NOT NULL DEFAULT '[]'::jsonb,
    evidence           JSONB NOT NULL DEFAULT '{}'::jsonb,
    first_seen         TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_seen          TIMESTAMPTZ NOT NULL DEFAULT now(),
    occurrence_count   BIGINT NOT NULL DEFAULT 1,
    PRIMARY KEY (id, bucket_ts),
    UNIQUE (incident_key, bucket_ts)
);
CREATE INDEX IF NOT EXISTS lite_findings_last_seen_idx ON lite_findings (last_seen DESC, id DESC);

CREATE TABLE IF NOT EXISTS lite_connector_runtime (
    singleton_id      SMALLINT PRIMARY KEY DEFAULT 1 CHECK (singleton_id = 1),
    active_connector  TEXT NOT NULL,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS lite_connector_state (
    connector_id      TEXT PRIMARY KEY,
    cursor            TEXT,
    events_ingested   BIGINT NOT NULL DEFAULT 0,
    last_poll_at      TIMESTAMPTZ,
    last_error        TEXT
);
"#;

pub async fn run(pool: &PgPool) -> Result<()> {
    let has_timescaledb: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pg_available_extensions WHERE name = 'timescaledb')",
    )
    .fetch_one(pool)
    .await?;

    let has_pg_trgm: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pg_available_extensions WHERE name = 'pg_trgm')",
    )
    .fetch_one(pool)
    .await?;

    if has_timescaledb {
        sqlx::raw_sql("CREATE EXTENSION IF NOT EXISTS timescaledb;")
            .execute(pool)
            .await?;
    } else {
        warn!("timescaledb extension unavailable; initializing lite_event_index and lite_findings as standard PostgreSQL tables");
    }

    if has_pg_trgm {
        sqlx::raw_sql("CREATE EXTENSION IF NOT EXISTS pg_trgm;")
            .execute(pool)
            .await?;
    }

    sqlx::raw_sql(DDL).execute(pool).await?;

    // Upgrade existing pre-hypertable databases idempotently without losing incidents or signals.
    sqlx::raw_sql(
        r#"
        ALTER TABLE lite_findings ADD COLUMN IF NOT EXISTS bucket_ts TIMESTAMPTZ;
        UPDATE lite_findings
           SET bucket_ts = to_timestamp((FLOOR(EXTRACT(EPOCH FROM COALESCE(first_seen, last_seen, now())) / 300.0) * 300.0))
         WHERE bucket_ts IS NULL;
        ALTER TABLE lite_findings ALTER COLUMN bucket_ts SET DEFAULT now();
        ALTER TABLE lite_findings ALTER COLUMN bucket_ts SET NOT NULL;
        CREATE INDEX IF NOT EXISTS lite_findings_id_idx ON lite_findings (id, bucket_ts DESC);
        CREATE INDEX IF NOT EXISTS lite_findings_cat_last_seen_idx ON lite_findings (category, last_seen DESC, id DESC);
        CREATE INDEX IF NOT EXISTS lite_findings_services_gin_idx ON lite_findings USING GIN (affected_services jsonb_path_ops);
        "#,
    )
    .execute(pool)
    .await?;

    if has_pg_trgm {
        sqlx::raw_sql(
            r#"
            CREATE INDEX IF NOT EXISTS lite_findings_title_trgm_idx
                ON lite_findings USING GIN (title gin_trgm_ops);
            CREATE INDEX IF NOT EXISTS lite_findings_cause_trgm_idx
                ON lite_findings USING GIN (likely_cause gin_trgm_ops);
            "#,
        )
        .execute(pool)
        .await?;
    }

    if has_timescaledb {
        // Ensure unique/primary keys on existing non-hypertable tables include the time partition column.
        sqlx::raw_sql(
            r#"
            DO $$
            BEGIN
                IF NOT EXISTS (
                    SELECT 1 FROM timescaledb_information.hypertables WHERE hypertable_name = 'lite_signals'
                ) THEN
                    ALTER TABLE lite_signals DROP CONSTRAINT IF EXISTS lite_signals_pkey;
                    ALTER TABLE lite_signals DROP CONSTRAINT IF EXISTS lite_signals_event_id_signal_type_key;
                    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'lite_signals_pkey') THEN
                        ALTER TABLE lite_signals ADD CONSTRAINT lite_signals_pkey PRIMARY KEY (id, event_ts);
                    END IF;
                    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'lite_signals_event_signal_ts_key') THEN
                        ALTER TABLE lite_signals ADD CONSTRAINT lite_signals_event_signal_ts_key UNIQUE (event_id, signal_type, event_ts);
                    END IF;
                END IF;

                IF NOT EXISTS (
                    SELECT 1 FROM timescaledb_information.hypertables WHERE hypertable_name = 'lite_findings'
                ) THEN
                    ALTER TABLE lite_findings DROP CONSTRAINT IF EXISTS lite_findings_pkey;
                    ALTER TABLE lite_findings DROP CONSTRAINT IF EXISTS lite_findings_incident_key_key;
                    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'lite_findings_pkey') THEN
                        ALTER TABLE lite_findings ADD CONSTRAINT lite_findings_pkey PRIMARY KEY (id, bucket_ts);
                    END IF;
                    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'lite_findings_incident_bucket_key') THEN
                        ALTER TABLE lite_findings ADD CONSTRAINT lite_findings_incident_bucket_key UNIQUE (incident_key, bucket_ts);
                    END IF;
                END IF;
            END $$;
            "#,
        )
        .execute(pool)
        .await?;

        sqlx::raw_sql(
            r#"
            SELECT create_hypertable('lite_event_index', 'event_ts', chunk_time_interval => INTERVAL '1 day', migrate_data => TRUE, if_not_exists => TRUE);
            SELECT create_hypertable('lite_signals', 'event_ts', chunk_time_interval => INTERVAL '7 days', migrate_data => TRUE, if_not_exists => TRUE);
            SELECT create_hypertable('lite_findings', 'bucket_ts', chunk_time_interval => INTERVAL '30 days', migrate_data => TRUE, if_not_exists => TRUE);
            "#,
        )
        .execute(pool)
        .await?;

        // Enable columnar compression policies (idempotent).
        sqlx::raw_sql(
            r#"
            ALTER TABLE lite_event_index SET (
                timescaledb.compress,
                timescaledb.compress_segmentby = 'service, tenant_id',
                timescaledb.compress_orderby = 'event_ts DESC, id DESC'
            );
            SELECT add_compression_policy('lite_event_index', INTERVAL '7 days', if_not_exists => TRUE);

            ALTER TABLE lite_signals SET (
                timescaledb.compress,
                timescaledb.compress_segmentby = 'signal_type',
                timescaledb.compress_orderby = 'event_ts DESC, id DESC'
            );
            SELECT add_compression_policy('lite_signals', INTERVAL '7 days', if_not_exists => TRUE);

            ALTER TABLE lite_findings SET (
                timescaledb.compress,
                timescaledb.compress_segmentby = 'category',
                timescaledb.compress_orderby = 'last_seen DESC, id DESC'
            );
            SELECT add_compression_policy('lite_findings', INTERVAL '180 days', if_not_exists => TRUE);
            "#,
        )
        .execute(pool)
        .await?;

        // Chunk skipping accelerates non-time lookups (like id) on compressed historical chunks.
        for stmt in [
            "SELECT enable_chunk_skipping('lite_event_index', 'id', if_not_exists => TRUE);",
            "SELECT enable_chunk_skipping('lite_findings', 'id', if_not_exists => TRUE);",
            "SELECT enable_chunk_skipping('lite_findings', 'last_seen', if_not_exists => TRUE);",
        ] {
            if let Err(err) = sqlx::raw_sql(stmt).execute(pool).await {
                warn!(error = %err, "chunk skipping configuration skipped");
            }
        }

        if let Some(days) = std::env::var("LITE_RETENTION_DAYS")
            .ok()
            .and_then(|v| v.parse::<i32>().ok())
            .filter(|d| *d > 0)
        {
            sqlx::query("SELECT add_retention_policy('lite_event_index', make_interval(days => $1), if_not_exists => TRUE)")
                .bind(days)
                .execute(pool)
                .await?;
            sqlx::query("SELECT add_retention_policy('lite_signals', make_interval(days => $1), if_not_exists => TRUE)")
                .bind(days)
                .execute(pool)
                .await?;
        }
    }

    Ok(())
}
