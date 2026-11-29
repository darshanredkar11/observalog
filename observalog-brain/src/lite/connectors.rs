use std::{
    collections::{hash_map::DefaultHasher, HashMap},
    hash::{Hash, Hasher},
    sync::{Arc, Mutex, RwLock},
    time::{Duration, Instant},
};

use async_graphql::SimpleObject;
use axum::{http::StatusCode, Json};
use chrono::{DateTime, TimeZone, Utc};
use serde::Serialize;
use serde_json::{json, Value};
use sqlx::{PgPool, Row};
use tokio::sync::watch;
use tracing::{info, warn};
use uuid::Uuid;

use super::{
    model::{sanitize_json_nulls, sanitize_text_nulls, IngestResponse},
    telemetry::TelemetryHub,
};

pub const CONNECTOR_IDS: [&str; 5] = [
    "kubernetes_fluentbit",
    "prometheus",
    "splunk",
    "otlp_http",
    "generic_webhook",
];

pub type RawIngestRecord = (String, Value, Option<String>);

#[derive(Debug, Clone, Serialize, SimpleObject)]
pub struct ConnectorView {
    pub id: String,
    pub name: String,
    pub kind: String,
    pub description: String,
    pub active: bool,
    pub configured: bool,
    pub ingest_endpoint: String,
    pub env_hint: String,
    pub events_ingested: i64,
    pub rate_per_sec: f64,
    pub last_poll_at: Option<String>,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone)]
struct ConnectorCatalogSpec {
    id: &'static str,
    name: &'static str,
    kind: &'static str,
    description: &'static str,
    ingest_endpoint: &'static str,
    env_hint: &'static str,
}

const CATALOG: [ConnectorCatalogSpec; 5] = [
    ConnectorCatalogSpec {
        id: "kubernetes_fluentbit",
        name: "Kubernetes / Fluent Bit",
        kind: "push",
        description: "Collects pod stdout, Kubernetes annotations, and multi-format JSON/text logs shipped from Fluent Bit.",
        ingest_endpoint: "POST /ingest/raw",
        env_hint: "LITE_INGEST_TOKEN",
    },
    ConnectorCatalogSpec {
        id: "prometheus",
        name: "Prometheus / Alertmanager",
        kind: "push+pull",
        description: "Ingests Alertmanager webhook alerts and optionally polls PromQL firing alert/rule queries via backend env.",
        ingest_endpoint: "POST /ingest/prometheus/alerts",
        env_hint: "LITE_PROMETHEUS_URL, LITE_PROMETHEUS_QUERY",
    },
    ConnectorCatalogSpec {
        id: "splunk",
        name: "Splunk HEC / Search",
        kind: "push+pull",
        description: "Accepts Splunk HTTP Event Collector payloads and optionally polls Splunk REST saved searches via backend env.",
        ingest_endpoint: "POST /ingest/splunk/hec",
        env_hint: "LITE_SPLUNK_URL, LITE_SPLUNK_TOKEN, LITE_SPLUNK_QUERY",
    },
    ConnectorCatalogSpec {
        id: "otlp_http",
        name: "OpenTelemetry OTLP / HTTP",
        kind: "push",
        description: "Normalizes OTLP ExportLogsServiceRequest JSON batches including traceId, spanId, and resource attributes.",
        ingest_endpoint: "POST /ingest/otlp/v1/logs",
        env_hint: "LITE_INGEST_TOKEN",
    },
    ConnectorCatalogSpec {
        id: "generic_webhook",
        name: "Generic Webhook / Poller",
        kind: "push+pull",
        description: "Ingests arbitrary vendor JSON webhooks or polls an external JSON status/log feed configured in backend env.",
        ingest_endpoint: "POST /ingest/webhook/{name}",
        env_hint: "LITE_WEBHOOK_POLL_URL, LITE_WEBHOOK_POLL_HEADER",
    },
];

#[derive(Debug, Clone, Default)]
struct ConnectorRuntimeEntry {
    events_ingested: u64,
    prev_events_ingested: u64,
    prev_sampled_at: Option<Instant>,
    rate_per_sec: f64,
    last_poll_at: Option<String>,
    last_error: Option<String>,
}

#[derive(Debug, Clone)]
pub struct BackendConnectorEnv {
    pub default_active: String,
    pub prometheus_url: Option<String>,
    pub prometheus_query: String,
    pub splunk_url: Option<String>,
    pub splunk_token: Option<String>,
    pub splunk_query: String,
    pub webhook_poll_url: Option<String>,
    pub webhook_poll_header: Option<String>,
    pub poll_interval_sec: u64,
}

impl BackendConnectorEnv {
    pub fn from_env() -> Self {
        let requested = std::env::var("LITE_ACTIVE_CONNECTOR")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| CONNECTOR_IDS.contains(&s.as_str()))
            .unwrap_or_else(|| "kubernetes_fluentbit".to_string());
        let env_opt = |k: &str| {
            std::env::var(k)
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        };
        Self {
            default_active: requested,
            prometheus_url: env_opt("LITE_PROMETHEUS_URL"),
            prometheus_query: env_opt("LITE_PROMETHEUS_QUERY")
                .unwrap_or_else(|| "ALERTS{alertstate=\"firing\"}".to_string()),
            splunk_url: env_opt("LITE_SPLUNK_URL"),
            splunk_token: env_opt("LITE_SPLUNK_TOKEN"),
            splunk_query: env_opt("LITE_SPLUNK_QUERY")
                .unwrap_or_else(|| "search index=* earliest=-1m | head 100".to_string()),
            webhook_poll_url: env_opt("LITE_WEBHOOK_POLL_URL"),
            webhook_poll_header: env_opt("LITE_WEBHOOK_POLL_HEADER"),
            poll_interval_sec: std::env::var("LITE_CONNECTOR_POLL_SEC")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .map(|v| v.clamp(1, 300))
                .unwrap_or(5),
        }
    }

    fn is_configured(&self, id: &str) -> bool {
        match id {
            "kubernetes_fluentbit" | "otlp_http" => true,
            "prometheus" => true, // push always ready; pull enabled when LITE_PROMETHEUS_URL set
            "splunk" => true,     // push HEC always ready; pull enabled when LITE_SPLUNK_URL set
            "generic_webhook" => true,
            _ => false,
        }
    }
}

pub struct ConnectorHub {
    env: BackendConnectorEnv,
    active: RwLock<String>,
    active_tx: watch::Sender<String>,
    states: Mutex<HashMap<String, ConnectorRuntimeEntry>>,
}

impl ConnectorHub {
    pub fn new_default() -> Arc<Self> {
        let env = BackendConnectorEnv::from_env();
        let initial = env.default_active.clone();
        let (active_tx, _rx) = watch::channel(initial.clone());
        let mut states = HashMap::new();
        for id in CONNECTOR_IDS {
            states.insert(id.to_string(), ConnectorRuntimeEntry::default());
        }
        Arc::new(Self {
            env,
            active: RwLock::new(initial),
            active_tx,
            states: Mutex::new(states),
        })
    }

    pub async fn load_from_db_or_env(pool: &PgPool) -> Arc<Self> {
        let hub = Self::new_default();
        let persisted_active: Option<String> = sqlx::query_scalar(
            "SELECT active_connector FROM lite_connector_runtime WHERE singleton_id = 1",
        )
        .fetch_optional(pool)
        .await
        .ok()
        .flatten();

        let active_id = match persisted_active {
            Some(id) if CONNECTOR_IDS.contains(&id.as_str()) => id,
            _ => {
                let default_id = hub.env.default_active.clone();
                let _ = sqlx::query(
                    r#"
                    INSERT INTO lite_connector_runtime (singleton_id, active_connector, updated_at)
                    VALUES (1, $1, now())
                    ON CONFLICT (singleton_id) DO UPDATE SET active_connector = EXCLUDED.active_connector, updated_at = now()
                    "#,
                )
                .bind(&default_id)
                .execute(pool)
                .await;
                default_id
            }
        };

        if let Ok(mut guard) = hub.active.write() {
            *guard = active_id.clone();
        }
        let _ = hub.active_tx.send(active_id);

        if let Ok(rows) = sqlx::query(
            "SELECT connector_id, events_ingested, last_poll_at, last_error FROM lite_connector_state",
        )
        .fetch_all(pool)
        .await
        {
            if let Ok(mut map) = hub.states.lock() {
                for row in rows {
                    let cid: String = row.try_get("connector_id").unwrap_or_default();
                    if let Some(entry) = map.get_mut(&cid) {
                        let ingested: i64 = row.try_get("events_ingested").unwrap_or(0);
                        entry.events_ingested = ingested.max(0) as u64;
                        entry.prev_events_ingested = entry.events_ingested;
                        entry.last_poll_at = row
                            .try_get::<Option<DateTime<Utc>>, _>("last_poll_at")
                            .ok()
                            .flatten()
                            .map(|t| t.to_rfc3339());
                        entry.last_error = row.try_get("last_error").ok().flatten();
                    }
                }
            }
        }

        hub
    }

    pub fn active_id(&self) -> String {
        self.active
            .read()
            .map(|g| g.clone())
            .unwrap_or_else(|e| e.into_inner().clone())
    }

    pub fn subscribe_active(&self) -> watch::Receiver<String> {
        self.active_tx.subscribe()
    }

    pub fn ensure_active(&self, connector_id: &str) -> Result<(), (StatusCode, String)> {
        let current = self.active_id();
        if current == connector_id {
            Ok(())
        } else {
            Err((
                StatusCode::CONFLICT,
                format!(
                    "connector '{connector_id}' is inactive; active connector is '{current}'. Switch active connector in UI or LITE_ACTIVE_CONNECTOR before sending to this endpoint."
                ),
            ))
        }
    }

    pub async fn switch_active(
        &self,
        pool: &PgPool,
        connector_id: &str,
    ) -> Result<Vec<ConnectorView>, String> {
        if !CONNECTOR_IDS.contains(&connector_id) {
            return Err(format!(
                "unknown connector '{connector_id}'; allowed connectors: {}",
                CONNECTOR_IDS.join(", ")
            ));
        }

        sqlx::query(
            r#"
            INSERT INTO lite_connector_runtime (singleton_id, active_connector, updated_at)
            VALUES (1, $1, now())
            ON CONFLICT (singleton_id) DO UPDATE SET active_connector = EXCLUDED.active_connector, updated_at = now()
            "#,
        )
        .bind(connector_id)
        .execute(pool)
        .await
        .map_err(|e| format!("failed to persist active connector switch: {e}"))?;

        if let Ok(mut guard) = self.active.write() {
            *guard = connector_id.to_string();
        }
        let _ = self.active_tx.send(connector_id.to_string());
        info!(active_connector = connector_id, "switched active ingest connector");
        Ok(self.list_views())
    }

    pub async fn record_ingested(&self, pool: &PgPool, connector_id: &str, count: u64) {
        if count == 0 {
            return;
        }
        let now_str = Utc::now().to_rfc3339();
        if let Ok(mut map) = self.states.lock() {
            let entry = map.entry(connector_id.to_string()).or_default();
            entry.events_ingested = entry.events_ingested.saturating_add(count);
            entry.last_error = None;
            entry.last_poll_at = Some(now_str);
        }
        let _ = sqlx::query(
            r#"
            INSERT INTO lite_connector_state (connector_id, events_ingested, last_poll_at, last_error)
            VALUES ($1, $2, now(), NULL)
            ON CONFLICT (connector_id) DO UPDATE SET
                events_ingested = lite_connector_state.events_ingested + EXCLUDED.events_ingested,
                last_poll_at = now(),
                last_error = NULL
            "#,
        )
        .bind(connector_id)
        .bind(count as i64)
        .execute(pool)
        .await;
    }

    pub async fn record_poll_outcome(
        &self,
        pool: &PgPool,
        connector_id: &str,
        error_msg: Option<&str>,
    ) {
        let now_str = Utc::now().to_rfc3339();
        if let Ok(mut map) = self.states.lock() {
            let entry = map.entry(connector_id.to_string()).or_default();
            entry.last_poll_at = Some(now_str);
            entry.last_error = error_msg.map(|s| s.chars().take(400).collect());
        }
        let clipped = error_msg.map(|s| s.chars().take(400).collect::<String>());
        let _ = sqlx::query(
            r#"
            INSERT INTO lite_connector_state (connector_id, last_poll_at, last_error)
            VALUES ($1, now(), $2)
            ON CONFLICT (connector_id) DO UPDATE SET
                last_poll_at = now(),
                last_error = EXCLUDED.last_error
            "#,
        )
        .bind(connector_id)
        .bind(clipped)
        .execute(pool)
        .await;
    }

    pub fn sample_and_list_views(&self) -> Vec<ConnectorView> {
        let now = Instant::now();
        if let Ok(mut map) = self.states.lock() {
            for entry in map.values_mut() {
                if let Some(prev_at) = entry.prev_sampled_at {
                    let dt = now.saturating_duration_since(prev_at).as_secs_f64().max(0.1);
                    let delta = entry.events_ingested.saturating_sub(entry.prev_events_ingested);
                    entry.rate_per_sec = ((delta as f64 / dt) * 100.0).round() / 100.0;
                }
                entry.prev_events_ingested = entry.events_ingested;
                entry.prev_sampled_at = Some(now);
            }
        }
        self.list_views()
    }

    pub fn list_views(&self) -> Vec<ConnectorView> {
        let active = self.active_id();
        let map = self.states.lock().unwrap_or_else(|e| e.into_inner());
        CATALOG
            .iter()
            .map(|spec| {
                let st = map.get(spec.id);
                ConnectorView {
                    id: spec.id.to_string(),
                    name: spec.name.to_string(),
                    kind: spec.kind.to_string(),
                    description: spec.description.to_string(),
                    active: active == spec.id,
                    configured: self.env.is_configured(spec.id),
                    ingest_endpoint: spec.ingest_endpoint.to_string(),
                    env_hint: spec.env_hint.to_string(),
                    events_ingested: st.map_or(0, |s| s.events_ingested as i64),
                    rate_per_sec: st.map_or(0.0, |s| s.rate_per_sec),
                    last_poll_at: st.and_then(|s| s.last_poll_at.clone()),
                    last_error: st.and_then(|s| s.last_error.clone()),
                }
            })
            .collect()
    }
}

pub async fn admit_records(
    pool: &PgPool,
    telemetry: &TelemetryHub,
    connectors: &ConnectorHub,
    connector_id: &str,
    records: Vec<RawIngestRecord>,
) -> Result<(StatusCode, Json<IngestResponse>), (StatusCode, String)> {
    connectors.ensure_active(connector_id)?;
    if records.is_empty() {
        return Err((StatusCode::BAD_REQUEST, "no records found".into()));
    }

    let mut accepted = 0usize;
    let mut duplicates = 0usize;
    let mut tx = pool.begin().await.map_err(db_unavailable)?;

    // Serialize admission decisions briefly so concurrent HTTP batches cannot
    // collectively exceed the configured durable gate backlog.
    sqlx::query("SELECT pg_advisory_xact_lock(7348219901)")
        .execute(&mut *tx)
        .await
        .map_err(db_unavailable)?;

    for (raw_text, source_metadata, source_key) in records {
        let raw_id = Uuid::new_v4().to_string();
        let inserted: Option<String> = sqlx::query_scalar(
            r#"
            INSERT INTO lite_raw_records (id,raw_text,source_metadata,source_key)
            VALUES ($1,$2,$3,$4)
            ON CONFLICT (source_key) WHERE source_key IS NOT NULL DO NOTHING
            RETURNING id
            "#,
        )
        .bind(&raw_id)
        .bind(raw_text)
        .bind(source_metadata)
        .bind(source_key)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_unavailable)?;

        if inserted.is_some() {
            sqlx::query(
                "INSERT INTO lite_gate_work (raw_id,gate_name) VALUES ($1,'normalize') ON CONFLICT (raw_id,gate_name) DO NOTHING",
            )
            .bind(raw_id)
            .execute(&mut *tx)
            .await
            .map_err(db_unavailable)?;
            accepted += 1;
        } else {
            duplicates += 1;
        }
    }

    let max_pending = std::env::var("LITE_MAX_INFLIGHT_GATE_WORK")
        .ok()
        .and_then(|value| value.parse::<i64>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(50_000);
    let pending: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM lite_gate_work WHERE state IN ('pending','leased')",
    )
    .fetch_one(&mut *tx)
    .await
    .map_err(db_unavailable)?;

    if pending > max_pending {
        tx.rollback().await.map_err(db_unavailable)?;
        return Err((
            StatusCode::SERVICE_UNAVAILABLE,
            format!("durable gate queue is full ({pending}/{max_pending}); retry this batch"),
        ));
    }

    tx.commit().await.map_err(db_unavailable)?;
    telemetry.record_ingest(accepted as u64);
    connectors
        .record_ingested(pool, connector_id, accepted as u64)
        .await;
    Ok((
        StatusCode::ACCEPTED,
        Json(IngestResponse {
            accepted,
            duplicates,
            rejected: 0,
        }),
    ))
}

fn db_unavailable(error: sqlx::Error) -> (StatusCode, String) {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        format!("durable ingest unavailable: {error}"),
    )
}

fn stable_hash(input: &str) -> u64 {
    let mut h = DefaultHasher::new();
    input.hash(&mut h);
    h.finish()
}

fn epoch_secs_to_rfc3339(secs: f64) -> Option<String> {
    if !secs.is_finite() || secs <= 0.0 {
        return None;
    }
    let whole = secs.trunc() as i64;
    let nanos = ((secs.fract() * 1_000_000_000.0).round() as u32).min(999_999_999);
    Utc.timestamp_opt(whole, nanos)
        .single()
        .map(|dt| dt.to_rfc3339())
}

fn nanos_str_to_rfc3339(raw: &str) -> Option<String> {
    let nanos: i128 = raw.trim().parse().ok()?;
    if nanos <= 0 {
        return None;
    }
    let secs = (nanos / 1_000_000_000) as i64;
    let sub = (nanos % 1_000_000_000) as u32;
    Utc.timestamp_opt(secs, sub)
        .single()
        .map(|dt| dt.to_rfc3339())
}

fn splunk_event_record(val: &Value) -> RawIngestRecord {
    let event_val = val.get("event").unwrap_or(val);
    let event_str = match event_val {
        Value::String(s) => s.clone(),
        other => serde_json::to_string(other).unwrap_or_else(|_| other.to_string()),
    };
    let host = val.get("host").and_then(Value::as_str);
    let source = val.get("source").and_then(Value::as_str);
    let sourcetype = val.get("sourcetype").and_then(Value::as_str);
    let time_ts = val.get("time").and_then(Value::as_f64).and_then(epoch_secs_to_rfc3339);

    let service = event_val
        .get("service")
        .and_then(Value::as_str)
        .or_else(|| val.pointer("/fields/service").and_then(Value::as_str))
        .or(sourcetype)
        .or(source)
        .unwrap_or("splunk-event");

    let mut meta = json!({
        "source_name": "splunk",
        "connector": "splunk",
        "service": service,
        "host": host,
        "source": source,
        "sourcetype": sourcetype,
        "event_ts": time_ts,
        "splunk_index": val.get("index").and_then(Value::as_str),
    });
    sanitize_json_nulls(&mut meta);

    let time_key = val.get("time").and_then(|t| t.as_f64().map(|f| format!("{f:.6}")));
    let source_key = time_key.map(|tk| {
        sanitize_text_nulls(&format!(
            "splunk:{}:{tk}:{:x}",
            host.unwrap_or("unknown"),
            stable_hash(&event_str)
        ))
    });
    (sanitize_text_nulls(&event_str), meta, source_key)
}

pub fn parse_splunk_hec(body: &[u8]) -> Vec<RawIngestRecord> {
    let text = String::from_utf8_lossy(body);
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Vec::new();
    }
    if let Ok(val) = serde_json::from_str::<Value>(trimmed) {
        if let Some(items) = val.as_array() {
            return items.iter().map(splunk_event_record).collect();
        }
        if let Some(results) = val.get("results").and_then(Value::as_array) {
            return results.iter().map(splunk_event_record).collect();
        }
        return vec![splunk_event_record(&val)];
    }
    trimmed
        .lines()
        .filter(|l| !l.trim().is_empty())
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .map(|v| splunk_event_record(&v))
        .collect()
}

fn prometheus_alert_record(alert: &Value, common_labels: Option<&Value>) -> RawIngestRecord {
    let labels = alert.get("labels").unwrap_or(&Value::Null);
    let annotations = alert.get("annotations").unwrap_or(&Value::Null);
    let status = alert
        .get("status")
        .or_else(|| alert.get("state"))
        .and_then(Value::as_str)
        .unwrap_or("firing");
    let label_str = |k: &str| {
        labels
            .get(k)
            .and_then(Value::as_str)
            .or_else(|| common_labels.and_then(|c| c.get(k)).and_then(Value::as_str))
    };
    let alertname = label_str("alertname").unwrap_or("prometheus_alert");
    let service = label_str("service")
        .or_else(|| label_str("job"))
        .or_else(|| label_str("container"))
        .or_else(|| label_str("namespace"))
        .unwrap_or(alertname);
    let instance = label_str("instance").or_else(|| label_str("pod"));
    let severity_raw = label_str("severity").unwrap_or(if status == "resolved" { "info" } else { "error" });
    let severity = match severity_raw.to_ascii_lowercase().as_str() {
        "critical" | "page" | "fatal" => "FATAL",
        "warning" | "warn" => "WARN",
        "info" | "resolved" => "INFO",
        _ => "ERROR",
    };
    let starts_at = alert
        .get("startsAt")
        .or_else(|| alert.get("activeAt"))
        .and_then(Value::as_str);
    let summary = annotations
        .get("summary")
        .or_else(|| annotations.get("description"))
        .or_else(|| annotations.get("message"))
        .and_then(Value::as_str)
        .unwrap_or(alertname);

    let msg = format!("[{status}] {alertname}: {summary}");
    let raw_obj = json!({
        "timestamp": starts_at,
        "service": service,
        "instance": instance,
        "severity": severity,
        "error_code": alertname,
        "outcome": if status == "resolved" { "success" } else { "failure" },
        "message": msg,
        "labels": labels,
        "annotations": annotations,
        "status": status,
    });
    let mut meta = json!({
        "source_name": "prometheus",
        "connector": "prometheus",
        "service": service,
        "instance": instance,
        "severity": severity,
        "alertname": alertname,
        "status": status,
    });
    sanitize_json_nulls(&mut meta);
    let fp = alert
        .get("fingerprint")
        .and_then(Value::as_str)
        .map(str::to_string)
        .unwrap_or_else(|| format!("{:x}", stable_hash(&raw_obj.to_string())));
    let source_key = starts_at
        .map(|ts| sanitize_text_nulls(&format!("prom:{fp}:{status}:{ts}")))
        .or_else(|| Some(sanitize_text_nulls(&format!("prom:{fp}:{status}"))));
    (sanitize_text_nulls(&raw_obj.to_string()), meta, source_key)
}

pub fn parse_prometheus_alerts(body: &[u8]) -> Vec<RawIngestRecord> {
    let Ok(val) = serde_json::from_slice::<Value>(body) else {
        return Vec::new();
    };
    let common_labels = val.get("commonLabels");
    if let Some(alerts) = val.get("alerts").and_then(Value::as_array) {
        return alerts
            .iter()
            .map(|a| prometheus_alert_record(a, common_labels))
            .collect();
    }
    if let Some(alerts) = val.pointer("/data/alerts").and_then(Value::as_array) {
        return alerts
            .iter()
            .map(|a| prometheus_alert_record(a, common_labels))
            .collect();
    }
    if let Some(result) = val.pointer("/data/result").and_then(Value::as_array) {
        return result
            .iter()
            .map(|sample| {
                let metric = sample.get("metric").unwrap_or(&Value::Null);
                let value_pair = sample.get("value").and_then(Value::as_array);
                let ts_str = value_pair
                    .and_then(|v| v.first())
                    .and_then(Value::as_f64)
                    .and_then(epoch_secs_to_rfc3339);
                let numeric_val = value_pair
                    .and_then(|v| v.get(1))
                    .and_then(Value::as_str)
                    .unwrap_or("1");
                let synthetic = json!({
                    "status": "firing",
                    "labels": metric,
                    "annotations": { "summary": format!("PromQL value={numeric_val}") },
                    "startsAt": ts_str,
                });
                prometheus_alert_record(&synthetic, None)
            })
            .collect();
    }
    if let Some(arr) = val.as_array() {
        return arr
            .iter()
            .map(|a| prometheus_alert_record(a, None))
            .collect();
    }
    vec![prometheus_alert_record(&val, common_labels)]
}

fn otlp_attr(attrs: Option<&Vec<Value>>, key: &str) -> Option<String> {
    attrs?.iter().find_map(|item| {
        if item.get("key").and_then(Value::as_str) != Some(key) {
            return None;
        }
        let val = item.get("value")?;
        val.get("stringValue")
            .and_then(Value::as_str)
            .map(str::to_string)
            .or_else(|| val.get("intValue").and_then(Value::as_str).map(str::to_string))
    })
}

pub fn parse_otlp_logs(body: &[u8]) -> Vec<RawIngestRecord> {
    let Ok(val) = serde_json::from_slice::<Value>(body) else {
        return Vec::new();
    };
    let mut records = Vec::new();
    let Some(resource_logs) = val.get("resourceLogs").and_then(Value::as_array) else {
        return records;
    };
    for rl in resource_logs {
        let res_attrs = rl.pointer("/resource/attributes").and_then(Value::as_array);
        let service = otlp_attr(res_attrs, "service.name")
            .unwrap_or_else(|| "otlp-service".to_string());
        let instance = otlp_attr(res_attrs, "service.instance.id")
            .or_else(|| otlp_attr(res_attrs, "k8s.pod.name"))
            .or_else(|| otlp_attr(res_attrs, "host.name"));
        let version = otlp_attr(res_attrs, "service.version");
        let empty = Vec::new();
        let scope_logs = rl
            .get("scopeLogs")
            .and_then(Value::as_array)
            .unwrap_or(&empty);
        for sl in scope_logs {
            let log_records = sl
                .get("logRecords")
                .and_then(Value::as_array)
                .unwrap_or(&empty);
            for lr in log_records {
                let rec_attrs = lr.get("attributes").and_then(Value::as_array);
                let ts_nano = lr
                    .get("timeUnixNano")
                    .or_else(|| lr.get("observedTimeUnixNano"))
                    .and_then(|v| match v {
                        Value::String(s) => nanos_str_to_rfc3339(s),
                        Value::Number(n) => nanos_str_to_rfc3339(&n.to_string()),
                        _ => None,
                    });
                let severity = lr
                    .get("severityText")
                    .and_then(Value::as_str)
                    .unwrap_or("INFO");
                let body_msg = lr
                    .pointer("/body/stringValue")
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .unwrap_or_else(|| lr.get("body").map(|b| b.to_string()).unwrap_or_default());
                let trace_id = lr
                    .get("traceId")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty());
                let span_id = lr
                    .get("spanId")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty());
                let request_id = otlp_attr(rec_attrs, "http.request_id")
                    .or_else(|| otlp_attr(rec_attrs, "request_id"));
                let error_code = otlp_attr(rec_attrs, "error.code")
                    .or_else(|| otlp_attr(rec_attrs, "http.status_code"));
                let raw_obj = json!({
                    "timestamp": ts_nano,
                    "service": service,
                    "instance": instance,
                    "version": version,
                    "severity": severity,
                    "trace_id": trace_id,
                    "span_id": span_id,
                    "request_id": request_id,
                    "error_code": error_code,
                    "message": body_msg,
                    "outcome": if severity.eq_ignore_ascii_case("ERROR") || severity.eq_ignore_ascii_case("FATAL") { "failure" } else { "success" }
                });
                let mut meta = json!({
                    "source_name": "otlp-http",
                    "connector": "otlp_http",
                    "service": service,
                    "instance": instance,
                });
                sanitize_json_nulls(&mut meta);
                let source_key = ts_nano.as_ref().map(|ts| {
                    sanitize_text_nulls(&format!(
                        "otlp:{service}:{ts}:{:x}",
                        stable_hash(&raw_obj.to_string())
                    ))
                });
                records.push((sanitize_text_nulls(&raw_obj.to_string()), meta, source_key));
            }
        }
    }
    records
}

fn webhook_value_to_record(value: Value, hook_name: &str) -> RawIngestRecord {
    let mut meta = match &value {
        Value::Object(map) => Value::Object(map.clone()),
        _ => json!({"payload": value}),
    };
    if let Some(obj) = meta.as_object_mut() {
        obj.entry("source_name".to_string())
            .or_insert_with(|| json!(format!("webhook:{hook_name}")));
        obj.insert("connector".to_string(), json!("generic_webhook"));
    }
    sanitize_json_nulls(&mut meta);
    let raw_text = match &value {
        Value::String(s) => s.clone(),
        _ => serde_json::to_string(&value).unwrap_or_else(|_| value.to_string()),
    };
    let source_key = value
        .get("id")
        .or_else(|| value.get("event_id"))
        .and_then(|v| match v {
            Value::String(s) if !s.is_empty() => Some(s.clone()),
            Value::Number(n) => Some(n.to_string()),
            _ => None,
        })
        .map(|eid| sanitize_text_nulls(&format!("webhook:{hook_name}:{eid}")));
    (sanitize_text_nulls(&raw_text), meta, source_key)
}

pub fn parse_generic_webhook(body: &[u8], hook_name: &str) -> Vec<RawIngestRecord> {
    let text = String::from_utf8_lossy(body);
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Vec::new();
    }
    if let Ok(val) = serde_json::from_str::<Value>(trimmed) {
        for key in ["events", "records", "items"] {
            if let Some(arr) = val.get(key).and_then(Value::as_array) {
                return arr
                    .iter()
                    .cloned()
                    .map(|item| webhook_value_to_record(item, hook_name))
                    .collect();
            }
        }
        if let Some(arr) = val.as_array() {
            return arr
                .iter()
                .cloned()
                .map(|item| webhook_value_to_record(item, hook_name))
                .collect();
        }
        return vec![webhook_value_to_record(val, hook_name)];
    }
    trimmed
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|line| match serde_json::from_str::<Value>(line) {
            Ok(v) => webhook_value_to_record(v, hook_name),
            Err(_) => (
                sanitize_text_nulls(line),
                json!({
                    "source_name": sanitize_text_nulls(&format!("webhook:{hook_name}")),
                    "connector": "generic_webhook",
                    "format": "text"
                }),
                None,
            ),
        })
        .collect()
}

pub async fn run_pollers(
    pool: PgPool,
    telemetry: Arc<TelemetryHub>,
    connectors: Arc<ConnectorHub>,
) {
    let client = match reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
    {
        Ok(c) => c,
        Err(err) => {
            warn!(error = %err, "failed to build connector HTTP poller client");
            return;
        }
    };

    let mut rx = connectors.subscribe_active();
    let poll_every = Duration::from_secs(connectors.env.poll_interval_sec);
    let mut tick = tokio::time::interval(poll_every);

    loop {
        tokio::select! {
            _ = tick.tick() => {}
            changed = rx.changed() => {
                if changed.is_err() {
                    break;
                }
            }
        }

        let active = connectors.active_id();
        match active.as_str() {
            "prometheus" => {
                if let Some(base_url) = &connectors.env.prometheus_url {
                    let url = format!(
                        "{}/api/v1/query",
                        base_url.trim_end_matches('/')
                    );
                    match client
                        .get(&url)
                        .query(&[("query", connectors.env.prometheus_query.as_str())])
                        .send()
                        .await
                    {
                        Ok(resp) if resp.status().is_success() => {
                            if let Ok(bytes) = resp.bytes().await {
                                let recs = parse_prometheus_alerts(&bytes);
                                if recs.is_empty() {
                                    connectors.record_poll_outcome(&pool, "prometheus", None).await;
                                } else if let Err((_, msg)) = admit_records(
                                    &pool,
                                    &telemetry,
                                    &connectors,
                                    "prometheus",
                                    recs,
                                )
                                .await
                                {
                                    connectors
                                        .record_poll_outcome(&pool, "prometheus", Some(&msg))
                                        .await;
                                }
                            }
                        }
                        Ok(resp) => {
                            let msg = format!("prometheus poll HTTP {}", resp.status());
                            connectors
                                .record_poll_outcome(&pool, "prometheus", Some(&msg))
                                .await;
                        }
                        Err(err) => {
                            let msg = format!("prometheus poll failed: {err}");
                            connectors
                                .record_poll_outcome(&pool, "prometheus", Some(&msg))
                                .await;
                        }
                    }
                }
            }
            "splunk" => {
                if let Some(base_url) = &connectors.env.splunk_url {
                    let url = format!(
                        "{}/services/search/jobs/export",
                        base_url.trim_end_matches('/')
                    );
                    let mut req = client
                        .post(&url)
                        .form(&[
                            ("search", connectors.env.splunk_query.as_str()),
                            ("output_mode", "json"),
                        ]);
                    if let Some(tok) = &connectors.env.splunk_token {
                        req = req.header("Authorization", format!("Splunk {tok}"));
                    }
                    match req.send().await {
                        Ok(resp) if resp.status().is_success() => {
                            if let Ok(bytes) = resp.bytes().await {
                                let recs = parse_splunk_hec(&bytes);
                                if recs.is_empty() {
                                    connectors.record_poll_outcome(&pool, "splunk", None).await;
                                } else if let Err((_, msg)) = admit_records(
                                    &pool,
                                    &telemetry,
                                    &connectors,
                                    "splunk",
                                    recs,
                                )
                                .await
                                {
                                    connectors
                                        .record_poll_outcome(&pool, "splunk", Some(&msg))
                                        .await;
                                }
                            }
                        }
                        Ok(resp) => {
                            let msg = format!("splunk poll HTTP {}", resp.status());
                            connectors
                                .record_poll_outcome(&pool, "splunk", Some(&msg))
                                .await;
                        }
                        Err(err) => {
                            let msg = format!("splunk poll failed: {err}");
                            connectors
                                .record_poll_outcome(&pool, "splunk", Some(&msg))
                                .await;
                        }
                    }
                }
            }
            "generic_webhook" => {
                if let Some(poll_url) = &connectors.env.webhook_poll_url {
                    let mut req = client.get(poll_url);
                    if let Some(hdr) = &connectors.env.webhook_poll_header {
                        if let Some((k, v)) = hdr.split_once(':') {
                            req = req.header(k.trim(), v.trim());
                        }
                    }
                    match req.send().await {
                        Ok(resp) if resp.status().is_success() => {
                            if let Ok(bytes) = resp.bytes().await {
                                let recs = parse_generic_webhook(&bytes, "poller");
                                if recs.is_empty() {
                                    connectors
                                        .record_poll_outcome(&pool, "generic_webhook", None)
                                        .await;
                                } else if let Err((_, msg)) = admit_records(
                                    &pool,
                                    &telemetry,
                                    &connectors,
                                    "generic_webhook",
                                    recs,
                                )
                                .await
                                {
                                    connectors
                                        .record_poll_outcome(&pool, "generic_webhook", Some(&msg))
                                        .await;
                                }
                            }
                        }
                        Ok(resp) => {
                            let msg = format!("webhook poll HTTP {}", resp.status());
                            connectors
                                .record_poll_outcome(&pool, "generic_webhook", Some(&msg))
                                .await;
                        }
                        Err(err) => {
                            let msg = format!("webhook poll failed: {err}");
                            connectors
                                .record_poll_outcome(&pool, "generic_webhook", Some(&msg))
                                .await;
                        }
                    }
                }
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splunk_hec_normalizes_ndjson_and_array() {
        let payload = br#"{"time": 1732800000.125, "host": "web-01", "source": "checkout", "sourcetype": "_json", "event": {"service": "checkout", "level": "ERROR", "message": "payment timeout"}}
{"time": 1732800001.0, "host": "web-02", "event": "raw splunk error line"}"#;
        let recs = parse_splunk_hec(payload);
        assert_eq!(recs.len(), 2);
        assert!(recs[0].0.contains("payment timeout"));
        assert_eq!(recs[0].1["service"], "checkout");
        assert!(recs[0].2.as_deref().unwrap().starts_with("splunk:web-01:"));
        assert_eq!(recs[1].0, "raw splunk error line");
    }

    #[test]
    fn prometheus_alerts_normalizes_alertmanager_webhook() {
        let payload = br#"{
            "status": "firing",
            "alerts": [{
                "status": "firing",
                "fingerprint": "abc123",
                "startsAt": "2026-11-28T20:00:00Z",
                "labels": {"alertname": "HighErrorRate", "service": "payment-adapter", "severity": "critical"},
                "annotations": {"summary": "5xx rate above 5%"}
            }]
        }"#;
        let recs = parse_prometheus_alerts(payload);
        assert_eq!(recs.len(), 1);
        assert_eq!(recs[0].1["service"], "payment-adapter");
        assert_eq!(recs[0].1["severity"], "FATAL");
        assert_eq!(
            recs[0].2.as_deref(),
            Some("prom:abc123:firing:2026-11-28T20:00:00Z")
        );
    }

    #[test]
    fn otlp_http_normalizes_resource_and_log_records() {
        let payload = br#"{
            "resourceLogs": [{
                "resource": {"attributes": [
                    {"key": "service.name", "value": {"stringValue": "inventory-api"}},
                    {"key": "k8s.pod.name", "value": {"stringValue": "inventory-api-0"}}
                ]},
                "scopeLogs": [{
                    "logRecords": [{
                        "timeUnixNano": "1732800000000000000",
                        "severityText": "ERROR",
                        "traceId": "4bf92f3577b34da6a3ce929d0e0e4736",
                        "spanId": "00f067aa0ba902b7",
                        "body": {"stringValue": "stock lock timed out"}
                    }]
                }]
            }]
        }"#;
        let recs = parse_otlp_logs(payload);
        assert_eq!(recs.len(), 1);
        assert_eq!(recs[0].1["service"], "inventory-api");
        assert_eq!(recs[0].1["instance"], "inventory-api-0");
        assert!(recs[0].0.contains("stock lock timed out"));
        assert!(recs[0].0.contains("4bf92f3577b34da6a3ce929d0e0e4736"));
    }

    #[test]
    fn generic_webhook_normalizes_wrapped_events() {
        let payload = br#"{"events":[{"id":"wh-1","service":"auth-edge","severity":"ERROR","message":"token verification slow"}]}"#;
        let recs = parse_generic_webhook(payload, "github");
        assert_eq!(recs.len(), 1);
        assert_eq!(recs[0].1["source_name"], "webhook:github");
        assert_eq!(recs[0].2.as_deref(), Some("webhook:github:wh-1"));
    }

    #[test]
    fn single_active_connector_rejects_inactive_connectors_with_409() {
        let hub = ConnectorHub::new_default();
        assert_eq!(hub.active_id(), "kubernetes_fluentbit");
        assert!(hub.ensure_active("kubernetes_fluentbit").is_ok());
        let err = hub.ensure_active("splunk").unwrap_err();
        assert_eq!(err.0, StatusCode::CONFLICT);
        assert_eq!(hub.list_views().iter().filter(|c| c.active).count(), 1);
    }
}
