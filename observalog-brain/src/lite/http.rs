use async_graphql::Data;
use async_graphql_axum::{GraphQLProtocol, GraphQLRequest, GraphQLResponse, GraphQLWebSocket};
use axum::{
    body::Bytes,
    extract::{ws::WebSocketUpgrade, DefaultBodyLimit, Path, State},
    http::{HeaderMap, HeaderName, Method, StatusCode},
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use serde_json::{json, Value};
use sqlx::{PgPool, Row};
use tower_http::cors::{Any, CorsLayer};
use std::sync::Arc;

use super::{
    connectors::{
        admit_records, parse_generic_webhook, parse_otlp_logs, parse_prometheus_alerts,
        parse_splunk_hec, ConnectorHub,
    },
    graphql::{build_schema, AppSchema},
    model::{sanitize_json_nulls, sanitize_text_nulls},
    telemetry::TelemetryHub,
};

#[derive(Clone)]
struct IngestState {
    pool: PgPool,
    token: Arc<str>,
    telemetry: Arc<TelemetryHub>,
    connectors: Arc<ConnectorHub>,
    schema: AppSchema,
}

pub fn router(
    pool: PgPool,
    ingest_token: String,
    telemetry: Arc<TelemetryHub>,
    connectors: Arc<ConnectorHub>,
) -> Router {
    let schema = build_schema(pool.clone(), telemetry.clone(), connectors.clone());
    let state = IngestState {
        pool,
        token: Arc::from(ingest_token),
        telemetry,
        connectors,
        schema,
    };
    Router::new()
        .route("/health", get(health))
        .route("/ingest/raw", post(ingest_raw))
        .route("/ingest/splunk/hec", post(ingest_splunk_hec))
        .route("/ingest/prometheus/alerts", post(ingest_prometheus_alerts))
        .route("/ingest/otlp/v1/logs", post(ingest_otlp_logs))
        .route("/ingest/webhook/{name}", post(ingest_webhook))
        .route("/graphql", post(graphql_http))
        .route("/graphql/ws", get(graphql_ws))
        .route("/api/dashboard/summary", get(dashboard_summary))
        .route("/api/logs", get(dashboard_logs))
        .route("/api/findings", get(dashboard_findings))
        .with_state(state)
        .layer(
            CorsLayer::new()
                .allow_origin(Any)
                .allow_methods([Method::GET, Method::POST])
                .allow_headers([
                    HeaderName::from_static("x-observalog-token"),
                    HeaderName::from_static("content-type"),
                ]),
        )
        .layer(DefaultBodyLimit::max(16 * 1024 * 1024))
}

async fn health(State(state): State<IngestState>) -> StatusCode {
    match sqlx::query_scalar::<_, i32>("SELECT 1").fetch_one(&state.pool).await {
        Ok(_) => StatusCode::OK,
        Err(_) => StatusCode::SERVICE_UNAVAILABLE,
    }
}

fn constant_time_token_eq(provided: &[u8], expected: &[u8]) -> bool {
    if provided.len() != expected.len() {
        return false;
    }
    provided.iter().zip(expected).fold(0u8, |diff, (left, right)| diff | (left ^ right)) == 0
}

fn check_ingest_auth_and_body(
    state: &IngestState,
    headers: &HeaderMap,
    body: &Bytes,
) -> Result<(), (StatusCode, String)> {
    if !authorized(headers, state.token.as_bytes()) {
        return Err((StatusCode::UNAUTHORIZED, "missing or invalid ingest token".into()));
    }
    if body.is_empty() {
        return Err((StatusCode::BAD_REQUEST, "empty request body".into()));
    }
    Ok(())
}

/// Accepts JSON Lines from Fluent Bit and raw text lines when `kubernetes_fluentbit` is active.
async fn ingest_raw(
    State(state): State<IngestState>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    check_ingest_auth_and_body(&state, &headers, &body)?;
    state.connectors.ensure_active("kubernetes_fluentbit")?;
    let source_header = headers
        .get("x-observalog-source")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("fluent-bit");
    let records = decode_body(&body, source_header);
    admit_records(&state.pool, &state.telemetry, &state.connectors, "kubernetes_fluentbit", records).await
}

async fn ingest_splunk_hec(
    State(state): State<IngestState>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    check_ingest_auth_and_body(&state, &headers, &body)?;
    state.connectors.ensure_active("splunk")?;
    let records = parse_splunk_hec(&body);
    admit_records(&state.pool, &state.telemetry, &state.connectors, "splunk", records).await
}

async fn ingest_prometheus_alerts(
    State(state): State<IngestState>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    check_ingest_auth_and_body(&state, &headers, &body)?;
    state.connectors.ensure_active("prometheus")?;
    let records = parse_prometheus_alerts(&body);
    admit_records(&state.pool, &state.telemetry, &state.connectors, "prometheus", records).await
}

async fn ingest_otlp_logs(
    State(state): State<IngestState>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    check_ingest_auth_and_body(&state, &headers, &body)?;
    state.connectors.ensure_active("otlp_http")?;
    let records = parse_otlp_logs(&body);
    admit_records(&state.pool, &state.telemetry, &state.connectors, "otlp_http", records).await
}

async fn ingest_webhook(
    State(state): State<IngestState>,
    Path(name): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    check_ingest_auth_and_body(&state, &headers, &body)?;
    state.connectors.ensure_active("generic_webhook")?;
    let records = parse_generic_webhook(&body, &name);
    admit_records(&state.pool, &state.telemetry, &state.connectors, "generic_webhook", records).await
}

fn authorized(headers: &HeaderMap, token: &[u8]) -> bool {
    let supplied = headers.get("x-observalog-token").and_then(|v| v.to_str().ok()).unwrap_or_default();
    constant_time_token_eq(supplied.as_bytes(), token)
}

async fn graphql_http(
    State(state): State<IngestState>,
    headers: HeaderMap,
    req: GraphQLRequest,
) -> Result<GraphQLResponse, (StatusCode, String)> {
    if !authorized(&headers, state.token.as_bytes()) {
        return Err((StatusCode::UNAUTHORIZED, "missing or invalid dashboard token".into()));
    }
    Ok(state.schema.execute(req.into_inner()).await.into())
}

async fn graphql_ws(
    State(state): State<IngestState>,
    headers: HeaderMap,
    protocol: GraphQLProtocol,
    ws: WebSocketUpgrade,
) -> impl IntoResponse {
    let header_ok = authorized(&headers, state.token.as_bytes());
    let expected_token = state.token.clone();
    let schema = state.schema.clone();
    ws.protocols(["graphql-transport-ws", "graphql-ws"])
        .on_upgrade(move |socket| {
            GraphQLWebSocket::new(socket, schema, protocol)
                .on_connection_init(move |value| async move {
                    if header_ok {
                        return Ok(Data::default());
                    }
                    let supplied = value
                        .get("token")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    if constant_time_token_eq(supplied.as_bytes(), expected_token.as_bytes()) {
                        Ok(Data::default())
                    } else {
                        Err("missing or invalid dashboard token".into())
                    }
                })
                .serve()
        })
}

async fn dashboard_summary(State(state): State<IngestState>, headers: HeaderMap) -> Result<Json<Value>, (StatusCode, String)> {
    if !authorized(&headers, state.token.as_bytes()) {
        return Err((StatusCode::UNAUTHORIZED, "missing or invalid dashboard token".into()));
    }
    let pool = &state.pool;
    let event_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM lite_event_index WHERE observed_at >= now() - interval '60 minutes'")
        .fetch_one(pool).await.map_err(internal_error)?;
    let error_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM lite_event_index WHERE observed_at >= now() - interval '60 minutes' AND severity IN ('ERROR','FATAL')")
        .fetch_one(pool).await.map_err(internal_error)?;
    let service_count: i64 = sqlx::query_scalar("SELECT COUNT(DISTINCT service) FROM lite_event_index WHERE observed_at >= now() - interval '60 minutes' AND service IS NOT NULL")
        .fetch_one(pool).await.map_err(internal_error)?;
    let pending: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM lite_gate_work WHERE state='pending'").fetch_one(pool).await.map_err(internal_error)?;
    let leased: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM lite_gate_work WHERE state='leased'").fetch_one(pool).await.map_err(internal_error)?;
    let dead: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM lite_gate_work WHERE state='dead'").fetch_one(pool).await.map_err(internal_error)?;
    let latest: Option<chrono::DateTime<chrono::Utc>> = sqlx::query_scalar("SELECT MAX(observed_at) FROM lite_event_index").fetch_one(pool).await.map_err(internal_error)?;
    let services = sqlx::query("SELECT service, COUNT(*) AS events, COUNT(*) FILTER (WHERE severity IN ('ERROR','FATAL')) AS errors, MAX(observed_at) AS last_seen FROM lite_event_index WHERE observed_at >= now() - interval '60 minutes' AND service IS NOT NULL GROUP BY service ORDER BY errors DESC, events DESC")
        .fetch_all(pool).await.map_err(internal_error)?;
    let service_json: Vec<Value> = services.iter().map(|r| json!({
        "service": r.try_get::<String,_>("service").unwrap_or_default(),
        "events": r.try_get::<i64,_>("events").unwrap_or(0),
        "errors": r.try_get::<i64,_>("errors").unwrap_or(0),
        "last_seen": r.try_get::<Option<chrono::DateTime<chrono::Utc>>,_>("last_seen").ok().flatten()
    })).collect();
    Ok(Json(json!({"window_minutes":60,"event_count":event_count,"error_count":error_count,"service_count":service_count,"queue":{"pending":pending,"leased":leased,"dead":dead},"last_event_at":latest,"services":service_json})))
}

async fn dashboard_logs(State(state): State<IngestState>, headers: HeaderMap, axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String,String>>) -> Result<Json<Value>, (StatusCode, String)> {
    if !authorized(&headers, state.token.as_bytes()) {
        return Err((StatusCode::UNAUTHORIZED, "missing or invalid dashboard token".into()));
    }
    let limit = params.get("limit").and_then(|v| v.parse::<i64>().ok()).unwrap_or(50).clamp(1,100);
    let ids = params.get("ids").map(|raw| raw.split(',').filter_map(|v| v.trim().parse::<i64>().ok()).take(100).collect::<Vec<_>>()).unwrap_or_default();
    let rows = if ids.is_empty() {
        sqlx::query("SELECT i.id, i.event_ts, i.observed_at, i.service, i.instance, i.severity, i.error_code, i.outcome, i.trace_id, i.request_id, i.quality_flags, p.canonical->>'message' AS message FROM lite_event_index i LEFT JOIN lite_event_payload p ON p.id=i.id ORDER BY i.observed_at DESC LIMIT $1")
            .bind(limit).fetch_all(&state.pool).await.map_err(internal_error)?
    } else {
        sqlx::query("SELECT i.id, i.event_ts, i.observed_at, i.service, i.instance, i.severity, i.error_code, i.outcome, i.trace_id, i.request_id, i.quality_flags, p.canonical->>'message' AS message FROM lite_event_index i LEFT JOIN lite_event_payload p ON p.id=i.id WHERE i.id = ANY($1) ORDER BY i.observed_at DESC")
            .bind(&ids).fetch_all(&state.pool).await.map_err(internal_error)?
    };
    let events: Vec<Value> = rows.iter().map(|r| json!({
        "id": r.try_get::<i64,_>("id").unwrap_or(0),
        "event_ts": r.try_get::<chrono::DateTime<chrono::Utc>,_>("event_ts").ok(),
        "observed_at": r.try_get::<chrono::DateTime<chrono::Utc>,_>("observed_at").ok(),
        "service": r.try_get::<Option<String>,_>("service").ok().flatten(),
        "instance": r.try_get::<Option<String>,_>("instance").ok().flatten(),
        "severity": r.try_get::<Option<String>,_>("severity").ok().flatten(),
        "error_code": r.try_get::<Option<String>,_>("error_code").ok().flatten(),
        "outcome": r.try_get::<Option<String>,_>("outcome").ok().flatten(),
        "trace_id": r.try_get::<Option<String>,_>("trace_id").ok().flatten(),
        "request_id": r.try_get::<Option<String>,_>("request_id").ok().flatten(),
        "message": r.try_get::<Option<String>,_>("message").ok().flatten(),
        "quality_flags": r.try_get::<Value,_>("quality_flags").unwrap_or(json!([]))
    })).collect();
    Ok(Json(json!({"events":events})))
}

async fn dashboard_findings(State(state): State<IngestState>, headers: HeaderMap, axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String,String>>) -> Result<Json<Value>, (StatusCode, String)> {
    if !authorized(&headers, state.token.as_bytes()) {
        return Err((StatusCode::UNAUTHORIZED, "missing or invalid dashboard token".into()));
    }
    let page = params.get("page").and_then(|v| v.parse::<i64>().ok()).unwrap_or(1).max(1);
    let page_size = params.get("page_size").and_then(|v| v.parse::<i64>().ok()).unwrap_or(12).clamp(1,50);
    let offset = (page - 1) * page_size;
    let total: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM lite_findings").fetch_one(&state.pool).await.map_err(internal_error)?;
    let rows = sqlx::query("SELECT id, category, title, likely_cause, confidence, primary_event_id, evidence_event_ids, affected_services, alternatives, evidence, first_seen, last_seen, occurrence_count FROM lite_findings ORDER BY last_seen DESC LIMIT $1 OFFSET $2")
        .bind(page_size).bind(offset).fetch_all(&state.pool).await.map_err(internal_error)?;
    let findings: Vec<Value> = rows.iter().map(|r| json!({
        "id": r.try_get::<i64,_>("id").unwrap_or(0),
        "category": r.try_get::<String,_>("category").unwrap_or_default(),
        "title": r.try_get::<String,_>("title").unwrap_or_default(),
        "likely_cause": r.try_get::<String,_>("likely_cause").unwrap_or_default(),
        "confidence": r.try_get::<f64,_>("confidence").unwrap_or(0.0),
        "primary_event_id": r.try_get::<i64,_>("primary_event_id").unwrap_or(0),
        "evidence_event_ids": r.try_get::<Value,_>("evidence_event_ids").unwrap_or(json!([])),
        "affected_services": r.try_get::<Value,_>("affected_services").unwrap_or(json!([])),
        "alternatives": r.try_get::<Value,_>("alternatives").unwrap_or(json!([])),
        "evidence": r.try_get::<Value,_>("evidence").unwrap_or(json!({})),
        "first_seen": r.try_get::<chrono::DateTime<chrono::Utc>,_>("first_seen").ok(),
        "last_seen": r.try_get::<chrono::DateTime<chrono::Utc>,_>("last_seen").ok(),
        "occurrence_count": r.try_get::<i64,_>("occurrence_count").unwrap_or(1)
    })).collect();
    Ok(Json(json!({"findings":findings,"page":page,"page_size":page_size,"total":total,"total_pages":((total+page_size-1)/page_size)})))
}

fn decode_body(body: &[u8], source_header: &str) -> Vec<(String, Value, Option<String>)> {
    let text = String::from_utf8_lossy(body);
    if let Ok(value) = serde_json::from_str::<Value>(&text) {
        return values_to_records(value, source_header);
    }

    text.lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| record_from_line(line, source_header))
        .collect()
}

fn values_to_records(value: Value, source_header: &str) -> Vec<(String, Value, Option<String>)> {
    match value {
        Value::Array(items) => items.into_iter()
            .map(|item| record_from_value(item, source_header))
            .collect(),
        other => vec![record_from_value(other, source_header)],
    }
}

fn record_from_line(line: &str, source_header: &str) -> (String, Value, Option<String>) {
    match serde_json::from_str::<Value>(line) {
        Ok(value) => record_from_value(value, source_header),
        Err(_) => (
            sanitize_text_nulls(line),
            json!({"source_name":sanitize_text_nulls(source_header),"format":"text"}),
            None,
        ),
    }
}

fn record_from_value(value: Value, source_header: &str) -> (String, Value, Option<String>) {
    let mut metadata = match &value {
        Value::Object(map) => Value::Object(map.clone()),
        _ => json!({"record":value}),
    };
    if !metadata.is_object() {
        metadata = json!({"record":metadata});
    }
    if let Some(object) = metadata.as_object_mut() {
        object.entry("source_name".to_string()).or_insert_with(|| json!(source_header));
    }
    sanitize_json_nulls(&mut metadata);

    let is_fluent_bit_envelope = value.get("log").and_then(Value::as_str).is_some()
        && (value.get("source_path").is_some() || value.get("tag").is_some());
    let raw_text = if is_fluent_bit_envelope {
        value.get("log").and_then(Value::as_str).unwrap_or_default().trim_end_matches('\n').to_string()
    } else {
        match &value {
            Value::String(s) => s.clone(),
            _ => serde_json::to_string(&value).unwrap_or_else(|_| value.to_string()),
        }
    };
    let raw_text = sanitize_text_nulls(&raw_text);

    let source_path = value.get("source_path").and_then(Value::as_str);
    let source_offset = value.get("source_offset").and_then(value_to_string);
    let source_key = source_path.zip(source_offset.as_deref())
        .map(|(path, offset)| sanitize_text_nulls(&format!("{source_header}:{path}:{offset}")));

    (raw_text, metadata, source_key)
}

fn value_to_string(value: &Value) -> Option<String> {
    match value {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn internal_error(error: sqlx::Error) -> (StatusCode, String) {
    (StatusCode::SERVICE_UNAVAILABLE, format!("durable ingest unavailable: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn token_comparison_requires_exact_secret() {
        assert!(constant_time_token_eq(b"secret-token", b"secret-token"));
        assert!(!constant_time_token_eq(b"secret-token", b"secret-token-2"));
        assert!(!constant_time_token_eq(b"", b"secret-token"));
    }

    #[test]
    fn unwraps_fluent_bit_envelope_and_uses_path_offset_identity() {
        let line = r#"{"log":"{\"message\":\"hello\"}\n","source_path":"/var/log/app.log","source_offset":88,"tag":"app.raw"}"#;
        let (raw, metadata, key) = record_from_line(line, "fluent-bit");
        assert_eq!(raw, r#"{"message":"hello"}"#);
        assert_eq!(metadata["source_path"], "/var/log/app.log");
        assert_eq!(key.as_deref(), Some("fluent-bit:/var/log/app.log:88"));
    }

    #[test]
    fn accepts_plain_text_without_fabricating_identifiers() {
        let (raw, metadata, key) = record_from_line("2026-11-25 ERROR payment timed out", "manual");
        assert_eq!(raw, "2026-11-25 ERROR payment timed out");
        assert_eq!(metadata["source_name"], "manual");
        assert_eq!(key, None);
    }

    #[test]
    fn decodes_json_lines_and_arrays() {
        let values = decode_body(br#"{"message":"one"}
{"message":"two"}"#, "test");
        assert_eq!(values.len(), 2);
        let array = decode_body(br#"[{"message":"one"},{"message":"two"}]"#, "test");
        assert_eq!(array.len(), 2);
    }
}
