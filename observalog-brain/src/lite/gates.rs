use super::{
    adapter,
    graph_diagnosis::{self, DiagnosticEvent, EvidenceEdge},
    model::{sanitize_json_nulls, sanitize_text_nulls, CanonicalEvent},
    queue::{self, WorkItem},
    telemetry::{FindingEvent, TelemetryHub},
};
use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::{Value, json};
use sqlx::{FromRow, PgPool};
use std::sync::Arc;
use tokio::time::{sleep, Duration as TokioDuration};
use tracing::{debug, error};

type GateFuture<'a> = std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>>;
type GateProcessor = for<'a> fn(&'a PgPool, &'a WorkItem, &'a TelemetryHub) -> GateFuture<'a>;

#[derive(Debug, FromRow)]
struct EventRow {
    id: i64,
    event_ts: DateTime<Utc>,
    observed_at: DateTime<Utc>,
    service: Option<String>,
    instance: Option<String>,
    version: Option<String>,
    tenant_id: Option<String>,
    severity: Option<String>,
    trace_id: Option<String>,
    span_id: Option<String>,
    parent_span_id: Option<String>,
    request_id: Option<String>,
    business_entity_id: Option<String>,
    dependency_name: Option<String>,
    outcome: Option<String>,
    error_code: Option<String>,
    message: Option<String>,
    error_kind: Option<String>,
    error_message: Option<String>,
}

#[derive(Debug, Clone, FromRow, Serialize)]
struct RelatedEvent {
    id: i64,
    event_ts: DateTime<Utc>,
    observed_at: DateTime<Utc>,
    service: Option<String>,
    instance: Option<String>,
    version: Option<String>,
    tenant_id: Option<String>,
    severity: Option<String>,
    trace_id: Option<String>,
    span_id: Option<String>,
    parent_span_id: Option<String>,
    request_id: Option<String>,
    business_entity_id: Option<String>,
    dependency_name: Option<String>,
    outcome: Option<String>,
    error_code: Option<String>,
    message: Option<String>,
    error_kind: Option<String>,
    error_message: Option<String>,
}

#[derive(Debug, FromRow, Serialize)]
struct Cohort {
    instance: Option<String>,
    version: Option<String>,
    tenant_id: Option<String>,
    total: i64,
    failures: i64,
}

pub async fn run_normalize(pool: PgPool, telemetry: Arc<TelemetryHub>) {
    run_loop(pool, telemetry, "normalize", normalize_one).await;
}

pub async fn run_quality(pool: PgPool, telemetry: Arc<TelemetryHub>) {
    run_loop(pool, telemetry, "quality", quality_one).await;
}

pub async fn run_correlation(pool: PgPool, telemetry: Arc<TelemetryHub>) {
    super::correlation::run(pool, telemetry).await;
}

pub async fn run_detection(pool: PgPool, telemetry: Arc<TelemetryHub>) {
    run_loop(pool, telemetry, "detect", detect_one).await;
}

pub async fn run_reasoning(pool: PgPool, telemetry: Arc<TelemetryHub>) {
    run_loop(pool, telemetry, "reason", reason_one).await;
}

async fn run_loop(
    pool: PgPool,
    telemetry: Arc<TelemetryHub>,
    gate: &'static str,
    process: GateProcessor,
) {
    loop {
        match queue::claim(&pool, gate).await {
            Ok(Some(work)) => {
                let guard = telemetry.begin_work(gate);
                match process(&pool, &work, &telemetry).await {
                    Ok(()) => guard.succeed(),
                    Err(err) => {
                        guard.fail(work.work_id, &work.raw_id, &err);
                        error!(gate, work_id=work.work_id, attempts=work.attempts + 1, error=%err, "gate processing failed");
                        queue::fail(&pool, &work, &err).await;
                    }
                }
            }
            Ok(None) => sleep(TokioDuration::from_millis(200)).await,
            Err(err) => {
                error!(gate, error=%err, "gate queue read failed");
                sleep(TokioDuration::from_secs(1)).await;
            }
        }
    }
}

fn normalize_one<'a>(pool: &'a PgPool, work: &'a WorkItem, _telemetry: &'a TelemetryHub) -> GateFuture<'a> {
    Box::pin(async move {
        // Use the durable receipt timestamp, not worker execution time. This
        // keeps inferred event timestamps stable across retries and replays.
        let mut event = adapter::adapt(&work.raw_text, &work.source_metadata, work.received_at);
        let mut canonical = serde_json::to_value(&event)?;
        let mut source_metadata = work.source_metadata.clone();
        let raw_text = sanitize_text_nulls(&work.raw_text);
        let had_nulls = sanitize_json_nulls(&mut canonical)
            | sanitize_json_nulls(&mut source_metadata);
        if had_nulls {
            event = serde_json::from_value(canonical.clone())?;
            if let Some(flags) = event.quality.get_mut("flags").and_then(Value::as_array_mut) {
                flags.push(Value::String("null_byte_sanitized".to_string()));
            }
            canonical = serde_json::to_value(&event)?;
        }
        let mut tx = pool.begin().await?;

        let payload_id: i64 = sqlx::query_scalar(
            r#"
            INSERT INTO lite_event_payload
                (raw_id, raw_text, source_metadata, canonical, provenance, quality)
            VALUES ($1,$2,$3,$4,$5,$6)
            ON CONFLICT (raw_id) DO UPDATE SET raw_id=EXCLUDED.raw_id
            RETURNING id
            "#
        )
        .bind(&work.raw_id)
        .bind(&raw_text)
        .bind(&source_metadata)
        .bind(&canonical)
        .bind(&event.provenance)
        .bind(&event.quality)
        .fetch_one(&mut *tx)
        .await?;

        if let Some(source_key) = source_identity_key(&event, &work.source_metadata) {
            let inserted: Option<String> = sqlx::query_scalar(
                "INSERT INTO lite_source_identity (source_key,payload_id) VALUES ($1,$2) ON CONFLICT (source_key) DO NOTHING RETURNING source_key"
            )
            .bind(source_key)
            .bind(payload_id)
            .fetch_optional(&mut *tx)
            .await?;
            if inserted.is_none() {
                tx.rollback().await?;
                queue::complete(pool, work, None, None).await?;
                debug!(work_id=work.work_id, "source event identity already processed; duplicate suppressed");
                return Ok(());
            }
        }

        sqlx::query(
            r#"
            INSERT INTO lite_event_index
                (id,event_ts,observed_at,service,instance,version,environment,region,tenant_id,
                 severity,trace_id,span_id,parent_span_id,request_id,business_entity_id,
                 event_name,outcome,duration_ms,error_code,source_name,quality_score,quality_flags)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,0,$21)
            ON CONFLICT (event_ts,id) DO NOTHING
            "#
        )
        .bind(payload_id)
        .bind(event.event_ts)
        .bind(event.observed_at)
        .bind(&event.service)
        .bind(&event.instance)
        .bind(&event.version)
        .bind(&event.environment)
        .bind(&event.region)
        .bind(&event.tenant_id)
        .bind(&event.severity)
        .bind(&event.trace_id)
        .bind(&event.span_id)
        .bind(&event.parent_span_id)
        .bind(&event.request_id)
        .bind(&event.business_entity_id)
        .bind(&event.event_name)
        .bind(&event.outcome)
        .bind(event.duration_ms)
        .bind(&event.error_code)
        .bind(&event.source_name)
        .bind(&event.quality["flags"])
        .execute(&mut *tx)
        .await?;

        sqlx::query("UPDATE lite_gate_work SET state='done', lease_until=NULL, payload_id=$2, event_ts=$3, last_error=NULL WHERE id=$1")
            .bind(work.work_id).bind(payload_id).bind(event.event_ts).execute(&mut *tx).await?;
        sqlx::query("INSERT INTO lite_gate_work (raw_id,gate_name,payload_id,event_ts) VALUES ($1,'quality',$2,$3) ON CONFLICT (raw_id,gate_name) DO NOTHING")
            .bind(&work.raw_id).bind(payload_id).bind(event.event_ts).execute(&mut *tx).await?;

        tx.commit().await?;
        Ok(())
    })
}

fn source_identity_key(event: &CanonicalEvent, metadata: &Value) -> Option<String> {
    let source_id = event.source_event_id.as_ref()?;
    // Scope source event IDs to their actual collection stream. Event IDs can
    // be unique inside a file/service but reused by another producer or stream.
    let source = metadata.get("source_path").and_then(Value::as_str)
        .or(event.source_name.as_deref())
        .unwrap_or("unknown-source");
    let service = event.service.as_deref().unwrap_or("unknown-service");
    let instance = event.instance.as_deref().unwrap_or("unknown-instance");
    Some(format!("{source}:{service}:{instance}:{source_id}"))
}

fn has_text(value: &Option<String>) -> bool {
    value.as_deref().is_some_and(|text| !text.trim().is_empty())
}

fn assess_quality(event: &CanonicalEvent) -> Value {
    let mut flags: Vec<String> = event.quality["flags"].as_array()
        .map(|items| items.iter().filter_map(Value::as_str).map(str::to_string).collect())
        .unwrap_or_default();

    if !has_text(&event.span_id) { flags.push("span_id_missing".into()); }
    if !has_text(&event.parent_span_id) { flags.push("parent_span_missing".into()); }
    if !has_text(&event.version) { flags.push("service_version_missing".into()); }
    if !has_text(&event.instance) { flags.push("service_instance_missing".into()); }
    if !has_text(&event.outcome) { flags.push("outcome_unknown".into()); }
    if event.duration_ms.is_none() { flags.push("duration_unknown".into()); }

    let mapped = [
        has_text(&event.service), has_text(&event.severity), has_text(&event.message),
        !event.event_ts_inferred, has_text(&event.trace_id), has_text(&event.request_id),
    ].into_iter().filter(|present| *present).count();
    // Deduplicate before scoring: duplicate delivery or duplicate flags must not
    // amplify the quality penalty for the same conflict.
    flags.sort();
    flags.dedup();
    let conflict_count = flags.iter().filter(|flag| flag.starts_with("conflicting_")).count();
    let score = (mapped as f64 / 6.0 - conflict_count as f64 * 0.15).clamp(0.0, 1.0);
    let eligibility = |field: &str, present: bool, valid: bool| {
        if !present {
            "unavailable"
        } else if !valid {
            "invalid"
        } else if flags.iter().any(|flag| flag.starts_with("conflicting_") && flag.contains(field)) {
            "ambiguous"
        } else {
            "eligible"
        }
    };
    let correlation_eligibility = json!({
        "trace_id": eligibility(
            "trace_id",
            has_text(&event.trace_id),
            event.trace_id.as_deref().is_some_and(super::correlation::usable_trace_id)
        ),
        "request_id": eligibility("request_id", has_text(&event.request_id), true),
        "business_entity_id": eligibility("business_entity_id", has_text(&event.business_entity_id), true),
        "message_id": eligibility("message_id", has_text(&event.message_id), true),
        "span_id": eligibility("span_id", has_text(&event.span_id), true),
        "parent_span_id": eligibility("parent_span_id", has_text(&event.parent_span_id), true)
    });
    json!({
        "format": event.quality["format"],
        "flags": flags,
        "mapping_confidence": score,
        "event_ts_inferred": event.event_ts_inferred,
        "mapping_confidence_type": "heuristic_mapping_completeness",
        "correlation_eligibility": correlation_eligibility
    })
}

fn quality_one<'a>(pool: &'a PgPool, work: &'a WorkItem, _telemetry: &'a TelemetryHub) -> std::pin::Pin<Box<dyn std::future::Future<Output=Result<()>> + Send + 'a>> {
    Box::pin(async move {
        let payload_id = work.payload_id.context("quality work has no payload_id")?;
        let (canonical,): (Value,) = sqlx::query_as("SELECT canonical FROM lite_event_payload WHERE id=$1")
            .bind(payload_id).fetch_one(pool).await?;
        let event: CanonicalEvent = serde_json::from_value(canonical)?;
        let quality = assess_quality(&event);

        let mut tx = pool.begin().await?;
        sqlx::query("UPDATE lite_event_payload SET quality=$2 WHERE id=$1")
            .bind(payload_id).bind(&quality).execute(&mut *tx).await?;
        sqlx::query("UPDATE lite_event_index SET quality_score=$2, quality_flags=$3 WHERE id=$1 AND event_ts=$4")
            .bind(payload_id).bind(quality["mapping_confidence"].as_f64().unwrap_or(0.0)).bind(&quality["flags"]).bind(event.event_ts).execute(&mut *tx).await?;
        sqlx::query("UPDATE lite_gate_work SET state='done', lease_until=NULL, event_ts=$2, last_error=NULL WHERE id=$1")
            .bind(work.work_id).bind(event.event_ts).execute(&mut *tx).await?;
        sqlx::query("INSERT INTO lite_gate_work (raw_id,gate_name,payload_id,event_ts) VALUES ($1,'correlate',$2,$3) ON CONFLICT (raw_id,gate_name) DO NOTHING")
            .bind(&work.raw_id).bind(payload_id).bind(event.event_ts).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(())
    })
}

/// Gate 5 deterministic behavioral signal rules. Event-level indicators only.
#[cfg(test)]
fn detect_event_signals(event: &CanonicalEvent, threshold_ms: f64) -> Vec<(&'static str, &'static str, Value)> {
    detect_event_signals_with_failure(event, threshold_ms).0
}

fn detect_event_signals_with_failure(
    event: &CanonicalEvent,
    threshold_ms: f64,
) -> (Vec<(&'static str, &'static str, Value)>, bool) {
    let mut signals = Vec::new();
    let severity = event.severity.as_deref().unwrap_or("");
    let explicit_error = matches!(severity, "ERROR" | "FATAL");
    let explicit_failure = event.outcome.as_deref() == Some("failure");
    let sem = super::semantic_log::analyze_event(event);

    if explicit_error {
        signals.push(("error_event","high",json!({"severity":severity,"error_code":event.error_code.as_deref()})));
    }
    if explicit_failure {
        signals.push(("business_or_operation_failure","high",json!({"outcome":event.outcome.as_deref()})));
    }
    if event.error_code.is_some() || event.error_kind.is_some() || event.error_message.is_some() {
        signals.push(("error_payload_present","medium",json!({"error_code":event.error_code.as_deref(),"error_kind":event.error_kind.as_deref(),"severity":severity})));
        if matches!(severity, "INFO" | "DEBUG" | "TRACE") {
            signals.push(("error_payload_level_mismatch","medium",json!({"error_code":event.error_code.as_deref(),"severity":severity})));
        }
    }
    if !explicit_error && !explicit_failure && sem.inferred_failure {
        let level = if sem.signature.is_some() { "high" } else { "medium" };
        signals.push((
            "silent_failure_in_prose",
            level,
            json!({
                "signature": sem.signature,
                "category": sem.category,
                "innermost_clause": sem.innermost_clause,
                "matched_evidence": sem.matched_evidence,
                "inferred_dependency": sem.inferred_dependency,
                "severity": severity,
            }),
        ));
    }
    if sem.signature.is_some() {
        signals.push((
            "semantic_root_signal",
            "medium",
            json!({
                "signature": sem.signature,
                "category": sem.category,
                "dependency": sem.inferred_dependency,
                "matched_evidence": sem.matched_evidence,
            }),
        ));
    }
    if event.duration_ms.is_some_and(|value| value >= threshold_ms) {
        signals.push(("slow_operation","medium",json!({"duration_ms":event.duration_ms,"threshold_ms":threshold_ms})));
    }
    if sem.inferred_retry {
        signals.push(("retry_activity","medium",json!({"message":event.message.as_deref()})));
    }
    let code = event.error_code.as_deref().unwrap_or("").to_ascii_uppercase();
    if code.contains("DUPLICATE") || code.contains("IDEMPOTENCY") || code.contains("STATE_MISMATCH") || code.contains("INVARIANT") {
        signals.push(("business_invariant_or_idempotency","high",json!({"error_code":event.error_code.as_deref()})));
    }
    (signals, explicit_error || explicit_failure || sem.inferred_failure)
}

fn detect_one<'a>(pool: &'a PgPool, work: &'a WorkItem, telemetry: &'a TelemetryHub) -> std::pin::Pin<Box<dyn std::future::Future<Output=Result<()>> + Send + 'a>> {
    Box::pin(async move {
        let payload_id = work.payload_id.context("detection work has no payload_id")?;
        let (canonical,): (Value,) = sqlx::query_as("SELECT canonical FROM lite_event_payload WHERE id=$1")
            .bind(payload_id).fetch_one(pool).await?;
        let event: CanonicalEvent = serde_json::from_value(canonical)?;
        let threshold = std::env::var("LITE_SLOW_THRESHOLD_MS").ok()
            .and_then(|s| s.parse::<f64>().ok()).unwrap_or(1000.0);
        let (mut signals, is_failure) = detect_event_signals_with_failure(&event, threshold);

        let (lat_breach, novel_tpl) = telemetry.baselines.observe_event(
            event.tenant_id.as_deref(),
            event.service.as_deref(),
            event.duration_ms,
            is_failure,
            event.message.as_deref(),
        );
        if let Some((mean_ms, z)) = lat_breach {
            signals.push((
                "adaptive_latency_regression",
                "medium",
                json!({"duration_ms": event.duration_ms, "baseline_mean_ms": mean_ms, "z_score": z}),
            ));
        }
        if let Some(fp) = novel_tpl {
            signals.push((
                "novel_error_template",
                "medium",
                json!({"template_fingerprint": format!("{fp:016x}"), "service": event.service.as_deref()}),
            ));
        }

        let debounce_sec = std::env::var("LITE_REASON_DEBOUNCE_SEC")
            .ok()
            .and_then(|v| v.parse::<i64>().ok())
            .unwrap_or(2)
            .clamp(0, 30);

        let mut tx = pool.begin().await?;
        for (kind, level, evidence) in &signals {
            sqlx::query(
                "INSERT INTO lite_signals (event_id,event_ts,signal_type,severity,evidence) VALUES ($1,$2,$3,$4,$5) ON CONFLICT (event_id,signal_type,event_ts) DO NOTHING"
            )
            .bind(payload_id).bind(event.event_ts).bind(kind).bind(level).bind(evidence)
            .execute(&mut *tx).await?;
        }
        sqlx::query("UPDATE lite_gate_work SET state='done', lease_until=NULL, event_ts=$2, last_error=NULL WHERE id=$1")
            .bind(work.work_id).bind(event.event_ts).execute(&mut *tx).await?;
        let existing_signal: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM lite_signals WHERE event_id=$1)"
        ).bind(payload_id).fetch_one(&mut *tx).await?;
        if !signals.is_empty() || existing_signal {
            sqlx::query(
                "INSERT INTO lite_gate_work (raw_id,gate_name,payload_id,event_ts,available_at) VALUES ($1,'reason',$2,$3,now() + ($4 * INTERVAL '1 second')) ON CONFLICT (raw_id,gate_name) DO NOTHING"
            )
                .bind(&work.raw_id).bind(payload_id).bind(event.event_ts).bind(debounce_sec).execute(&mut *tx).await?;
        }
        tx.commit().await?;
        Ok(())
    })
}

fn analyze_related(e: &RelatedEvent) -> super::semantic_log::SemanticAnalysis {
    super::semantic_log::analyze_text_fields(
        e.error_code.as_deref(),
        e.error_kind.as_deref(),
        e.error_message.as_deref(),
        e.message.as_deref(),
        e.dependency_name.as_deref(),
        &Value::Null,
    )
}

fn is_failed_event(e: &RelatedEvent) -> bool {
    matches!(e.severity.as_deref(), Some("ERROR" | "FATAL"))
        || e.outcome.as_deref() == Some("failure")
        || analyze_related(e).inferred_failure
}

fn service_matches_dep(service: Option<&str>, dep: Option<&str>) -> bool {
    let (Some(svc), Some(d)) = (service, dep) else {
        return false;
    };
    let s = svc.to_ascii_lowercase();
    let dl = d.to_ascii_lowercase();
    s == dl || s.starts_with(&format!("{dl}-")) || dl.starts_with(&format!("{s}."))
}

/// Runs deterministic graph localization over correlated multi-hop events.
/// RPC parent->child call links where both caller and callee fail are oriented
/// from failing callee (initiator dependency) -> failing caller (symptom).
/// When parent spans are absent, synthesizes InferredDependencyCall edges
/// from structured/prose dependency mentions.
fn resolve_root_cascade<'a>(
    related: &'a [RelatedEvent],
    edges: &[(i64, i64, String)],
    fallback: &'a RelatedEvent,
) -> (&'a RelatedEvent, Option<String>, &'static str) {
    let by_id: std::collections::HashMap<i64, &RelatedEvent> =
        related.iter().map(|e| (e.id, e)).collect();
    let sem_map: std::collections::HashMap<i64, super::semantic_log::SemanticAnalysis> =
        related.iter().map(|e| (e.id, analyze_related(e))).collect();

    let diag_events: Vec<DiagnosticEvent> = related
        .iter()
        .map(|e| {
            let sem = sem_map.get(&e.id);
            let failed = matches!(e.severity.as_deref(), Some("ERROR" | "FATAL"))
                || e.outcome.as_deref() == Some("failure")
                || sem.is_some_and(|s| s.inferred_failure);
            DiagnosticEvent {
                id: e.id as u64,
                service: e.service.clone().unwrap_or_else(|| "unknown".into()),
                instance: e.instance.clone(),
                timestamp_ms: e.event_ts.timestamp_millis(),
                is_failure: failed,
                error_code: e
                    .error_code
                    .clone()
                    .or_else(|| sem.and_then(|s| s.signature.clone())),
                dependency: sem.and_then(|s| s.inferred_dependency.clone()),
                version: e.version.clone(),
            }
        })
        .collect();

    let mut diag_edges = Vec::with_capacity(edges.len() + 4);
    let mut explicit_pairs: std::collections::HashSet<(i64, i64)> = std::collections::HashSet::new();
    for (a, b, rel) in edges {
        let (Some(ev_a), Some(ev_b)) = (by_id.get(a), by_id.get(b)) else {
            continue;
        };
        let mapped = match rel.as_str() {
            "parent_child" => {
                explicit_pairs.insert((*a, *b));
                explicit_pairs.insert((*b, *a));
                let b_is_callee = ev_b.parent_span_id.as_deref().is_some()
                    && ev_b.parent_span_id == ev_a.span_id;
                let a_is_callee = ev_a.parent_span_id.as_deref().is_some()
                    && ev_a.parent_span_id == ev_b.span_id;
                let (callee, caller) =
                    if b_is_callee || (!a_is_callee && ev_b.event_ts < ev_a.event_ts) {
                        (*b, *a)
                    } else {
                        (*a, *b)
                    };
                EvidenceEdge::ParentChild {
                    parent: callee as u64,
                    child: caller as u64,
                }
            }
            "same_trace" => EvidenceEdge::SameTrace { a: *a as u64, b: *b as u64 },
            "same_request" => EvidenceEdge::SameRequest { a: *a as u64, b: *b as u64 },
            "same_business_entity" => EvidenceEdge::SameBusinessEntity { a: *a as u64, b: *b as u64 },
            _ => EvidenceEdge::SameMessage { a: *a as u64, b: *b as u64 },
        };
        diag_edges.push(mapped);
    }

    // Infer callee -> caller edges from prose/metadata dependency mentions when spans are missing.
    let mut seen_inferred = std::collections::HashSet::new();
    for (a, b, rel) in edges {
        if rel == "parent_child" || explicit_pairs.contains(&(*a, *b)) {
            continue;
        }
        let (Some(ev_a), Some(ev_b)) = (by_id.get(a), by_id.get(b)) else {
            continue;
        };
        if !is_failed_event(ev_a) || !is_failed_event(ev_b) || ev_a.service == ev_b.service {
            continue;
        }
        let dep_a = sem_map.get(a).and_then(|s| s.inferred_dependency.as_deref());
        let dep_b = sem_map.get(b).and_then(|s| s.inferred_dependency.as_deref());
        if service_matches_dep(ev_b.service.as_deref(), dep_a) && seen_inferred.insert((*b, *a)) {
            diag_edges.push(EvidenceEdge::InferredDependencyCall {
                parent: *b as u64,
                child: *a as u64,
            });
        } else if service_matches_dep(ev_a.service.as_deref(), dep_b) && seen_inferred.insert((*a, *b)) {
            diag_edges.push(EvidenceEdge::InferredDependencyCall {
                parent: *a as u64,
                child: *b as u64,
            });
        }
    }

    let diagnosis = graph_diagnosis::rank(&diag_events, &diag_edges);
    let root = diagnosis
        .likely_initiator
        .as_deref()
        .and_then(|svc| {
            related
                .iter()
                .filter(|e| e.service.as_deref() == Some(svc) && is_failed_event(e))
                .min_by_key(|e| e.event_ts)
        })
        .or_else(|| {
            related
                .iter()
                .filter(|e| is_failed_event(e))
                .min_by_key(|e| e.event_ts)
        })
        .unwrap_or(fallback);
    (root, diagnosis.likely_initiator, diagnosis.note)
}

fn reason_one<'a>(pool: &'a PgPool, work: &'a WorkItem, telemetry: &'a TelemetryHub) -> std::pin::Pin<Box<dyn std::future::Future<Output=Result<()>> + Send + 'a>> {
    Box::pin(async move {
        let payload_id = work.payload_id.context("reasoning work has no payload_id")?;
        let current_ts = work.event_ts.context("gate work has no event timestamp")?;
        let current: EventRow = sqlx::query_as(
            r#"SELECT e.id,e.event_ts,e.observed_at,e.service,e.instance,e.version,e.tenant_id,
                      e.severity,e.trace_id,e.span_id,e.parent_span_id,e.request_id,e.business_entity_id,
                      e.dependency_name,e.outcome,e.error_code,
                      p.canonical->>'message' AS message,
                      p.canonical->>'error_kind' AS error_kind,
                      p.canonical->>'error_message' AS error_message
               FROM lite_event_index e
               LEFT JOIN lite_event_payload p ON p.id = e.id
               WHERE e.id=$1 AND e.event_ts=$2 LIMIT 1"#
        ).bind(payload_id).bind(current_ts).fetch_one(pool).await?;

        let related: Vec<RelatedEvent> = sqlx::query_as(
            r#"
            WITH RECURSIVE graph AS (
                SELECT $1::bigint AS event_id, 0 AS depth
                UNION
                SELECT CASE WHEN l.event_a = g.event_id THEN l.event_b ELSE l.event_a END AS event_id, g.depth + 1
                FROM graph g
                JOIN lite_event_links l ON l.event_a = g.event_id OR l.event_b = g.event_id
                WHERE g.depth < 3
            )
            SELECT DISTINCT e.id,e.event_ts,e.observed_at,e.service,e.instance,e.version,e.tenant_id,e.severity,
                   e.trace_id,e.span_id,e.parent_span_id,e.request_id,e.business_entity_id,
                   e.dependency_name,e.outcome,e.error_code,
                   p.canonical->>'message' AS message,
                   p.canonical->>'error_kind' AS error_kind,
                   p.canonical->>'error_message' AS error_message
            FROM lite_event_index e
            JOIN graph g ON g.event_id = e.id
            LEFT JOIN lite_event_payload p ON p.id = e.id
            WHERE e.event_ts BETWEEN $2 - INTERVAL '2 hours' AND $2 + INTERVAL '2 hours'
            ORDER BY e.event_ts ASC LIMIT 150
            "#
        ).bind(payload_id).bind(current_ts).fetch_all(pool).await?;

        let evidence_ids_vec: Vec<i64> = if related.is_empty() {
            vec![current.id]
        } else {
            related.iter().map(|e| e.id).collect()
        };
        let edges: Vec<(i64, i64, String)> = sqlx::query_as(
            r#"
            SELECT event_a, event_b, relation_type
            FROM lite_event_links
            WHERE event_a = ANY($1) AND event_b = ANY($1)
            LIMIT 400
            "#,
        )
        .bind(&evidence_ids_vec)
        .fetch_all(pool)
        .await
        .unwrap_or_default();

        let fallback_event = RelatedEvent {
            id:current.id,event_ts:current.event_ts,observed_at:current.observed_at,service:current.service.clone(),instance:current.instance.clone(),
            version:current.version.clone(),tenant_id:current.tenant_id.clone(),severity:current.severity.clone(),
            trace_id:current.trace_id.clone(),span_id:current.span_id.clone(),parent_span_id:current.parent_span_id.clone(),request_id:current.request_id.clone(),
            business_entity_id:current.business_entity_id.clone(),dependency_name:current.dependency_name.clone(),
            outcome:current.outcome.clone(),error_code:current.error_code.clone(),
            message:current.message.clone(),error_kind:current.error_kind.clone(),error_message:current.error_message.clone()
        };
        let (primary_error, ranked_initiator, localization_note) =
            resolve_root_cascade(&related, &edges, &fallback_event);
        let focus = if ranked_initiator.is_some() { primary_error } else { &fallback_event };
        let focus_sem = analyze_related(focus);

        let cohorts: Vec<Cohort> = if let Some(service) = focus.service.as_deref() {
            sqlx::query_as(
                r#"
                SELECT instance,version,tenant_id,COUNT(*) AS total,
                       COUNT(*) FILTER (WHERE severity IN ('ERROR','FATAL') OR outcome='failure') AS failures
                FROM lite_event_index
                WHERE service=$1 AND event_ts BETWEEN $2 - INTERVAL '5 minutes' AND $2 + INTERVAL '5 minutes'
                GROUP BY instance,version,tenant_id ORDER BY total DESC LIMIT 100
                "#
            ).bind(service).bind(focus.event_ts).fetch_all(pool).await?
        } else { Vec::new() };

        let (mut category, mut cause, mut confidence) = classify_hypothesis_rich(
            focus.error_code.as_deref(),
            focus.service.as_deref(),
            focus.severity.as_deref(),
            focus.outcome.as_deref(),
            focus.message.as_deref(),
            &focus_sem,
        );
        let mut alternatives = Vec::new();
        let mut cohort_reason = None;

        let base_category = category.clone();
        let cohort_update = refine_cohort_hypothesis(
            &cohorts,
            focus.instance.as_deref(),
            focus.version.as_deref(),
            focus.tenant_id.as_deref(),
        );
        if let Some(refinement) = cohort_update.primary {
            alternatives.push(json!({
                "category": base_category,
                "note": "Initial error/signal hypothesis retained as an alternative after cohort isolation refinement."
            }));
            category = refinement.category;
            cause = refinement.cause;
            confidence = confidence.max(refinement.confidence);
            cohort_reason = Some(refinement.reason);
        }
        alternatives.extend(cohort_update.secondary_alternatives);

        let mut services: Vec<String> = related.iter().filter_map(|e| e.service.clone()).collect();
        if let Some(service) = current.service.clone() { services.push(service); }
        services.sort(); services.dedup();

        if related.len() > 1 && primary_error.id != current.id {
            alternatives.push(json!({
                "category": "downstream_symptom",
                "event_id": current.id,
                "service": current.service.as_deref(),
                "note": localization_note
            }));
        }

        let primary_event_id = primary_error.id;
        let evidence = json!({
            "primary_event_id":primary_event_id,
            "trigger_event_id":current.id,
            "ranked_initiator":ranked_initiator,
            "semantic_analysis":{
                "signature": focus_sem.signature,
                "innermost_clause": focus_sem.innermost_clause,
                "inferred_dependency": focus_sem.inferred_dependency,
                "matched_evidence": focus_sem.matched_evidence,
                "inference_method": if focus.error_code.is_some() { "structured_error_code" } else { "semantic_text_fallback" }
            },
            "related_events":related,
            "cohort_comparison":cohorts,
            "cohort_interpretation":cohort_reason,
            "correlation_is_causal":false,
            "limitations":["This deterministic first-pass finding is a hypothesis, not an automated remediation decision.",
                "Temporal ordering is not sufficient to prove causality."]
        });
        let bucket = focus.event_ts.timestamp().div_euclid(300);
        let bucket_ts = DateTime::<Utc>::from_timestamp(bucket * 300, 0).unwrap_or(focus.event_ts);
        let key_disc = incident_key_discriminator(
            focus.error_code.as_deref(),
            &focus_sem,
            focus.message.as_deref(),
        );
        let incident_key = format!(
            "{}:{}:{}:{}",
            category,
            focus.service.as_deref().unwrap_or("unknown"),
            key_disc,
            bucket
        );
        let title = format!("{} signal in {}", category.replace('_'," "), focus.service.as_deref().unwrap_or("unidentified service"));
        let affected = json!(services);
        let evidence_ids = json!(evidence_ids_vec);

        let mut tx = pool.begin().await?;
        let (finding_id, persisted_conf, persisted_first, persisted_last, persisted_occ): (
            i64,
            f64,
            DateTime<Utc>,
            DateTime<Utc>,
            i64,
        ) = sqlx::query_as(
            r#"
            INSERT INTO lite_findings
                (bucket_ts,incident_key,category,title,likely_cause,confidence,primary_event_id,
                 evidence_event_ids,affected_services,alternatives,evidence,first_seen,last_seen)
            VALUES ($12,$1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$11)
            ON CONFLICT (incident_key, bucket_ts) DO UPDATE SET
                first_seen=LEAST(lite_findings.first_seen,EXCLUDED.first_seen),
                last_seen=GREATEST(lite_findings.last_seen,EXCLUDED.last_seen),
                occurrence_count=CASE
                    WHEN EXCLUDED.last_seen > lite_findings.last_seen
                    THEN GREATEST(lite_findings.occurrence_count + 1, jsonb_array_length(EXCLUDED.evidence_event_ids))
                    ELSE GREATEST(lite_findings.occurrence_count, jsonb_array_length(EXCLUDED.evidence_event_ids))
                END,
                confidence=GREATEST(lite_findings.confidence,EXCLUDED.confidence),
                evidence=EXCLUDED.evidence,
                evidence_event_ids=EXCLUDED.evidence_event_ids,
                affected_services=EXCLUDED.affected_services,
                alternatives=EXCLUDED.alternatives
            RETURNING id, confidence, first_seen, last_seen, occurrence_count
            "#
        )
        .bind(&incident_key).bind(&category).bind(&title).bind(&cause).bind(confidence)
        .bind(primary_event_id).bind(evidence_ids).bind(affected).bind(json!(alternatives)).bind(evidence)
        .bind(focus.event_ts).bind(bucket_ts)
        .fetch_one(&mut *tx).await?;

        sqlx::query("UPDATE lite_gate_work SET state='done', lease_until=NULL, last_error=NULL WHERE id=$1")
            .bind(work.work_id).execute(&mut *tx).await?;
        tx.commit().await?;
        telemetry.publish_finding(FindingEvent {
            id: finding_id,
            category: category.clone(),
            title,
            likely_cause: cause,
            confidence: persisted_conf,
            affected_services: services,
            occurrence_count: persisted_occ,
            first_seen: persisted_first.to_rfc3339(),
            last_seen: persisted_last.to_rfc3339(),
        });
        debug!(work_id=work.work_id, incident_key, category, confidence, "evidence-backed finding updated");
        Ok(())
    })
}

struct CohortRefinement {
    category: String,
    cause: String,
    confidence: f64,
    reason: &'static str,
}

struct CohortUpdate {
    primary: Option<CohortRefinement>,
    secondary_alternatives: Vec<Value>,
}

fn summarize_split(cohorts: &[Cohort], pred: impl Fn(&Cohort) -> bool) -> (i64, i64) {
    cohorts
        .iter()
        .filter(|c| pred(c))
        .fold((0_i64, 0_i64), |(fail, tot), c| (fail + c.failures, tot + c.total))
}

/// Returns true only when failures are meaningfully concentrated in the target
/// slice compared to a genuinely healthier peer slice (>=2 target failures and
/// either zero peer failures or >=4x failure-rate skew with >80% peer success).
fn cohort_is_isolated(target_failures: i64, target_total: i64, other_failures: i64, other_total: i64) -> bool {
    if target_failures < 2 || target_total <= 0 || other_total <= 0 {
        return false;
    }
    let other_success = other_total - other_failures;
    if other_success <= 0 {
        return false;
    }
    if other_failures == 0 {
        return true;
    }
    other_success > other_failures.saturating_mul(4)
        && (target_failures as i128) * (other_total as i128)
            >= 4 * (other_failures as i128) * (target_total as i128)
}

fn push_cohort_candidate(
    primary: &mut Option<CohortRefinement>,
    secondary_alternatives: &mut Vec<Value>,
    candidate: CohortRefinement,
) {
    if primary.is_none() {
        *primary = Some(candidate);
    } else {
        secondary_alternatives.push(json!({
            "category": candidate.category,
            "note": candidate.reason,
        }));
    }
}

/// Compares same-version instances, software versions, and tenants against
/// healthy peer cohorts without clobbering narrower instance drift or
/// uniform multi-tenant outages.
fn refine_cohort_hypothesis(
    cohorts: &[Cohort],
    instance: Option<&str>,
    version: Option<&str>,
    tenant: Option<&str>,
) -> CohortUpdate {
    let mut primary = None;
    let mut secondary_alternatives = Vec::new();

    if let (Some(instance), Some(version)) = (instance, version) {
        let (target_fail, target_tot) = summarize_split(cohorts, |c| {
            c.instance.as_deref() == Some(instance) && c.version.as_deref() == Some(version)
        });
        let (peer_fail, peer_tot) = summarize_split(cohorts, |c| {
            c.instance.as_deref() != Some(instance) && c.version.as_deref() == Some(version)
        });
        if cohort_is_isolated(target_fail, target_tot, peer_fail, peer_tot) {
            push_cohort_candidate(
                &mut primary,
                &mut secondary_alternatives,
                CohortRefinement {
                    category: "instance_or_configuration_drift".into(),
                    cause: format!("Failures are concentrated on instance {instance} while peers running version {version} show successful events; inspect instance-specific configuration and runtime state."),
                    confidence: 0.78,
                    reason: "same-version instance comparison shows a failing instance and healthy peers",
                },
            );
        }
    }

    if let Some(version) = version {
        let (target_fail, target_tot) = summarize_split(cohorts, |c| c.version.as_deref() == Some(version));
        let (other_fail, other_tot) = summarize_split(cohorts, |c| c.version.as_deref() != Some(version));
        if cohort_is_isolated(target_fail, target_tot, other_fail, other_tot) {
            push_cohort_candidate(
                &mut primary,
                &mut secondary_alternatives,
                CohortRefinement {
                    category: "version_correlated_regression".into(),
                    cause: format!("Failures are associated with version {version}, while other versions have successful events; compare deployment changes and the affected code path."),
                    confidence: 0.76,
                    reason: "version cohort comparison shows different outcomes across versions",
                },
            );
        }
    }

    if let Some(tenant) = tenant {
        let (target_fail, target_tot) = summarize_split(cohorts, |c| c.tenant_id.as_deref() == Some(tenant));
        let (other_fail, other_tot) = summarize_split(cohorts, |c| c.tenant_id.as_deref() != Some(tenant));
        if cohort_is_isolated(target_fail, target_tot, other_fail, other_tot) {
            push_cohort_candidate(
                &mut primary,
                &mut secondary_alternatives,
                CohortRefinement {
                    category: "tenant_scoped_configuration_or_behavior".into(),
                    cause: format!("Failures are concentrated in tenant {tenant} while other tenants have successful events; compare tenant-specific flags, policies and configuration."),
                    confidence: 0.78,
                    reason: "tenant cohort comparison reveals a healthy control group",
                },
            );
        }
    }

    CohortUpdate { primary, secondary_alternatives }
}

fn incident_key_discriminator(
    error_code: Option<&str>,
    sem: &super::semantic_log::SemanticAnalysis,
    message: Option<&str>,
) -> String {
    if let Some(code) = error_code.filter(|c| !c.trim().is_empty()) {
        return code.to_string();
    }
    if let Some(sig) = sem.signature.as_deref().filter(|s| !s.is_empty()) {
        return sig.to_string();
    }
    if let Some(msg) = message.filter(|m| !m.trim().is_empty()) {
        let fp = super::ml_advisory::template_fingerprint(msg);
        return format!("tpl_{:08x}", fp & 0xffff_ffff);
    }
    "no-code".to_string()
}

fn classify_hypothesis_rich(
    error_code: Option<&str>,
    service: Option<&str>,
    severity: Option<&str>,
    outcome: Option<&str>,
    message: Option<&str>,
    sem: &super::semantic_log::SemanticAnalysis,
) -> (String, String, f64) {
    let code = error_code.unwrap_or("").to_ascii_uppercase();
    let service = service.unwrap_or("unknown");
    let cause_detail = sem
        .innermost_clause
        .as_deref()
        .or(message)
        .map(|s| s.chars().take(160).collect::<String>());

    if ["JWT", "OIDC", "ISSUER", "AUDIENCE", "TOKEN", "CREDENTIAL"]
        .iter()
        .any(|v| code.contains(v))
    {
        (
            "authentication_or_identity_configuration".into(),
            format!("Identity validation failed in {service}; compare issuer, audience, credential and clock configuration."),
            0.78,
        )
    } else if ["CONFIG", "FLAG", "SECRET", "SETTING", "ENV_MISSING"]
        .iter()
        .any(|v| code.contains(v))
    {
        (
            "configuration".into(),
            format!("Configuration-related failure reported by {service}; compare effective configuration across instances and environments."),
            0.72,
        )
    } else if ["DEADLOCK", "SQL", "DB_", "DATABASE", "CONNECTION_POOL", "40P01", "40001"]
        .iter()
        .any(|v| code.contains(v))
    {
        (
            "database_or_concurrency".into(),
            format!("Database or concurrency failure reported by {service}; inspect transaction ordering, lock waits and pool utilization."),
            0.74,
        )
    } else if ["429", "503", "504", "TIMEOUT", "DNS", "EAI_AGAIN", "UPSTREAM", "RATE_LIMIT"]
        .iter()
        .any(|v| code.contains(v))
    {
        (
            "external_dependency_or_network".into(),
            format!("Dependency/network failure reported by {service}; inspect upstream health, response codes, latency and retry policy."),
            0.76,
        )
    } else if ["OOM", "MEMORY", "RESOURCE", "POOL_EXHAUSTED", "TOO_MANY"]
        .iter()
        .any(|v| code.contains(v))
    {
        (
            "resource_exhaustion".into(),
            format!("Resource pressure reported by {service}; correlate heap, CPU, threads, sockets and queue depth."),
            0.76,
        )
    } else if ["SCHEMA", "TYPE_MISMATCH", "DESERIALIZE", "SERDE", "CONTRACT"]
        .iter()
        .any(|v| code.contains(v))
    {
        (
            "data_or_schema_contract".into(),
            format!("Data contract incompatibility is indicated in {service}; compare producer and consumer field types and schema versions."),
            0.78,
        )
    } else if ["DUPLICATE", "IDEMPOTENCY", "REPLAY"]
        .iter()
        .any(|v| code.contains(v))
    {
        (
            "async_delivery_or_idempotency".into(),
            format!("Duplicate processing or idempotency behavior is implicated in {service}; compare message IDs, delivery attempts and side effects."),
            0.78,
        )
    } else if ["STATE_MISMATCH", "INVARIANT", "BUSINESS_RULE", "LEDGER"]
        .iter()
        .any(|v| code.contains(v))
    {
        (
            "business_logic_or_consistency".into(),
            format!("A business-state invariant appears violated in {service}; compare persisted state transitions with external side effects."),
            0.78,
        )
    } else if let Some(cat) = sem.category {
        let sig = sem.signature.as_deref().unwrap_or("runtime_signal");
        let excerpt = cause_detail.unwrap_or_else(|| sig.to_string());
        let dep_note = sem
            .inferred_dependency
            .as_deref()
            .map(|d| format!(" involving dependency '{d}'"))
            .unwrap_or_default();
        (
            cat.to_string(),
            format!("Detected {sig} in {service}{dep_note} from native log evidence: \"{excerpt}\"."),
            sem.confidence.max(0.66),
        )
    } else if severity == Some("ERROR") || severity == Some("FATAL") || outcome == Some("failure") || sem.inferred_failure {
        let base_conf = if severity == Some("ERROR") || severity == Some("FATAL") || outcome == Some("failure") {
            0.48
        } else {
            0.54
        };
        (
            "application_failure".into(),
            format!("{service} emitted a failure signal, but the root-cause category is not yet established."),
            base_conf,
        )
    } else {
        (
            "insufficient_evidence".into(),
            format!("A signal was emitted by {service}, but available fields do not support a specific cause."),
            0.25,
        )
    }
}

#[cfg(test)]
mod gate2_quality_tests {
    use super::*;
    use chrono::{DateTime, Utc};
    use serde_json::json;

    fn event() -> CanonicalEvent {
        let ts=DateTime::parse_from_rfc3339("2026-11-25T12:00:00Z").unwrap().with_timezone(&Utc);
        CanonicalEvent {
            source_name: Some("test".into()), source_event_id: Some("evt-1".into()),
            event_ts: ts, observed_at: ts, event_ts_inferred: false,
            service: Some("payments".into()), instance: Some("pod-1".into()), version: Some("1.2".into()),
            environment: Some("prod".into()), region: Some("west".into()), tenant_id: Some("t-1".into()),
            severity: Some("INFO".into()), trace_id: Some("trace-12345678".into()), span_id: Some("span-1".into()),
            parent_span_id: Some("parent-1".into()), request_id: Some("req-1".into()), business_entity_id: Some("order-1".into()),
            message_id: Some("msg-1".into()), dependency_name: Some("db".into()), event_name: Some("order.created".into()),
            message: Some("ok".into()), outcome: Some("success".into()), duration_ms: Some(5.0),
            error_kind: None, error_code: None, error_message: None,
            attributes: json!({}), provenance: json!({}),
            quality: json!({"format":"json","flags":[],"mapping_confidence":0.25}),
        }
    }

    #[test]
    fn complete_mapping_has_perfect_score_and_no_missing_optional_flags() {
        let q=assess_quality(&event());
        assert_eq!(q["mapping_confidence"],1.0);
        assert_eq!(q["flags"],json!([]));
        assert_eq!(q["format"],"json");
        assert_eq!(q["event_ts_inferred"],false);
        assert_eq!(q["mapping_confidence_type"],"heuristic_mapping_completeness");
        assert_eq!(q.get("source_fields_preserved"),None);
    }

    #[test]
    fn empty_event_has_zero_score_and_all_absence_flags() {
        let mut e=event();
        e.service=None; e.severity=None; e.message=None; e.event_ts_inferred=true;
        e.trace_id=None; e.request_id=None; e.span_id=None; e.parent_span_id=None;
        e.version=None; e.instance=None; e.outcome=None; e.duration_ms=None;
        e.quality=json!({"format":"text","flags":[]});
        let q=assess_quality(&e);
        assert_eq!(q["mapping_confidence"],0.0);
        for flag in ["span_id_missing","parent_span_missing","service_version_missing","service_instance_missing","outcome_unknown","duration_unknown"] {
            assert!(q["flags"].as_array().unwrap().iter().any(|f|f==flag), "missing {flag}");
        }
    }

    #[test]
    fn duplicate_conflict_flags_do_not_penalize_score_repeatedly() {
        let mut e=event();
        e.quality=json!({"format":"json","flags":["conflicting_service_aliases","conflicting_service_aliases","conflicting_service_aliases"]});
        let q=assess_quality(&e);
        assert_eq!(q["mapping_confidence"],0.85);
        assert_eq!(q["flags"],json!(["conflicting_service_aliases"]));
    }

    #[test]
    fn distinct_conflicts_penalize_once_each_and_score_is_clamped() {
        let mut e=event();
        e.quality=json!({"format":"json","flags":["conflicting_service_aliases","conflicting_duration_aliases","conflicting_service_aliases"]});
        let q=assess_quality(&e);
        assert_eq!(q["mapping_confidence"],0.70);
        assert_eq!(q["flags"],json!(["conflicting_duration_aliases","conflicting_service_aliases"]));
        e.quality=json!({"flags":(0..1000).map(|i|format!("conflicting_alias_{i}")).collect::<Vec<_>>()});
        assert_eq!(assess_quality(&e)["mapping_confidence"],0.0);
    }

    #[test]
    fn whitespace_only_core_fields_are_not_counted_as_mapped() {
        let mut e=event();
        e.service=Some("  ".into());
        e.severity=Some("\t".into());
        e.message=Some("\n".into());
        e.trace_id=Some(" ".into());
        e.request_id=Some("".into());
        let q=assess_quality(&e);
        assert_eq!(q["mapping_confidence"],0.16666666666666666);
    }

    #[test]
    fn whitespace_optional_fields_are_flagged_missing() {
        let mut e=event();
        e.span_id=Some(" ".into());
        e.parent_span_id=Some("\t".into());
        e.version=Some("".into());
        e.instance=Some("\n".into());
        e.outcome=Some(" ".into());
        let q=assess_quality(&e);
        for flag in ["span_id_missing","parent_span_missing","service_version_missing","service_instance_missing","outcome_unknown"] {
            assert!(q["flags"].as_array().unwrap().iter().any(|f|f==flag),"missing {flag}");
        }
    }

    #[test]
    fn all_core_fields_absent_including_blank_scores_zero() {
        let mut e=event();
        e.service=None; e.severity=None; e.message=None; e.trace_id=None; e.request_id=None;
        e.event_ts_inferred=true;
        let q=assess_quality(&e);
        assert_eq!(q["mapping_confidence"],0.0);
    }

    #[test]
    fn malformed_quality_flags_are_ignored_and_missing_format_is_safe() {
        let mut e=event();
        e.quality=json!({"flags":["one",null,7,{},false,"one"]});
        let q=assess_quality(&e);
        assert_eq!(q["format"],Value::Null);
        assert_eq!(q["flags"],json!(["one"]));
        assert_eq!(q["mapping_confidence"],1.0);
    }

    #[test]
    fn partial_mapping_score_counts_only_six_mapping_dimensions() {
        let mut e=event();
        e.trace_id=None;
        e.quality=json!({"format":"json","flags":["conflicting_service_aliases","trace_id_missing"]});
        let q=assess_quality(&e);
        assert!((q["mapping_confidence"].as_f64().unwrap()-0.6833333333333333).abs()<1e-9);
        assert!(q["flags"].as_array().unwrap().iter().any(|f|f=="trace_id_missing"));
    }

    #[test]
    fn assessment_is_deterministic_and_flags_are_sorted() {
        let mut e=event();
        e.span_id=None; e.version=None; e.quality=json!({"format":"json","flags":["zeta","alpha","zeta"]});
        let first=assess_quality(&e);
        let second=assess_quality(&e);
        assert_eq!(first,second);
        let flags=first["flags"].as_array().unwrap();
        let strings:Vec<_>=flags.iter().map(|v|v.as_str().unwrap()).collect();
        let mut sorted=strings.clone(); sorted.sort();
        assert_eq!(strings,sorted);
    }
}

#[cfg(test)]
mod gate5_behavior_signal_tests {
    use super::*;
    use chrono::{DateTime, Utc};
    use serde_json::json;

    fn sample() -> CanonicalEvent {
        let ts = DateTime::parse_from_rfc3339("2026-11-26T12:00:00Z").unwrap().with_timezone(&Utc);
        CanonicalEvent {
            source_name: Some("test".into()), source_event_id: None,
            event_ts: ts, observed_at: ts, event_ts_inferred: false,
            service: Some("checkout".into()), instance: None, version: None,
            environment: None, region: None, tenant_id: None, severity: Some("INFO".into()),
            trace_id: None, span_id: None, parent_span_id: None, request_id: None,
            business_entity_id: None, message_id: None, dependency_name: None, event_name: None,
            message: Some("normal".into()), outcome: Some("success".into()), duration_ms: Some(10.0),
            error_kind: None, error_code: None, error_message: None,
            attributes: json!({}), provenance: json!({}), quality: json!({})
        }
    }
    fn kinds(e: &CanonicalEvent, threshold: f64) -> Vec<&'static str> {
        detect_event_signals(e, threshold).into_iter().map(|s| s.0).collect()
    }

    #[test] fn healthy_event_emits_no_signal() { assert!(kinds(&sample(), 1000.0).is_empty()); }
    #[test] fn error_severity_detected() { let mut e=sample(); e.severity=Some("ERROR".into()); assert!(kinds(&e,1000.0).contains(&"error_event")); }
    #[test] fn failure_outcome_detected_even_without_error_severity() { let mut e=sample(); e.outcome=Some("failure".into()); assert!(kinds(&e,1000.0).contains(&"business_or_operation_failure")); }
    #[test] fn error_payload_detected_and_mismatch_flagged() { let mut e=sample(); e.error_code=Some("E42".into()); assert!(kinds(&e,1000.0).contains(&"error_payload_present")); assert!(kinds(&e,1000.0).contains(&"error_payload_level_mismatch")); }
    #[test] fn slow_threshold_is_inclusive() { let mut e=sample(); e.duration_ms=Some(1000.0); assert!(kinds(&e,1000.0).contains(&"slow_operation")); }
    #[test] fn duration_below_threshold_is_not_slow() { let mut e=sample(); e.duration_ms=Some(999.9); assert!(!kinds(&e,1000.0).contains(&"slow_operation")); }
    #[test] fn retry_marker_detected_in_message() { let mut e=sample(); e.message=Some("retry attempt 3".into()); assert!(kinds(&e,1000.0).contains(&"retry_activity")); }
    #[test] fn idempotency_invariant_code_detected_case_insensitively() { let mut e=sample(); e.error_code=Some("state_mismatch".into()); assert!(kinds(&e,1000.0).contains(&"business_invariant_or_idempotency")); }
}

#[cfg(test)]
mod gate5_cohort_refinement_tests {
    use super::*;

    fn cohort(instance: &str, version: &str, tenant: &str, total: i64, failures: i64) -> Cohort {
        Cohort {
            instance: Some(instance.into()),
            version: Some(version.into()),
            tenant_id: Some(tenant.into()),
            total,
            failures,
        }
    }

    #[test]
    fn uniform_multi_tenant_failures_do_not_trigger_tenant_isolation() {
        let cohorts = vec![
            cohort("payment-1", "1.3.0", "tenant-alpha", 30, 8),
            cohort("payment-1", "1.3.0", "tenant-beta", 30, 9),
            cohort("payment-1", "1.3.0", "tenant-gamma", 30, 9),
        ];
        let upd = refine_cohort_hypothesis(&cohorts, Some("payment-1"), Some("1.3.0"), Some("tenant-alpha"));
        assert!(upd.primary.is_none());
    }

    #[test]
    fn single_initial_failure_does_not_claim_tenant_isolation() {
        let cohorts = vec![
            cohort("payment-1", "1.3.0", "tenant-alpha", 10, 1),
            cohort("payment-1", "1.3.0", "tenant-beta", 10, 0),
        ];
        let upd = refine_cohort_hypothesis(&cohorts, Some("payment-1"), Some("1.3.0"), Some("tenant-alpha"));
        assert!(upd.primary.is_none());
    }

    #[test]
    fn canary_instance_drift_across_tenants_is_not_clobbered_by_tenant_check() {
        let cohorts = vec![
            cohort("auth-1", "1.8.0", "tenant-alpha", 6, 6),
            cohort("auth-1", "1.8.0", "tenant-beta", 5, 5),
            cohort("auth-0", "1.8.0", "tenant-alpha", 10, 0),
            cohort("auth-0", "1.8.0", "tenant-beta", 10, 0),
        ];
        let upd = refine_cohort_hypothesis(&cohorts, Some("auth-1"), Some("1.8.0"), Some("tenant-alpha"));
        assert_eq!(upd.primary.as_ref().map(|p| p.category.as_str()), Some("instance_or_configuration_drift"));
    }

    #[test]
    fn true_single_tenant_outage_across_instances_selects_tenant_scoped() {
        let cohorts = vec![
            cohort("auth-0", "1.8.0", "tenant-alpha", 10, 5),
            cohort("auth-1", "1.8.0", "tenant-alpha", 10, 5),
            cohort("auth-0", "1.8.0", "tenant-beta", 12, 0),
            cohort("auth-1", "1.8.0", "tenant-beta", 12, 0),
        ];
        let upd = refine_cohort_hypothesis(&cohorts, Some("auth-1"), Some("1.8.0"), Some("tenant-alpha"));
        assert_eq!(upd.primary.as_ref().map(|p| p.category.as_str()), Some("tenant_scoped_configuration_or_behavior"));
    }

    #[test]
    fn version_regression_detected_against_healthy_older_version() {
        let cohorts = vec![
            cohort("gw-2", "2.5.0", "tenant-alpha", 12, 6),
            cohort("gw-1", "2.4.0", "tenant-alpha", 20, 0),
        ];
        let upd = refine_cohort_hypothesis(&cohorts, Some("gw-2"), Some("2.5.0"), Some("tenant-alpha"));
        assert_eq!(upd.primary.as_ref().map(|p| p.category.as_str()), Some("version_correlated_regression"));
    }

    #[test]
    fn resolve_root_cascade_picks_failing_leaf_dependency_over_callers() {
        let t0 = DateTime::parse_from_rfc3339("2026-11-29T00:00:00Z").unwrap().with_timezone(&Utc);
        let mk = |id: i64, svc: &str, ms: i64, span: &str, pspan: Option<&str>| RelatedEvent {
            id,
            event_ts: t0 + chrono::Duration::milliseconds(ms),
            observed_at: t0,
            service: Some(svc.into()),
            instance: Some(format!("{svc}-0")),
            version: Some("1.0".into()),
            tenant_id: Some("t1".into()),
            severity: Some("ERROR".into()),
            trace_id: Some("tr-12345678".into()),
            span_id: Some(span.into()),
            parent_span_id: pspan.map(str::to_string),
            request_id: Some("req-1".into()),
            business_entity_id: Some("ord-1".into()),
            dependency_name: None,
            outcome: Some("failure".into()),
            error_code: Some(format!("{svc}_ERR")),
            message: None,
            error_kind: None,
            error_message: None,
        };
        let gw = mk(1, "api-gateway", 10, "sp-gw", None);
        let chk = mk(2, "checkout-service", 20, "sp-chk", Some("sp-gw"));
        let pay = mk(3, "payment-adapter", 15, "sp-pay", Some("sp-chk"));
        let related = vec![gw.clone(), pay.clone(), chk.clone()];
        let edges = vec![
            (1, 2, "parent_child".into()),
            (2, 3, "parent_child".into()),
        ];
        let (root, initiator, _) = resolve_root_cascade(&related, &edges, &gw);
        assert_eq!(initiator.as_deref(), Some("payment-adapter"));
        assert_eq!(root.id, 3);
    }

    #[test]
    fn prose_dependency_and_java_caused_by_localize_root_without_spans() {
        let t0 = DateTime::parse_from_rfc3339("2026-11-29T00:00:00Z").unwrap().with_timezone(&Utc);
        let chk = RelatedEvent {
            id: 10, event_ts: t0, observed_at: t0,
            service: Some("checkout-service".into()), instance: Some("chk-0".into()),
            version: Some("1.0".into()), tenant_id: Some("t1".into()), severity: None,
            trace_id: None, span_id: None, parent_span_id: None, request_id: None,
            business_entity_id: None, dependency_name: None, outcome: None, error_code: None,
            message: Some("Post \"http://payment-adapter:8084/charge\": dial tcp payment-adapter:8084: i/o timeout for order #8821".into()),
            error_kind: None, error_message: None,
        };
        let pay = RelatedEvent {
            id: 11, event_ts: t0 + chrono::Duration::milliseconds(5), observed_at: t0,
            service: Some("payment-adapter".into()), instance: Some("pay-0".into()),
            version: Some("1.0".into()), tenant_id: Some("t1".into()), severity: None,
            trace_id: None, span_id: None, parent_span_id: None, request_id: None,
            business_entity_id: None, dependency_name: None, outcome: None, error_code: None,
            message: Some("com.acme.PayException: charge aborted\nCaused by: java.sql.SQLException: connection pool exhausted for order #8821".into()),
            error_kind: None, error_message: None,
        };
        let related = vec![chk.clone(), pay.clone()];
        let edges = vec![(10, 11, "same_business_entity".into())];
        let (root, initiator, _) = resolve_root_cascade(&related, &edges, &chk);
        assert_eq!(initiator.as_deref(), Some("payment-adapter"));
        assert_eq!(root.id, 11);

        let sem = analyze_related(root);
        let (cat, cause, conf) = classify_hypothesis_rich(
            root.error_code.as_deref(),
            root.service.as_deref(),
            root.severity.as_deref(),
            root.outcome.as_deref(),
            root.message.as_deref(),
            &sem,
        );
        assert_eq!(cat, "database_or_concurrency");
        assert!(cause.contains("POOL_EXHAUSTED"));
        assert!(conf >= 0.70);
    }

    #[test]
    fn negation_guards_suppress_false_failure_and_retry_signals() {
        let ev = super::super::adapter::adapt(
            r#"{"service":"healthcheck-svc","level":"INFO","outcome":"success","retry_count":0,"message":"0 failed checks; retry succeeded after transient timeout=200ms initialized cleanly"}"#,
            &json!({}),
            Utc::now(),
        );
        let (sigs, is_fail) = detect_event_signals_with_failure(&ev, 1000.0);
        assert!(!is_fail);
        assert!(sigs.is_empty(), "expected zero false signals, got: {sigs:?}");
    }

    #[test]
    fn missing_error_code_discriminates_by_signature_or_template_fingerprint() {
        let sem1 = super::super::semantic_log::analyze_text_fields(
            None, None, None, Some("panicked at nil pointer dereference"), None, &json!({}),
        );
        let sem2 = super::super::semantic_log::analyze_text_fields(
            None, None, None, Some("dial tcp db:5432 connection refused"), None, &json!({}),
        );
        let k1 = incident_key_discriminator(None, &sem1, Some("panicked at nil pointer dereference"));
        let k2 = incident_key_discriminator(None, &sem2, Some("dial tcp db:5432 connection refused"));
        assert_ne!(k1, k2);
        assert_ne!(k1, "no-code");
    }
}
