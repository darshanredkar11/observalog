use super::{
    model::CanonicalEvent,
    queue::{self, WorkItem},
    telemetry::{CorrelationMemStats, TelemetryHub},
};
use anyhow::{Context, Result};
use chrono::Duration;
use serde_json::{json, Value};
use sqlx::{pool::PoolConnection, FromRow, PgPool, Postgres};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::Arc,
    time::{Duration as StdDuration, Instant},
};
use tokio::time::{interval, sleep, Duration as TokioDuration};
use tracing::{debug, error, info, warn};

const LEADER_LOCK_KEY: i64 = 0x4F42534C49544533;
const WINDOW: Duration = Duration::hours(2);
const RESIDENT_TTL: StdDuration = StdDuration::from_secs(2 * 60 * 60);
const MAX_RESIDENT_EVENTS: usize = 20_000;
const DEFAULT_RUNTIME_MAX_RESIDENT: usize = 200_000;
const MAX_EVENTS_PER_IDENTITY: usize = 256;
const MAX_CANDIDATES_PER_EVENT: usize = 64;
const MAX_ADJACENCY_EDGES_PER_EVENT: usize = 64;
const RECOVERY_EDGE_LIMIT: i64 = 50_000;
const CORRELATE_BATCH_SIZE: i64 = 64;

const ELIG_TRACE: u8 = 1 << 0;
const ELIG_REQUEST: u8 = 1 << 1;
const ELIG_ENTITY: u8 = 1 << 2;
const ELIG_MESSAGE: u8 = 1 << 3;
const ELIG_SPAN: u8 = 1 << 4;
const ELIG_PARENT_SPAN: u8 = 1 << 5;

#[derive(Debug, Clone)]
struct CompactEvent {
    event_ts: chrono::DateTime<chrono::Utc>,
    tenant_id: Option<String>,
    trace_id: Option<String>,
    request_id: Option<String>,
    business_entity_id: Option<String>,
    message_id: Option<String>,
    span_id: Option<String>,
    parent_span_id: Option<String>,
    eligible_mask: u8,
    prose_fallback_mask: u8,
}

impl CompactEvent {
    fn from_canonical(event: &CanonicalEvent) -> Self {
        let mut mask = 0u8;
        let mut prose_mask = 0u8;
        let mut trace_id = event.trace_id.clone();
        let mut request_id = event.request_id.clone();
        let mut business_entity_id = event.business_entity_id.clone();

        if canonical_eligible(event, "trace_id", trace_id.as_ref()) { mask |= ELIG_TRACE; }
        if canonical_eligible(event, "request_id", request_id.as_ref()) { mask |= ELIG_REQUEST; }
        if canonical_eligible(event, "business_entity_id", business_entity_id.as_ref()) { mask |= ELIG_ENTITY; }
        if canonical_eligible(event, "message_id", event.message_id.as_ref()) { mask |= ELIG_MESSAGE; }
        if canonical_eligible(event, "span_id", event.span_id.as_ref()) { mask |= ELIG_SPAN; }
        if canonical_eligible(event, "parent_span_id", event.parent_span_id.as_ref()) { mask |= ELIG_PARENT_SPAN; }

        if let Some(msg) = event.message.as_deref() {
            if (mask & (ELIG_TRACE | ELIG_REQUEST | ELIG_ENTITY)) != (ELIG_TRACE | ELIG_REQUEST | ELIG_ENTITY) {
                let hints = super::semantic_log::extract_correlation_hints(msg);
                if (mask & ELIG_TRACE) == 0 && trace_id.is_none() {
                    if let Some(h) = hints.trace_id {
                        trace_id = Some(h);
                        mask |= ELIG_TRACE;
                        prose_mask |= ELIG_TRACE;
                    }
                }
                if (mask & ELIG_REQUEST) == 0 && request_id.is_none() {
                    if let Some(h) = hints.request_id {
                        request_id = Some(h);
                        mask |= ELIG_REQUEST;
                        prose_mask |= ELIG_REQUEST;
                    }
                }
                if (mask & ELIG_ENTITY) == 0 && business_entity_id.is_none() {
                    if let Some(h) = hints.business_entity_id {
                        business_entity_id = Some(h);
                        mask |= ELIG_ENTITY;
                        prose_mask |= ELIG_ENTITY;
                    }
                }
            }
        }

        Self {
            event_ts: event.event_ts,
            tenant_id: event.tenant_id.clone(),
            trace_id,
            request_id,
            business_entity_id,
            message_id: event.message_id.clone(),
            span_id: event.span_id.clone(),
            parent_span_id: event.parent_span_id.clone(),
            eligible_mask: mask,
            prose_fallback_mask: prose_mask,
        }
    }

    fn has_eligible(&self, bit: u8, value: Option<&String>) -> bool {
        (self.eligible_mask & bit) != 0 && value.is_some_and(|v| !v.trim().is_empty())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum IdentityKind {
    Trace,
    Request,
    BusinessEntity,
    Message,
    SpanReference,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct IdentityKey {
    kind: IdentityKind,
    value: String,
}

#[derive(Debug)]
struct EventNode {
    event: CompactEvent,
    inserted_at: Instant,
    keys: Vec<IdentityKey>,
}

#[derive(Debug, Clone)]
struct Relationship {
    other_id: i64,
    relation_type: &'static str,
    confidence: f64,
    evidence: Value,
}

#[derive(Debug, Default)]
struct CorrelationPlan {
    relationships: Vec<Relationship>,
    trace_conflicts: Vec<Value>,
}

#[derive(Debug)]
struct CorrelationEngine {
    nodes: HashMap<i64, EventNode>,
    identity_index: HashMap<IdentityKey, VecDeque<i64>>,
    adjacency: HashMap<i64, Vec<(i64, String)>>,
    insertion_order: VecDeque<i64>,
    max_resident_events: usize,
}

impl Default for CorrelationEngine {
    fn default() -> Self {
        Self::with_capacity(MAX_RESIDENT_EVENTS)
    }
}

impl CorrelationEngine {
    fn with_capacity(max_resident_events: usize) -> Self {
        Self {
            nodes: HashMap::new(),
            identity_index: HashMap::new(),
            adjacency: HashMap::new(),
            insertion_order: VecDeque::new(),
            max_resident_events: max_resident_events.max(1),
        }
    }
}

#[derive(Debug, FromRow)]
struct PayloadRow {
    canonical: Value,
    quality: Value,
}

#[derive(Debug, FromRow)]
struct RecoveryRow {
    id: i64,
    canonical: Value,
    quality: Value,
}

#[derive(Debug, FromRow)]
struct EdgeRow {
    event_a: i64,
    event_b: i64,
    relation_type: String,
}

pub(super) fn usable_trace_id(value: &str) -> bool {
    !value.starts_with("sys_") && value.trim().len() >= 8
}

fn canonical_eligible(event: &CanonicalEvent, field: &str, value: Option<&String>) -> bool {
    let Some(value) = value.filter(|value| !value.trim().is_empty()) else {
        return false;
    };
    if field == "trace_id" && !usable_trace_id(value) {
        return false;
    }
    match event.quality["correlation_eligibility"][field].as_str() {
        Some("eligible") => true,
        Some(_) => false,
        None if field == "trace_id" => usable_trace_id(value),
        None => true,
    }
}

fn tenant_key(event: &CompactEvent) -> Option<&str> {
    event.tenant_id.as_deref().filter(|value| !value.trim().is_empty())
}

fn tenant_conflict(left: &CompactEvent, right: &CompactEvent) -> bool {
    tenant_key(left) != tenant_key(right)
}

fn flow_scopes(event: &CompactEvent) -> Vec<String> {
    let mut scopes = Vec::with_capacity(2);
    if event.has_eligible(ELIG_TRACE, event.trace_id.as_ref()) {
        if let Some(value) = event.trace_id.as_ref() {
            scopes.push(format!("trace:{value}"));
        }
    }
    if event.has_eligible(ELIG_REQUEST, event.request_id.as_ref()) {
        if let Some(value) = event.request_id.as_ref() {
            scopes.push(format!("request:{value}"));
        }
    }
    scopes
}

fn push_key(keys: &mut Vec<IdentityKey>, kind: IdentityKind, value: Option<&String>) {
    if let Some(value) = value.filter(|value| !value.trim().is_empty()) {
        keys.push(IdentityKey { kind, value: value.clone() });
    }
}

fn identity_keys(event: &CompactEvent) -> Vec<IdentityKey> {
    let mut keys = Vec::with_capacity(8);
    if event.has_eligible(ELIG_TRACE, event.trace_id.as_ref()) {
        push_key(&mut keys, IdentityKind::Trace, event.trace_id.as_ref());
    }
    if event.has_eligible(ELIG_REQUEST, event.request_id.as_ref()) {
        push_key(&mut keys, IdentityKind::Request, event.request_id.as_ref());
    }
    if event.has_eligible(ELIG_ENTITY, event.business_entity_id.as_ref()) {
        push_key(&mut keys, IdentityKind::BusinessEntity, event.business_entity_id.as_ref());
    }
    if event.has_eligible(ELIG_MESSAGE, event.message_id.as_ref()) {
        push_key(&mut keys, IdentityKind::Message, event.message_id.as_ref());
    }
    for scope in flow_scopes(event) {
        if event.has_eligible(ELIG_SPAN, event.span_id.as_ref()) {
            if let Some(value) = event.span_id.as_ref() {
                keys.push(IdentityKey {
                    kind: IdentityKind::SpanReference,
                    value: format!("{scope}:{value}"),
                });
            }
        }
        if event.has_eligible(ELIG_PARENT_SPAN, event.parent_span_id.as_ref()) {
            if let Some(value) = event.parent_span_id.as_ref() {
                keys.push(IdentityKey {
                    kind: IdentityKind::SpanReference,
                    value: format!("{scope}:{value}"),
                });
            }
        }
    }
    keys.sort_by(|left, right| {
        (left.kind as u8, &left.value).cmp(&(right.kind as u8, &right.value))
    });
    keys.dedup();
    keys
}

impl CorrelationEngine {
    fn candidates(&self, event: &CompactEvent) -> Vec<i64> {
        let mut unique = HashSet::new();
        for key in identity_keys(event) {
            if let Some(ids) = self.identity_index.get(&key) {
                unique.extend(ids.iter().copied());
            }
        }
        let mut candidates: Vec<i64> = unique
            .into_iter()
            .filter(|id| self.nodes.contains_key(id))
            .collect();
        candidates.sort_by_key(|id| {
            let other = &self.nodes[id].event;
            let distance = event
                .event_ts
                .signed_duration_since(other.event_ts)
                .num_milliseconds()
                .unsigned_abs();
            (distance, *id)
        });
        candidates.truncate(MAX_CANDIDATES_PER_EVENT);
        candidates
    }

    fn evaluate_pair(
        current_id: i64,
        current: &CompactEvent,
        other_id: i64,
        other: &CompactEvent,
        seen: &mut HashSet<(i64, &'static str)>,
        plan: &mut CorrelationPlan,
    ) {
        if other_id == current_id {
            return;
        }
        let delta = current.event_ts.signed_duration_since(other.event_ts);
        if delta > WINDOW || delta < -WINDOW {
            return;
        }

        let tenant_mismatch = tenant_conflict(current, other);
        let request_eligible = current.has_eligible(ELIG_REQUEST, current.request_id.as_ref())
            && other.has_eligible(ELIG_REQUEST, other.request_id.as_ref());
        let entity_eligible = current.has_eligible(ELIG_ENTITY, current.business_entity_id.as_ref())
            && other.has_eligible(ELIG_ENTITY, other.business_entity_id.as_ref());
        let message_eligible = current.has_eligible(ELIG_MESSAGE, current.message_id.as_ref())
            && other.has_eligible(ELIG_MESSAGE, other.message_id.as_ref());
        let request_conflict = request_eligible && current.request_id != other.request_id;
        let entity_conflict = entity_eligible && current.business_entity_id != other.business_entity_id;
        let same_trace = current.has_eligible(ELIG_TRACE, current.trace_id.as_ref())
            && other.has_eligible(ELIG_TRACE, other.trace_id.as_ref())
            && current.trace_id == other.trace_id;

        if same_trace && (request_conflict || entity_conflict || tenant_mismatch) {
            plan.trace_conflicts.push(json!({
                "other_event_id": other_id,
                "trace_id": current.trace_id,
                "request_conflict": request_conflict,
                "entity_conflict": entity_conflict,
                "tenant_conflict": tenant_mismatch,
                "current_request_id": current.request_id,
                "other_request_id": other.request_id,
                "current_entity_id": current.business_entity_id,
                "other_entity_id": other.business_entity_id,
                "current_tenant_id": current.tenant_id,
                "other_tenant_id": other.tenant_id
            }));
        }

        if !tenant_mismatch && same_trace && !request_conflict && !entity_conflict
            && seen.insert((other_id, "same_trace"))
        {
            let is_prose = ((current.prose_fallback_mask | other.prose_fallback_mask) & ELIG_TRACE) != 0;
            plan.relationships.push(Relationship {
                other_id,
                relation_type: "same_trace",
                confidence: if is_prose { 0.82 } else { 0.99 },
                evidence: if is_prose {
                    json!({"trace_id": current.trace_id, "relation_source": "prose_id_fallback"})
                } else {
                    json!({"trace_id": current.trace_id})
                },
            });
        }
        if !tenant_mismatch && request_eligible && current.request_id == other.request_id
            && seen.insert((other_id, "same_request"))
        {
            let is_prose = ((current.prose_fallback_mask | other.prose_fallback_mask) & ELIG_REQUEST) != 0;
            plan.relationships.push(Relationship {
                other_id,
                relation_type: "same_request",
                confidence: if is_prose { 0.81 } else { 0.98 },
                evidence: if is_prose {
                    json!({"request_id": current.request_id, "relation_source": "prose_id_fallback"})
                } else {
                    json!({"request_id": current.request_id})
                },
            });
        }
        if !tenant_mismatch && entity_eligible && current.business_entity_id == other.business_entity_id
            && seen.insert((other_id, "same_business_entity"))
        {
            let is_prose = ((current.prose_fallback_mask | other.prose_fallback_mask) & ELIG_ENTITY) != 0;
            plan.relationships.push(Relationship {
                other_id,
                relation_type: "same_business_entity",
                confidence: if is_prose { 0.78 } else { 0.94 },
                evidence: if is_prose {
                    json!({"business_entity_id": current.business_entity_id, "relation_source": "prose_id_fallback"})
                } else {
                    json!({"business_entity_id": current.business_entity_id})
                },
            });
        }
        if !tenant_mismatch && message_eligible && current.message_id == other.message_id
            && seen.insert((other_id, "same_message"))
        {
            plan.relationships.push(Relationship {
                other_id, relation_type: "same_message", confidence: 0.97,
                evidence: json!({"message_id": current.message_id}),
            });
        }

        let same_request = request_eligible && current.request_id == other.request_id;
        let same_flow = !tenant_mismatch
            && ((same_trace && !request_conflict && !entity_conflict) || same_request);
        if same_flow {
            if current.has_eligible(ELIG_PARENT_SPAN, current.parent_span_id.as_ref())
                && other.has_eligible(ELIG_SPAN, other.span_id.as_ref())
                && current.parent_span_id == other.span_id
                && seen.insert((other_id, "parent_child"))
            {
                plan.relationships.push(Relationship {
                    other_id, relation_type: "parent_child", confidence: 0.995,
                    evidence: json!({
                        "parent_event_id": other_id,
                        "child_event_id": current_id,
                        "parent_span_id": other.span_id,
                        "child_span_id": current.span_id
                    }),
                });
            } else if other.has_eligible(ELIG_PARENT_SPAN, other.parent_span_id.as_ref())
                && current.has_eligible(ELIG_SPAN, current.span_id.as_ref())
                && other.parent_span_id == current.span_id
                && seen.insert((other_id, "parent_child"))
            {
                plan.relationships.push(Relationship {
                    other_id, relation_type: "parent_child", confidence: 0.995,
                    evidence: json!({
                        "parent_event_id": current_id,
                        "child_event_id": other_id,
                        "parent_span_id": current.span_id,
                        "child_span_id": other.span_id
                    }),
                });
            }
        }
    }

    fn plan(&self, current_id: i64, current_ev: &CanonicalEvent) -> CorrelationPlan {
        let current = CompactEvent::from_canonical(current_ev);
        let mut plan = CorrelationPlan::default();
        let mut seen = HashSet::new();
        for other_id in self.candidates(&current) {
            let Some(other_node) = self.nodes.get(&other_id) else { continue; };
            Self::evaluate_pair(current_id, &current, other_id, &other_node.event, &mut seen, &mut plan);
        }
        plan
    }

    fn insert(&mut self, id: i64, event: CanonicalEvent) {
        if self.nodes.contains_key(&id) { return; }
        let compact = CompactEvent::from_canonical(&event);
        let keys = identity_keys(&compact);
        self.nodes.insert(id, EventNode {
            event: compact, inserted_at: Instant::now(), keys: keys.clone(),
        });
        self.insertion_order.push_back(id);
        for key in keys {
            let bucket = self.identity_index.entry(key).or_default();
            bucket.push_back(id);
            while bucket.len() > MAX_EVENTS_PER_IDENTITY { bucket.pop_front(); }
        }
        self.evict();
    }

    fn evict(&mut self) {
        self.evict_at(Instant::now());
    }

    fn evict_at(&mut self, now: Instant) {
        while let Some(oldest_id) = self.insertion_order.front().copied() {
            let expired = self.nodes.get(&oldest_id)
                .is_some_and(|node| now.saturating_duration_since(node.inserted_at) >= RESIDENT_TTL);
            let over_capacity = self.nodes.len() > self.max_resident_events;
            if !expired && !over_capacity { break; }
            self.insertion_order.pop_front();
            self.remove(oldest_id);
        }
    }

    fn remove(&mut self, id: i64) {
        let Some(node) = self.nodes.remove(&id) else { return; };
        for key in node.keys {
            let empty = if let Some(bucket) = self.identity_index.get_mut(&key) {
                bucket.retain(|candidate| *candidate != id);
                bucket.is_empty()
            } else { false };
            if empty { self.identity_index.remove(&key); }
        }
        if let Some(neighbours) = self.adjacency.remove(&id) {
            for (other, relation) in neighbours {
                let empty = if let Some(edges) = self.adjacency.get_mut(&other) {
                    edges.retain(|(candidate, kind)| *candidate != id || *kind != relation);
                    edges.is_empty()
                } else { false };
                if empty { self.adjacency.remove(&other); }
            }
        }
    }

    fn add_adjacency(&mut self, left_id: i64, right_id: i64, relation_type: &str) {
        let left_has = self.adjacency.get(&left_id).is_some_and(|edges| {
            edges.iter().any(|(other, kind)| *other == right_id && kind == relation_type)
        });
        let right_has = self.adjacency.get(&right_id).is_some_and(|edges| {
            edges.iter().any(|(other, kind)| *other == left_id && kind == relation_type)
        });
        let left_room = self.adjacency.get(&left_id)
            .is_none_or(|edges| edges.len() < MAX_ADJACENCY_EDGES_PER_EVENT);
        let right_room = self.adjacency.get(&right_id)
            .is_none_or(|edges| edges.len() < MAX_ADJACENCY_EDGES_PER_EVENT);

        // Adjacency represents an undirected relationship. Never write only
        // one endpoint: a half-edge becomes a dangling reference when the
        // opposite event is evicted. Capacity is therefore reserved on both
        // sides before either side is mutated.
        if left_id == right_id || left_has || right_has || !left_room || !right_room {
            return;
        }
        self.adjacency.entry(left_id).or_default()
            .push((right_id, relation_type.to_string()));
        self.adjacency.entry(right_id).or_default()
            .push((left_id, relation_type.to_string()));
    }

    fn apply(&mut self, id: i64, event: CanonicalEvent, relationships: &[Relationship]) {
        self.insert(id, event);
        for relationship in relationships {
            self.add_adjacency(id, relationship.other_id, relationship.relation_type);
        }
    }

    fn restore_edge(&mut self, edge: EdgeRow) {
        if !self.nodes.contains_key(&edge.event_a) || !self.nodes.contains_key(&edge.event_b) {
            return;
        }
        self.add_adjacency(edge.event_a, edge.event_b, &edge.relation_type);
    }
}

async fn recover(pool: &PgPool, engine: &mut CorrelationEngine) -> Result<()> {
    let recover_limit = (engine.max_resident_events as i64).min(50_000);
    let mut rows: Vec<RecoveryRow> = sqlx::query_as(
        r#"
        SELECT p.id, p.canonical, p.quality
        FROM lite_event_payload p
        JOIN lite_event_index i ON i.id = p.id
        JOIN lite_gate_work q ON q.raw_id = p.raw_id AND q.gate_name = 'quality' AND q.state = 'done'
        WHERE i.observed_at >= now() - INTERVAL '2 hours'
        ORDER BY i.observed_at DESC, p.id DESC
        LIMIT $1
        "#
    )
    .bind(recover_limit)
    .fetch_all(pool).await?;
    rows.reverse();
    for row in rows {
        let mut event: CanonicalEvent = serde_json::from_value(row.canonical)?;
        event.quality = row.quality;
        engine.insert(row.id, event);
    }

    let edges: Vec<EdgeRow> = sqlx::query_as(
        r#"
        SELECT event_a, event_b, relation_type FROM lite_event_links
        WHERE created_at >= now() - INTERVAL '2 hours'
        ORDER BY created_at DESC LIMIT $1
        "#
    )
    .bind(RECOVERY_EDGE_LIMIT)
    .fetch_all(pool).await?;
    for edge in edges { engine.restore_edge(edge); }

    info!(
        recovered_events = engine.nodes.len(),
        recovered_identity_buckets = engine.identity_index.len(),
        "correlation memory rebuilt from durable Timescale journal"
    );
    Ok(())
}

async fn correlate_one(pool: &PgPool, engine: &mut CorrelationEngine, work: &WorkItem) -> Result<()> {
    let payload_id = work.payload_id.context("correlation work has no payload_id")?;
    let payload: PayloadRow = sqlx::query_as(
        "SELECT canonical, quality FROM lite_event_payload WHERE id = $1"
    )
    .bind(payload_id).fetch_one(pool).await?;
    let mut event: CanonicalEvent = serde_json::from_value(payload.canonical)?;
    event.quality = payload.quality;
    if let Some(work_timestamp) = work.event_ts {
        // PostgreSQL TIMESTAMPTZ stores microsecond resolution whereas canonical JSON
        // preserves nanosecond resolution (e.g. OTLP timeUnixNano).
        if (work_timestamp.timestamp_micros() - event.event_ts.timestamp_micros()).abs() > 1 {
            anyhow::bail!("correlation work timestamp does not match canonical payload");
        }
    }

    // Resolve candidates in compact memory first; fall back to indexed SQL
    // lookups if high event volume evicted earlier trace spans.
    let mut plan = engine.plan(payload_id, &event);
    let compact_cur = CompactEvent::from_canonical(&event);
    if plan.relationships.is_empty()
        && (compact_cur.has_eligible(ELIG_TRACE, compact_cur.trace_id.as_ref())
            || compact_cur.has_eligible(ELIG_REQUEST, compact_cur.request_id.as_ref())
            || compact_cur.has_eligible(ELIG_ENTITY, compact_cur.business_entity_id.as_ref()))
    {
        if let Ok(fallback_rows) = sqlx::query_as::<_, (i64, Value, Value)>(
            r#"
            SELECT i.id, p.canonical, p.quality
            FROM lite_event_index i
            JOIN lite_event_payload p ON p.id = i.id
            WHERE i.id <> $1
              AND i.event_ts BETWEEN $2 - INTERVAL '2 hours' AND $2 + INTERVAL '2 hours'
              AND (
                ($3::text IS NOT NULL AND i.trace_id = $3)
                OR ($4::text IS NOT NULL AND i.request_id = $4)
                OR ($5::text IS NOT NULL AND i.business_entity_id = $5)
              )
            ORDER BY i.event_ts DESC
            LIMIT 32
            "#,
        )
        .bind(payload_id)
        .bind(compact_cur.event_ts)
        .bind(compact_cur.has_eligible(ELIG_TRACE, compact_cur.trace_id.as_ref()).then(|| compact_cur.trace_id.clone()).flatten())
        .bind(compact_cur.has_eligible(ELIG_REQUEST, compact_cur.request_id.as_ref()).then(|| compact_cur.request_id.clone()).flatten())
        .bind(compact_cur.has_eligible(ELIG_ENTITY, compact_cur.business_entity_id.as_ref()).then(|| compact_cur.business_entity_id.clone()).flatten())
        .fetch_all(pool)
        .await
        {
            let mut seen = HashSet::new();
            for (other_id, canonical_val, quality_val) in fallback_rows {
                if engine.nodes.contains_key(&other_id) {
                    continue;
                }
                if let Ok(mut other_ev) = serde_json::from_value::<CanonicalEvent>(canonical_val) {
                    other_ev.quality = quality_val;
                    let other_compact = CompactEvent::from_canonical(&other_ev);
                    CorrelationEngine::evaluate_pair(
                        payload_id,
                        &compact_cur,
                        other_id,
                        &other_compact,
                        &mut seen,
                        &mut plan,
                    );
                }
            }
        }
    }
    let mut tx = pool.begin().await?;
    if !plan.trace_conflicts.is_empty() {
        let evidence = json!({"trace_id": event.trace_id, "conflicts": plan.trace_conflicts});
        sqlx::query(
            "INSERT INTO lite_signals (event_id,event_ts,signal_type,severity,evidence) VALUES ($1,$2,'trace_identity_conflict','high',$3) ON CONFLICT (event_id,signal_type,event_ts) DO NOTHING"
        )
        .bind(payload_id).bind(event.event_ts).bind(evidence)
        .execute(&mut *tx).await?;
    }

    for relationship in &plan.relationships {
        let (event_a, event_b) = if payload_id < relationship.other_id {
            (payload_id, relationship.other_id)
        } else { (relationship.other_id, payload_id) };
        sqlx::query(
            "INSERT INTO lite_event_links (event_a,event_b,relation_type,confidence,evidence) VALUES ($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING"
        )
        .bind(event_a).bind(event_b).bind(relationship.relation_type)
        .bind(relationship.confidence).bind(&relationship.evidence)
        .execute(&mut *tx).await?;
    }

    sqlx::query(
        "UPDATE lite_gate_work SET state='done', lease_until=NULL, payload_id=$2, event_ts=$3, last_error=NULL WHERE id=$1"
    )
    .bind(work.work_id).bind(payload_id).bind(event.event_ts)
    .execute(&mut *tx).await?;
    sqlx::query(
        "INSERT INTO lite_gate_work (raw_id,gate_name,payload_id,event_ts) VALUES ($1,'detect',$2,$3) ON CONFLICT (raw_id,gate_name) DO NOTHING"
    )
    .bind(&work.raw_id).bind(payload_id).bind(event.event_ts)
    .execute(&mut *tx).await?;
    tx.commit().await?;

    engine.apply(payload_id, event, &plan.relationships);
    debug!(work_id=work.work_id, event_id=payload_id,
        relationship_count=plan.relationships.len(),
        "event correlated from bounded memory state");
    Ok(())
}

async fn acquire_leadership(pool: &PgPool) -> Result<Option<PoolConnection<Postgres>>> {
    let mut connection = pool.acquire().await?;
    let acquired: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
        .bind(LEADER_LOCK_KEY).fetch_one(&mut *connection).await?;
    if acquired { Ok(Some(connection)) } else { Ok(None) }
}

fn mem_stats(engine: &CorrelationEngine, is_leader: bool) -> CorrelationMemStats {
    let edges: usize = engine.adjacency.values().map(Vec::len).sum();
    CorrelationMemStats {
        resident_events: engine.nodes.len() as i64,
        max_resident_events: engine.max_resident_events as i64,
        identity_buckets: engine.identity_index.len() as i64,
        adjacency_edges: edges as i64,
        is_leader,
    }
}

async fn run_leader(
    pool: &PgPool,
    connection: &mut PoolConnection<Postgres>,
    engine: &mut CorrelationEngine,
    telemetry: &TelemetryHub,
) -> Result<()> {
    let mut poll = interval(TokioDuration::from_millis(200));
    let mut heartbeat = interval(TokioDuration::from_secs(1));
    telemetry.update_correlation_mem(mem_stats(engine, true));
    loop {
        tokio::select! {
            _ = heartbeat.tick() => {
                let _: i32 = sqlx::query_scalar("SELECT 1")
                    .fetch_one(&mut **connection)
                    .await
                    .context("correlation leader connection was lost")?;
            }
            _ = poll.tick() => {
                loop {
                    match queue::claim_batch(pool, "correlate", CORRELATE_BATCH_SIZE).await {
                        Ok(items) if items.is_empty() => break,
                        Ok(items) => {
                            let batch_full = items.len() as i64 >= CORRELATE_BATCH_SIZE;
                            for work in items {
                                let guard = telemetry.begin_work("correlate");
                                match correlate_one(pool, engine, &work).await {
                                    Ok(()) => guard.succeed(),
                                    Err(err) => {
                                        guard.fail(work.work_id, &work.raw_id, &err);
                                        error!(work_id=work.work_id, attempts=work.attempts + 1,
                                            error=%err, "correlation gate processing failed");
                                        queue::fail(pool, &work, &err).await;
                                    }
                                }
                            }
                            telemetry.update_correlation_mem(mem_stats(engine, true));
                            if !batch_full {
                                break;
                            }
                        }
                        Err(err) => {
                            warn!(error=%err, "correlation queue read failed");
                            break;
                        }
                    }
                }
            }
        }
    }
}

pub async fn run(pool: PgPool, telemetry: Arc<TelemetryHub>) {
    let max_resident = std::env::var("LITE_CORR_MAX_RESIDENT_EVENTS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|v| *v > 0)
        .unwrap_or(DEFAULT_RUNTIME_MAX_RESIDENT);
    loop {
        telemetry.update_correlation_mem(CorrelationMemStats::default());
        match acquire_leadership(&pool).await {
            Ok(Some(mut connection)) => {
                let mut engine = CorrelationEngine::with_capacity(max_resident);
                match recover(&pool, &mut engine).await {
                    Ok(()) => {
                        info!("single-owner in-memory correlation worker acquired leadership");
                        if let Err(err) = run_leader(&pool, &mut connection, &mut engine, &telemetry).await {
                            warn!(error=%err, "correlation leader stopped; rebuilding state");
                        }
                    }
                    Err(err) => error!(error=%err, "could not recover correlation memory from Timescale"),
                }
                telemetry.update_correlation_mem(CorrelationMemStats::default());
                // Session advisory locks survive returning a healthy connection to
                // SQLx's pool. Always release explicitly before yielding it.
                let _ = sqlx::query("SELECT pg_advisory_unlock($1)")
                    .bind(LEADER_LOCK_KEY)
                    .execute(&mut *connection)
                    .await;
                drop(connection);
            }
            Ok(None) => sleep(TokioDuration::from_secs(1)).await,
            Err(err) => {
                error!(error=%err, "could not acquire correlation leadership");
                sleep(TokioDuration::from_secs(1)).await;
            }
        }
    }
}

#[cfg(test)]
mod gate3_correlation_tests {
    use super::*;
    use chrono::{DateTime, Utc};
    use serde_json::json;

    #[allow(clippy::too_many_arguments)]
    fn event(
        seconds: i64, trace: Option<&str>, request: Option<&str>, entity: Option<&str>,
        tenant: Option<&str>, span: Option<&str>, parent: Option<&str>, message_id: Option<&str>,
    ) -> CanonicalEvent {
        let timestamp = DateTime::parse_from_rfc3339("2026-11-25T12:00:00Z")
            .unwrap().with_timezone(&Utc) + Duration::seconds(seconds);
        let mut eligibility = serde_json::Map::new();
        for field in ["trace_id", "request_id", "business_entity_id", "message_id", "span_id", "parent_span_id"] {
            eligibility.insert(field.to_string(), Value::String("eligible".to_string()));
        }
        CanonicalEvent {
            source_name: Some("test".into()),
            source_event_id: Some(format!("event-{seconds}")),
            event_ts: timestamp,
            observed_at: timestamp,
            event_ts_inferred: false,
            service: Some("svc".into()),
            instance: Some("instance-1".into()),
            version: Some("1".into()),
            environment: Some("test".into()),
            region: None,
            tenant_id: tenant.map(str::to_string),
            severity: Some("INFO".into()),
            trace_id: trace.map(str::to_string),
            span_id: span.map(str::to_string),
            parent_span_id: parent.map(str::to_string),
            request_id: request.map(str::to_string),
            business_entity_id: entity.map(str::to_string),
            message_id: message_id.map(str::to_string),
            dependency_name: None,
            event_name: None,
            message: Some("message".into()),
            outcome: None,
            duration_ms: None,
            error_kind: None,
            error_code: None,
            error_message: None,
            attributes: json!({}),
            provenance: json!({}),
            quality: json!({"correlation_eligibility": eligibility}),
        }
    }

    #[test]
    fn identity_families_do_not_collide_on_equal_raw_values() {
        let mut engine = CorrelationEngine::default();
        engine.insert(1, event(0, None, Some("same-value"), None, None, None, None, None));
        let plan = engine.plan(2, &event(1, None, None, Some("same-value"), None, None, None, None));
        assert!(plan.relationships.is_empty());
    }

    #[test]
    fn tenant_mismatch_never_creates_a_relationship() {
        let mut engine = CorrelationEngine::default();
        engine.insert(1, event(0, Some("trace-12345678"), Some("req-1"), None, Some("tenant-a"), None, None, None));
        let plan = engine.plan(2, &event(1, Some("trace-12345678"), Some("req-1"), None, Some("tenant-b"), None, None, None));
        assert!(plan.relationships.is_empty());
        assert_eq!(plan.trace_conflicts.len(), 1);
    }

    #[test]
    fn temporal_proximity_alone_does_not_create_a_relationship() {
        let mut engine = CorrelationEngine::default();
        engine.insert(1, event(0, None, None, None, None, None, None, None));
        assert!(engine.plan(2, &event(1, None, None, None, None, None, None, None)).relationships.is_empty());
    }

    #[test]
    fn late_parent_arrival_resolves_explicit_span_reference() {
        let mut engine = CorrelationEngine::default();
        engine.insert(2, event(2, Some("trace-12345678"), Some("req-1"), Some("order-1"),
            None, Some("child-span"), Some("parent-span"), None));
        let plan = engine.plan(1, &event(1, Some("trace-12345678"), Some("req-1"), Some("order-1"),
            None, Some("parent-span"), None, None));
        let relation = plan.relationships.iter().find(|edge| edge.relation_type == "parent_child").unwrap();
        assert_eq!(relation.other_id, 2);
        assert_eq!(relation.evidence["parent_event_id"], 1);
        assert_eq!(relation.evidence["child_event_id"], 2);
    }

    #[test]
    fn out_of_order_timestamps_do_not_turn_context_into_causality() {
        let mut engine = CorrelationEngine::default();
        engine.insert(1, event(10, Some("trace-12345678"), Some("req-1"), Some("order-1"),
            None, None, None, None));
        let plan = engine.plan(2, &event(-10, Some("trace-12345678"), Some("req-1"), Some("order-1"),
            None, None, None, None));
        assert!(plan.relationships.iter().any(|edge| edge.relation_type == "same_trace"));
        assert!(!plan.relationships.iter().any(|edge| edge.relation_type == "parent_child"));
    }

    #[test]
    fn candidate_search_and_identity_buckets_are_bounded() {
        let mut engine = CorrelationEngine::default();
        for id in 0..(MAX_EVENTS_PER_IDENTITY as i64 + 80) {
            engine.insert(id, event(id, Some("trace-12345678"), None, None, None, None, None, None));
        }
        let current = event(500, Some("trace-12345678"), None, None, None, None, None, None);
        assert!(engine.candidates(&CompactEvent::from_canonical(&current)).len() <= MAX_CANDIDATES_PER_EVENT);
        assert!(engine.identity_index.values().all(|bucket| bucket.len() <= MAX_EVENTS_PER_IDENTITY));
    }

    #[test]
    fn saturated_endpoint_does_not_create_one_sided_edges() {
        let mut engine = CorrelationEngine::default();
        engine.insert(1, event(0, Some("trace-node-1"), None, None, None, None, None, None));
        engine.insert(100, event(100, Some("trace-node-100"), None, None, None, None, None, None));

        for other_id in 2..=65 {
            engine.add_adjacency(1, other_id, "same_trace");
        }
        assert_eq!(engine.adjacency.get(&1).map_or(0, Vec::len), MAX_ADJACENCY_EDGES_PER_EVENT);

        // One endpoint is at capacity. The relationship must be rejected
        // atomically rather than stored only by the endpoint with free space.
        engine.add_adjacency(100, 1, "same_trace");
        assert!(!engine.adjacency.get(&100).is_some_and(|edges|
            edges.iter().any(|(id, _)| *id == 1)));
        assert!(!engine.adjacency.get(&1).is_some_and(|edges|
            edges.iter().any(|(id, _)| *id == 100)));

        engine.remove(1);
        assert!(engine.adjacency.values().flatten().all(|(id, _)| *id != 1),
            "dangling adjacency reference survived removal");
    }


    #[test]
    fn unspecified_tenant_never_joins_a_tenant_scoped_identity() {
        let mut engine = CorrelationEngine::default();
        engine.insert(1, event(0, Some("trace-12345678"), None, None, Some("tenant-a"), None, None, None));
        let plan = engine.plan(2, &event(1, Some("trace-12345678"), None, None, None, None, None, None));
        assert!(plan.relationships.is_empty());
        assert_eq!(plan.trace_conflicts.len(), 1);
    }

    #[test]
    fn ttl_eviction_releases_identity_index_entries() {
        let mut engine = CorrelationEngine::default();
        engine.insert(1, event(0, Some("trace-expired-1"), None, None, None, None, None, None));
        let expiry = engine.nodes.get(&1).unwrap().inserted_at + RESIDENT_TTL;
        engine.evict_at(expiry);
        engine.insert(2, event(1, Some("trace-resident-2"), None, None, None, None, None, None));

        assert!(!engine.nodes.contains_key(&1));
        assert!(engine.identity_index.values().all(|bucket| !bucket.contains(&1)));
        assert!(engine.nodes.contains_key(&2));
    }

    #[test]
    fn resident_capacity_evicts_oldest_event_and_releases_identity_keys() {
        let mut engine = CorrelationEngine::default();
        for id in 0..=MAX_RESIDENT_EVENTS as i64 {
            let trace = format!("trace-id-{id:08}");
            engine.insert(id, event(id, Some(&trace), None, None, None, None, None, None));
        }

        assert_eq!(engine.nodes.len(), MAX_RESIDENT_EVENTS);
        assert!(!engine.nodes.contains_key(&0));
        assert!(engine.nodes.contains_key(&(MAX_RESIDENT_EVENTS as i64)));
        assert!(!engine.identity_index.contains_key(&IdentityKey {
            kind: IdentityKind::Trace,
            value: "trace-id-00000000".to_string(),
        }));
    }

    #[test]
    fn parent_first_arrival_resolves_child_on_late_child_insert() {
        let mut engine = CorrelationEngine::default();
        engine.insert(1, event(0, Some("trace-12345678"), Some("req-1"), Some("order-1"),
            None, Some("parent-span"), None, None));
        let plan = engine.plan(2, &event(1, Some("trace-12345678"), Some("req-1"), Some("order-1"),
            None, Some("child-span"), Some("parent-span"), None));
        let relation = plan.relationships.iter().find(|edge| edge.relation_type == "parent_child").unwrap();
        assert_eq!(relation.other_id, 1);
        assert_eq!(relation.evidence["parent_event_id"], 1);
        assert_eq!(relation.evidence["child_event_id"], 2);
    }

    #[test]
    fn adjacency_degree_is_bounded() {
        let mut engine = CorrelationEngine::default();
        for other_id in 2..200 {
            engine.add_adjacency(1, other_id, "same_trace");
        }
        assert!(engine.adjacency[&1].len() <= MAX_ADJACENCY_EDGES_PER_EVENT);
    }

    #[test]
    fn duplicate_event_insert_is_idempotent() {
        let mut engine = CorrelationEngine::default();
        let first = event(0, Some("trace-12345678"), None, None, None, None, None, None);
        engine.insert(1, first.clone());
        engine.insert(1, first);
        assert_eq!(engine.nodes.len(), 1);
        assert_eq!(engine.identity_index.values().map(VecDeque::len).sum::<usize>(), 1);
    }

    #[test]
    fn system_and_short_trace_ids_are_not_indexed() {
        let mut engine = CorrelationEngine::default();
        engine.insert(1, event(0, Some("sys_generated_123456"), None, None, None, None, None, None));
        engine.insert(2, event(1, Some("tiny"), None, None, None, None, None, None));
        assert!(engine.identity_index.keys().all(|key| key.kind != IdentityKind::Trace));
    }
    // Gate 3.5-B: collision and pressure adversarial coverage.
    #[test]
    fn gate_b_identity_collision_pressure_preserves_bounds_and_tenant_isolation() {
        let mut engine = CorrelationEngine::default();
        for id in 0..2_000_i64 {
            let tenant = if id % 2 == 0 { "tenant-a" } else { "tenant-b" };
            let entity = format!("entity-{id}");
            let item = event(id, Some("trace-collision-123456"), Some("request-collision"),
                Some(&entity), Some(tenant), None, None, None);
            engine.insert(id, item);
        }
        assert!(engine.nodes.len() <= MAX_RESIDENT_EVENTS);
        assert!(engine.identity_index.values().all(|bucket| bucket.len() <= MAX_EVENTS_PER_IDENTITY));

        let probe = event(2_001, Some("trace-collision-123456"), Some("request-collision"),
            None, Some("tenant-a"), None, None, None);
        assert!(engine.candidates(&CompactEvent::from_canonical(&probe)).len() <= MAX_CANDIDATES_PER_EVENT);
        let plan = engine.plan(2_001, &probe);
        assert!(plan.relationships.iter().all(|relationship| {
            engine.nodes.get(&relationship.other_id)
                .is_some_and(|node| node.event.tenant_id.as_deref() == Some("tenant-a"))
        }), "collision storm must not cross tenant boundaries");
    }

    // Gate 3.5-C: parallel producer stress against the serialized mutation boundary.
    #[test]
    fn gate_c_parallel_producers_account_for_every_unique_event() {
        use std::sync::{Arc, Mutex};
        use std::thread;

        let engine = Arc::new(Mutex::new(CorrelationEngine::default()));
        let producer_count = 8;
        let events_per_producer = 1_000;
        let mut workers = Vec::new();
        for producer in 0..producer_count {
            let shared = Arc::clone(&engine);
            workers.push(thread::spawn(move || {
                for offset in 0..events_per_producer {
                    let id = (producer * events_per_producer + offset) as i64;
                    let trace = format!("parallel-trace-{producer:02}-{offset:04}");
                    let item = event(id, Some(&trace), None, None, None, None, None, None);
                    shared.lock().expect("engine lock").insert(id, item);
                }
            }));
        }
        for worker in workers {
            worker.join().expect("producer thread should finish");
        }
        let engine = engine.lock().expect("engine lock");
        assert_eq!(engine.nodes.len(), producer_count * events_per_producer);
        assert_eq!(engine.identity_index.len(), producer_count * events_per_producer);
        assert!(engine.identity_index.values().all(|bucket| bucket.len() <= MAX_EVENTS_PER_IDENTITY));
    }

    // Gate 3.5-D: replay and edge restoration are idempotent in memory.
    // Database crash/lease recovery remains an integration qualification.
    #[test]
    fn gate_d_replay_and_edge_restore_are_idempotent_and_symmetric() {
        let mut engine = CorrelationEngine::default();
        let parent = event(0, Some("trace-recovery-123456"), Some("req-recovery"),
            None, None, Some("parent-span"), None, None);
        let child = event(1, Some("trace-recovery-123456"), Some("req-recovery"),
            None, None, Some("child-span"), Some("parent-span"), None);
        engine.insert(10, parent);
        let plan = engine.plan(11, &child);
        assert!(plan.relationships.iter().any(|r| r.relation_type == "parent_child"));
        engine.apply(11, child.clone(), &plan.relationships);
        engine.apply(11, child, &plan.relationships);
        assert_eq!(engine.nodes.len(), 2);

        engine.restore_edge(EdgeRow { event_a: 10, event_b: 11, relation_type: "parent_child".into() });
        engine.restore_edge(EdgeRow { event_a: 10, event_b: 11, relation_type: "parent_child".into() });
        let left = engine.adjacency.get(&10).expect("parent adjacency");
        let right = engine.adjacency.get(&11).expect("child adjacency");
        assert_eq!(left.iter().filter(|(id, kind)| *id == 11 && kind == "parent_child").count(), 1);
        assert_eq!(right.iter().filter(|(id, kind)| *id == 10 && kind == "parent_child").count(), 1);

        engine.restore_edge(EdgeRow { event_a: 10, event_b: 99, relation_type: "same_trace".into() });
        assert!(engine.adjacency.values().flatten().all(|(id, _)| *id != 99),
            "restoration must ignore edges whose endpoint is missing");
    }

    // Gate 3.5-E: sustained native insert workload; emit rate for CI diagnostics.
    #[test]
    fn gate_e_sustained_insert_soak_keeps_memory_structures_bounded() {
        let mut engine = CorrelationEngine::default();
        let count = 200_000_i64;
        let started = Instant::now();
        for id in 0..count {
            let trace = format!("soak-trace-{id:08}");
            let request = format!("soak-request-{}", id % 300);
            let item = event(id, Some(&trace), Some(&request), None, None, None, None, None);
            engine.insert(id, item);
            if id % 500 == 0 {
                engine.evict();
            }
        }
        let elapsed = started.elapsed();
        let rate = count as f64 / elapsed.as_secs_f64().max(0.000_001);
        eprintln!("Gate E soak: {count} inserts in {elapsed:?} ({rate:.0} events/s)");
        let peak_rss_kib = std::fs::read_to_string("/proc/self/status").ok()
            .and_then(|status| status.lines()
                .find(|line| line.starts_with("VmHWM:"))
                .and_then(|line| line.split_whitespace().nth(1))
                .and_then(|value| value.parse::<u64>().ok()));
        eprintln!("Gate E peak RSS: {:?} KiB", peak_rss_kib);
        if let Some(peak) = peak_rss_kib {
            assert!(peak < 1_048_576, "native soak peak RSS exceeded 1 GiB");
        }
        assert!(engine.nodes.len() <= MAX_RESIDENT_EVENTS);
        assert!(engine.identity_index.values().all(|bucket| bucket.len() <= MAX_EVENTS_PER_IDENTITY));
        assert!(engine.adjacency.values().all(|edges| edges.len() <= MAX_ADJACENCY_EDGES_PER_EVENT));
    }

    #[test]
    fn prose_fallback_links_unstructured_order_logs_with_lower_confidence() {
        let mut engine = CorrelationEngine::default();
        let mut e1 = event(0, None, None, None, Some("tenant-a"), None, None, None);
        e1.message = Some("checkout calling http://payment-adapter:8084/charge failed for order #8821".into());
        let mut e2 = event(10, None, None, None, Some("tenant-a"), None, None, None);
        e2.message = Some("dial tcp db:5432 connection refused while processing order #8821".into());
        engine.insert(1, e1);
        let plan = engine.plan(2, &e2);
        let link = plan
            .relationships
            .iter()
            .find(|r| r.other_id == 1 && r.relation_type == "same_business_entity")
            .expect("expected order #8821 prose correlation link");
        assert!(link.confidence < 0.90);
        assert_eq!(link.evidence["relation_source"], "prose_id_fallback");
    }
}
