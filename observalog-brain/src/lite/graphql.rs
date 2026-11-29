use std::{sync::Arc, time::Instant};

use async_graphql::{Context, Object, Schema, SimpleObject, Subscription};
use chrono::{DateTime, Utc};
use serde_json::{json, Value};
use sqlx::{PgPool, Postgres, QueryBuilder, Row};
use tokio_stream::{wrappers::BroadcastStream, Stream, StreamExt};

use super::{
    connectors::{ConnectorHub, ConnectorView},
    telemetry::{
        FindingEvent, GateSnapshot, StreamEvent, SystemTelemetrySnapshot, TelemetryHub, GATE_NAMES,
    },
};

pub type AppSchema = Schema<QueryRoot, MutationRoot, SubscriptionRoot>;

pub fn build_schema(
    pool: PgPool,
    hub: Arc<TelemetryHub>,
    connectors: Arc<ConnectorHub>,
) -> AppSchema {
    Schema::build(QueryRoot, MutationRoot, SubscriptionRoot)
        .data(pool)
        .data(hub)
        .data(connectors)
        .finish()
}

#[derive(Debug, Clone, SimpleObject)]
pub struct FindingSummaryView {
    pub id: i64,
    pub incident_key: String,
    pub category: String,
    pub title: String,
    pub likely_cause: String,
    pub confidence: f64,
    pub primary_event_id: i64,
    pub evidence_event_ids: Vec<i64>,
    pub affected_services: Vec<String>,
    pub first_seen: String,
    pub last_seen: String,
    pub occurrence_count: i64,
}

#[derive(Debug, Clone, SimpleObject)]
pub struct FindingsPage {
    pub findings: Vec<FindingSummaryView>,
    pub page: i64,
    pub page_size: i64,
    pub total: i64,
    pub total_pages: i64,
    pub total_is_approximate: bool,
    pub has_next: bool,
    pub has_prev: bool,
    pub next_cursor_last_seen: Option<String>,
    pub next_cursor_id: Option<i64>,
    pub prev_cursor_last_seen: Option<String>,
    pub prev_cursor_id: Option<i64>,
    pub query_ms: f64,
}

#[derive(Debug, Clone, SimpleObject)]
pub struct CanonicalEventView {
    pub id: i64,
    pub event_ts: String,
    pub observed_at: String,
    pub service: Option<String>,
    pub instance: Option<String>,
    pub version: Option<String>,
    pub tenant_id: Option<String>,
    pub severity: Option<String>,
    pub error_code: Option<String>,
    pub outcome: Option<String>,
    pub trace_id: Option<String>,
    pub span_id: Option<String>,
    pub parent_span_id: Option<String>,
    pub request_id: Option<String>,
    pub business_entity_id: Option<String>,
    pub duration_ms: Option<f64>,
    pub message: Option<String>,
    pub quality_flags: Vec<String>,
    pub canonical_json: String,
}

#[derive(Debug, Clone, SimpleObject)]
pub struct EventLinkView {
    pub event_a: i64,
    pub event_b: i64,
    pub relation_type: String,
    pub confidence: f64,
}

#[derive(Debug, Clone, SimpleObject)]
pub struct CohortStatView {
    pub instance: Option<String>,
    pub version: Option<String>,
    pub tenant_id: Option<String>,
    pub total: i64,
    pub failures: i64,
}

#[derive(Debug, Clone, SimpleObject)]
pub struct FindingDetailView {
    pub id: i64,
    pub incident_key: String,
    pub category: String,
    pub title: String,
    pub likely_cause: String,
    pub confidence: f64,
    pub primary_event_id: i64,
    pub trigger_event_id: Option<i64>,
    pub evidence_event_ids: Vec<i64>,
    pub affected_services: Vec<String>,
    pub alternatives: Vec<String>,
    pub cohort_interpretation: Option<String>,
    pub cohort_comparison: Vec<CohortStatView>,
    pub limitations: Vec<String>,
    pub evidence_json: String,
    pub first_seen: String,
    pub last_seen: String,
    pub occurrence_count: i64,
    pub linked_events: Vec<CanonicalEventView>,
    pub event_links: Vec<EventLinkView>,
}

#[derive(Debug, Clone, SimpleObject)]
pub struct GateWorkFailureView {
    pub id: i64,
    pub raw_id: String,
    pub state: String,
    pub attempts: i32,
    pub last_error: Option<String>,
    pub created_at: String,
}

#[derive(Debug, Clone, SimpleObject)]
pub struct GateDetailView {
    pub gate: GateSnapshot,
    pub recent_failures: Vec<GateWorkFailureView>,
}

pub struct QueryRoot;

#[Object]
impl QueryRoot {
    /// Paginated reported incidents using $O(1)$ keyset cursors, time-range chunk pruning, and trigram/GIN indexes.
    #[allow(clippy::too_many_arguments)]
    async fn findings(
        &self,
        ctx: &Context<'_>,
        page: Option<i64>,
        page_size: Option<i64>,
        filter: Option<String>,
        category: Option<String>,
        service: Option<String>,
        from: Option<String>,
        to: Option<String>,
        after_last_seen: Option<String>,
        after_id: Option<i64>,
        before_last_seen: Option<String>,
        before_id: Option<i64>,
    ) -> async_graphql::Result<FindingsPage> {
        let t0 = Instant::now();
        let pool = ctx.data::<PgPool>()?;
        let page = page.unwrap_or(1).max(1);
        let page_size = page_size.unwrap_or(15).clamp(1, 50);

        let search_trim = filter
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let search_pat = search_trim.as_deref().map(|s| format!("%{s}%"));
        let cat_filter = category
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let service_filter = service
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);

        let parse_ts = |raw: Option<String>, label: &str| -> async_graphql::Result<Option<DateTime<Utc>>> {
            match raw.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                Some(s) => DateTime::parse_from_rfc3339(s)
                    .map(|dt| Some(dt.with_timezone(&Utc)))
                    .map_err(|e| async_graphql::Error::new(format!("invalid {label} RFC3339 timestamp: {e}"))),
                None => Ok(None),
            }
        };
        let from_ts = parse_ts(from, "from")?;
        let to_ts = parse_ts(to, "to")?;
        let after_ts = parse_ts(after_last_seen, "afterLastSeen")?;
        let before_ts = parse_ts(before_last_seen, "beforeLastSeen")?;

        let has_filters = search_trim.is_some()
            || cat_filter.is_some()
            || service_filter.is_some()
            || from_ts.is_some()
            || to_ts.is_some();

        let fetch_limit = page_size + 1;
        let is_backward = before_ts.is_some() && before_id.is_some();
        let is_forward = !is_backward && after_ts.is_some() && after_id.is_some();

        let (total, total_is_approximate): (i64, bool) = if !has_filters {
            let tsdb_approx: Option<i64> =
                sqlx::query_scalar("SELECT approximate_row_count('lite_findings')::bigint")
                    .fetch_one(pool)
                    .await
                    .ok();
            let est: i64 = match tsdb_approx {
                Some(n) => n,
                None => sqlx::query_scalar(
                    r#"
                    SELECT GREATEST(
                        COALESCE((SELECT reltuples::bigint FROM pg_class WHERE oid = 'lite_findings'::regclass), 0),
                        COALESCE((SELECT SUM(c.reltuples)::bigint FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid WHERE i.inhparent = 'lite_findings'::regclass), 0)
                    )
                    "#,
                )
                .fetch_one(pool)
                .await
                .unwrap_or(0),
            };
            if est <= 10_000 {
                let exact: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM lite_findings")
                    .fetch_one(pool)
                    .await?;
                (exact, false)
            } else {
                (est, true)
            }
        } else {
            let mut qb: QueryBuilder<Postgres> =
                QueryBuilder::new("SELECT COUNT(*) FROM (SELECT 1 FROM lite_findings");
            push_findings_filters(
                &mut qb,
                search_pat.as_deref(),
                search_trim.as_deref(),
                cat_filter.as_deref(),
                service_filter.as_deref(),
                from_ts,
                to_ts,
                None,
            );
            qb.push(" LIMIT 201) q");
            let capped: i64 = qb.build_query_scalar().fetch_one(pool).await?;
            (capped.min(200), capped > 200)
        };

        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
            "SELECT id, incident_key, category, title, likely_cause, confidence, primary_event_id, \
             evidence_event_ids, affected_services, first_seen, last_seen, occurrence_count \
             FROM lite_findings",
        );

        let keyset_cond = if let (true, Some(ts), Some(id)) = (is_backward, before_ts, before_id) {
            Some((true, ts, id))
        } else if let (true, Some(ts), Some(id)) = (is_forward, after_ts, after_id) {
            Some((false, ts, id))
        } else {
            None
        };

        push_findings_filters(
            &mut qb,
            search_pat.as_deref(),
            search_trim.as_deref(),
            cat_filter.as_deref(),
            service_filter.as_deref(),
            from_ts,
            to_ts,
            keyset_cond,
        );

        if is_backward {
            qb.push(" ORDER BY last_seen ASC, id ASC LIMIT ");
            qb.push_bind(fetch_limit);
        } else if is_forward {
            qb.push(" ORDER BY last_seen DESC, id DESC LIMIT ");
            qb.push_bind(fetch_limit);
        } else {
            let offset = (page - 1) * page_size;
            qb.push(" ORDER BY last_seen DESC, id DESC LIMIT ");
            qb.push_bind(fetch_limit);
            qb.push(" OFFSET ");
            qb.push_bind(offset);
        }

        let mut rows = qb.build().fetch_all(pool).await?;
        if is_backward {
            rows.reverse();
        }

        let has_more = rows.len() as i64 > page_size;
        if is_backward {
            if has_more {
                rows.remove(0);
            }
        } else if has_more {
            rows.truncate(page_size as usize);
        }

        let findings: Vec<FindingSummaryView> = rows.iter().map(row_to_summary).collect();
        let has_next = if is_backward { !findings.is_empty() } else { has_more };
        let has_prev = if is_backward {
            has_more
        } else if is_forward {
            true
        } else {
            page > 1
        };

        let prev_cursor_last_seen = findings.first().map(|f| f.last_seen.clone());
        let prev_cursor_id = findings.first().map(|f| f.id);
        let next_cursor_last_seen = findings.last().map(|f| f.last_seen.clone());
        let next_cursor_id = findings.last().map(|f| f.id);

        let total_pages = if total == 0 {
            1
        } else {
            (total + page_size - 1) / page_size
        };
        let query_ms = (t0.elapsed().as_secs_f64() * 10000.0).round() / 10.0;
        Ok(FindingsPage {
            findings,
            page,
            page_size,
            total,
            total_pages,
            total_is_approximate,
            has_next,
            has_prev,
            next_cursor_last_seen,
            next_cursor_id,
            prev_cursor_last_seen,
            prev_cursor_id,
            query_ms,
        })
    }

    /// Fine-grained diagnosis details for a single reported incident, including cohort breakdown and trace links.
    async fn finding(&self, ctx: &Context<'_>, id: i64) -> async_graphql::Result<Option<FindingDetailView>> {
        let pool = ctx.data::<PgPool>()?;
        let row = sqlx::query(
            r#"
            SELECT id, incident_key, category, title, likely_cause, confidence, primary_event_id,
                   evidence_event_ids, affected_services, alternatives, evidence, first_seen, last_seen, occurrence_count
            FROM lite_findings
            WHERE id = $1
            LIMIT 1
            "#,
        )
        .bind(id)
        .fetch_optional(pool)
        .await?;

        let Some(row) = row else {
            return Ok(None);
        };
        let summary = row_to_summary(&row);
        let alt_val: Value = row.try_get("alternatives").unwrap_or_else(|_| json!([]));
        let alternatives = alt_val
            .as_array()
            .into_iter()
            .flatten()
            .map(|v| v.as_str().map(str::to_string).unwrap_or_else(|| v.to_string()))
            .collect();
        let ev_val: Value = row.try_get("evidence").unwrap_or_else(|_| json!({}));

        let trigger_event_id = ev_val.get("trigger_event_id").and_then(Value::as_i64);
        let cohort_interpretation = ev_val
            .get("cohort_interpretation")
            .and_then(Value::as_str)
            .map(str::to_string);
        let cohort_comparison = ev_val
            .get("cohort_comparison")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .map(|c| CohortStatView {
                instance: c.get("instance").and_then(Value::as_str).map(str::to_string),
                version: c.get("version").and_then(Value::as_str).map(str::to_string),
                tenant_id: c.get("tenant_id").and_then(Value::as_str).map(str::to_string),
                total: c.get("total").and_then(Value::as_i64).unwrap_or(0),
                failures: c.get("failures").and_then(Value::as_i64).unwrap_or(0),
            })
            .collect();
        let limitations = ev_val
            .get("limitations")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|v| v.as_str().map(str::to_string))
            .collect();

        let mut query_ids = summary.evidence_event_ids.clone();
        if summary.primary_event_id > 0 && !query_ids.contains(&summary.primary_event_id) {
            query_ids.push(summary.primary_event_id);
        }
        let linked_events = fetch_events_by_ids(pool, &query_ids).await?;
        let event_links = if query_ids.is_empty() {
            Vec::new()
        } else {
            let link_rows = sqlx::query(
                r#"
                SELECT event_a, event_b, relation_type, confidence
                FROM lite_event_links
                WHERE event_a = ANY($1) AND event_b = ANY($1)
                ORDER BY confidence DESC, event_a ASC
                LIMIT 200
                "#,
            )
            .bind(&query_ids)
            .fetch_all(pool)
            .await?;
            link_rows
                .iter()
                .map(|r| EventLinkView {
                    event_a: r.try_get("event_a").unwrap_or(0),
                    event_b: r.try_get("event_b").unwrap_or(0),
                    relation_type: r.try_get("relation_type").unwrap_or_default(),
                    confidence: r.try_get("confidence").unwrap_or(0.0),
                })
                .collect()
        };

        Ok(Some(FindingDetailView {
            id: summary.id,
            incident_key: summary.incident_key,
            category: summary.category,
            title: summary.title,
            likely_cause: summary.likely_cause,
            confidence: summary.confidence,
            primary_event_id: summary.primary_event_id,
            trigger_event_id,
            evidence_event_ids: summary.evidence_event_ids,
            affected_services: summary.affected_services,
            alternatives,
            cohort_interpretation,
            cohort_comparison,
            limitations,
            evidence_json: serde_json::to_string_pretty(&ev_val).unwrap_or_else(|_| "{}".into()),
            first_seen: summary.first_seen,
            last_seen: summary.last_seen,
            occurrence_count: summary.occurrence_count,
            linked_events,
            event_links,
        }))
    }

    async fn logs(
        &self,
        ctx: &Context<'_>,
        ids: Option<Vec<i64>>,
        limit: Option<i64>,
    ) -> async_graphql::Result<Vec<CanonicalEventView>> {
        let pool = ctx.data::<PgPool>()?;
        if let Some(id_list) = ids {
            if !id_list.is_empty() {
                return Ok(fetch_events_by_ids(pool, &id_list).await?);
            }
        }
        let lim = limit.unwrap_or(50).clamp(1, 100);
        let rows = sqlx::query(
            r#"
            SELECT i.id, i.event_ts, i.observed_at, i.service, i.instance, i.version, i.tenant_id,
                   i.severity, i.error_code, i.outcome, i.trace_id, i.span_id, i.parent_span_id,
                   i.request_id, i.business_entity_id, i.duration_ms, i.quality_flags,
                   p.canonical
            FROM lite_event_index i
            LEFT JOIN lite_event_payload p ON p.id = i.id
            ORDER BY i.observed_at DESC
            LIMIT $1
            "#,
        )
        .bind(lim)
        .fetch_all(pool)
        .await?;
        Ok(rows.iter().map(row_to_event).collect())
    }

    async fn system_telemetry(&self, ctx: &Context<'_>) -> async_graphql::Result<SystemTelemetrySnapshot> {
        let hub = ctx.data::<Arc<TelemetryHub>>()?;
        Ok(hub.latest_snapshot())
    }

    async fn gate_detail(&self, ctx: &Context<'_>, name: String) -> async_graphql::Result<Option<GateDetailView>> {
        if !GATE_NAMES.contains(&name.as_str()) {
            return Ok(None);
        }
        let hub = ctx.data::<Arc<TelemetryHub>>()?;
        let pool = ctx.data::<PgPool>()?;
        let Some(gate) = hub.gate_snapshot(&name) else {
            return Ok(None);
        };
        let rows = sqlx::query(
            r#"
            SELECT id, raw_id, state, attempts, last_error, created_at
            FROM lite_gate_work
            WHERE gate_name = $1 AND (state IN ('dead','pending','leased') OR last_error IS NOT NULL)
            ORDER BY CASE state WHEN 'dead' THEN 0 WHEN 'leased' THEN 1 ELSE 2 END, id DESC
            LIMIT 30
            "#,
        )
        .bind(&name)
        .fetch_all(pool)
        .await?;

        let recent_failures = rows
            .iter()
            .map(|r| GateWorkFailureView {
                id: r.try_get("id").unwrap_or(0),
                raw_id: r.try_get("raw_id").unwrap_or_default(),
                state: r.try_get("state").unwrap_or_default(),
                attempts: r.try_get("attempts").unwrap_or(0),
                last_error: r.try_get("last_error").ok().flatten(),
                created_at: r
                    .try_get::<DateTime<Utc>, _>("created_at")
                    .map(|t| t.to_rfc3339())
                    .unwrap_or_default(),
            })
            .collect();
        Ok(Some(GateDetailView {
            gate,
            recent_failures,
        }))
    }

    async fn connectors(&self, ctx: &Context<'_>) -> async_graphql::Result<Vec<ConnectorView>> {
        let conn = ctx.data::<Arc<ConnectorHub>>()?;
        Ok(conn.list_views())
    }
}

pub struct MutationRoot;

#[Object]
impl MutationRoot {
    /// Switches the sole active ingest connector (config/credentials remain strictly backend-driven).
    async fn switch_active_connector(
        &self,
        ctx: &Context<'_>,
        id: String,
    ) -> async_graphql::Result<Vec<ConnectorView>> {
        let pool = ctx.data::<PgPool>()?;
        let conn = ctx.data::<Arc<ConnectorHub>>()?;
        let hub = ctx.data::<Arc<TelemetryHub>>()?;
        let views = conn
            .switch_active(pool, id.trim())
            .await
            .map_err(async_graphql::Error::new)?;
        hub.refresh_connectors_snapshot();
        Ok(views)
    }
}

pub struct SubscriptionRoot;

#[Subscription]
impl SubscriptionRoot {
    /// Streams OS/process utilization and all 5 gate metrics every 1 second.
    async fn telemetry_stream(
        &self,
        ctx: &Context<'_>,
    ) -> async_graphql::Result<impl Stream<Item = SystemTelemetrySnapshot>> {
        let hub = ctx.data::<Arc<TelemetryHub>>()?;
        let initial = tokio_stream::once(hub.latest_snapshot());
        let updates = BroadcastStream::new(hub.subscribe()).filter_map(|msg| match msg {
            Ok(StreamEvent::MetricsTick(snap)) => Some(snap),
            _ => None,
        });
        Ok(initial.chain(updates))
    }

    /// Streams newly created or updated findings in real time.
    async fn finding_updates(
        &self,
        ctx: &Context<'_>,
    ) -> async_graphql::Result<impl Stream<Item = FindingEvent>> {
        let hub = ctx.data::<Arc<TelemetryHub>>()?;
        let updates = BroadcastStream::new(hub.subscribe()).filter_map(|msg| match msg {
            Ok(StreamEvent::FindingUpdated(ev)) => Some(ev),
            _ => None,
        });
        Ok(updates)
    }
}

#[allow(clippy::too_many_arguments)]
fn push_findings_filters(
    qb: &mut QueryBuilder<Postgres>,
    search_pat: Option<&str>,
    search_trim: Option<&str>,
    cat_filter: Option<&str>,
    service_filter: Option<&str>,
    from_ts: Option<DateTime<Utc>>,
    to_ts: Option<DateTime<Utc>>,
    keyset: Option<(bool, DateTime<Utc>, i64)>,
) {
    let mut has_where = false;
    let mut sep = |qb: &mut QueryBuilder<Postgres>| {
        if has_where {
            qb.push(" AND ");
        } else {
            qb.push(" WHERE ");
            has_where = true;
        }
    };
    if let (Some(pat), Some(exact)) = (search_pat, search_trim) {
        sep(qb);
        qb.push("(title ILIKE ");
        qb.push_bind(pat.to_string());
        qb.push(" OR likely_cause ILIKE ");
        qb.push_bind(pat.to_string());
        qb.push(" OR affected_services @> jsonb_build_array(");
        qb.push_bind(exact.to_string());
        qb.push("))");
    }
    if let Some(cat) = cat_filter {
        sep(qb);
        qb.push("category = ");
        qb.push_bind(cat.to_string());
    }
    if let Some(svc) = service_filter {
        sep(qb);
        qb.push("affected_services @> jsonb_build_array(");
        qb.push_bind(svc.to_string());
        qb.push(")");
    }
    if let Some(from) = from_ts {
        sep(qb);
        qb.push("(last_seen >= ");
        qb.push_bind(from);
        qb.push(" AND bucket_ts >= ");
        qb.push_bind(from - chrono::Duration::days(1));
        qb.push(")");
    }
    if let Some(to) = to_ts {
        sep(qb);
        qb.push("(last_seen <= ");
        qb.push_bind(to);
        qb.push(" AND bucket_ts <= ");
        qb.push_bind(to + chrono::Duration::days(1));
        qb.push(")");
    }
    if let Some((is_gt, ts, id)) = keyset {
        sep(qb);
        qb.push(if is_gt { "(last_seen, id) > (" } else { "(last_seen, id) < (" });
        qb.push_bind(ts);
        qb.push(", ");
        qb.push_bind(id);
        qb.push(")");
    }
}

async fn fetch_events_by_ids(pool: &PgPool, ids: &[i64]) -> Result<Vec<CanonicalEventView>, sqlx::Error> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let trimmed: Vec<i64> = ids.iter().copied().take(100).collect();
    let rows = sqlx::query(
        r#"
        SELECT i.id, i.event_ts, i.observed_at, i.service, i.instance, i.version, i.tenant_id,
               i.severity, i.error_code, i.outcome, i.trace_id, i.span_id, i.parent_span_id,
               i.request_id, i.business_entity_id, i.duration_ms, i.quality_flags,
               p.canonical
        FROM lite_event_index i
        LEFT JOIN lite_event_payload p ON p.id = i.id
        WHERE i.id = ANY($1)
        ORDER BY i.event_ts ASC
        "#,
    )
    .bind(&trimmed)
    .fetch_all(pool)
    .await?;
    Ok(rows.iter().map(row_to_event).collect())
}

fn json_string_vec(val: &Value) -> Vec<String> {
    val.as_array()
        .into_iter()
        .flatten()
        .filter_map(|v| v.as_str().map(str::to_string))
        .collect()
}

fn json_i64_vec(val: &Value) -> Vec<i64> {
    val.as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_i64)
        .collect()
}

fn row_to_summary(r: &sqlx::postgres::PgRow) -> FindingSummaryView {
    let ev_ids: Value = r.try_get("evidence_event_ids").unwrap_or_else(|_| json!([]));
    let services: Value = r.try_get("affected_services").unwrap_or_else(|_| json!([]));
    FindingSummaryView {
        id: r.try_get("id").unwrap_or(0),
        incident_key: r.try_get("incident_key").unwrap_or_default(),
        category: r.try_get("category").unwrap_or_default(),
        title: r.try_get("title").unwrap_or_default(),
        likely_cause: r.try_get("likely_cause").unwrap_or_default(),
        confidence: r.try_get("confidence").unwrap_or(0.0),
        primary_event_id: r.try_get("primary_event_id").unwrap_or(0),
        evidence_event_ids: json_i64_vec(&ev_ids),
        affected_services: json_string_vec(&services),
        first_seen: r
            .try_get::<DateTime<Utc>, _>("first_seen")
            .map(|t| t.to_rfc3339())
            .unwrap_or_default(),
        last_seen: r
            .try_get::<DateTime<Utc>, _>("last_seen")
            .map(|t| t.to_rfc3339())
            .unwrap_or_default(),
        occurrence_count: r.try_get("occurrence_count").unwrap_or(1),
    }
}

fn row_to_event(r: &sqlx::postgres::PgRow) -> CanonicalEventView {
    let flags: Value = r.try_get("quality_flags").unwrap_or_else(|_| json!([]));
    let canonical: Value = r.try_get("canonical").unwrap_or_else(|_| json!({}));
    let message = canonical
        .get("message")
        .and_then(Value::as_str)
        .map(str::to_string);
    CanonicalEventView {
        id: r.try_get("id").unwrap_or(0),
        event_ts: r
            .try_get::<DateTime<Utc>, _>("event_ts")
            .map(|t| t.to_rfc3339())
            .unwrap_or_default(),
        observed_at: r
            .try_get::<DateTime<Utc>, _>("observed_at")
            .map(|t| t.to_rfc3339())
            .unwrap_or_default(),
        service: r.try_get("service").ok().flatten(),
        instance: r.try_get("instance").ok().flatten(),
        version: r.try_get("version").ok().flatten(),
        tenant_id: r.try_get("tenant_id").ok().flatten(),
        severity: r.try_get("severity").ok().flatten(),
        error_code: r.try_get("error_code").ok().flatten(),
        outcome: r.try_get("outcome").ok().flatten(),
        trace_id: r.try_get("trace_id").ok().flatten(),
        span_id: r.try_get("span_id").ok().flatten(),
        parent_span_id: r.try_get("parent_span_id").ok().flatten(),
        request_id: r.try_get("request_id").ok().flatten(),
        business_entity_id: r.try_get("business_entity_id").ok().flatten(),
        duration_ms: r.try_get("duration_ms").ok().flatten(),
        message,
        quality_flags: json_string_vec(&flags),
        canonical_json: serde_json::to_string_pretty(&canonical).unwrap_or_else(|_| "{}".into()),
    }
}

#[cfg(test)]
mod graphql_tests {
    use super::*;

    #[tokio::test]
    async fn system_telemetry_query_returns_all_five_gates() {
        let pool = PgPool::connect_lazy("postgres://postgres:postgres@localhost:5432/unused").unwrap();
        let connectors = ConnectorHub::new_default();
        let hub = TelemetryHub::new_with_connectors(connectors.clone());
        let schema = build_schema(pool, hub, connectors);
        let res = schema
            .execute(
                r#"{
                    systemTelemetry {
                        sampledAt uptimeSec processCpuPct processRssBytes hostMemoryTotalBytes
                        hostLoad1m hostLoad5m dbPoolSize dbPoolIdle ingestAcceptedTotal ingestRatePerSec
                        activeConnector
                        connectors { id name kind active configured ingestEndpoint eventsIngested }
                        gates {
                            name pending leased dead done oldestPendingAgeSec processedOk processedErr
                            workerRestarts activeWorkers throughputPerSec cpuBusyPct p50Ms p95Ms
                            lastError { workId rawId message occurredAt }
                            correlationMem { residentEvents maxResidentEvents identityBuckets adjacencyEdges isLeader }
                        }
                    }
                    connectors { id active }
                }"#,
            )
            .await;
        assert!(res.errors.is_empty(), "errors: {:?}", res.errors);
        let data = res.data.into_json().unwrap();
        let gates = data["systemTelemetry"]["gates"].as_array().unwrap();
        assert_eq!(gates.len(), 5);
        assert_eq!(gates[0]["name"], "normalize");
        assert_eq!(gates[4]["name"], "reason");
        let conns = data["connectors"].as_array().unwrap();
        assert_eq!(conns.len(), 5);
        assert_eq!(conns.iter().filter(|c| c["active"] == true).count(), 1);
    }

    #[tokio::test]
    async fn switch_active_connector_rejects_unknown_id() {
        let pool = PgPool::connect_lazy("postgres://postgres:postgres@localhost:5432/unused").unwrap();
        let connectors = ConnectorHub::new_default();
        let hub = TelemetryHub::new_with_connectors(connectors.clone());
        let schema = build_schema(pool, hub, connectors);
        let res = schema
            .execute(r#"mutation { switchActiveConnector(id: "unknown_source") { id } }"#)
            .await;
        assert!(!res.errors.is_empty());
    }
}
