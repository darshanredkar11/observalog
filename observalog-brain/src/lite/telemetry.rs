use std::{
    collections::{HashMap, VecDeque},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex, RwLock,
    },
    time::{Duration, Instant},
};

use async_graphql::SimpleObject;
use chrono::{DateTime, Utc};
use serde::Serialize;
use sqlx::{PgPool, Row};
use sysinfo::{Pid, ProcessRefreshKind, ProcessesToUpdate, System};
use tokio::sync::broadcast;

pub const GATE_NAMES: [&str; 5] = ["normalize", "quality", "correlate", "detect", "reason"];
const LATENCY_WINDOW: usize = 128;

#[derive(Debug, Clone, Serialize, SimpleObject)]
pub struct GateErrorRecord {
    pub work_id: i64,
    pub raw_id: String,
    pub message: String,
    pub occurred_at: String,
}

#[derive(Debug, Clone, Default, Serialize, SimpleObject)]
pub struct CorrelationMemStats {
    pub resident_events: i64,
    pub max_resident_events: i64,
    pub identity_buckets: i64,
    pub adjacency_edges: i64,
    pub is_leader: bool,
}

#[derive(Debug, Clone, Serialize, SimpleObject)]
pub struct GateSnapshot {
    pub name: String,
    pub pending: i64,
    pub leased: i64,
    pub dead: i64,
    pub done: i64,
    pub oldest_pending_age_sec: f64,
    pub processed_ok: i64,
    pub processed_err: i64,
    pub worker_restarts: i64,
    pub active_workers: i64,
    pub throughput_per_sec: f64,
    pub cpu_busy_pct: f64,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub last_error: Option<GateErrorRecord>,
    pub correlation_mem: Option<CorrelationMemStats>,
}

#[derive(Debug, Clone, Serialize, SimpleObject)]
pub struct SystemTelemetrySnapshot {
    pub sampled_at: String,
    pub uptime_sec: i64,
    pub process_cpu_pct: f64,
    pub process_rss_bytes: f64,
    pub host_memory_total_bytes: f64,
    #[graphql(name = "hostLoad1m")]
    pub host_load_1m: f64,
    #[graphql(name = "hostLoad5m")]
    pub host_load_5m: f64,
    pub db_pool_size: i64,
    pub db_pool_idle: i64,
    pub ingest_accepted_total: i64,
    pub ingest_rate_per_sec: f64,
    pub active_connector: String,
    pub connectors: Vec<super::connectors::ConnectorView>,
    pub gates: Vec<GateSnapshot>,
}

#[derive(Debug, Clone, Serialize, SimpleObject)]
pub struct FindingEvent {
    pub id: i64,
    pub category: String,
    pub title: String,
    pub likely_cause: String,
    pub confidence: f64,
    pub affected_services: Vec<String>,
    pub occurrence_count: i64,
    pub first_seen: String,
    pub last_seen: String,
}

#[derive(Debug, Clone)]
pub enum StreamEvent {
    MetricsTick(SystemTelemetrySnapshot),
    FindingUpdated(FindingEvent),
}

struct GateAtomic {
    processed_ok: AtomicU64,
    processed_err: AtomicU64,
    worker_restarts: AtomicU64,
    active_workers: AtomicU64,
    busy_micros: AtomicU64,
    latencies_us: Mutex<VecDeque<u64>>,
    last_error: Mutex<Option<GateErrorRecord>>,
}

impl GateAtomic {
    fn new() -> Self {
        Self {
            processed_ok: AtomicU64::new(0),
            processed_err: AtomicU64::new(0),
            worker_restarts: AtomicU64::new(0),
            active_workers: AtomicU64::new(0),
            busy_micros: AtomicU64::new(0),
            latencies_us: Mutex::new(VecDeque::with_capacity(LATENCY_WINDOW)),
            last_error: Mutex::new(None),
        }
    }

    fn push_latency(&self, us: u64) {
        if let Ok(mut ring) = self.latencies_us.lock() {
            if ring.len() >= LATENCY_WINDOW {
                ring.pop_front();
            }
            ring.push_back(us);
        }
    }

    fn percentiles_ms(&self) -> (f64, f64) {
        let Ok(ring) = self.latencies_us.lock() else {
            return (0.0, 0.0);
        };
        if ring.is_empty() {
            return (0.0, 0.0);
        }
        let mut sorted: Vec<u64> = ring.iter().copied().collect();
        sorted.sort_unstable();
        (percentile_ms(&sorted, 0.50), percentile_ms(&sorted, 0.95))
    }
}

pub fn percentile_ms(sorted_us: &[u64], pct: f64) -> f64 {
    if sorted_us.is_empty() {
        return 0.0;
    }
    let idx = ((sorted_us.len() - 1) as f64 * pct).round() as usize;
    sorted_us[idx.min(sorted_us.len() - 1)] as f64 / 1000.0
}

pub struct WorkerGuard<'a> {
    hub: &'a TelemetryHub,
    gate: &'static str,
    started: Instant,
    completed: bool,
}

impl<'a> WorkerGuard<'a> {
    pub fn succeed(mut self) {
        let elapsed_us = self.started.elapsed().as_micros() as u64;
        self.hub.finish_ok(self.gate, elapsed_us);
        self.completed = true;
    }

    pub fn fail(mut self, work_id: i64, raw_id: &str, err: &anyhow::Error) {
        let elapsed_us = self.started.elapsed().as_micros() as u64;
        self.hub.finish_err(self.gate, work_id, raw_id, err, elapsed_us);
        self.completed = true;
    }
}

impl Drop for WorkerGuard<'_> {
    fn drop(&mut self) {
        if let Some(g) = self.hub.gate(self.gate) {
            g.active_workers.fetch_sub(1, Ordering::Relaxed);
            if !self.completed {
                let elapsed_us = self.started.elapsed().as_micros() as u64;
                g.busy_micros.fetch_add(elapsed_us, Ordering::Relaxed);
            }
        }
    }
}

#[derive(Default)]
struct PrevSample {
    ok_by_gate: [u64; 5],
    busy_us_by_gate: [u64; 5],
    ingest_total: u64,
    sampled_at: Option<Instant>,
}

#[derive(Default)]
struct DbGateCounts {
    pending: i64,
    leased: i64,
    dead: i64,
    done: i64,
    oldest_pending_age_sec: f64,
}

/// Thread-safe runtime telemetry registry and live broadcast hub across all 5 pipeline gates.
pub struct TelemetryHub {
    gates: [(&'static str, GateAtomic); 5],
    correlation_mem: Mutex<CorrelationMemStats>,
    ingest_accepted: AtomicU64,
    started_at: Instant,
    latest: RwLock<SystemTelemetrySnapshot>,
    prev: Mutex<PrevSample>,
    leader_flag: AtomicBool,
    tx: broadcast::Sender<StreamEvent>,
    connectors: Arc<super::connectors::ConnectorHub>,
    pub baselines: super::ml_advisory::PureRustBaselineProvider,
}

impl TelemetryHub {
    pub fn new() -> Arc<Self> {
        Self::new_with_connectors(super::connectors::ConnectorHub::new_default())
    }

    pub fn new_with_connectors(connectors: Arc<super::connectors::ConnectorHub>) -> Arc<Self> {
        let (tx, _) = broadcast::channel(256);
        let empty = SystemTelemetrySnapshot {
            sampled_at: Utc::now().to_rfc3339(),
            uptime_sec: 0,
            process_cpu_pct: 0.0,
            process_rss_bytes: 0.0,
            host_memory_total_bytes: 0.0,
            host_load_1m: 0.0,
            host_load_5m: 0.0,
            db_pool_size: 0,
            db_pool_idle: 0,
            ingest_accepted_total: 0,
            ingest_rate_per_sec: 0.0,
            active_connector: connectors.active_id(),
            connectors: connectors.list_views(),
            gates: GATE_NAMES
                .iter()
                .map(|name| GateSnapshot {
                    name: (*name).to_string(),
                    pending: 0,
                    leased: 0,
                    dead: 0,
                    done: 0,
                    oldest_pending_age_sec: 0.0,
                    processed_ok: 0,
                    processed_err: 0,
                    worker_restarts: 0,
                    active_workers: 0,
                    throughput_per_sec: 0.0,
                    cpu_busy_pct: 0.0,
                    p50_ms: 0.0,
                    p95_ms: 0.0,
                    last_error: None,
                    correlation_mem: (*name == "correlate").then(CorrelationMemStats::default),
                })
                .collect(),
        };
        Arc::new(Self {
            gates: [
                ("normalize", GateAtomic::new()),
                ("quality", GateAtomic::new()),
                ("correlate", GateAtomic::new()),
                ("detect", GateAtomic::new()),
                ("reason", GateAtomic::new()),
            ],
            correlation_mem: Mutex::new(CorrelationMemStats::default()),
            ingest_accepted: AtomicU64::new(0),
            started_at: Instant::now(),
            latest: RwLock::new(empty),
            prev: Mutex::new(PrevSample::default()),
            leader_flag: AtomicBool::new(false),
            tx,
            connectors,
            baselines: super::ml_advisory::PureRustBaselineProvider::default(),
        })
    }

    pub fn refresh_connectors_snapshot(&self) {
        let updated = {
            let mut guard = self.latest.write().unwrap_or_else(|e| e.into_inner());
            guard.sampled_at = Utc::now().to_rfc3339();
            guard.active_connector = self.connectors.active_id();
            guard.connectors = self.connectors.list_views();
            guard.clone()
        };
        let _ = self.tx.send(StreamEvent::MetricsTick(updated));
    }

    fn gate(&self, name: &str) -> Option<&GateAtomic> {
        self.gates.iter().find(|(n, _)| *n == name).map(|(_, g)| g)
    }

    pub fn record_ingest(&self, accepted: u64) {
        self.ingest_accepted.fetch_add(accepted, Ordering::Relaxed);
    }

    pub fn begin_work(&self, gate: &'static str) -> WorkerGuard<'_> {
        if let Some(g) = self.gate(gate) {
            g.active_workers.fetch_add(1, Ordering::Relaxed);
        }
        WorkerGuard {
            hub: self,
            gate,
            started: Instant::now(),
            completed: false,
        }
    }

    fn finish_ok(&self, gate: &str, elapsed_us: u64) {
        if let Some(g) = self.gate(gate) {
            g.processed_ok.fetch_add(1, Ordering::Relaxed);
            g.busy_micros.fetch_add(elapsed_us, Ordering::Relaxed);
            g.push_latency(elapsed_us);
        }
    }

    fn finish_err(&self, gate: &str, work_id: i64, raw_id: &str, err: &anyhow::Error, elapsed_us: u64) {
        if let Some(g) = self.gate(gate) {
            g.processed_err.fetch_add(1, Ordering::Relaxed);
            g.busy_micros.fetch_add(elapsed_us, Ordering::Relaxed);
            g.push_latency(elapsed_us);
            if let Ok(mut last) = g.last_error.lock() {
                *last = Some(GateErrorRecord {
                    work_id,
                    raw_id: raw_id.to_string(),
                    message: err.to_string(),
                    occurred_at: Utc::now().to_rfc3339(),
                });
            }
        }
    }

    pub fn record_restart(&self, gate: &str) {
        if let Some(g) = self.gate(gate) {
            g.worker_restarts.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn update_correlation_mem(&self, stats: CorrelationMemStats) {
        self.leader_flag.store(stats.is_leader, Ordering::Relaxed);
        if let Ok(mut guard) = self.correlation_mem.lock() {
            *guard = stats;
        }
    }

    pub fn publish_finding(&self, finding: FindingEvent) {
        let _ = self.tx.send(StreamEvent::FindingUpdated(finding));
    }

    pub fn subscribe(&self) -> broadcast::Receiver<StreamEvent> {
        self.tx.subscribe()
    }

    pub fn latest_snapshot(&self) -> SystemTelemetrySnapshot {
        self.latest.read().map(|g| g.clone()).unwrap_or_else(|e| e.into_inner().clone())
    }

    pub fn gate_snapshot(&self, name: &str) -> Option<GateSnapshot> {
        self.latest_snapshot().gates.into_iter().find(|g| g.name == name)
    }

    async fn sample_once(&self, pool: &PgPool, sys: Option<&mut System>, pid: Pid) {
        let (proc_cpu, proc_rss, host_mem) = if let Some(sys) = sys {
            sys.refresh_memory();
            sys.refresh_processes_specifics(
                ProcessesToUpdate::Some(&[pid]),
                true,
                ProcessRefreshKind::nothing().with_cpu().with_memory(),
            );
            let (proc_cpu, proc_rss) = sys
                .process(pid)
                .map(|p| (p.cpu_usage() as f64, p.memory() as f64))
                .unwrap_or((0.0, 0.0));
            (proc_cpu, proc_rss, sys.total_memory() as f64)
        } else {
            (0.0, 0.0, 0.0)
        };
        let (load_one, load_five) = System::load_average()
            .map(|l| (l.one, l.five))
            .unwrap_or((0.0, 0.0));

        let db_rows = sqlx::query(
            r#"
            SELECT gate_name,
                   COUNT(*) FILTER (WHERE state = 'pending') AS pending,
                   COUNT(*) FILTER (WHERE state = 'leased') AS leased,
                   COUNT(*) FILTER (WHERE state = 'dead') AS dead,
                   COUNT(*) FILTER (WHERE state = 'done') AS done,
                   COALESCE(EXTRACT(EPOCH FROM (now() - MIN(created_at) FILTER (WHERE state IN ('pending','leased')))), 0)::double precision AS oldest_age
            FROM lite_gate_work
            GROUP BY gate_name
            "#,
        )
        .fetch_all(pool)
        .await
        .unwrap_or_default();

        let mut counts_map: HashMap<String, DbGateCounts> = HashMap::new();
        for row in db_rows {
            let name: String = row.try_get("gate_name").unwrap_or_default();
            counts_map.insert(
                name,
                DbGateCounts {
                    pending: row.try_get("pending").unwrap_or(0),
                    leased: row.try_get("leased").unwrap_or(0),
                    dead: row.try_get("dead").unwrap_or(0),
                    done: row.try_get("done").unwrap_or(0),
                    oldest_pending_age_sec: row.try_get("oldest_age").unwrap_or(0.0),
                },
            );
        }

        let now_inst = Instant::now();
        let ingest_total = self.ingest_accepted.load(Ordering::Relaxed);
        let corr_mem = self.correlation_mem.lock().map(|g| g.clone()).unwrap_or_default();

        let (dt_sec, ingest_rate, gate_snapshots) = {
            let mut prev = self.prev.lock().unwrap_or_else(|e| e.into_inner());
            let dt = prev
                .sampled_at
                .map(|t| now_inst.saturating_duration_since(t).as_secs_f64().max(0.1))
                .unwrap_or(1.0);
            let ing_rate = if prev.sampled_at.is_some() {
                ingest_total.saturating_sub(prev.ingest_total) as f64 / dt
            } else {
                0.0
            };
            prev.ingest_total = ingest_total;

            let mut snaps = Vec::with_capacity(5);
            for (idx, (name, gate)) in self.gates.iter().enumerate() {
                let ok = gate.processed_ok.load(Ordering::Relaxed);
                let err = gate.processed_err.load(Ordering::Relaxed);
                let restarts = gate.worker_restarts.load(Ordering::Relaxed);
                let active = gate.active_workers.load(Ordering::Relaxed);
                let busy = gate.busy_micros.load(Ordering::Relaxed);
                let (throughput, cpu_busy) = if prev.sampled_at.is_some() {
                    let dok = ok.saturating_sub(prev.ok_by_gate[idx]) as f64;
                    let dbusy_sec = busy.saturating_sub(prev.busy_us_by_gate[idx]) as f64 / 1_000_000.0;
                    (dok / dt, ((dbusy_sec / dt) * 100.0).min(100.0))
                } else {
                    (0.0, 0.0)
                };
                prev.ok_by_gate[idx] = ok;
                prev.busy_us_by_gate[idx] = busy;
                let (p50_ms, p95_ms) = gate.percentiles_ms();
                let db = counts_map.get(*name);
                let last_err = gate.last_error.lock().ok().and_then(|g| g.clone());

                snaps.push(GateSnapshot {
                    name: (*name).to_string(),
                    pending: db.map_or(0, |d| d.pending),
                    leased: db.map_or(0, |d| d.leased),
                    dead: db.map_or(0, |d| d.dead),
                    done: db.map_or(0, |d| d.done),
                    oldest_pending_age_sec: db.map_or(0.0, |d| d.oldest_pending_age_sec),
                    processed_ok: ok as i64,
                    processed_err: err as i64,
                    worker_restarts: restarts as i64,
                    active_workers: active as i64,
                    throughput_per_sec: (throughput * 100.0).round() / 100.0,
                    cpu_busy_pct: (cpu_busy * 100.0).round() / 100.0,
                    p50_ms: (p50_ms * 100.0).round() / 100.0,
                    p95_ms: (p95_ms * 100.0).round() / 100.0,
                    last_error: last_err,
                    correlation_mem: (*name == "correlate").then(|| corr_mem.clone()),
                });
            }
            prev.sampled_at = Some(now_inst);
            (dt, ing_rate, snaps)
        };
        let _ = dt_sec;

        let snapshot = SystemTelemetrySnapshot {
            sampled_at: DateTime::<Utc>::from(std::time::SystemTime::now()).to_rfc3339(),
            uptime_sec: self.started_at.elapsed().as_secs() as i64,
            process_cpu_pct: (proc_cpu * 100.0).round() / 100.0,
            process_rss_bytes: proc_rss,
            host_memory_total_bytes: host_mem,
            host_load_1m: (load_one * 100.0).round() / 100.0,
            host_load_5m: (load_five * 100.0).round() / 100.0,
            db_pool_size: pool.size() as i64,
            db_pool_idle: pool.num_idle() as i64,
            ingest_accepted_total: ingest_total as i64,
            ingest_rate_per_sec: (ingest_rate * 100.0).round() / 100.0,
            active_connector: self.connectors.active_id(),
            connectors: self.connectors.sample_and_list_views(),
            gates: gate_snapshots,
        };

        if let Ok(mut guard) = self.latest.write() {
            *guard = snapshot.clone();
        }
        let _ = self.tx.send(StreamEvent::MetricsTick(snapshot));
    }
}

/// Periodically samples process OS utilization, DB pool counts, and gate queues every 1s.
pub async fn run_sampler(pool: PgPool, hub: Arc<TelemetryHub>) {
    let mut sys = System::new().ok();
    let pid = sysinfo::get_current_pid().unwrap_or_else(|_| Pid::from_u32(std::process::id()));
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    loop {
        tick.tick().await;
        hub.sample_once(&pool, sys.as_mut(), pid).await;
    }
}

#[cfg(test)]
mod telemetry_tests {
    use super::*;

    #[test]
    fn percentile_computes_median_and_tail() {
        let data: Vec<u64> = (1..=100).map(|v| v * 1000).collect();
        assert!((percentile_ms(&data, 0.50) - 50.0).abs() <= 1.0);
        assert!((percentile_ms(&data, 0.95) - 95.0).abs() <= 1.0);
        assert_eq!(percentile_ms(&[], 0.95), 0.0);
    }

    #[test]
    fn worker_guard_tracks_success_errors_and_restarts() {
        let hub = TelemetryHub::new();
        {
            let guard = hub.begin_work("normalize");
            assert_eq!(hub.gate("normalize").unwrap().active_workers.load(Ordering::Relaxed), 1);
            guard.succeed();
        }
        let norm = hub.gate("normalize").unwrap();
        assert_eq!(norm.active_workers.load(Ordering::Relaxed), 0);
        assert_eq!(norm.processed_ok.load(Ordering::Relaxed), 1);

        let guard = hub.begin_work("detect");
        guard.fail(42, "raw-42", &anyhow::anyhow!("boom"));
        hub.record_restart("detect");
        let det = hub.gate("detect").unwrap();
        assert_eq!(det.processed_err.load(Ordering::Relaxed), 1);
        assert_eq!(det.worker_restarts.load(Ordering::Relaxed), 1);
        assert_eq!(det.last_error.lock().unwrap().as_ref().unwrap().raw_id, "raw-42");
    }
}
