pub mod adapter;
pub mod connectors;
pub mod gates;
pub mod graphql;
pub mod ml_advisory;
pub mod ml_state_contract;
pub mod correlation;
pub mod http;
pub mod model;
pub mod graph_diagnosis;
pub mod queue;
pub mod schema;
pub mod semantic_log;
pub mod telemetry;

use std::{future::Future, sync::Arc, time::Duration};

use sqlx::PgPool;
use telemetry::TelemetryHub;
use tracing::{error, info, warn};

async fn supervise<F, Fut>(
    gate: &'static str,
    pool: PgPool,
    telemetry: Arc<TelemetryHub>,
    worker: F,
) where
    F: Fn(PgPool, Arc<TelemetryHub>) -> Fut + Copy + Send + Sync + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    loop {
        let handle = tokio::spawn(worker(pool.clone(), telemetry.clone()));
        match handle.await {
            Ok(()) => warn!(gate, "gate worker exited unexpectedly; restarting"),
            Err(join_error) => error!(gate, error=%join_error, "gate worker failed; restarting"),
        }
        telemetry.record_restart(gate);
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

pub async fn start_workers(
    pool: PgPool,
    telemetry: Arc<TelemetryHub>,
    connectors: Arc<connectors::ConnectorHub>,
) {
    tokio::spawn(telemetry::run_sampler(pool.clone(), telemetry.clone()));
    tokio::spawn(connectors::run_pollers(pool.clone(), telemetry.clone(), connectors));
    tokio::spawn(supervise("normalize", pool.clone(), telemetry.clone(), gates::run_normalize));
    tokio::spawn(supervise("quality", pool.clone(), telemetry.clone(), gates::run_quality));
    tokio::spawn(supervise("correlate", pool.clone(), telemetry.clone(), gates::run_correlation));
    tokio::spawn(supervise("detect", pool.clone(), telemetry.clone(), gates::run_detection));
    tokio::spawn(supervise("reason", pool.clone(), telemetry.clone(), gates::run_reasoning));
    // Gate 5.1 is an independent, disabled-by-default advisory shadow worker.
    tokio::spawn(ml_advisory::run_shadow_worker(pool));
    info!("lite streaming gates started under per-gate supervision");
}
