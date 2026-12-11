mod fixture;
mod gateway;
mod speech;
mod worker;

use anyhow::{Result, bail};
use roomkit_providers_redis::{RedisTurnBackend, RedisTurnBackendOptions};
use std::env;
use tokio::signal::unix::{SignalKind, signal};

async fn shutdown() {
    let mut term = signal(SignalKind::terminate()).expect("listen for SIGTERM");
    tokio::select! {
        _ = term.recv() => {},
        _ = tokio::signal::ctrl_c() => {},
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    if env::args().nth(1).as_deref() == Some("fixture") {
        return fixture::run().await;
    }
    let backend = RedisTurnBackend::new(
        Some(&env::var("REDIS_URL")?),
        RedisTurnBackendOptions {
            key_prefix: "roomkit:cncf".into(),
            ..Default::default()
        },
    )?;
    match env::args().nth(1).as_deref() {
        Some("gateway") => gateway::run(backend).await,
        Some("worker") => worker::run(backend).await,
        _ => bail!("use gateway or worker"),
    }
}
