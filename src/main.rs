mod fixture;
mod frames;
mod gateway;
mod media;
mod worker;

use anyhow::{Result, bail};
use roomkit_providers_redis::{RedisTurnBackend, RedisTurnBackendOptions};
use std::env;
use tokio::signal::unix::{SignalKind, signal};

/// Every port defaults to the one the manifests expose.
fn address(variable: &str, port: u16) -> std::net::SocketAddr {
    let port = env::var(variable)
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(port);
    ([0, 0, 0, 0], port).into()
}

/// A room in the logs, as the browser shows it: the first eight characters of its id.
fn tag(id: Option<&roomkit::model::RoomId>) -> String {
    let id = id.map_or("?", |id| id.as_str());
    format!("room {}", &id[..id.len().min(8)])
}

/// At most `max` characters of `text`, on one line, for the logs.
fn clip(text: &str, max: usize) -> String {
    let line = text.split_whitespace().collect::<Vec<_>>().join(" ");
    match line.char_indices().nth(max) {
        Some((end, _)) => format!("{}…", &line[..end]),
        None => line,
    }
}

/// Whether a worker is up and takes the agent's turns.
fn takes_turns(worker: &roomkit::turns::ExecutorInfo) -> bool {
    worker.online
        && worker
            .hosts
            .as_ref()
            .is_some_and(|hosts| hosts.contains("assistant"))
}

async fn shutdown() {
    let mut term = signal(SignalKind::terminate()).expect("listen for SIGTERM");
    tokio::select! {
        _ = term.recv() => {},
        _ = tokio::signal::ctrl_c() => {},
    }
}

/// How fast a dead worker is noticed. roomkit takes a worker for lost after
/// 10 s of silence by default; `LOST_AFTER_S` shortens it, with a beat three
/// times as often, so a crash on stage is replayed within seconds. roomkit
/// counts the silence in beats of the side that listens, so a slow gateway
/// never mistakes its own stall for a dead worker.
fn timeouts() -> Result<roomkit::turns::TurnTimeouts> {
    let mut timeouts = roomkit::turns::TurnTimeouts::default();
    if let Ok(seconds) = env::var("LOST_AFTER_S") {
        let lost = std::time::Duration::from_secs_f64(seconds.parse()?);
        timeouts.accept = lost;
        timeouts.heartbeat_timeout = lost;
        timeouts.heartbeat_interval = lost / 3;
    }
    Ok(timeouts)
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
            timeouts: timeouts()?,
            ..Default::default()
        },
    )?;
    match env::args().nth(1).as_deref() {
        Some("gateway") => gateway::run(backend).await,
        Some("worker") => worker::run(backend).await,
        _ => bail!("use gateway or worker"),
    }
}
