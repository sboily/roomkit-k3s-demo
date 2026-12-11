mod fixture;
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
