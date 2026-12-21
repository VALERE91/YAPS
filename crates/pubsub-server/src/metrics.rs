//! Broker counters, updated with relaxed atomics on the hot path and logged as per-second
//! rates on a fixed interval.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

use serde::Serialize;
use tracing::{info, warn};

/// Counters shared by every task.
#[derive(Debug, Default)]
pub(crate) struct Metrics {
    /// Topic messages received from clients (datagram entries + stream frames).
    pub(crate) msgs_in: AtomicU64,
    /// Payload bytes received.
    pub(crate) bytes_in: AtomicU64,
    /// Messages queued to subscribers (one per subscriber).
    pub(crate) msgs_out: AtomicU64,
    /// Position updates received.
    pub(crate) positions: AtomicU64,
    /// Messages dropped: busy shard or relevancy inbox, unknown topic, wrong channel, ACL.
    pub(crate) dropped: AtomicU64,
    /// Slow consumers disconnected.
    pub(crate) kicks: AtomicU64,
    /// Connected clients (incremented after the handshake).
    pub(crate) connected: AtomicU64,
}

impl Metrics {
    pub(crate) fn add(counter: &AtomicU64, n: u64) {
        counter.fetch_add(n, Relaxed);
    }
}

/// Logs rates every `interval` until the process ends.
pub(crate) async fn log(metrics: Arc<Metrics>, interval: Duration) {
    let mut tick = tokio::time::interval(interval);
    tick.tick().await;
    let read = |m: &Metrics| {
        [
            m.msgs_in.load(Relaxed),
            m.bytes_in.load(Relaxed),
            m.msgs_out.load(Relaxed),
            m.positions.load(Relaxed),
            m.dropped.load(Relaxed),
        ]
    };
    let mut last = read(&metrics);
    let mut at = Instant::now();
    loop {
        tick.tick().await;
        let now = read(&metrics);
        let ms = u64::try_from(at.elapsed().as_millis())
            .unwrap_or(u64::MAX)
            .max(1);
        at = Instant::now();
        let rate = |i: usize| (now[i] - last[i]) * 1000 / ms;
        info!(
            target: "pubsub_server::metrics",
            connected = metrics.connected.load(Relaxed),
            msgs_in_per_s = rate(0),
            kib_in_per_s = rate(1) / 1024,
            msgs_out_per_s = rate(2),
            positions_per_s = rate(3),
            dropped_per_s = rate(4),
            kicks_total = metrics.kicks.load(Relaxed),
            "metrics"
        );
        last = now;
    }
}

/// One line of the resource log: cumulative process resources and broker counters.
#[derive(Serialize)]
struct LogLine {
    #[serde(flatten)]
    resources: pubsub_resources::Snapshot,
    connected: u64,
    msgs_in: u64,
    bytes_in: u64,
    msgs_out: u64,
    positions: u64,
    dropped: u64,
    kicks: u64,
}

/// Appends a JSON line every `interval` to `path` until the process ends: cumulative CPU
/// (process and per thread), resident memory and counters. Benchmarks cut their window out of
/// it by timestamp, so the broker need not know the scenario.
pub(crate) async fn resource_log(
    metrics: Arc<Metrics>,
    path: std::path::PathBuf,
    interval: Duration,
) {
    use std::io::Write;
    let mut file = match std::fs::File::create(&path) {
        Ok(f) => std::io::LineWriter::new(f),
        Err(e) => return warn!(path = %path.display(), "resource log: {e}"),
    };
    let mut tick = tokio::time::interval(interval);
    loop {
        tick.tick().await;
        let m = &metrics;
        let line = LogLine {
            resources: pubsub_resources::Snapshot::now(),
            connected: m.connected.load(Relaxed),
            msgs_in: m.msgs_in.load(Relaxed),
            bytes_in: m.bytes_in.load(Relaxed),
            msgs_out: m.msgs_out.load(Relaxed),
            positions: m.positions.load(Relaxed),
            dropped: m.dropped.load(Relaxed),
            kicks: m.kicks.load(Relaxed),
        };
        let written = serde_json::to_writer(&mut file, &line)
            .map_err(std::io::Error::from)
            .and_then(|()| file.write_all(b"\n"));
        if let Err(e) = written {
            return warn!(path = %path.display(), "resource log: {e}");
        }
    }
}
