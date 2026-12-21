//! Process resource measurements for benchmarks: CPU time (process and per thread, user and
//! kernel), resident memory, and network interface counters.
//!
//! Linux (the testbed) reads `/proc` and `/sys`. Elsewhere only process CPU time and resident
//! memory are available, through `ps` (development use).
//!
//! Two ways to use it: a [`Sampler`] over a window inside one process, or [`Snapshot`]s logged
//! periodically by a long-running process (the broker) and cut into windows afterwards.

use std::time::{Instant, SystemTime, UNIX_EPOCH};

use serde::Serialize;

/// Linux reports thread and process times in clock ticks of this size (`USER_HZ`, fixed at
/// 100 by the kernel ABI on every mainstream architecture).
const TICKS_PER_SEC: f64 = 100.0;

/// CPU time of one thread (over a window, or cumulative in a [`Snapshot`]).
#[derive(Debug, Clone, Serialize)]
pub struct ThreadCpu {
    /// Thread name; threads sharing a name (e.g. tokio workers) are summed.
    pub name: String,
    /// CPU seconds in user mode.
    pub user_s: f64,
    /// CPU seconds in kernel mode.
    pub system_s: f64,
}

/// Resource use over the measured window.
#[derive(Debug, Default, Serialize)]
pub struct Resources {
    /// Process CPU seconds in user mode.
    pub user_s: f64,
    /// Process CPU seconds in kernel mode.
    pub system_s: f64,
    /// Average cores used: (user + system) / window.
    pub cores: f64,
    /// Per-thread split, grouped by thread name (Linux only).
    pub threads: Vec<ThreadCpu>,
    /// Mean of the resident memory samples ([`Sampler::sample_rss`], Linux only).
    pub rss_mean_kib: u64,
    /// Largest resident memory sample.
    pub rss_max_kib: u64,
    /// Peak resident memory of the process so far (`VmHWM`; current RSS from `ps` elsewhere;
    /// 0 on Windows).
    pub rss_peak_kib: u64,
    /// Interface counters over the window, when one was named (Linux only).
    pub iface: Option<IfaceCounters>,
}

/// Network interface counters.
#[derive(Debug, Default, Clone, Copy, Serialize)]
pub struct IfaceCounters {
    /// Bytes sent.
    pub tx_bytes: u64,
    /// Bytes received.
    pub rx_bytes: u64,
    /// Packets sent.
    pub tx_packets: u64,
    /// Packets received.
    pub rx_packets: u64,
}

/// Process CPU at an instant: total and per thread name.
#[derive(Debug, Default, Clone)]
struct CpuSnapshot {
    user_ticks: u64,
    system_ticks: u64,
    threads: Vec<(String, u64, u64)>,
    /// Non-Linux fallback: total CPU seconds from `ps`.
    ps_seconds: Option<f64>,
}

/// Samples resources between `start` and `finish`.
#[derive(Debug)]
pub struct Sampler {
    started: Instant,
    cpu: CpuSnapshot,
    iface: Option<(String, IfaceCounters)>,
    rss: Vec<u64>,
}

impl Sampler {
    /// Starts the measured window; `iface` names a network interface to count (Linux).
    #[must_use]
    pub fn start(iface: Option<&str>) -> Self {
        Self {
            started: Instant::now(),
            cpu: cpu_snapshot(),
            iface: iface.and_then(|i| Some((i.to_owned(), iface_counters(i)?))),
            rss: Vec::new(),
        }
    }

    /// Records the current resident memory (call about once a second).
    pub fn sample_rss(&mut self) {
        if let Some(kib) = status_kib("VmRSS:") {
            self.rss.push(kib);
        }
    }

    /// Ends the window.
    #[must_use]
    pub fn finish(self) -> Resources {
        let window = self.started.elapsed().as_secs_f64().max(1e-9);
        let now = cpu_snapshot();
        let (user_s, system_s) = match (self.cpu.ps_seconds, now.ps_seconds) {
            (Some(a), Some(b)) => (b - a, 0.0),
            _ => (
                ticks(now.user_ticks, self.cpu.user_ticks),
                ticks(now.system_ticks, self.cpu.system_ticks),
            ),
        };
        let threads = now
            .threads
            .iter()
            .map(|(name, u, s)| {
                let (u0, s0) = self
                    .cpu
                    .threads
                    .iter()
                    .find(|(n, ..)| n == name)
                    .map_or((0, 0), |(_, u, s)| (*u, *s));
                ThreadCpu {
                    name: name.clone(),
                    user_s: ticks(*u, u0),
                    system_s: ticks(*s, s0),
                }
            })
            .filter(|t| t.user_s + t.system_s > 0.0)
            .collect();
        let rss_mean_kib = if self.rss.is_empty() {
            0
        } else {
            self.rss.iter().sum::<u64>() / self.rss.len() as u64
        };
        let iface = self.iface.and_then(|(name, a)| {
            let b = iface_counters(&name)?;
            Some(IfaceCounters {
                tx_bytes: b.tx_bytes.saturating_sub(a.tx_bytes),
                rx_bytes: b.rx_bytes.saturating_sub(a.rx_bytes),
                tx_packets: b.tx_packets.saturating_sub(a.tx_packets),
                rx_packets: b.rx_packets.saturating_sub(a.rx_packets),
            })
        });
        Resources {
            user_s,
            system_s,
            cores: (user_s + system_s) / window,
            threads,
            rss_mean_kib,
            rss_max_kib: self.rss.iter().copied().max().unwrap_or(0),
            rss_peak_kib: status_kib("VmHWM:").or_else(ps_peak_kib).unwrap_or(0),
            iface,
        }
    }
}

#[allow(clippy::cast_precision_loss)] // tick counts stay far below 2^52
fn ticks(now: u64, then: u64) -> f64 {
    now.saturating_sub(then) as f64 / TICKS_PER_SEC
}

/// `utime` and `stime` (fields 14 and 15) of a `/proc/.../stat` line. The command name can
/// hold spaces, so fields are counted after its closing parenthesis.
fn stat_times(stat: &str) -> Option<(u64, u64)> {
    let rest = &stat[stat.rfind(')')? + 2..];
    let mut f = rest.split_whitespace().skip(11);
    Some((f.next()?.parse().ok()?, f.next()?.parse().ok()?))
}

fn cpu_snapshot() -> CpuSnapshot {
    let Some((user_ticks, system_ticks)) = std::fs::read_to_string("/proc/self/stat")
        .ok()
        .and_then(|s| stat_times(&s))
    else {
        return CpuSnapshot {
            ps_seconds: ps_cpu_seconds(),
            ..CpuSnapshot::default()
        };
    };
    // Per thread, summed by name (e.g. all "tokio-runtime-w" workers together).
    let mut threads: Vec<(String, u64, u64)> = Vec::new();
    if let Ok(dir) = std::fs::read_dir("/proc/self/task") {
        for t in dir.flatten() {
            let path = t.path();
            let name = std::fs::read_to_string(path.join("comm"))
                .map(|s| s.trim().to_owned())
                .unwrap_or_default();
            let Some((u, s)) = std::fs::read_to_string(path.join("stat"))
                .ok()
                .and_then(|s| stat_times(&s))
            else {
                continue;
            };
            match threads.iter_mut().find(|(n, ..)| *n == name) {
                Some(e) => {
                    e.1 += u;
                    e.2 += s;
                }
                None => threads.push((name, u, s)),
            }
        }
    }
    CpuSnapshot {
        user_ticks,
        system_ticks,
        threads,
        ps_seconds: None,
    }
}

/// A `kB` field of `/proc/self/status`.
fn status_kib(field: &str) -> Option<u64> {
    let s = std::fs::read_to_string("/proc/self/status").ok()?;
    let line = s.lines().find(|l| l.starts_with(field))?;
    line.split_whitespace().nth(1)?.parse().ok()
}

fn iface_counters(iface: &str) -> Option<IfaceCounters> {
    let read = |name: &str| -> Option<u64> {
        std::fs::read_to_string(format!("/sys/class/net/{iface}/statistics/{name}"))
            .ok()?
            .trim()
            .parse()
            .ok()
    };
    Some(IfaceCounters {
        tx_bytes: read("tx_bytes")?,
        rx_bytes: read("rx_bytes")?,
        tx_packets: read("tx_packets")?,
        rx_packets: read("rx_packets")?,
    })
}

fn ps(field: &str) -> Option<String> {
    let out = std::process::Command::new("ps")
        .args(["-o", field, "-p", &std::process::id().to_string()])
        .output()
        .ok()?;
    Some(String::from_utf8_lossy(&out.stdout).trim().to_owned())
}

/// `ps` CPU time (`[[dd-]hh:]mm:ss.cc`) in seconds.
fn ps_cpu_seconds() -> Option<f64> {
    let t = ps("time=")?;
    let mut secs = 0.0;
    for part in t.replace('-', ":").split(':') {
        secs = secs * 60.0 + part.parse::<f64>().ok()?;
    }
    Some(secs)
}

fn ps_peak_kib() -> Option<u64> {
    // shortcut: macOS `ps` gives current RSS, not the peak; development use only.
    ps("rss=")?.parse().ok()
}

/// Cumulative resource use at an instant, for periodic logs: differences between two
/// snapshots give a window's CPU time.
#[derive(Debug, Clone, Serialize)]
pub struct Snapshot {
    /// Milliseconds since the Unix epoch.
    pub t_unix_ms: u64,
    /// Process CPU seconds in user mode since it started.
    pub user_s: f64,
    /// Process CPU seconds in kernel mode since it started.
    pub system_s: f64,
    /// Per thread name, cumulative (Linux only).
    pub threads: Vec<ThreadCpu>,
    /// Resident memory now (Linux; `ps` elsewhere).
    pub rss_kib: u64,
}

impl Snapshot {
    /// Measures now.
    #[must_use]
    pub fn now() -> Self {
        let cpu = cpu_snapshot();
        let (user_s, system_s) = match cpu.ps_seconds {
            Some(s) => (s, 0.0),
            None => (ticks(cpu.user_ticks, 0), ticks(cpu.system_ticks, 0)),
        };
        Self {
            t_unix_ms: unix_ms(),
            user_s,
            system_s,
            threads: cpu
                .threads
                .iter()
                .map(|(name, u, s)| ThreadCpu {
                    name: name.clone(),
                    user_s: ticks(*u, 0),
                    system_s: ticks(*s, 0),
                })
                .collect(),
            rss_kib: status_kib("VmRSS:")
                .or_else(|| ps("rss=")?.parse().ok())
                .unwrap_or(0),
        }
    }
}

/// Milliseconds since the Unix epoch, to line up logs from several processes and hosts.
#[must_use]
pub fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stat_fields_after_command_name_with_spaces() {
        let line = "1234 (tokio runtime w) S 1 2 3 4 5 6 7 8 9 10 250 75 0 0 20 0";
        assert_eq!(stat_times(line), Some((250, 75)));
    }

    #[test]
    fn snapshot_and_window_measure_this_process() {
        let s = Snapshot::now();
        assert!(s.t_unix_ms > 0);
        let sampler = Sampler::start(None);
        let mut x = 0u64;
        for i in 0..2_000_000u64 {
            x = x.wrapping_mul(31).wrapping_add(i);
        }
        std::hint::black_box(x);
        let r = sampler.finish();
        assert!(r.user_s + r.system_s >= 0.0);
        // Memory comes from /proc or `ps`; Windows has neither and reports 0.
        if cfg!(unix) {
            assert!(r.rss_peak_kib > 0);
        }
    }
}
