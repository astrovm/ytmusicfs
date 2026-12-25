//! Counters for `status.json`, and when the mount was last used.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use crate::util::lock;

const COUNTERS: [&str; 17] = [
    "background_downloads",
    "getattr",
    "open",
    "precache_completed",
    "precache_failed",
    "precache_queued",
    "precache_started",
    "probe_eof_skips",
    "range_416_eof",
    "range_cache_hits",
    "range_cache_writes",
    "read",
    "readahead_hits",
    "readdir",
    "stream_extractions",
    "stream_info_cache_hits",
    "unavailable_cache_hits",
];

/// What a user or player asks of the mount.
#[derive(Clone, Copy, Debug)]
pub enum Operation {
    Getattr,
    Open,
    Read,
    Readdir,
}

impl Operation {
    fn name(self) -> &'static str {
        match self {
            Self::Getattr => "getattr",
            Self::Open => "open",
            Self::Read => "read",
            Self::Readdir => "readdir",
        }
    }
}

struct State {
    counts: BTreeMap<&'static str, u64>,
    spent: BTreeMap<&'static str, Duration>,
    last_used: Instant,
}

pub struct Stats {
    state: Mutex<State>,
}

impl Default for Stats {
    fn default() -> Self {
        Self {
            state: Mutex::new(State {
                counts: COUNTERS.into_iter().map(|name| (name, 0)).collect(),
                spent: BTreeMap::new(),
                last_used: Instant::now(),
            }),
        }
    }
}

impl Stats {
    pub fn count(&self, name: &'static str) {
        *lock(&self.state).counts.entry(name).or_default() += 1;
    }

    /// Records something a user or player did. Background work waits while these keep coming.
    pub fn used(&self, operation: Operation) {
        let mut state = lock(&self.state);
        *state.counts.entry(operation.name()).or_default() += 1;
        state.last_used = Instant::now();
    }

    pub fn spent(&self, operation: Operation, time: Duration) {
        *lock(&self.state).spent.entry(operation.name()).or_default() += time;
    }

    pub fn idle(&self) -> Duration {
        lock(&self.state).last_used.elapsed()
    }

    pub fn get(&self, name: &str) -> u64 {
        lock(&self.state).counts.get(name).copied().unwrap_or(0)
    }

    /// The `stats` and `timings` parts of `status.json`.
    pub fn report(&self) -> (Value, Value) {
        let state = lock(&self.state);
        let mut stats = json!(state.counts);
        let mut timings = json!({});
        for operation in [Operation::Getattr, Operation::Read, Operation::Readdir] {
            let name = operation.name();
            let total = state.spent.get(name).map_or(0.0, milliseconds);
            let count = state.counts.get(name).copied().unwrap_or(0);
            let average = if count == 0 {
                0.0
            } else {
                total / f64::from(u32::try_from(count).unwrap_or(u32::MAX))
            };
            stats[format!("{name}_total_ms")] = json!(total);
            timings[format!("{name}_avg_ms")] = json!((average * 1000.0).round() / 1000.0);
        }
        (stats, timings)
    }
}

fn milliseconds(time: &Duration) -> f64 {
    time.as_secs_f64() * 1000.0
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;

    #[test]
    fn every_counter_starts_at_zero() {
        let (stats, timings) = Stats::default().report();
        assert_eq!(stats.as_object().unwrap().len(), COUNTERS.len() + 3);
        assert!(COUNTERS.iter().all(|name| stats[name] == 0));
        assert_eq!(
            timings,
            json!({"getattr_avg_ms": 0.0, "read_avg_ms": 0.0, "readdir_avg_ms": 0.0})
        );
    }

    #[test]
    fn averages_are_per_operation() {
        let stats = Stats::default();
        for operation in [Operation::Read, Operation::Read, Operation::Getattr] {
            stats.used(operation);
        }
        stats.used(Operation::Open);
        stats.used(Operation::Readdir);
        stats.count("range_416_eof");
        stats.spent(Operation::Read, Duration::from_millis(2));
        stats.spent(Operation::Read, Duration::from_millis(3));
        let (report, timings) = stats.report();
        assert_eq!(report["read"], 2);
        assert_eq!(report["open"], 1);
        assert_eq!(report["readdir"], 1);
        assert_eq!(report["read_total_ms"], 5.0);
        assert_eq!(timings["read_avg_ms"], 2.5);
        assert_eq!(timings["getattr_avg_ms"], 0.0);
        assert_eq!(stats.get("range_416_eof"), 1);
        assert_eq!(stats.get("unknown"), 0);
    }

    #[test]
    fn only_use_resets_the_idle_time() {
        let stats = Stats::default();
        std::thread::sleep(Duration::from_millis(20));
        stats.count("precache_started");
        assert!(stats.idle() >= Duration::from_millis(20));
        let start = Instant::now();
        stats.used(Operation::Read);
        let idle = stats.idle();
        assert!(idle <= start.elapsed());
    }
}
