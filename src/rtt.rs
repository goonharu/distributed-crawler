// Adaptive per-host response timeouts
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

/// Guradrail: never wait less than this for headers...
const MIN_TIMEOUT: Duration = Duration::from_secs(2);
/// ...and never more than this (also used for hosts we haven't measured yet).
const MAX_TIMEOUT: Duration = Duration::from_secs(30);

// Running estimate of one host's time-to-headers, in seconds.
#[derive(Debug, Clone, Copy)]
struct Estimate {
    /// Smoothed time-to-headers: "the usual".
    srtt: f64,
    /// Smoothed deviation: "how much it varies".
    rttvar: f64,
}

impl Estimate {
    /// The first measurement for a host (RFC 6298: SRTT = R, RTTVAR = R / 2).
    fn first(sample: f64) -> Self {
        Self {
            srtt: sample,
            rttvar: sample / 2.0,
        }
    }

    /// Fold in a new measurement (RFC 6298, alpha = 1 / 8, beta = 1 / 4).
    fn update(&mut self, sample: f64) {
        self.rttvar = 0.75 * self.rttvar + 0.25 * (self.srtt - sample).abs();
        self.srtt = 0.875 * self.srtt + 0.125 * sample;
    }

    /// SRTT + 4 * RTTVAR, clamped to [MIN_TIMEOUT, MAX_TIMEOUT].
    fn timeout(&self) -> Duration {
        let secs = self.srtt + 4.0 * self.rttvar;
        Duration::from_secs_f64(secs.clamp(MIN_TIMEOUT.as_secs_f64(), MAX_TIMEOUT.as_secs_f64()))
    }
}

/// Per-host estimates, shared by every worker in this node.
#[derive(Debug, Default)]
pub struct RttTable {
    // why normal mutex and not tokio mutex?
    // docs say never hold the lock across an await
    // we don't do that, so normal mutex is fine and faster
    // tokio mutex is for when u must wait while holding the lock across an await
    hosts: Mutex<HashMap<String, Estimate>>,
}

impl RttTable {
    /// Header timeout for this host on this attempt ( 0 = first try).
    /// Guardrail : doubles on each retry, never above MAX_TIMEOUT.
    pub fn timeout_for(&self, host: &str, attempt: u32) -> Duration {
        let base = self
            .hosts
            .lock()
            .expect("RTT table lock poisoned")
            .get(host)
            .map_or(MAX_TIMEOUT, Estimate::timeout);
        (base * 2u32.pow(attempt)).min(MAX_TIMEOUT)
    }

    /// Record how long this host took to send response headers.
    pub fn record(&self, host: &str, elapsed: Duration) {
        let sample = elapsed.as_secs_f64();
        self.hosts
            .lock()
            .expect("RTT table lock poisoned")
            .entry(host.to_owned())
            .and_modify(|e| e.update(sample))
            .or_insert_with(|| Estimate::first(sample));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn close(a: f64, b: f64) -> bool {
        (a - b).abs() < 1e-9
    }

    #[test]
    fn first_sample_and_update() {
        let mut e = Estimate::first(1.0);
        assert!(close(e.srtt, 1.0) && close(e.rttvar, 0.5));

        e.update(1.0); // exactly as expected → variation shrinks, average stays
        assert!(close(e.srtt, 1.0) && close(e.rttvar, 0.375));

        e.update(3.0); // a slow reply → both move, but only part of the way
        assert!(close(e.rttvar, 0.75 * 0.375 + 0.25 * 2.0));
        assert!(close(e.srtt, 0.875 * 1.0 + 0.125 * 3.0));
    }

    #[test]
    fn timeout_is_clamped_and_adapts() {
        // fast server: 0.2 + 4×0.1 = 0.6 s → raised to the 2 s floor
        assert_eq!(Estimate::first(0.2).timeout(), MIN_TIMEOUT);
        // very slow first reply: 10 + 4×5 = 30 s → at the ceiling
        assert_eq!(Estimate::first(10.0).timeout(), MAX_TIMEOUT);
        // consistently 10 s → variation shrinks toward 0 → timeout settles near 10 s
        let mut e = Estimate::first(10.0);
        for _ in 0..50 {
            e.update(10.0);
        }
        let t = e.timeout().as_secs_f64();
        assert!(t > 10.0 && t < 10.01, "got {t}");
    }

    #[test]
    fn table_is_per_host_and_doubles_on_retry() {
        let table = RttTable::default();
        // unmeasured host → ceiling on every attempt
        assert_eq!(table.timeout_for("slow.example", 0), MAX_TIMEOUT);

        // a fast host: 0.5 s → estimate 1.5 s → floor 2 s, then 4 s, then 8 s
        table.record("fast.example", Duration::from_millis(500));
        assert_eq!(table.timeout_for("fast.example", 0), Duration::from_secs(2));
        assert_eq!(table.timeout_for("fast.example", 1), Duration::from_secs(4));
        assert_eq!(table.timeout_for("fast.example", 2), Duration::from_secs(8));

        // other hosts are unaffected
        assert_eq!(table.timeout_for("slow.example", 0), MAX_TIMEOUT);
    }
}
