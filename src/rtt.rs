// Adaptive per-host response timeouts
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
}
