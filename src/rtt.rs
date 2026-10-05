// Adaptive per-host response timeouts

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
}
