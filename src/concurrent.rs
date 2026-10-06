// Concurrent single process crawler

use std::collections::{HashMap, HashSet, VecDeque};

use url::Url;

use crate::stats::WebStats;

/// Everything Redis will hold for a job in Step 4, one field per key.
#[derive(Debug)]
struct State {
    /// `job:{id}:seen`
    seen: HashSet<Url>,
    /// `job:{id}:round`
    round: u64,
    /// `job:{id}:frontier{k}`
    frontiers: HashMap<u64, VecDeque<Url>>,
    /// `job:{id}:remaining:{k}, signed like Redis integers (DECR can go below 0)
    remaining: HashMap<u64, i64>,
    /// `job:{id}:status` = done
    done: bool,
    /// the job's stats keys
    stats: WebStats,
}

impl State {
    /// What `submit` will write: seen = {base}, frontier:0 = [base], remaining:0 = 1, round = 0.
    fn new(base: &Url) -> Self {
        Self {
            seen: HashSet::from([base.clone()]),
            round: 0,
            frontiers: HashMap::from([(0, VecDeque::from([base.clone()]))]),
            remaining: HashMap::from([(0, 1)]),
            done: false,
            stats: WebStats::default(),
        }
    }

    /// `Get round` then `LPOP frontier:{round}`. Returns the URL with its round.
    fn pop(&mut self) -> Option<(u64, Url)> {
        let k = self.round;
        let url = self.frontiers.get_mut(&k)?.pop_front()?;
        Some((k, url))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn u(s: &str) -> Url {
        Url::parse(s).unwrap()
    }

    #[test]
    fn new_state_matches_submit() {
        let base = u("https://x.com/");
        let s = State::new(&base);
        assert!(s.seen.contains(&base));
        assert_eq!(s.round, 0);
        assert_eq!(s.frontiers[&0], VecDeque::from([base]));
        assert_eq!(s.remaining[&0], 1);
        assert!(!s.done);
    }

    #[test]
    fn pop_takes_from_current_round() {
        let base = u("https://x.com/");
        let mut s = State::new(&base);
        assert_eq!(s.pop(), Some((0, base)));
        assert_eq!(s.pop(), None); // round 0 is empty now; round 1 doesn't exist yet
    }
}
