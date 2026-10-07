// Concurrent single process crawler

use tracing::info;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};

use anyhow::Result;
use url::Url;

use crate::coordinator::Coordinator;
use crate::crawl::UrlResult;
use crate::stats::WebStats;
use crate::worker::{run_pool, WORKERS};

/// Everything Redis will hold for a job in Step 4, one field per key.
#[derive(Debug)]
pub(crate) struct State {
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
    pub(crate) fn new(base: &Url) -> Self {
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
    pub(crate) fn pop(&mut self) -> Option<(u64, Url)> {
        let k = self.round;
        let url = self.frontiers.get_mut(&k)?.pop_front()?;
        Some((k, url))
    }

    /// Everything that happens when a worker finishes a URL from round `k`.
    /// Invariant 1: the URL's stats and children are written BEFORE the decrement.
    /// Returns true if this was the last URL of round k (DECR returned 0).
    pub(crate) fn complete(&mut self, k: u64, result: UrlResult) -> bool {
        if let Some((ext, words)) = result.file {
            self.stats.record_file(&ext, words); // stats keys (HINCRBY / INCRBY)
        }
        for child in result.discovered {
            if self.seen.insert(child.clone()) {
                // SADD seen -> 1
                self.frontiers.entry(k + 1).or_default().push_back(child); // RPUSH frontier:{k+1}
            }
        }
        let left = self.remaining.entry(k).or_insert(0); // DECR (missing key counts as 0)
        *left -= 1;
        // a safety alarm: checks the condition in debug build
        debug_assert!(*left >= 0, "remaining count went below 0 for round {k}");
        *left == 0
    }

    /// Called only by the worker whose `complete` returned true for round `k`.
    /// Invariant 2: remaining:{k+1} is set BEFORE round moves to k+1.
    /// Returns the size of the new round, or None if the job is done.
    pub(crate) fn advance(&mut self, k: u64) -> Option<usize> {
        let next = k + 1;
        let n = self.frontiers.get(&next).map_or(0, VecDeque::len); // LLEN frontier:{k+1}
        if n == 0 {
            self.done = true; // SET status done
            return None;
        }
        self.remaining.insert(next, n as i64); // SET remaining:{k+1} = n <- FIRST
        self.round = next; // SET round = k+1 <- SECOND
        Some(n)
    }

    /// Has the job finished (status == done)?
    pub(crate) fn is_done(&self) -> bool {
        self.done
    }
}


/// Crawl everything under `base` in this process, with the shared worker loop.
pub async fn crawl_site(base: &Url) -> Result<WebStats> {
    let state = Arc::new(Mutex::new(State::new(base)));
    info!("round 0: 1 URLs");

    let coords = (0..WORKERS)
        .map(|_| Coordinator::Memory { state: Arc::clone(&state), base: base.clone() })
        .collect();
    run_pool(coords).await?;

    let stats = state.lock().expect("state lock poisoned").stats.clone();
    Ok(stats)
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

    #[test]
    fn complete_dedups_children_and_counts_down() {
        let base = u("https://x.com/");
        let (a, b) = (u("https://x.com/a.html"), u("https://x.com/b.html"));
        let mut s = State::new(&base);
        let (k, _) = s.pop().unwrap();

        let result = UrlResult {
            file: Some(("html".to_string(), 40)),
            discovered: vec![a.clone(), b.clone(), a.clone(), base.clone()],
        };
        assert!(s.complete(k, result)); // last (only) URL of round 0

        assert_eq!(s.frontiers[&1], VecDeque::from([a, b])); // a once; base already seen
        assert_eq!(s.stats.num_files, 1);
        assert_eq!(s.stats.total_word_count, 40);
        assert_eq!(s.remaining[&0], 0);
    }

    #[test]
    fn advance_moves_to_next_round_then_finishes() {
        let base = u("https://x.com/");
        let a = u("https://x.com/a.html");
        let mut s = State::new(&base);

        let (k, _) = s.pop().unwrap();
        let found = UrlResult {
            file: Some(("html".into(), 1)),
            discovered: vec![a.clone()],
        };
        assert!(s.complete(k, found));
        assert_eq!(s.advance(k), Some(1)); // round 1 has 1 URL
        assert_eq!(s.round, 1);
        assert_eq!(s.remaining[&1], 1);

        let (k, url) = s.pop().unwrap();
        assert_eq!((k, url), (1, a));
        assert!(s.complete(k, UrlResult::default())); // a.html discovered nothing
        assert_eq!(s.advance(k), None); // round 2 empty → done
        assert!(s.done);
        assert_eq!(s.stats.num_files, 1);
    }

    #[tokio::test]
    #[ignore = "needs network access; slow (crawls the site twice)"]
    async fn concurrent_matches_sequential() {
        let base = u("https://quotes.toscrape.com/");
        let sequential = crate::local::crawl_site(&base).await.unwrap();
        let concurrent = crawl_site(&base).await.unwrap();
        assert_eq!(concurrent, sequential);
    }
}
