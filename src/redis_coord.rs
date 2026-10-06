// Redis-backed coordination: The same operations as `concurrent::State`,
// each a Redis command (or short sequence). Commands from different nodes may
// interleave between any two of ours - that is the invariants protect against


use anyhow::{bail, Context, Result};
use redis::aio::MultiplexedConnection;
use redis::AsyncCommands;
use std::time::{SystemTime, UNIX_EPOCH};
use url::Url;
use std::collections::HashMap;
use std::fmt;

use crate::stats::WebStats;
use crate::crawl::UrlResult;

/// Where Redis is by default (the docker-compose setup on this machine).
pub const DEFAULT_REDIS_URL: &str = "redis://127.0.0.1:6379";
/// Give up after this many ID collisions in a row (practically impossible).
const MAX_ID_ATTEMPTS: usize = 100;

/// Open one connection per process; clone it (cheaply) for every worker task.
pub async fn connect(redis_url: &str) -> Result<MultiplexedConnection> {
    let client = redis::Client::open(redis_url)
        .with_context(|| format!("invalid Redis URL: {redis_url}"))?;
    client
        .get_multiplexed_async_connection()
        .await
        .with_context(|| format!("connecting to Redis at {redis_url}"))
}

/// A random 4-hex-character job iD, like "7f3a"
fn random_id() -> String {
    format!("{:04x}", rand::random::<u16>())
}

/// Claim a fresh job ID by creating its `url` key, but only if that key doesn't exist.
/// `SET ... NX` is atomic, so two submitters can never claim the same ID.
async fn claim_new_id(con: &mut MultiplexedConnection, url: &str) -> Result<String> {
    for _ in 0..MAX_ID_ATTEMPTS {
        let id = random_id();
        let claimed: bool = con.set_nx(keys::url(&id), url).await?;
        if claimed {
            return Ok(id);
        }
        // collision: someone else already owns this ID, so draw another
    }
    bail!("no free job ID after {MAX_ID_ATTEMPTS} attempts")
}

/// Write a new job's starting state (the same as in `concurrent::State::new`) as ONE
/// transaction, so no node can ever see a half-created job.
async fn init_job(con: &mut MultiplexedConnection, id: &str, url: &str) -> Result<()> {
    let submitted_ms = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as u64;
    let _: () = redis::pipe()
        .atomic()
        .sadd(keys::seen(id), url).ignore()
        .rpush(keys::frontier(id, 0), url).ignore()
        .set(keys::remaining(id, 0), 1).ignore()
        .set(keys::round(id), 0).ignore()
        .set(keys::status(id), "running").ignore()
        .zadd(keys::ACTIVE, id, submitted_ms).ignore() // visible to nodes: last
        .query_async(con)
        .await?;
    Ok(())
}

/// What `submit` did with a URL.
#[derive(Debug, PartialEq)]
pub enum Submitted {
    /// A new job was created with this ID.
    New(String),
    /// This URL was already submitted; here is the existing job's ID.
    Existing(String),
}

/// Submit a base URL as a crawl job. Safe if several submitters race.
pub async fn submit(con: &mut MultiplexedConnection, base: &Url) -> Result<Submitted> {
    let url = base.as_str();

    // Fast path: already submitted? (Only an optimization)
    let existing: Option<String> = con.hget(keys::BY_URL, url).await?;
    if let Some(id) = existing {
        return Ok(Submitted::Existing(id));
    }

    let id = claim_new_id(con, url).await?;

    // Claim the URL. If another submitter won the race, give our ID back.
    let won: bool = con.hset_nx(keys::BY_URL, url, &id).await?;
    if !won {
        let _: () = con.del(keys::url(&id)).await?; // give up our ID
        let theirs: String = con.hget(keys::BY_URL, url).await?;
        return Ok(Submitted::Existing(theirs));
    }

    init_job(con, &id, url).await?;
    Ok(Submitted::New(id))
}

/// visit every job once, starting at `start` and wrapping around.
/// eg. jobs [a, b, c], start 1 -> b, c, a.
fn rotated(jobs: &[String], start: usize) -> impl Iterator<Item = &String> {
    let n = jobs.len().max(1);
    jobs.iter().cycle().skip(start % n).take(jobs.len())
}

/// `GET round` then `LPOP fronter:{round}` for one job.
/// Safe even if the round advances in between: an old round's list is always empty.
async fn pop_from_job(con: &mut MultiplexedConnection, job: &str) -> Result<Option<(u64, Url)>> {
    let round: Option<u64> = con.get(keys::round(job)).await?;
    let Some(k) = round else {
        return Ok(None); // job keys not there, maybe it was deleted, nothing to do
    };
    let popped: Option<String> = con.lpop(keys::frontier(job, k), None).await?;
    let Some(raw) = popped else {
        return Ok(None); // round k fully handed out (or stale k): try again later
    };
    let url = Url::parse(&raw).with_context(|| format!("bad URL in job {job} frontier: {raw}"))?;
    Ok(Some((k, url)))
}

/// Take the next URL from any active job, scanning jobs round-robin from `start`
/// Returns the job ID, the URL's round, and the URL.
pub async fn pop(con: &mut MultiplexedConnection, start: usize) -> Result<Option<(String, u64, Url)>> {
    let jobs: Vec<String> = con.zrange(keys::ACTIVE, 0, -1).await?;
    for job in rotated(&jobs, start) {
        if let Some((k, url)) = pop_from_job(con, job).await? {
            return Ok(Some((job.clone(), k, url)));
        }
    }
    Ok(None)
}

/// A job's base URL (its scope). Every job has one from the moment its ID is claimed.
pub async fn job_base(con: &mut MultiplexedConnection, job: &str) -> Result<Url> {
    let raw: Option<String> = con.get(keys::url(job)).await?;
    let raw = raw.with_context(|| format!("job {job} has no base URL"))?;
    Url::parse(&raw).with_context(|| format!("job {job} has a bad base URL: {raw}"))
}

/// Pipeline 1 of `complete`: write this URL's stats and try to claim every child.
/// One round trip. Returns the children WE claimed (their SADD returned 1), in order.
async fn record_and_claim(con: &mut MultiplexedConnection, job: &str, file: Option<(String, u64)>, children: Vec<Url>,) -> Result<Vec<Url>> {
    if file.is_none() && children.is_empty() {
        return Ok(Vec::new()); // broken link: nothing to write
    }

    let mut pipe = redis::pipe();
    if let Some((ext, words)) = &file {
        pipe.incr(keys::files(job), 1).ignore();
        pipe.incr(keys::words(job), *words).ignore();
        pipe.hincr(keys::exts(job), ext, 1).ignore();
    }
    for child in &children {
        pipe.sadd(keys::seen(job), child.as_str()); // reply kept: 1 = new, 0 = already seen
    }

    let claimed: Vec<bool> = pipe.query_async(con).await?;
    Ok(children
        .into_iter()
        .zip(claimed)
        .filter_map(|(child, is_new)| is_new.then_some(child))
        .collect())
}

/// Pipeline 2 of `complete`: queue our claimed children for round k+1, THEN decrement
/// round k's counter (invariant 1). Returns true if this was round k's last URL.
async fn push_and_decrement(con: &mut MultiplexedConnection, job: &str, k: u64, claimed: &[Url],) -> Result<bool> {
    let mut pipe = redis::pipe();
    if !claimed.is_empty() {
        let urls: Vec<&str> = claimed.iter().map(Url::as_str).collect();
        pipe.rpush(keys::frontier(job, k + 1), urls).ignore();
    }
    pipe.incr(keys::crawled(job), 1).ignore(); // one more URL finished (written before DECR)
    pipe.decr(keys::remaining(job, k), 1);

    let (left,): (i64,) = pipe.query_async(con).await?;
     debug_assert!(left >= 0, "job {job}: remaining:{k} went negative (Bug 2)");
    Ok(left == 0)
}

/// Finish one URL from round `k` of `job`
/// stats + child claims, then child pushes, then the decrement. Two round trips.
/// Return true if this was the last URL of round k, so the caller must `advance`.
pub async fn complete(con: &mut MultiplexedConnection, job: &str, k: u64, result: UrlResult,) -> Result<bool> {
    let claimed = record_and_claim(con, job, result.file, result.discovered).await?;
    push_and_decrement(con, job, k, &claimed).await
}

/// Called only by the worker whose `complete` returned true for round `k` of `job`.
/// Opens round k+1 (counter BEFORE round, invariant 2), or marks the job done.
/// Returns the size of the new round, or None if the job is done.
pub async fn advance(con: &mut MultiplexedConnection, job: &str, k: u64) -> Result<Option<u64>> {
    let next = k + 1;
    let n: u64 = con.llen(keys::frontier(job, next)).await?;

    if n == 0 {
        let _: () = redis::pipe()
            .atomic()
            .set(keys::status(job), "done").ignore()
            .zrem(keys::ACTIVE, job).ignore()
            .query_async(con)
            .await?;
        return Ok(None);
    }

    let _:() = redis::pipe()
        .atomic()
        .set(keys::remaining(job, next), n).ignore() // FIRST
        .set(keys::round(job), next).ignore() // SECOND
        .query_async(con)
        .await?;
    Ok(Some(n))
}

/// What `crawl stats` can say about a job.
#[derive(Debug, PartialEq)]
pub enum JobStats {
    NoSuchJob,
    NotDone,
    Done(WebStats),
}

/// The job's final Webstats, only once it's done (the spec: no partial numbers).
pub async fn read_stats(con: &mut MultiplexedConnection, job: &str) -> Result<JobStats> {
    let (url, status): (Option<String>, Option<String>) = redis::pipe()
        .get(keys::url(job))
        .get(keys::status(job))
        .query_async(con)
        .await?;
    if url.is_none() {
        return Ok(JobStats::NoSuchJob);
    }
    if status.as_deref() != Some("done") {
        return Ok(JobStats::NotDone);
    }

    let (files, words, exts): (Option<usize>, Option<u64>, HashMap<String, usize>) = redis::pipe()
        .get(keys::files(job))
        .get(keys::words(job))
        .hgetall(keys::exts(job))
        .query_async(con)
        .await?;
    let num_exts = exts.len();
    Ok(JobStats::Done(WebStats {
        num_files: files.unwrap_or(0),
        num_exts,
        ext_counts: exts,
        total_word_count: words.unwrap_or(0),
    }))
}

/// A progress snapshot of one job (Decision 21).
#[derive(Debug, PartialEq)]
pub struct JobStatus {
    pub round: u64,
    pub crawled: u64,
    pub frontier: u64,
    pub in_flight: u64,
    pub files: u64,
    pub done: bool,
}

impl fmt::Display for JobStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "crawled {:<6} frontier {:<6} in flight {:<3} round {:<3} files {:<6} {}",
            self.crawled,
            self.frontier,
            self.in_flight,
            self.round,
            self.files,
            if self.done { "done" } else { "running" }
        )
    }
}

/// Snapshot of a job's progress, or None if there is no such job.
pub async fn read_status(con: &mut MultiplexedConnection, job: &str) -> Result<Option<JobStatus>> {
    let (url, status, round): (Option<String>, Option<String>, Option<u64>) = redis::pipe()
        .get(keys::url(job))
        .get(keys::status(job))
        .get(keys::round(job))
        .query_async(con)
        .await?;
    if url.is_none() {
        return Ok(None);
    }
    let k = round.unwrap_or(0);

    let (current, next, remaining, crawled, files): (u64, u64, Option<i64>, Option<u64>, Option<u64>) =
        redis::pipe()
            .atomic()
            .llen(keys::frontier(job, k))
            .llen(keys::frontier(job, k + 1))
            .get(keys::remaining(job, k))
            .get(keys::crawled(job))
            .get(keys::files(job))
            .query_async(con)
            .await?;
    let remaining = remaining.unwrap_or(0).max(0) as u64;

    Ok(Some(JobStatus {
        round: k,
        crawled: crawled.unwrap_or(0),
        frontier: current + next,
        in_flight: remaining.saturating_sub(current),
        files: files.unwrap_or(0),
        done: status.as_deref() == Some("done"),
    }))
}

/// Every key name in one place. Invariant 3: all job keys are namespaced by job ID.
mod keys {
    pub const ACTIVE: &str = "jobs:active";
    pub const BY_URL: &str = "jobs:by_url";

    pub fn url(job: &str) -> String {
        format!("job:{job}:url")
    }

    pub fn status(job: &str) -> String {
        format!("job:{job}:status")
    }

    pub fn round(job: &str) -> String {
        format!("job:{job}:round")
    }

    pub fn seen(job: &str) -> String {
        format!("job:{job}:seen")
    }

    pub fn frontier(job: &str, k: u64) -> String {
        format!("job:{job}:frontier:{k}")
    }

    pub fn remaining(job: &str, k: u64) -> String {
        format!("job:{job}:remaining:{k}")
    }

    pub fn files(job: &str) -> String {
        format!("job:{job}:files")
    }

    pub fn words(job: &str) -> String {
        format!("job:{job}:words")
    }

    pub fn exts(job: &str) -> String {
        format!("job:{job}:exts")
    }

    pub fn crawled(job: &str) -> String {
        format!("job:{job}:crawled")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_names_are_namespaced_by_job() {
        assert_eq!(keys::seen("7"), "job:7:seen");
        assert_eq!(keys::frontier("7", 3), "job:7:frontier:3");
        assert_eq!(keys::remaining("12", 0), "job:12:remaining:0");
        assert_eq!(keys::ACTIVE, "jobs:active");
    }

    #[tokio::test]
    #[ignore = "needs Redis: docker compose up -d"]
    async fn connects_and_pings() {
        let mut con = connect(DEFAULT_REDIS_URL).await.unwrap();
        let pong: String = redis::cmd("PING").query_async(&mut con).await.unwrap();
        assert_eq!(pong, "PONG");
    }

    #[test]
    fn random_ids_are_four_hex_chars() {
        for _ in 0..100 {
            let id = random_id();
            assert_eq!(id.len(), 4, "{id}");
            assert!(id.chars().all(|c| c.is_ascii_hexdigit()), "{id}");
        }
    }

    #[tokio::test]
    #[ignore = "needs Redis: docker compose up -d"]
    async fn claimed_ids_are_unique_and_owned() {
        let mut con = connect(DEFAULT_REDIS_URL).await.unwrap();
        let a = claim_new_id(&mut con, "https://test.invalid/a/").await.unwrap();
        let b = claim_new_id(&mut con, "https://test.invalid/b/").await.unwrap();
        assert_ne!(a, b);
        let owner: String = con.get(keys::url(&a)).await.unwrap();
        assert_eq!(owner, "https://test.invalid/a/");
    }

    #[tokio::test]
    #[ignore = "needs Redis: docker compose up -d"]
    async fn init_job_writes_starting_state() {
        let mut con = connect(DEFAULT_REDIS_URL).await.unwrap();
        let url = "https://test.invalid/init/";
        let id = claim_new_id(&mut con, url).await.unwrap();
        init_job(&mut con, &id, url).await.unwrap();

        let round: u64 = con.get(keys::round(&id)).await.unwrap();
        let remaining: i64 = con.get(keys::remaining(&id, 0)).await.unwrap();
        let frontier: Vec<String> = con.lrange(keys::frontier(&id, 0), 0, -1).await.unwrap();
        let in_seen: bool = con.sismember(keys::seen(&id), url).await.unwrap();
        let active: Option<f64> = con.zscore(keys::ACTIVE, &id).await.unwrap();

        assert_eq!((round, remaining), (0, 1));
        assert_eq!(frontier, vec![url]);
        assert!(in_seen);
        assert!(active.is_some());
    }

    #[tokio::test]
    #[ignore = "needs Redis: docker compose up -d"]
    async fn resubmitting_returns_the_same_job() {
        let mut con = connect(DEFAULT_REDIS_URL).await.unwrap();
        let base = Url::parse(&format!("https://test.invalid/{}/", random_id())).unwrap();

        let Submitted::New(id) = submit(&mut con, &base).await.unwrap() else {
            panic!("first submit should create a job");
        };
        assert_eq!(submit(&mut con, &base).await.unwrap(), Submitted::Existing(id));
    }

    #[test]
    fn rotation_visits_every_job_once() {
        let jobs: Vec<String> = ["a", "b", "c"].map(String::from).to_vec();
        let order = |start| rotated(&jobs, start).cloned().collect::<Vec<_>>();
        assert_eq!(order(0), ["a", "b", "c"]);
        assert_eq!(order(1), ["b", "c", "a"]);
        assert_eq!(order(5), ["c", "a", "b"]); // 5 % 3 = 2
        assert_eq!(rotated(&[], 7).count(), 0);
    }

    #[tokio::test]
    #[ignore = "needs Redis: docker compose up -d"]
    async fn pop_from_job_takes_the_base_then_nothing() {
        let mut con = connect(DEFAULT_REDIS_URL).await.unwrap();
        let base = Url::parse(&format!("https://test.invalid/{}/", random_id())).unwrap();
        let Submitted::New(id) = submit(&mut con, &base).await.unwrap() else { panic!() };

        assert_eq!(pop_from_job(&mut con, &id).await.unwrap(), Some((0, base)));
        assert_eq!(pop_from_job(&mut con, &id).await.unwrap(), None);
    }

    /// Submit a fresh job on a unique fake URL and pop its base (round 0).
    async fn fresh_job_with_base_popped(con: &mut MultiplexedConnection) -> (String, Url) {
        let base = Url::parse(&format!("https://test.invalid/{}/", random_id())).unwrap();
        let Submitted::New(id) = submit(con, &base).await.unwrap() else { panic!() };
        assert_eq!(pop_from_job(con, &id).await.unwrap(), Some((0, base.clone())));
        (id, base)
    }

    #[tokio::test]
    #[ignore = "needs Redis: docker compose up -d"]
    async fn complete_records_stats_claims_children_and_counts_down() {
        let mut con = connect(DEFAULT_REDIS_URL).await.unwrap();
        let (id, base) = fresh_job_with_base_popped(&mut con).await;
        let a = base.join("a.html").unwrap();
        let b = base.join("b.html").unwrap();

        let result = UrlResult {
            file: Some(("html".into(), 40)),
            discovered: vec![a.clone(), b.clone(), a.clone(), base.clone()],
        };
        assert!(complete(&mut con, &id, 0, result).await.unwrap()); // last URL of round 0

        let frontier: Vec<String> = con.lrange(keys::frontier(&id, 1), 0, -1).await.unwrap();
        assert_eq!(frontier, vec![a.to_string(), b.to_string()]); // a once; base already seen
        let files: u64 = con.get(keys::files(&id)).await.unwrap();
        let words: u64 = con.get(keys::words(&id)).await.unwrap();
        let html: u64 = con.hget(keys::exts(&id), "html").await.unwrap();
        assert_eq!((files, words, html), (1, 40, 1));
        let left: i64 = con.get(keys::remaining(&id, 0)).await.unwrap();
        assert_eq!(left, 0);

        let crawled: u64 = con.get(keys::crawled(&id)).await.unwrap();
        assert_eq!(crawled, 1);
    }

    #[tokio::test]
    #[ignore = "needs Redis: docker compose up -d"]
    async fn complete_on_broken_link_only_counts_down() {
        let mut con = connect(DEFAULT_REDIS_URL).await.unwrap();
        let (id, _) = fresh_job_with_base_popped(&mut con).await;

        assert!(complete(&mut con, &id, 0, UrlResult::default()).await.unwrap());

        let files: Option<u64> = con.get(keys::files(&id)).await.unwrap();
        let next_round: u64 = con.llen(keys::frontier(&id, 1)).await.unwrap();
        assert_eq!((files, next_round), (None, 0)); // no stats written, nothing queued
    }

    #[tokio::test]
    #[ignore = "needs Redis: docker compose up -d"]
    async fn full_job_lifecycle_in_redis() {
        let mut con = connect(DEFAULT_REDIS_URL).await.unwrap();
        let (id, base) = fresh_job_with_base_popped(&mut con).await;
        let a = base.join("a.html").unwrap();
        let b = base.join("b.png").unwrap();

        // Round 0: the base page is HTML and links to a and b.
        let page = UrlResult { file: Some(("html".into(), 10)), discovered: vec![a.clone(), b.clone()] };
        assert!(complete(&mut con, &id, 0, page).await.unwrap());
        assert_eq!(advance(&mut con, &id, 0).await.unwrap(), Some(2));
        let round: u64 = con.get(keys::round(&id)).await.unwrap();
        let remaining: i64 = con.get(keys::remaining(&id, 1)).await.unwrap();
        assert_eq!((round, remaining), (1, 2));

        // Round 1: a is HTML with no links, b is an image. Order of completion doesn't matter.
        assert_eq!(pop_from_job(&mut con, &id).await.unwrap(), Some((1, a.clone())));
        assert_eq!(pop_from_job(&mut con, &id).await.unwrap(), Some((1, b.clone())));
        let img = UrlResult { file: Some(("png".into(), 0)), discovered: vec![] };
        assert!(!complete(&mut con, &id, 1, img).await.unwrap()); // 1 left
        let html = UrlResult { file: Some(("html".into(), 5)), discovered: vec![] };
        assert!(complete(&mut con, &id, 1, html).await.unwrap()); // last one
        assert_eq!(advance(&mut con, &id, 1).await.unwrap(), None); // round 2 empty → done

        // Finished: status done, removed from active, stats complete.
        let status: String = con.get(keys::status(&id)).await.unwrap();
        let active: Option<f64> = con.zscore(keys::ACTIVE, &id).await.unwrap();
        let files: u64 = con.get(keys::files(&id)).await.unwrap();
        let words: u64 = con.get(keys::words(&id)).await.unwrap();
        assert_eq!((status.as_str(), active, files, words), ("done", None, 3, 15));

        let JobStats::Done(stats) = read_stats(&mut con, &id).await.unwrap() else {
            panic!("finished job should have stats");
        };
        assert_eq!((stats.num_files, stats.num_exts, stats.total_word_count), (3, 2, 15));
        assert_eq!(stats.ext_counts["html"], 2);
        assert_eq!(stats.ext_counts["png"], 1);
    }

    #[tokio::test]
    #[ignore = "needs Redis: docker compose up -d"]
    async fn stats_for_unknown_and_unfinished_jobs() {
        let mut con = connect(DEFAULT_REDIS_URL).await.unwrap();
        assert_eq!(read_stats(&mut con, "no-such-job").await.unwrap(), JobStats::NoSuchJob);
        let (id, _) = fresh_job_with_base_popped(&mut con).await;
        assert_eq!(read_stats(&mut con, &id).await.unwrap(), JobStats::NotDone);
    }

    #[tokio::test]
    #[ignore = "needs Redis: docker compose up -d"]
    async fn status_tracks_waiting_and_in_flight() {
        let mut con = connect(DEFAULT_REDIS_URL).await.unwrap();
        assert_eq!(read_status(&mut con, "no-such-job").await.unwrap(), None);

        let base = Url::parse(&format!("https://test.invalid/{}/", random_id())).unwrap();
        let Submitted::New(id) = submit(&mut con, &base).await.unwrap() else { panic!() };

        let before = read_status(&mut con, &id).await.unwrap().unwrap();
        assert_eq!((before.frontier, before.in_flight, before.crawled), (1, 0, 0)); // base waiting

        pop_from_job(&mut con, &id).await.unwrap();
        let during = read_status(&mut con, &id).await.unwrap().unwrap();
        assert_eq!((during.frontier, during.in_flight, during.crawled), (0, 1, 0)); // base being crawled

        assert!(complete(&mut con, &id, 0, UrlResult::default()).await.unwrap());
        advance(&mut con, &id, 0).await.unwrap();
        let after = read_status(&mut con, &id).await.unwrap().unwrap();
        assert_eq!((after.frontier, after.in_flight, after.crawled, after.done), (0, 0, 1, true));
    }
}
