// Redis-backed coordination: The same operations as `concurrent::State`,
// each a Redis command (or short sequence). Commands from different nodes may
// interleave between any two of ours - that is the invariants protect against


use anyhow::{Context, Result};
use redis::aio::MultiplexedConnection;

/// Where Redis is by default (the docker-compose setup on this machine).
pub const DEFAULT_REDIS_URL: &str = "redis://127.0.0.1:6379";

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
}
