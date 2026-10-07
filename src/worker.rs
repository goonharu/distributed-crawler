//! The ONE worker loop (Decision 15, B2), shared by the in-memory and Redis backends.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tracing::info;

use anyhow::{Context, Result};
use reqwest::Client;

use crate::coordinator::Coordinator;
use crate::crawl::crawl_url;
use crate::fetch::build_client;
use crate::redis_coord;
use crate::rtt::RttTable;

/// Decision 3: a fixed pool of 10 workers per process → at most 10 requests in flight.
pub const WORKERS: usize = 10;
/// How long an idle worker waits before looking for work again.
const IDLE_POLL: Duration = Duration::from_millis(50);

/// pop → crawl → complete → (if last of the round) advance. Repeat.
async fn worker(mut coord: Coordinator, client: Client, rtt: Arc<RttTable>, id: usize) -> Result<()> {
    let mut start = id; // round-robin offset: spreads workers across jobs (Decision 4)
    loop {
        if coord.finished() {
            return Ok(());
        }
        let Some(task) = coord.pop(start).await? else {
            tokio::time::sleep(IDLE_POLL).await; // nothing to pop: a round is finishing elsewhere
            continue;
        };
        start = start.wrapping_add(1);

        let result = crawl_url(&client, &rtt, &task.base, &task.url).await;

        if coord.complete(&task, result).await? {
            match coord.advance(&task).await? {
                Some(n) => info!("job {} round {}: {n} URLs", task.job, task.round + 1),
                None => info!("job {} done after round {}", task.job, task.round),
            }
        }
    }
}

/// Run one worker per coordinator, until all of them return.
pub(crate) async fn run_pool(coords: Vec<Coordinator>) -> Result<()> {
    let client = build_client()?;
    let rtt = Arc::new(RttTable::default());

    let mut handles = Vec::with_capacity(coords.len());
    for (id, coord) in coords.into_iter().enumerate() {
        handles.push(tokio::spawn(worker(coord, client.clone(), Arc::clone(&rtt), id)));
    }
    for handle in handles {
        handle.await.context("a worker task panicked")??;
    }
    Ok(())
}

/// `crawl node`: join the cluster and crawl whatever jobs appear in Redis, forever.
pub async fn run_node(redis_url: &str) -> Result<()> {
    let con = redis_coord::connect(redis_url).await?;
    info!("node connected to {redis_url}, running {WORKERS} workers");
    let coords = (0..WORKERS)
        .map(|_| Coordinator::Redis { con: con.clone(), bases: HashMap::new() })
        .collect();
    run_pool(coords).await
}
