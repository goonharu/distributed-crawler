//! One interface over both coordination backends (Decision 15, B2: enum dispatch).

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use anyhow::Result;
use redis::aio::MultiplexedConnection;
use url::Url;

use crate::concurrent::State;
use crate::crawl::UrlResult;
use crate::redis_coord;

/// The in-memory backend has exactly one job; this is its ID.
const LOCAL_JOB: &str = "local";

/// One unit of work: `url`, from round `round` of `job`, crawled within `base`.
#[derive(Debug, Clone)]
pub struct Task {
    pub job: String,
    pub round: u64,
    pub url: Url,
    pub base: Url,
}

/// Where the crawl state lives. Every worker owns its own `Coordinator` value.
pub(crate) enum Coordinator {
    /// Step 3: one job, held in this process's memory.
    Memory { state: Arc<Mutex<State>>, base: Url },
    /// Step 4: any number of jobs, held in Redis. `bases` caches each job's base URL.
    Redis { con: MultiplexedConnection, bases: HashMap<String, Url> },
}

impl Coordinator {
    /// The next URL to crawl, or None if there is nothing to do right now.
    pub async fn pop(&mut self, start: usize) -> Result<Option<Task>> {
        match self {
            Coordinator::Memory { state, base } => {
                let popped = state.lock().expect("state lock poisoned").pop();
                Ok(popped.map(|(round, url)| Task { job: LOCAL_JOB.to_string(), round, url, base: base.clone() }))
            }
            Coordinator::Redis { con, bases } => {
                let Some((job, round, url)) = redis_coord::pop(con, start).await? else {
                    return Ok(None);
                };
                let base = match bases.get(&job) {
                    Some(base) => base.clone(),
                    None => {
                        let base = redis_coord::job_base(con, &job).await?;
                        bases.insert(job.clone(), base.clone());
                        base
                    }
                };
                Ok(Some(Task { job, round, url, base }))
            }
        }
    }

    /// Record a finished URL. Returns true if it was the last of its round.
    pub async fn complete(&mut self, task: &Task, result: UrlResult) -> Result<bool> {
        match self {
            Coordinator::Memory { state, .. } => {
                Ok(state.lock().expect("state lock poisoned").complete(task.round, result))
            }
            Coordinator::Redis { con, .. } => redis_coord::complete(con, &task.job, task.round, result).await,
        }
    }

    /// Open the next round of the task's job, or finish it. Returns the new round's size.
    pub async fn advance(&mut self, task: &Task) -> Result<Option<u64>> {
        match self {
            Coordinator::Memory { state, .. } => {
                let next = state.lock().expect("state lock poisoned").advance(task.round);
                Ok(next.map(|n| n as u64))
            }
            Coordinator::Redis { con, .. } => redis_coord::advance(con, &task.job, task.round).await,
        }
    }

    /// Should this worker stop? Memory: when its one job is done. Redis: never —
    /// a node keeps serving jobs that may be submitted later.
    pub fn finished(&self) -> bool {
        match self {
            Coordinator::Memory { state, .. } => state.lock().expect("state lock poisoned").is_done(),
            Coordinator::Redis { .. } => false,
        }
    }
}
