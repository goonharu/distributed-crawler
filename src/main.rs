// `crawl`: command-line interface to the distributed crawler.

use anyhow::{bail, Result};
use clap::{Parser, Subcommand};
use distributed_crawler::redis_coord::{self, JobStats, Submitted};
use distributed_crawler::{concurrent, urls, worker};
use redis::aio::MultiplexedConnection;
use std::time::{Duration, Instant};
use tracing_subscriber::EnvFilter;

/// How often `status -f` re-reads the job's progress.
const FOLLOW_INTERVAL: Duration = Duration::from_secs(1);

/// A distributed web crawler, Nodes and this CLI coordinate only through Redis.
#[derive(Parser)]
#[command(name = "crawl", version, about)]
struct Cli {
    /// Redis address
    #[arg(long, global = true, env = "REDIS_URL", default_value = redis_coord::DEFAULT_REDIS_URL)]
    redis: String,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Start a crawler node that joins the cluster
    Node,
    /// Submit URLs as crawl jobs; prints a job ID for each and returns right away.
    Submit {
        /// One or more URLs; each is both the start page and the base path.
        #[arg(required = true)]
        urls: Vec<String>,
    },
    /// Print a job's progress.
    Status {
        /// The job ID printed by `submit`.
        job: String,
        /// Keep printing updates until the job finishes.
        #[arg(short, long)]
        follow: bool,
    },
    /// Print a finished job's statisics.
    Stats {
        /// The job ID printed by `submit`.
        job: String,
    },
    /// Crawl in this process only, without Redis
    Local {
        /// The URL to crawl (start page and base path).
        url: String,
    },
}

/// Logs go to stderr with timestamps. Default level is `info`;
/// override with e.g. `RUST_LOG=distributed_crawler=debug`.
fn init_logging() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .with_writer(std::io::stderr)
        .init();
}

#[tokio::main]
async fn main() -> Result<()> {
    init_logging();
    let cli = Cli::parse();
    match cli.command {
        Command::Node => worker::run_node(&cli.redis).await,
        Command::Submit { urls } => submit(&mut redis_coord::connect(&cli.redis).await?, &urls).await,
        Command::Status { job, follow } => {
            let mut con = redis_coord::connect(&cli.redis).await?;
            if follow {
                status_follow(&mut con, &job).await
            } else {
                status_once(&mut con, &job).await
            }
        }
        Command::Stats { job } => stats(&mut redis_coord::connect(&cli.redis).await?, &job).await,
        Command::Local { url } => {
            println!("{}", concurrent::crawl_site(&urls::parse_base(&url)?).await?);
            Ok(())
        }
    }
}

/// `crawl submit`: one line per URL, `job <id> <url>`.
async fn submit(con: &mut MultiplexedConnection, raw_urls: &[String]) -> Result<()> {
    for raw in raw_urls {
        let base = urls::parse_base(raw)?;
        match redis_coord::submit(con, &base).await? {
            Submitted::New(job) => println!("job {job} {base}"),
            Submitted::Existing(job) => println!("job {job} {base} (already exists)"),
        }
    }
    Ok(())
}

/// `crawl status <job>`: one snapshot line.
async fn status_once(con: &mut MultiplexedConnection, job: &str) -> Result<()> {
    match redis_coord::read_status(con, job).await? {
        Some(status) => println!("{status}"),
        None => bail!("no such job: {job}"),
    }
    Ok(())
}

/// `crawl stats <job>`: the WebStats, or a clear "not yet".
async fn stats(con: &mut MultiplexedConnection, job: &str) -> Result<()> {
    match redis_coord::read_stats(con, job).await? {
        JobStats::Done(stats) => println!("{stats}"),
        JobStats::NotDone => println!("job {job} is not done yet (try `crawl status -f {job}`)"),
        JobStats::NoSuchJob => bail!("no such job: {job}"),
    }
    Ok(())
}

/// `crawl status -f <job>`: poll every second, print only when something changed,
/// stop once the job is done.
async fn status_follow(con: &mut MultiplexedConnection, job: &str) -> Result<()> {
    let started = Instant::now();
    let mut last_line: Option<String> = None;
    loop {
        let Some(status) = redis_coord::read_status(con, job).await? else {
            bail!("no such job: {job}");
        };
        let line = status.to_string();
        if last_line.as_deref() != Some(line.as_str()) {
            println!("[{:>4}s] {line}", started.elapsed().as_secs());
            last_line = Some(line);
        }
        if status.done {
            return Ok(());
        }
        tokio::time::sleep(FOLLOW_INTERVAL).await;
    }
}
