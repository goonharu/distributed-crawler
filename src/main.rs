use anyhow::{bail, Result};
use distributed_crawler::redis_coord::{self, JobStats, Submitted};
use distributed_crawler::{concurrent, urls, worker};

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let redis_url = std::env::var("REDIS_URL").unwrap_or_else(|_| redis_coord::DEFAULT_REDIS_URL.to_string());

    match args.as_slice() {
        ["node"] => worker::run_node(&redis_url).await,
        ["submit", urls_given @ ..] if !urls_given.is_empty() => {
            let mut con = redis_coord::connect(&redis_url).await?;
            for raw in urls_given {
                let base = urls::parse_base(raw)?;
                match redis_coord::submit(&mut con, &base).await? {
                    Submitted::New(id) => println!("job {id}  {base}"),
                    Submitted::Existing(id) => println!("job {id}  {base}  (already submitted)"),
                }
            }
            Ok(())
        }
        ["status", job] => {
            let mut con = redis_coord::connect(&redis_url).await?;
            match redis_coord::read_status(&mut con, job).await? {
                Some(status) => println!("{status}"),
                None => bail!("no such job: {job}"),
            }
            Ok(())
        }
        ["stats", job] => {
            let mut con = redis_coord::connect(&redis_url).await?;
            match redis_coord::read_stats(&mut con, job).await? {
                JobStats::Done(stats) => println!("{stats}"),
                JobStats::NotDone => println!("job {job} is not done yet"),
                JobStats::NoSuchJob => bail!("no such job: {job}"),
            }
            Ok(())
        }
        ["local", url] => {
            let stats = concurrent::crawl_site(&urls::parse_base(url)?).await?;
            println!("{stats}");
            Ok(())
        }
        _ => bail!("usage: crawl node | submit <url>... | status <job> | stats <job> | local <url>"),
    }
}
