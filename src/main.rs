use std::time::Instant;

use anyhow::{Context, Result};
use distributed_crawler::{concurrent, urls};

#[tokio::main]
async fn main() -> Result<()> {
    let input = std::env::args().nth(1).context("usage: crawl <url>")?;
    let base = urls::parse_base(&input)?;

    let started = Instant::now();
    let stats = concurrent::crawl_site(&base).await?;

    println!("{stats}");
    eprintln!("finished in {:.1?}", started.elapsed());
    Ok(())
}
