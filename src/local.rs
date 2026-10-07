/// BFS
use std::collections::HashSet;
use tracing::info;
use anyhow::Result;
use url::Url;

use crate::crawl::crawl_url;
use crate::fetch::build_client;
use crate::rtt::RttTable;
use crate::stats::WebStats;

/// Crawl everything under `base`, one URL at a time, round by round.
pub async fn crawl_site(base: &Url) -> Result<WebStats> {
    let client = build_client()?;
    let rtt = RttTable::default();
    let mut stats = WebStats::default();

    let mut seen: HashSet<Url> = HashSet::from([base.clone()]);
    let mut frontier: Vec<Url> = vec![base.clone()];
    let mut round = 0;

    while !frontier.is_empty() {
        info!("round {round}: {} URLs", frontier.len());
        let mut next = Vec::new();
        for url in &frontier {
            let result = crawl_url(&client, &rtt, base, url).await;
            if let Some((ext, words)) = result.file {
                stats.record_file(&ext, words);
            }
            for link in result.discovered {
                if seen.insert(link.clone()) {
                    next.push(link);
                }
            }
        }
        frontier = next;
        round += 1;
    }
    Ok(stats)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Smoke test against a live site
    #[tokio::test]
    #[ignore = "needs network access"]
    async fn crawls_example_com() {
        let base = Url::parse("https://example.com/").unwrap();
        let stats = crawl_site(&base).await.unwrap();
        // Live site: assert stable properties only, never exact counts.
        assert!(stats.num_files >= 1);
        assert!(stats.ext_counts.contains_key("html"));
        assert!(stats.total_word_count > 0);
    }
}
