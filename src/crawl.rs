// Crawling ONE URL
use reqwest::Client;
use url::Url;
use tracing::{debug, warn};

use crate::fetch::{fetch, FetchOutcome};
use crate::parse::parse_html;
use crate::rtt::RttTable;
use crate::urls::{extension, in_scope, match_base_scheme, resolve};

/// What crawling one URL produced.
#[derive(Debug, Default)]
pub struct UrlResult {
    /// `Some((extension, words))` if the URL is a file that exists.
    pub file: Option<(String, u64)>,
    /// In-scope links (or redirect target) it led to, resolved and normalized.
    pub discovered: Vec<Url>,
}

/// Fetch one URL and turn the response into a `UrlResult`.
pub async fn crawl_url(client: &Client, rtt: &RttTable, base: &Url, url: &Url) -> UrlResult {
    match fetch(client, rtt, url).await {
        // 2xx HTML: parse it, count words, and return discovered links.
        FetchOutcome::Html { body, truncated } => {
            if truncated {
               warn!("truncated at 50 MB: {url}");
            }
            let page = parse_html(&body);
            UrlResult {
                file: Some((extension(url), page.word_count)),
                discovered: in_scope_links(url, base, &page.links),
            }
        }
        // 2xx non-HTML: just return the extension, no words, no links.
        FetchOutcome::OtherFile => UrlResult {
            file: Some((extension(url), 0)),
            discovered: Vec::new(),
        },
        // 3xx redirect: return the target as a discovered link, no file.
        FetchOutcome::Redirect { location } => UrlResult {
            file: None,
            discovered: in_scope_links(url, base, &[location]),
        },
        // 4xx/5xx or other errors: log it and return nothing.
        FetchOutcome::Broken { reason } => {
            debug!("broken: {url} ({reason})");
            UrlResult::default()
        }
    }
}
/// Resolve raw link strings against the page they came from; keep those under the base
fn in_scope_links(page: &Url, base: &Url, raw: &[String]) -> Vec<Url> {
    raw.iter()
        .filter_map(|link| resolve(page, link))
        .map(|link| match_base_scheme(link, base))
        .filter(|link| in_scope(link, base))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_only_resolved_in_scope_links() {
        let base = Url::parse("https://x.com/api/").unwrap();
        let page = Url::parse("https://x.com/api/pkg/index.html").unwrap();
        let raw: Vec<String> = [
            "Foo.html#m",
            "../all.html",
            "../../img/a.png",
            "mailto:me@x.com",
            "https://other.com/api/",
        ]
        .map(String::from)
        .to_vec();
        let links: Vec<String> = in_scope_links(&page, &base, &raw)
            .iter()
            .map(|u| u.to_string())
            .collect();
        assert_eq!(
            links,
            vec![
                "https://x.com/api/pkg/Foo.html",
                "https://x.com/api/all.html"
            ]
        );
    }

    #[test]
    fn http_link_on_https_base_is_kept() {
        let base = Url::parse("https://x.com/api/").unwrap();
        let page = Url::parse("https://x.com/api/author/Einstein").unwrap();
        // what quotes.toscrape.com's 308 redirect actually sends
        let raw = vec!["http://x.com/api/author/Einstein/".to_string()];
        let links: Vec<String> = in_scope_links(&page, &base, &raw).iter().map(|u| u.to_string()).collect();
        assert_eq!(links, vec!["https://x.com/api/author/Einstein/"]);
    }
}
