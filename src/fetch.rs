// Fetching URL and classifying response
use std::time::{Duration, Instant};
use url::Url;
use anyhow::{Context, Result};
use reqwest::{header, redirect, Client, Response};
use crate::rtt::RttTable;

/// AGENT HEADER = identify the crawler by name and version.
/// Since reqwest doesn't get send User-Agent by default.
const USER_AGENT: &str = concat!(env!("CARGO_PKG_NAME"), "/", env!("CARGO_PKG_VERSION"));
/// fail fast on dead hosts, on stalled transfers, and on anything endless.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const READ_TIMEOUT: Duration = Duration::from_secs(30);
const TOTAL_TIMEOUT: Duration = Duration::from_secs(120);
/// HTML bodies are read up to this many bytes.
const MAX_HTML_BYTES: usize = 50 * 1024 * 1024;
/// wait this long before retry 1 and retry 2.
const RETRY_DELAYS: [Duration; 2] = [Duration::from_millis(500), Duration::from_secs(1)];

/// What we learn from requesting one URL.
/// We want enum instead of Result because we don't want to give errors for a bad URL, since it is not our feature.
#[derive(Debug, PartialEq)]
pub enum FetchOutcome {
    /// 2xx with an HTML `Content-Type`. `truncated` is true if the body hit the size cap.
    Html { body: String, truncated: bool },
    /// 2xx with any other `Content-Type`. We never read its body.
    OtherFile,
    /// 3xx with a `Location` header, exactly as written. It gets resolved later.
    Redirect { location: String },
    /// Anything else: 4xx/5xx, timeout, connection error, 3xx without `Location`.
    Broken { reason: String },
}

pub fn build_client() -> Result<Client> {
    Client::builder()
        .user_agent(USER_AGENT)
        .redirect(redirect::Policy::none())
        .connect_timeout(CONNECT_TIMEOUT)
        .read_timeout(READ_TIMEOUT)
        .timeout(TOTAL_TIMEOUT)
        .build()
        .context("building the HTTP client")
}

/// HTML means `text/html` or `application/xhtml+xml`, case-insensitive, ignoring any `; charset=...`.
/// A missing or unparsable `Content-Type` is not HTML.
fn is_html(headers: &header::HeaderMap) -> bool {
    let Some(value) = headers.get(header::CONTENT_TYPE) else {
        return false;
    };
    let Ok(value) = value.to_str() else {
        return false;
    };
    let mime = value
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    mime == "text/html" || mime == "application/xhtml+xml"
}

/// Read a response body in chunks, stopping at exactly `cap` bytes.
/// Returns the body and whether we had to stop early.
async fn read_capped(mut resp: Response, cap: usize) -> reqwest::Result<(Vec<u8>, bool)> {
    let mut body = Vec::new();
    while let Some(chunk) = resp.chunk().await? {
        let room = cap - body.len();
        if chunk.len() > room {
            body.extend_from_slice(&chunk[..room]);
            return Ok((body, true));
        }
        body.extend_from_slice(&chunk);
    }
    Ok((body, false))
}

/// The result of one attempt: a final answer, or a failure worth retrying.
enum Attempt {
    Done(FetchOutcome),
    Retry(String),
}

/// Transport failures and 5XX are retryable.
async fn fetch_once(client: &Client, rtt: &RttTable, url: &Url, attempt: u32) -> Attempt {
    let host = url.host_str().unwrap_or("");
    let limit = rtt.timeout_for(host, attempt);
    let start = Instant::now();

    let resp = match tokio::time::timeout(limit, client.get(url.clone()).send()).await {
        Ok(Ok(resp)) => {
            rtt.record(host, start.elapsed());
            resp
        }
        Ok(Err(e)) => return Attempt::Retry(e.to_string()),
        Err(_) => return Attempt::Retry(format!("no response headers within {limit:?}")),
    };
    let status = resp.status();

    // 5xx are retryable.
    if status.is_server_error() {
        return Attempt::Retry(status.to_string());
    }
    // 3xx are not retryable, but we want to know the Location header.
    if status.is_redirection() {
        let location = resp.headers().get(header::LOCATION).and_then(|value| value.to_str().ok());
        return Attempt::Done(match location {
            Some(location) => FetchOutcome::Redirect { location: location.to_owned() },
            None => FetchOutcome::Broken { reason: format!("{status} without Location") },
        });
    }

    // anything that is not 2xx atp is 4xx(which is broken)
    if !status.is_success() {
        return Attempt::Done(FetchOutcome::Broken { reason: status.to_string() });
    }
    // 2xx that isnt HTML is OtherFile, we never read its body.
    if !is_html(resp.headers()) {
        return Attempt::Done(FetchOutcome::OtherFile);
    }
    // 2xx with HTML, read the body up to the cap.
    match read_capped(resp, MAX_HTML_BYTES).await {
        Ok((bytes, truncated)) => Attempt::Done(FetchOutcome::Html {
            body: String::from_utf8_lossy(&bytes).into_owned(),
            truncated,
        }),
        Err(err) => Attempt::Retry(err.to_string()),
    }
}

/// Fetch a URL
pub async fn fetch(client: &Client, rtt: &RttTable, url: &Url) -> FetchOutcome {
    let mut last_reason = String::new();
    // 3 attempts: the first one, plus two retries with delays.
    for attempt in 0..=RETRY_DELAYS.len() {
        if attempt > 0 {
            // wait before retrying
            tokio::time::sleep(RETRY_DELAYS[attempt - 1]).await;
        }
        match fetch_once(client, rtt, url, attempt as u32).await {
            Attempt::Done(outcome) => return outcome,
            Attempt::Retry(reason) => last_reason = reason,
        }
    }
    FetchOutcome::Broken {
        reason: format!("{last_reason} (after {} retries)", RETRY_DELAYS.len()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers_with(content_type: &str) -> header::HeaderMap {
        let mut headers = header::HeaderMap::new();
        headers.insert(header::CONTENT_TYPE, content_type.parse().unwrap());
        headers
    }

    #[test]
    fn recognises_html() {
        assert!(is_html(&headers_with("text/html")));
        assert!(is_html(&headers_with("text/html; charset=UTF-8")));
        assert!(is_html(&headers_with("TEXT/HTML")));
        assert!(is_html(&headers_with("application/xhtml+xml")));
        assert!(!is_html(&headers_with("image/png")));
        assert!(!is_html(&headers_with("text/plain")));
        assert!(!is_html(&header::HeaderMap::new()));
    }

    #[tokio::test]
    #[ignore = "needs network access"]
    async fn fetches_a_real_page() {
        let client = build_client().unwrap();
        let rtt = RttTable::default();
        let url = Url::parse("https://example.com/").unwrap();
        match fetch(&client, &rtt, &url).await {
            FetchOutcome::Html { body, truncated } => {
                assert!(body.contains("Example Domain"));
                assert!(!truncated);
            }
            other => panic!("expected Html, got {other:?}"),
        }
    }
}
