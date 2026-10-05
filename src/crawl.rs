// Crawling ONE URL

use url::Url;

use crate::urls::{in_scope, resolve};

/// What crawling one URL produced.
#[derive(Debug, Default)]
pub struct UrlResult {
    /// `Some((extension, words))` if the URL is a file that exists.
    pub file: Option<(String, u64)>,
    /// In-scope links (or redirect target) it led to, resolved and normalized.
    pub discovered: Vec<Url>,
}

/// Resolve raw link strings against the page they came from; keep those under the base
fn in_scope_links(page: &Url, base: &Url, raw: &[String]) -> Vec<Url> {
    raw.iter()
        .filter_map(|raw| resolve(page, raw))
        .filter(|url| in_scope(url, base))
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
}
