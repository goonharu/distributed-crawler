// Resolving and Validating URLS.

use anyhow::{bail, Context, Result};
use url::Url;

// Parse a submitted URL into the job's base URL.
// The base is both the starting page and the scope prefix.
pub fn parse_base(input: &str) -> Result<Url> {
    let mut url = Url::parse(input.trim()).with_context(|| format!("invalid URL: {input}"))?;
    if url.scheme() != "http" && url.scheme() != "https" {
        bail!("only http/https URLs can be crawled: {input}");
    }
    // get rid of the value after the # in the URL
    url.set_fragment(None);
    Ok(url)
}

// Turn a raw `href`/`src` value (exactly as written in a page) into
// an absolute URL. Returns `None` for links we never follow
// (`mailto:`, `javascript:`, etc.) or for invalid URLs.
// We use Option instead of Result since we don't wanna give errors for a bad link.
pub fn resolve(page: &Url, raw: &str) -> Option<Url> {
    let mut url = page.join(raw.trim()).ok()?;
    if url.scheme() != "http" && url.scheme() != "https" {
        return None;
    }
    // get rid of the value after the # in the URL
    url.set_fragment(None);
    Some(url)
}

// Is this URL inside the job's scope? Plain string prefix/
pub fn in_scope(url: &Url, base: &Url) -> bool {
    url.as_str().starts_with(base.as_str())
}

/// a link on the base's host gets the base's scheme.
/// Some servers emit `http://` links/redirects behind HTTPS proxies
/// (quotes.toscrape.com does this for every author page).
pub fn match_base_scheme(mut url: Url, base: &Url) -> Url {
    if url.scheme() != base.scheme() && url.host_str() == base.host_str() && url.port().is_none() {
        // http <-> https: both are "special" schemes, so this can't fail.
        let _ = url.set_scheme(base.scheme());
    }
    url
}

// File extensions: taken from the last '.', lowercased.
// Query string ignored. No extension -> "html".
pub fn extension(url: &Url) -> String {
    let last_segment = url
        .path_segments()
        .and_then(|segments| segments.last())
        .unwrap_or("");

    match last_segment.rsplit_once('.') {
        Some((_, ext)) if !ext.is_empty() => ext.to_ascii_lowercase(),
        _ => "html".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn u(s: &str) -> Url {
        Url::parse(s).unwrap()
    }

    #[test]
    fn extensions() {
        assert_eq!(extension(&u("https://x.com/a/page.html")), "html");
        assert_eq!(extension(&u("https://x.com/a/IMG.PNG")), "png");
        assert_eq!(extension(&u("https://x.com/a.tar.gz")), "gz");
        assert_eq!(extension(&u("https://x.com/api/")), "html");
        assert_eq!(extension(&u("https://x.com/docs/intro")), "html");
        assert_eq!(extension(&u("https://x.com/v1.2/docs/")), "html");
        assert_eq!(extension(&u("https://x.com/page.php?f=a.zip")), "php");
        assert_eq!(extension(&u("https://x.com/file.")), "html");
        assert_eq!(extension(&u("https://x.com")), "html");
    }

    #[test]
    fn resolving() {
        let page = u("https://x.com/api/index.html");
        assert_eq!(
            resolve(&page, "a.html#top").unwrap().as_str(),
            "https://x.com/api/a.html"
        );
        assert_eq!(
            resolve(&page, "../img/b.png").unwrap().as_str(),
            "https://x.com/img/b.png"
        );
        assert!(resolve(&page, "mailto:me@x.com").is_none());
        assert!(resolve(&page, "javascript:void(0)").is_none());
    }

    #[test]
    fn scope() {
        let base = parse_base("https://x.com/api/").unwrap();
        assert!(in_scope(&u("https://x.com/api/a.html"), &base));
        assert!(!in_scope(&u("https://x.com/img/b.png"), &base));
        assert!(!in_scope(&u("https://other.com/api/a.html"), &base));
    }

    #[test]
    fn scheme_matches_base_on_same_host() {
        let https_base = parse_base("https://x.com/api/").unwrap();
        let http_base = parse_base("http://x.com/api/").unwrap();

        // same host, other scheme → rewritten
        assert_eq!(
            match_base_scheme(u("http://x.com/api/a/"), &https_base).as_str(),
            "https://x.com/api/a/"
        );
        assert_eq!(
            match_base_scheme(u("https://x.com/api/a/"), &http_base).as_str(),
            "http://x.com/api/a/"
        );
        // already matching → unchanged
        assert_eq!(
            match_base_scheme(u("https://x.com/b"), &https_base).as_str(),
            "https://x.com/b"
        );
        // other host → unchanged (and still out of scope later)
        assert_eq!(
            match_base_scheme(u("http://other.com/api/"), &https_base).as_str(),
            "http://other.com/api/"
        );
        // explicit non-default port = a different server → unchanged
        assert_eq!(
            match_base_scheme(u("http://x.com:8080/api/"), &https_base).as_str(),
            "http://x.com:8080/api/"
        );
    }
}
