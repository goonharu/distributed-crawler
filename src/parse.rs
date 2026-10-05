// Parsing HTML

// What we learn from one HTML page.
#[derive(Debug)]
pub struct ParsedPage {
    /// Raw `href`/`src` values exactly as written in the page.
    /// They get resolved later by `urls::resolve()`.
    pub links: Vec<String>,
    /// Words on this page
    pub word_count: u64,
}
