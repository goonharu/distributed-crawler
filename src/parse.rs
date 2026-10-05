// Parsing HTML
use unicode_segmentation::UnicodeSegmentation;

// What we learn from one HTML page.
#[derive(Debug)]
pub struct ParsedPage {
    /// Raw `href`/`src` values exactly as written in the page.
    /// They get resolved later by `urls::resolve()`.
    pub links: Vec<String>,
    /// Words on this page
    pub word_count: u64,
}

/// Unicode UAX #29 words, lowercased, counted if they start with a-z.
fn count_words_in(text: &str) -> u64 {
    let lower = text.to_lowercase();
    lower
        .unicode_words()
        .filter(|word| word.starts_with(|c: char| c.is_ascii_lowercase()))
        .count() as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn word_rules() {
        assert_eq!(count_words_in("Ant ant"), 2);
        assert_eq!(count_words_in("don't stop—the state-of-the-art"), 7);
        assert_eq!(count_words_in("42abc abc42 (2024) “Quoted”"), 2);
        assert_eq!(count_words_in("   \n\t  "), 0);
    }
}
