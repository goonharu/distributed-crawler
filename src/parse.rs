// Parsing HTML
use scraper::{Html, Node};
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

/// text inside these elements is not counted.
const SKIP_TEXT_IN: [&str; 3] = ["script", "style", "noscript"];

/// Total words across every visible text node in the document.
fn count_words(doc: &Html) -> u64 {
    let mut total = 0;
    for node in doc.tree.nodes() {
        let Node::Text(text) = node.value() else {
            continue;
        };
        let in_skipped_element = node.ancestors().any(|ancestor| match ancestor.value() {
            Node::Element(el) => SKIP_TEXT_IN.contains(&el.name()),
            _ => false,
        });
        if !in_skipped_element {
            total += count_words_in(text);
        }
    }
    total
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

    #[test]
    fn counts_only_visible_words() {
        let doc = Html::parse_document(
            r#"<html><head>
                 <title>My Page</title>
                 <style>body { color: red; }</style>
                 <script>var x = 1;</script>
               </head><body>
                 <p class="intro">Hello <b>World</b><!-- secret words here --></p>
                 <p>don't</p><p>stop</p>
                 <noscript><p>enable javascript</p></noscript>
               </body></html>"#,
        );
        // my page | hello world | don't | stop
        assert_eq!(count_words(&doc), 6);
    }
}
