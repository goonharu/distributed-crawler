// Parsing HTML
use scraper::{Html, Node, Selector};
use std::sync::LazyLock;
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

/// Parse one HTML page and extract everything we need from it, in one go.
pub fn parse_html(body: &str) -> ParsedPage {
    let doc = Html::parse_document(body);
    ParsedPage {
        links: extract_links(&doc),
        word_count: count_words(&doc),
    }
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

/// The elements whose `href`/`src` count as links.
static LINK_SELECTOR: LazyLock<Selector> = LazyLock::new(|| {
    Selector::parse(
        "a[href], link[href], area[href], img[src], script[src], \
                 iframe[src], frame[src], source[src], embed[src]",
    )
    .expect("link selector is valid CSS")
});

/// Every link-bearing attribute in the document, in document order.
fn extract_links(doc: &Html) -> Vec<String> {
    doc.select(&LINK_SELECTOR)
        // to see if there is a src or href attribute, and get the value of it
        .filter_map(|el| el.value().attr("href").or_else(|| el.value().attr("src")))
        .map(str::to_owned)
        .collect()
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

    #[test]
    fn extracts_links_in_document_order() {
        let doc = Html::parse_document(
            r#"<a href="a.html">A</a>
               <a name="top">no href</a>
               <img src="img/b.png">
               <link rel="stylesheet" href="s.css">
               <script src="app.js"></script>
               <div src="nope.html"></div>"#,
        );
        assert_eq!(
            extract_links(&doc),
            vec!["a.html", "img/b.png", "s.css", "app.js"]
        );
    }

    #[test]
    fn extracts_frames() {
        let doc = Html::parse_document(
            r#"<html><frameset cols="20%,80%">
                 <frame src="nav.html"><frame src="main.html">
               </frameset></html>"#,
        );
        assert_eq!(extract_links(&doc), vec!["nav.html", "main.html"]);
    }

    #[test]
    fn parse_html_combines_both() {
        let page = parse_html(r#"<p>Read <a href="guide.html">the guide</a></p>"#);
        assert_eq!(page.links, vec!["guide.html"]);
        assert_eq!(page.word_count, 3);
    }
}
