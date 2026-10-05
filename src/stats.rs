// Crawl statistics
use std::collections::HashMap;
use std::fmt;

/// The result of one crawl jon.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct WebStats {
    /// The total number of (unique) files found.
    pub num_files: usize,
    /// The total number of (unique) file extensions (.jpg is different from .jpeg).
    pub num_exts: usize,
    /// The total number of files for each extensions.
    pub ext_counts: HashMap<String, usize>,
    /// The total number of words across all files.
    pub total_word_count: u64,
}

impl WebStats {
    /// Record one file that exists (2xx). `words` is 0 for non-HTML files.
    pub fn record_file(&mut self, extensions: &str, words: u64) {
        self.num_files += 1;
        *self.ext_counts.entry(extensions.to_string()).or_insert(0) += 1;
        self.num_exts = self.ext_counts.len();
        self.total_word_count += words;
    }

    pub fn sorted_exts(&self) -> Vec<(&str, usize)> {
        let mut exts: Vec<(&str, usize)> = self
            .ext_counts
            .iter()
            .map(|(ext, &count)| (ext.as_str(), count))
            .collect();
        exts.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));
        exts
    }
}

impl fmt::Display for WebStats {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "files: {}   extensions: {}   words: {}",
            self.num_files, self.num_exts, self.total_word_count
        )?;
        let exts: Vec<String> = self
            .sorted_exts()
            .into_iter()
            .map(|(ext, count)| format!("{ext} {count}"))
            .collect();
        write!(f, "  {}", exts.join("   "))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_files() {
        let mut stats = WebStats::default();
        stats.record_file("html", 120);
        stats.record_file("html", 30);
        stats.record_file("jpg", 0);
        stats.record_file("jpeg", 0);

        assert_eq!(stats.num_files, 4);
        assert_eq!(stats.num_exts, 3);
        assert_eq!(stats.ext_counts["html"], 2);
        assert_eq!(stats.ext_counts["jpg"], 1);
        assert_eq!(stats.ext_counts["jpeg"], 1);
        assert_eq!(stats.total_word_count, 150);
    }

    #[test]
    fn sorts_by_count_then_name() {
        let mut stats = WebStats::default();
        for ext in ["png", "html", "html", "jpg", "jpeg", "html", "png"] {
            stats.record_file(ext, 0);
        }
        assert_eq!(
            stats.sorted_exts(),
            vec![("html", 3), ("png", 2), ("jpeg", 1), ("jpg", 1)]
        );
    }

    #[test]
    fn displays_summary_and_extensions() {
        let mut stats = WebStats::default();
        stats.record_file("html", 120);
        stats.record_file("html", 30);
        stats.record_file("jpg", 0);
        stats.record_file("jpeg", 0);
        assert_eq!(
            stats.to_string(),
            "files: 4   extensions: 3   words: 150\n  html 2   jpeg 1   jpg 1"
        );
    }
}
