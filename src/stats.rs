// Crawl statistics

use std::collections::HashMap;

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
    pub total_words: u64,
}
