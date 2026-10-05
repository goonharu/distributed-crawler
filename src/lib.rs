pub mod crawl;
pub mod fetch;
pub mod parse;
pub mod rtt;
pub mod stats;
pub mod urls;
pub mod local;

pub fn hello() -> &'static str {
    "crawl: library linked"
}
