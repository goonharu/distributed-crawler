// Fetching URL and classifying response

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
