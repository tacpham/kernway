//! A record's `#[version]` as an HTTP entity tag: the standard way to say "save
//! this only if nobody changed it since I read it".
//!
//! `GET` answers with `ETag: "7"`; the client sends it back on `PUT`/`DELETE` as
//! `If-Match: "7"`. A stale tag is `412 Precondition Failed`; a write that should
//! carry one and does not is `428 Precondition Required` (RFC 6585), so a client
//! cannot skip the check by leaving the header out. kernway-ui sends the version
//! in the body instead and expects `409` ([`Problem::version_conflict`]); both work
//! over the same `#[version]` column.
//!
//! ```
//! use kernway_web::etag;
//! let ok = etag::with_etag(kernway_core::response::Response::new(kernway_core::error::StatusCode::OK), 7);
//! assert_eq!(ok.headers.get("etag"), Some("\"7\""));
//! assert_eq!(etag::parse_if_match("W/\"7\""), Ok(etag::IfMatch::Version(7)));
//! assert_eq!(etag::parse_if_match("*"), Ok(etag::IfMatch::Any));
//! ```
//!
//! [`Problem::version_conflict`]: crate::Problem::version_conflict

use kernway_core::request::Request;
use kernway_core::response::Response;

use crate::Problem;

/// The entity tag for `version`: `"7"` (strong: the version names exact content).
#[must_use]
pub fn etag(version: i64) -> String {
    format!("\"{version}\"")
}

/// `response` with `ETag` set to `version`'s tag.
#[must_use]
pub fn with_etag(mut response: Response, version: i64) -> Response {
    response.headers.insert("etag", &etag(version));
    response
}

/// What an `If-Match` header asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IfMatch {
    /// `*`: the record must exist, any version.
    Any,
    /// `"7"` (or a weak `W/"7"`): only over version 7.
    Version(i64),
}

impl IfMatch {
    /// Does a record at `current` satisfy it?
    #[must_use]
    pub fn allows(self, current: i64) -> bool {
        match self {
            IfMatch::Any => true,
            IfMatch::Version(v) => v == current,
        }
    }
}

/// Parse an `If-Match` value. One tag or `*`: a version names one state, so a
/// list of several is refused rather than guessed at.
pub fn parse_if_match(value: &str) -> Result<IfMatch, Problem> {
    let v = value.trim();
    if v == "*" {
        return Ok(IfMatch::Any);
    }
    let tag = v.strip_prefix("W/").unwrap_or(v);
    tag.strip_prefix('"')
        .and_then(|t| t.strip_suffix('"'))
        .and_then(|t| t.parse::<i64>().ok())
        .map(IfMatch::Version)
        .ok_or_else(|| Problem::bad_request(format!("If-Match must be one entity tag this API issued, like \"7\", or *; got {v}")))
}

/// The request's `If-Match`, if it sent one.
pub fn if_match(req: &Request) -> Result<Option<IfMatch>, Problem> {
    req.header("if-match").map(parse_if_match).transpose()
}

/// The request's `If-Match`, required: `428` without one.
pub fn require_if_match(req: &Request) -> Result<IfMatch, Problem> {
    if_match(req)?.ok_or_else(|| {
        Problem::new(428, "Precondition Required").detail("send If-Match with the ETag you read, so a concurrent change is not overwritten")
    })
}

/// `412`: the record is no longer at the tag the client sent; it is at `current` now.
#[must_use]
pub fn precondition_failed(current: i64) -> Problem {
    Problem::new(412, "Precondition Failed").detail("the record was changed by someone else").with("version", current)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tags_parse_and_odd_ones_are_refused() {
        assert_eq!(parse_if_match(" \"12\" "), Ok(IfMatch::Version(12)));
        assert_eq!(parse_if_match("W/\"3\""), Ok(IfMatch::Version(3)));
        for bad in ["12", "\"a\"", "\"1\", \"2\"", ""] {
            assert!(parse_if_match(bad).is_err(), "{bad}");
        }
        assert!(IfMatch::Any.allows(9) && IfMatch::Version(9).allows(9) && !IfMatch::Version(8).allows(9));
        assert_eq!(precondition_failed(4).status, 412);
    }
}
