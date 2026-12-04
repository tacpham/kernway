//! kernway-web — HTTP extractors + response types.

#![forbid(unsafe_code)]

use kernway_core::{
    error::StatusCode,
    request::Request,
    response::{IntoResponse, Response},
};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{Map, Value};

pub mod etag;
pub mod iso;
pub mod merge;

// ============================================================
// Json<T> — request extractor + response type
// ============================================================

/// JSON response wrapper.
///
/// `-> Json<User>` → Content-Type: application/json
///
/// ```rust,ignore
/// #[route(GET, "/users/{id}")]
/// fn get_user(req: &Request, ctx: &AppContext) -> Json<User> {
///     Json(User { id: 1, name: "Alice".into() })
/// }
/// ```
pub struct Json<T>(pub T);

impl<T: Serialize + Send> IntoResponse for Json<T> {
    fn into_response(self) -> Response {
        json(StatusCode::OK, &self.0)
    }
}

/// Serialize `body` as a JSON response with an explicit status — the building block behind
/// `Json<T>`'s `IntoResponse`, exposed as a free function for the common case of returning
/// a status other than `200` (a `403` refusal, a `201` create) without wrapping the value in
/// [`Json`] first: `json(StatusCode::FORBIDDEN, &err)`. A serialize failure falls back to a
/// `500` with a `{}` body, so a handler never panics on a non-serializable value.
#[must_use]
pub fn json<T: Serialize>(status: StatusCode, body: &T) -> Response {
    match serde_json::to_vec(body) {
        Ok(bytes) => Response::new(status)
            .content_type("application/json; charset=utf-8")
            .body(bytes),
        Err(_) => Response::new(StatusCode::INTERNAL_SERVER_ERROR)
            .content_type("application/json; charset=utf-8")
            .body(b"{}".to_vec()),
    }
}

// ============================================================
// Html<T> — HTML response (a full page or an htmx fragment)
// ============================================================

/// An HTML response — `Content-Type: text/html; charset=utf-8`.
///
/// Used for a full page or an htmx fragment alike; the difference is only how
/// much markup it carries. The value is sent verbatim, so an engine that
/// produced it is responsible for escaping — this type does not escape.
///
/// ```rust,ignore
/// fn page(req: &Request, ctx: &AppContext) -> Html<String> {
///     Html("<h1>Hello</h1>".to_string())
/// }
/// ```
pub struct Html<T>(pub T);

impl<T: Into<String> + Send> IntoResponse for Html<T> {
    fn into_response(self) -> Response {
        Response::new(StatusCode::OK)
            .content_type("text/html; charset=utf-8")
            .body(self.0.into().into_bytes())
    }
}

impl<T: DeserializeOwned> Json<T> {
    /// Extract a JSON body from the request. Reads the spooled temp file if the body was
    /// large enough to stream to disk (`body_bytes`), so JSON works either way.
    pub fn from_request(req: &Request) -> Result<Self, String> {
        serde_json::from_slice(req.body_bytes().as_ref())
            .map(Json)
            .map_err(|e| format!("invalid JSON body: {}", e))
    }
}

// ============================================================
// Path<T> — path parameter extractor
// ============================================================

/// Path parameter extractor.
///
/// ```rust,ignore
/// fn handler(req: &Request) -> Json<User> {
///     let id = Path::<u64>::from_request(req, "id").unwrap();
///     Json(service.find(*id))
/// }
/// ```
pub struct Path<T>(pub T);

impl<T: std::str::FromStr> Path<T>
where
    T::Err: std::fmt::Display,
{
    /// Pull `param` out of the matched route pattern and parse it into `T`.
    ///
    /// Fails when the router captured no such placeholder, or when the captured
    /// text does not parse — both are client errors, so map them to a 400.
    pub fn from_request(req: &Request, param: &str) -> Result<Self, String> {
        let val = req
            .path_params
            .get(param)
            .ok_or_else(|| format!("path param `{}` not found", param))?;
        val.parse::<T>()
            .map(Path)
            .map_err(|e| format!("invalid path param `{}`: {}", param, e))
    }
}

impl<T> std::ops::Deref for Path<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.0
    }
}

// ============================================================
// Query<T> — query string extractor
// ============================================================

/// Query string extractor.
pub struct Query<T>(pub T);

impl<T: DeserializeOwned> Query<T> {
    /// Deserialize the query string into `T`.
    ///
    /// Every value arrives as a string, so `T`'s non-string fields need
    /// `#[serde(deserialize_with = ...)]` or a string-tolerant type.
    pub fn from_request(req: &Request) -> Result<Self, String> {
        // Built as a `serde_json::Map` rather than serialized to a string and
        // parsed back: the round trip through text was only ever there to reach
        // `from_str`. `QueryParams` deliberately does not implement `Serialize`
        // — `kernway-core` is spec-only and carries no serde dependency.
        let map: serde_json::Map<String, serde_json::Value> = req
            .query
            .iter()
            .map(|(name, value)| {
                (
                    name.to_string(),
                    serde_json::Value::String(value.to_string()),
                )
            })
            .collect();
        serde_json::from_value(serde_json::Value::Object(map))
            .map(Query)
            .map_err(|e| format!("invalid query params: {}", e))
    }
}

// ============================================================
// Error response helpers
// ============================================================

/// RFC 7807 Problem Details error response.
#[derive(Serialize)]
pub struct ProblemDetail {
    /// HTTP status code, repeated in the body as RFC 7807 §3.1 allows.
    pub status: u16,
    /// Short, human-readable summary — stable for a given status.
    pub title: &'static str,
    /// Explanation specific to this occurrence.
    pub detail: String,
}

impl ProblemDetail {
    /// Build a `404 Not Found` problem response.
    pub fn not_found(detail: impl Into<String>) -> Response {
        problem(StatusCode::NOT_FOUND, &ProblemDetail {
            status: 404,
            title: "Not Found",
            detail: detail.into(),
        })
    }

    /// Build a `400 Bad Request` problem response.
    pub fn bad_request(detail: impl Into<String>) -> Response {
        problem(StatusCode::BAD_REQUEST, &ProblemDetail {
            status: 400,
            title: "Bad Request",
            detail: detail.into(),
        })
    }

    /// Build a `500 Internal Server Error` problem response.
    ///
    /// Keep `detail` free of internal specifics — it reaches the client.
    pub fn internal_error(detail: impl Into<String>) -> Response {
        problem(StatusCode::INTERNAL_SERVER_ERROR, &ProblemDetail {
            status: 500,
            title: "Internal Server Error",
            detail: detail.into(),
        })
    }
}

/// The RFC 7807 media type (§6.1): clients tell a problem from a payload by it.
const PROBLEM_JSON: &str = "application/problem+json";

/// A problem body as a response with `status` and the problem media type.
/// An RFC 9457 problem (`application/problem+json`) with extension members, in the
/// shape kernway-ui's backend contract (section 3) uses: `type`, `title`, `status`, `detail`, and for `422` an `errors`
/// list `{ path, code, params }`. Other members go in with [`with`](Self::with).
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Problem {
    /// A URI naming the problem type; `about:blank` when the status says it all.
    #[serde(rename = "type")]
    pub kind: String,
    /// Short summary, the same for every occurrence of the type.
    pub title: String,
    /// The HTTP status.
    pub status: u16,
    /// This occurrence, for a person.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    /// Extension members (`errors`, `version`…).
    #[serde(flatten)]
    pub extensions: Map<String, Value>,
}

impl Problem {
    /// A problem with `status` and `title`, type `about:blank`.
    #[must_use]
    pub fn new(status: u16, title: &str) -> Self {
        Self { kind: "about:blank".into(), title: title.into(), status, detail: None, extensions: Map::new() }
    }

    /// Set the occurrence detail.
    #[must_use]
    pub fn detail(mut self, detail: impl Into<String>) -> Self {
        self.detail = Some(detail.into());
        self
    }

    /// Set the type URI.
    #[must_use]
    pub fn kind(mut self, uri: impl Into<String>) -> Self {
        self.kind = uri.into();
        self
    }

    /// Add an extension member.
    #[must_use]
    pub fn with(mut self, key: &str, value: impl Serialize) -> Self {
        self.extensions.insert(key.into(), serde_json::to_value(value).unwrap_or(Value::Null));
        self
    }

    /// `400`: parameters the endpoint does not accept.
    #[must_use]
    pub fn bad_request(detail: impl Into<String>) -> Self {
        Self::new(400, "Bad Request").detail(detail)
    }

    /// `404`: no such record.
    #[must_use]
    pub fn not_found(detail: impl Into<String>) -> Self {
        Self::new(404, "Not Found").detail(detail)
    }

    /// `409`: the record changed since the client read it — its `version` is now
    /// `current`. kernway-ui keeps what the user typed and offers a reload.
    #[must_use]
    pub fn version_conflict(current: i64) -> Self {
        Self::new(409, "Conflict").detail("the record was changed by someone else").with("version", current)
    }

    /// `422`: the data breaks the rules; `errors` are `{ path, code, params }`
    /// (kernway-validation's `ui_schema::UiError` serializes to exactly that).
    #[must_use]
    pub fn validation<E: Serialize>(errors: &[E]) -> Self {
        Self::new(422, "Validation failed").with("errors", errors)
    }

    /// `500`, with a detail that must not leak internals.
    #[must_use]
    pub fn internal(detail: impl Into<String>) -> Self {
        Self::new(500, "Internal Server Error").detail(detail)
    }
}

impl IntoResponse for Problem {
    fn into_response(self) -> Response {
        problem(StatusCode(self.status), &self)
    }
}


fn problem<T: Serialize>(status: StatusCode, body: &T) -> Response {
    let r = json(status, body);
    if r.status == status {
        r.content_type(PROBLEM_JSON)
    } else {
        r // the serialize-failure fallback: a plain JSON 500
    }
}

// ============================================================
// Validated<T> — deserialize + validate a request body
// ============================================================

use kernway_validation::{Validate, ValidationErrors};

/// A request body deserialized **and** validated ([`kernway_validation`]).
///
/// [`from_request`](Validated::from_request) parses the JSON body and runs the
/// type's `Validate`; on failure it returns a ready RFC 7807 `400` listing every
/// field error, so a handler is:
///
/// ```rust,ignore
/// let Validated(body) = match Validated::<CreateUser>::from_request(&req) {
///     Ok(v) => v,
///     Err(resp) => return resp,   // 400 with the field errors
/// };
/// // `body` is now known-valid
/// ```
pub struct Validated<T>(pub T);

impl<T: DeserializeOwned + Validate> Validated<T> {
    /// Deserialize the JSON body into `T` and validate it. The `Err` is a finished
    /// `400` response — a malformed body is a plain problem, a validation failure
    /// carries the per-field `errors`.
    ///
    /// # Errors
    /// Returns a `400` [`Response`] when the body is not valid JSON for `T` or fails
    /// validation.
    pub fn from_request(req: &Request) -> Result<Self, Response> {
        let value: T = serde_json::from_slice(req.body_bytes().as_ref())
            .map_err(|e| ProblemDetail::bad_request(format!("invalid JSON body: {e}")))?;
        match value.validate() {
            Ok(()) => Ok(Validated(value)),
            Err(errors) => Err(validation_response(&errors)),
        }
    }
}

impl<T> std::ops::Deref for Validated<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.0
    }
}

/// One field failure in the RFC 7807 `errors` extension member.
#[derive(Serialize)]
struct FieldProblem<'a> {
    field: &'a str,
    message: &'a str,
}

/// RFC 7807 problem with a validation `errors` array (an extension member, §3.2).
#[derive(Serialize)]
struct ValidationProblem<'a> {
    status: u16,
    title: &'static str,
    detail: &'static str,
    errors: Vec<FieldProblem<'a>>,
}

/// A `400` response listing every field failure.
fn validation_response(errors: &ValidationErrors) -> Response {
    let problem = ValidationProblem {
        status: 400,
        title: "Validation Failed",
        detail: "the request body did not pass validation",
        errors: errors
            .errors()
            .iter()
            .map(|e| FieldProblem {
                field: &e.field,
                message: &e.message,
            })
            .collect(),
    };
    self::problem(StatusCode::BAD_REQUEST, &problem)
}

#[cfg(test)]
mod tests {
    #[test]
    fn problems_serialize_as_rfc_9457_with_extensions() {
        let r = crate::Problem::validation(&[serde_json::json!({ "path": "/email", "code": "format", "params": { "format": "email" } })]).into_response();
        assert_eq!(r.status.0, 422);
        assert_eq!(r.headers.get("content-type").unwrap(), "application/problem+json");
        let body: serde_json::Value = serde_json::from_slice(r.body_bytes()).unwrap();
        assert_eq!(body["type"], "about:blank");
        assert_eq!(body["errors"][0]["path"], "/email");
        let c: serde_json::Value = serde_json::from_slice(crate::Problem::version_conflict(8).into_response().body_bytes()).unwrap();
        assert_eq!((c["status"].as_u64(), c["version"].as_i64()), (Some(409), Some(8)));
    }

    use super::*;
    use kernway_core::request::Request;
    use serde::Deserialize;

    // --- Json<T> ---

    #[derive(Serialize, Deserialize, PartialEq, Debug)]
    struct User {
        id: u64,
        name: String,
    }

    #[test]
    fn json_into_response_sets_content_type() {
        let resp = Json(User {
            id: 1,
            name: "Alice".into(),
        })
        .into_response();
        assert_eq!(resp.status.0, 200);
        assert_eq!(
            resp.headers.get("content-type").unwrap(),
            "application/json; charset=utf-8"
        );
    }

    #[test]
    fn json_into_response_body_is_valid_json() {
        let resp = Json(User {
            id: 2,
            name: "Bob".into(),
        })
        .into_response();
        let parsed: User = serde_json::from_slice(resp.body_bytes()).unwrap();
        assert_eq!(
            parsed,
            User {
                id: 2,
                name: "Bob".into()
            }
        );
    }

    #[test]
    fn json_from_request_valid_body() {
        let mut req = Request::new("POST", "/users");
        req.body = br#"{"id":3,"name":"Charlie"}"#.to_vec();
        let Json(user) = Json::<User>::from_request(&req).unwrap();
        assert_eq!(user.id, 3);
        assert_eq!(user.name, "Charlie");
    }

    #[test]
    fn json_from_request_invalid_body_returns_error() {
        let mut req = Request::new("POST", "/users");
        req.body = b"not json".to_vec();
        assert!(Json::<User>::from_request(&req).is_err());
    }

    // --- Validated<T> ---

    #[test]
    fn validated_accepts_valid_and_rejects_invalid_with_field_errors() {
        use kernway_validation::{rules, Validate, ValidationErrors};

        #[derive(serde::Deserialize)]
        struct NewUser {
            name: String,
            email: String,
        }
        impl Validate for NewUser {
            fn validate(&self) -> Result<(), ValidationErrors> {
                let mut errors = ValidationErrors::new();
                if let Err(m) = rules::not_blank(&self.name) {
                    errors.push("name", m);
                }
                if let Err(m) = rules::email(&self.email) {
                    errors.push("email", m);
                }
                errors.into_result()
            }
        }

        // A valid body passes through.
        let mut req = Request::new("POST", "/users");
        req.body = br#"{"name":"Alice","email":"alice@example.com"}"#.to_vec();
        assert!(Validated::<NewUser>::from_request(&req).is_ok());

        // An invalid body → 400 listing every field error.
        let mut bad = Request::new("POST", "/users");
        bad.body = br#"{"name":"","email":"nope"}"#.to_vec();
        let resp = Validated::<NewUser>::from_request(&bad).err().unwrap();
        assert_eq!(resp.status, StatusCode::BAD_REQUEST);
        let body = String::from_utf8_lossy(resp.body_bytes());
        assert!(body.contains("Validation Failed"), "body: {body}");
        assert!(
            body.contains(r#""field":"name""#),
            "name error present: {body}"
        );
        assert!(
            body.contains(r#""field":"email""#),
            "email error present: {body}"
        );

        // A malformed body is a plain 400 problem.
        let mut malformed = Request::new("POST", "/users");
        malformed.body = b"not json".to_vec();
        assert_eq!(
            Validated::<NewUser>::from_request(&malformed)
                .err()
                .unwrap()
                .status,
            StatusCode::BAD_REQUEST
        );
    }

    // --- Path<T> ---

    #[test]
    fn path_extracts_u64() {
        let mut req = Request::new("GET", "/users/42");
        req.path_params.insert("id".to_string(), "42".to_string());
        let Path(id) = Path::<u64>::from_request(&req, "id").unwrap();
        assert_eq!(id, 42u64);
    }

    #[test]
    fn path_missing_param_returns_error() {
        let req = Request::new("GET", "/users/42");
        assert!(Path::<u64>::from_request(&req, "id").is_err());
    }

    #[test]
    fn path_invalid_type_returns_error() {
        let mut req = Request::new("GET", "/users/abc");
        req.path_params.insert("id".to_string(), "abc".to_string());
        assert!(Path::<u64>::from_request(&req, "id").is_err());
    }

    #[test]
    fn path_deref_works() {
        let p = Path(99u32);
        assert_eq!(*p, 99u32);
    }

    // --- ProblemDetail ---

    #[test]
    fn problem_detail_not_found_status_404() {
        let resp = ProblemDetail::not_found("user 42 not found");
        assert_eq!(resp.status.0, 404);
        let body: serde_json::Value = serde_json::from_slice(resp.body_bytes()).unwrap();
        assert_eq!(body["status"], 404);
        assert_eq!(body["title"], "Not Found");
        assert_eq!(body["detail"], "user 42 not found");
    }

    #[test]
    fn problem_detail_bad_request_status_400() {
        let resp = ProblemDetail::bad_request("invalid id");
        assert_eq!(resp.status.0, 400);
        let body: serde_json::Value = serde_json::from_slice(resp.body_bytes()).unwrap();
        assert_eq!(body["status"], 400);
    }

    #[test]
    fn problem_detail_internal_error_status_500() {
        let resp = ProblemDetail::internal_error("db connection failed");
        assert_eq!(resp.status.0, 500);
    }
}
