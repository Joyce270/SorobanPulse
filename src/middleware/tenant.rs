//! Middleware for extracting and validating tenant context from requests.
//!
//! Tenant resolution here is purely header-based and never touches stored
//! credentials. API-key authentication (including SaaS tenant keys) is handled
//! exclusively by the auth middleware against the unified, hashed `api_keys`
//! table; raw keys are never read from or forwarded by this module.

use axum::{
    async_trait,
    extract::{FromRequestParts, Request},
    middleware::Next,
    response::Response,
};
use http::{request::Parts, HeaderName, HeaderValue};
use crate::multi_tenancy::TenantContext;

const TENANT_HEADER: &str = "x-tenant-id";
const USER_HEADER: &str = "x-user-id";
const REQUEST_ID_HEADER: &str = "x-request-id";

/// Maximum accepted length for a caller-supplied request ID. Longer values are
/// ignored so untrusted input cannot bloat logs or response headers.
const MAX_REQUEST_ID_LEN: usize = 128;

/// Normalize an untrusted request ID header value.
///
/// Returns `None` when the value is empty, too long, or contains characters
/// that are unsafe to echo back in headers or logs (control characters,
/// whitespace, or non-ASCII bytes). This keeps secrets and injected content
/// out of downstream logs while preserving opaque, well-formed IDs.
fn sanitize_request_id(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > MAX_REQUEST_ID_LEN {
        return None;
    }
    if !trimmed
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':'))
    {
        return None;
    }
    Some(trimmed.to_string())
}

/// Extract a sanitized request ID from request headers, if present.
fn request_id_from_headers(headers: &http::HeaderMap) -> Option<String> {
    headers
        .get(REQUEST_ID_HEADER)
        .and_then(|h| h.to_str().ok())
        .and_then(sanitize_request_id)
}

/// Attach the request ID to a response so streamed and non-streamed responses
/// carry the same correlation identifier back to the caller.
fn attach_request_id(response: &mut Response, request_id: Option<&str>) {
    if let Some(id) = request_id {
        if let Ok(value) = HeaderValue::from_str(id) {
            response
                .headers_mut()
                .insert(HeaderName::from_static(REQUEST_ID_HEADER), value);
        }
    }
}

/// Extractor for tenant context from request headers
#[derive(Debug, Clone)]
pub struct TenantExtractor(pub TenantContext);

/// Sanitized request identifier propagated through request extensions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestId(pub String);

/// Normalize a raw tenant header value into a safe tenant identifier.
///
/// Untrusted header input is trimmed and rejected when empty or when it
/// contains characters that are not valid in a tenant identifier. Invalid
/// values fall back to the default tenant so downstream query branches always
/// receive a well-formed, non-empty tenant scope.
pub fn sanitize_tenant_header(raw: Option<&str>) -> Option<String> {
    let value = raw?.trim();
    if value.is_empty() {
        return None;
    }
    let valid = value
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.');
    if !valid {
        return None;
    }
    Some(value.to_string())
}

/// Resolve the tenant scope for a request from its headers.
///
/// This is the single entry point used by both the extractor and the
/// middleware so that event export and replay paths apply identical,
/// tenant-safe filtering. Invalid or missing headers resolve to the default
/// tenant rather than an unscoped query.
pub fn resolve_tenant_context(parts: &Parts) -> TenantContext {
    let tenant_header = parts
        .headers
        .get(TENANT_HEADER)
        .and_then(|h| h.to_str().ok());

    let sanitized = sanitize_tenant_header(tenant_header);
    let mut ctx = TenantContext::from_header(sanitized.as_deref());

    if let Some(user_id) = parts
        .headers
        .get(USER_HEADER)
        .and_then(|h| h.to_str().ok())
        .map(|s| s.to_string())
    {
        ctx = ctx.with_user(user_id);
    }

    ctx
}

#[async_trait]
impl<S> FromRequestParts<S> for TenantExtractor
where
    S: Send + Sync,
{
    type Rejection = String;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        Ok(TenantExtractor(resolve_tenant_context(parts)))
    }
}

/// Middleware that extracts tenant context and validates access
pub async fn tenant_context_middleware(
    request: Request,
    next: Next,
) -> Result<Response, String> {
    let (parts, body) = request.into_parts();

    let ctx = resolve_tenant_context(&parts);
    let request_id = request_id_from_headers(&parts.headers);

    let mut request = Request::from_parts(parts, body);
    // Propagate the resolved tenant context and sanitized request ID to
    // downstream handlers so event ingestion can scope idempotency keys to the
    // tenant and correlate retries across process restarts.
    request.extensions_mut().insert(ctx);
    if let Some(id) = request_id.clone() {
        request.extensions_mut().insert(RequestId(id));
    }

    let mut response = next.run(request).await;

    // Propagate the request ID onto the response headers. This applies to
    // streamed bodies as well, since headers are sent before the body stream.
    attach_request_id(&mut response, request_id.as_deref());

    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tenant_header_parsing() {
        let ctx = TenantContext::from_header(Some("test-tenant"));
        assert_eq!(ctx.tenant_id.as_str(), "test-tenant");
    }

    #[test]
    fn default_tenant_when_no_header() {
        let ctx = TenantContext::from_header(None);
        assert!(ctx.tenant_id.is_default());
    }

    #[test]
    fn sanitize_trims_and_accepts_valid_tenant() {
        assert_eq!(sanitize_tenant_header(Some("  acme-1  ")), Some("acme-1".to_string()));
    }

    #[test]
    fn sanitize_rejects_empty_and_invalid_values() {
        assert_eq!(sanitize_tenant_header(Some("   ")), None);
        assert_eq!(sanitize_tenant_header(Some("bad tenant")), None);
        assert_eq!(sanitize_tenant_header(Some("a;b")), None);
        assert_eq!(sanitize_tenant_header(None), None);
    }

    #[test]
    fn invalid_header_falls_back_to_default_tenant() {
        let sanitized = sanitize_tenant_header(Some("bad tenant"));
        let ctx = TenantContext::from_header(sanitized.as_deref());
        assert!(ctx.tenant_id.is_default());
    }

    #[test]
    fn resolve_tenant_context_applies_sanitized_scope() {
        let mut builder = http::Request::builder();
        builder = builder.header(TENANT_HEADER, "  acme-1  ");
        let (parts, _) = builder.body(()).unwrap().into_parts();
        let ctx = resolve_tenant_context(&parts);
        assert_eq!(ctx.tenant_id.as_str(), "acme-1");
    }

    #[test]
    fn resolve_tenant_context_rejects_invalid_header_to_default() {
        let mut builder = http::Request::builder();
        builder = builder.header(TENANT_HEADER, "bad tenant");
        let (parts, _) = builder.body(()).unwrap().into_parts();
        let ctx = resolve_tenant_context(&parts);
        assert!(ctx.tenant_id.is_default());
    }

    #[test]
    fn resolve_tenant_context_without_header_is_default() {
        let (parts, _) = http::Request::builder().body(()).unwrap().into_parts();
        let ctx = resolve_tenant_context(&parts);
        assert!(ctx.tenant_id.is_default());
    }

    #[test]
    fn request_id_is_sanitized_and_rejects_unsafe_values() {
        assert_eq!(sanitize_request_id("  req-123  "), Some("req-123".to_string()));
        assert_eq!(sanitize_request_id(""), None);
        assert_eq!(sanitize_request_id("bad id"), None);
        assert_eq!(sanitize_request_id("bad\nid"), None);
        assert_eq!(sanitize_request_id(&"a".repeat(MAX_REQUEST_ID_LEN + 1)), None);
    }

    #[tokio::test]
    async fn middleware_propagates_tenant_and_request_id() {
        use axum::body::Body;
        use axum::middleware::from_fn;
        use axum::routing::get;
        use axum::Router;
        use tower::ServiceExt;

        async fn handler(req: Request) -> Response {
            let ctx = req
                .extensions()
                .get::<TenantContext>()
                .cloned()
                .expect("tenant context extension");
            let rid = req
                .extensions()
                .get::<RequestId>()
                .cloned()
                .expect("request id extension");
            Response::builder()
                .header("x-seen-tenant", ctx.tenant_id.as_str())
                .header("x-seen-request-id", rid.0)
                .body(Body::empty())
                .unwrap()
        }

        let app = Router::new()
            .route("/", get(handler))
            .layer(from_fn(tenant_context_middleware));

        let request = Request::builder()
            .uri("/")
            .header(TENANT_HEADER, "acme-1")
            .header(REQUEST_ID_HEADER, "req-abc")
            .body(Body::empty())
            .unwrap();

        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.headers().get("x-seen-tenant").unwrap(), "acme-1");
        assert_eq!(response.headers().get("x-seen-request-id").unwrap(), "req-abc");
        assert_eq!(response.headers().get(REQUEST_ID_HEADER).unwrap(), "req-abc");
    }

    #[tokio::test]
    async fn middleware_ignores_unsafe_request_id() {
        use axum::body::Body;
        use axum::middleware::from_fn;
        use axum::routing::get;
        use axum::Router;
        use tower::ServiceExt;

        async fn handler(req: Request) -> Response {
            assert!(req.extensions().get::<RequestId>().is_none());
            Response::new(Body::empty())
        }

        let app = Router::new()
            .route("/", get(handler))
            .layer(from_fn(tenant_context_middleware));

        let request = Request::builder()
            .uri("/")
            .header(REQUEST_ID_HEADER, "bad id")
            .body(Body::empty())
            .unwrap();

        let response = app.oneshot(request).await.unwrap();
        assert!(response.headers().get(REQUEST_ID_HEADER).is_none());
    }
}
