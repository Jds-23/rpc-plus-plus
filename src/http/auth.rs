use std::sync::Arc;

use axum::{
    extract::{Request, State},
    http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header},
    middleware::Next,
    response::{IntoResponse, Response},
};
use subtle::{Choice, ConstantTimeEq};
use tracing::warn;

use crate::{
    config::AuthSettings,
    jsonrpc::{JSONRPC_INVALID_REQUEST, rpc_error_body},
    proxy::reply::Reply,
};

pub(crate) const X_API_KEY: HeaderName = HeaderName::from_static("x-api-key");

pub(crate) type ApiKeys = Arc<[String]>;

pub(crate) fn api_keys(settings: AuthSettings) -> Option<ApiKeys> {
    (!settings.api_keys.is_empty()).then(|| settings.api_keys.into())
}

pub(crate) async fn require_api_key(
    State(keys): State<ApiKeys>,
    request: Request,
    next: Next,
) -> Response {
    let reason = match submitted_key(request.headers()) {
        Some(key) if is_known(&keys, key) => return next.run(request).await,
        Some(_) => "unknown_key",
        None => "missing_key",
    };

    warn!(event = "auth_rejected", reason);
    unauthorized()
}

fn submitted_key(headers: &HeaderMap) -> Option<&[u8]> {
    bearer_key(headers).or_else(|| headers.get(X_API_KEY).map(HeaderValue::as_bytes))
}

fn bearer_key(headers: &HeaderMap) -> Option<&[u8]> {
    let value = headers.get(header::AUTHORIZATION)?.as_bytes();
    let scheme_len = value
        .iter()
        .position(|&byte| byte == b' ')
        .unwrap_or(value.len());
    let (scheme, key) = value.split_at(scheme_len);

    scheme
        .eq_ignore_ascii_case(b"bearer")
        .then(|| key.trim_ascii())
}

fn is_known(keys: &[String], submitted: &[u8]) -> bool {
    keys.iter()
        .fold(Choice::from(0), |known, key| {
            known | key.as_bytes().ct_eq(submitted)
        })
        .into()
}

fn unauthorized() -> Response {
    let reply = Reply {
        http_status: StatusCode::UNAUTHORIZED,
        body: rpc_error_body(JSONRPC_INVALID_REQUEST, "unauthorized"),
    };
    ([(header::WWW_AUTHENTICATE, "Bearer")], reply).into_response()
}
