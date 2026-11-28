use std::sync::Arc;

use axum::{
    body::Bytes,
    extract::{Path, State},
    response::{IntoResponse, Response},
};
use reqwest::StatusCode;

use crate::{
    http::chains::Chains,
    jsonrpc::{JSONRPC_INVALID_REQUEST, rpc_error_body},
    proxy::reply::Reply,
};

pub async fn post_rpc(
    State(chains): State<Arc<Chains>>,
    Path(chain): Path<String>,
    body: Bytes,
) -> Response {
    match chains.find(&chain) {
        Some(chain) => chain.pipeline.proxy(&chain.name, body).await,
        None => Reply {
            http_status: StatusCode::NOT_FOUND,
            body: rpc_error_body(JSONRPC_INVALID_REQUEST, "unknown chain"),
        }
        .into_response(),
    }
}
