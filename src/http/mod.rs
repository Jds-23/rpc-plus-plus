use std::sync::Arc;

use axum::{
    Router, middleware,
    routing::{get, post},
};
use prometheus::Registry;
use tower_http::cors::CorsLayer;

use crate::http::{
    auth::{ApiKeys, require_api_key},
    chains::Chains,
    healthz::{get_chain_healthz, get_healthz, get_livez},
    metrics::get_metrics,
    rpc::post_rpc,
};

pub(crate) mod auth;
pub mod chains;
pub(crate) mod cors;
pub mod healthz;
pub mod metrics;
pub mod rpc;

pub(crate) fn build_router(
    chains: Arc<Chains>,
    registry: Arc<Registry>,
    auth: Option<ApiKeys>,
    cors: Option<CorsLayer>,
) -> Router {
    let rpc = match auth {
        Some(keys) => post(post_rpc).layer(middleware::from_fn_with_state(keys, require_api_key)),
        None => post(post_rpc),
    };
    // Not `route_layer`: the OPTIONS preflight lands in the 405 fallback.
    let rpc = match cors {
        Some(cors) => rpc.layer(cors),
        None => rpc,
    };

    Router::new()
        .route("/healthz", get(get_healthz))
        .route("/healthz/{chain}", get(get_chain_healthz))
        .route("/livez", get(get_livez))
        .route("/rpc/{chain}", rpc)
        .with_state(chains)
        .merge(
            Router::new()
                .route("/metrics", get(get_metrics))
                .with_state(registry),
        )
}
