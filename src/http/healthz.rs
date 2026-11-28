use std::sync::Arc;

use axum::{
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
};

use crate::http::chains::Chains;

pub async fn get_healthz(State(chains): State<Arc<Chains>>) -> Response {
    health(chains.any_ready())
}

pub async fn get_chain_healthz(
    State(chains): State<Arc<Chains>>,
    Path(chain): Path<String>,
) -> Response {
    match chains.find(&chain) {
        Some(chain) => health(chain.pipeline.is_ready()),
        None => (StatusCode::NOT_FOUND, "UNKNOWN CHAIN").into_response(),
    }
}

fn health(ready: bool) -> Response {
    if ready {
        (StatusCode::OK, "OK").into_response()
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "NOT READY").into_response()
    }
}

pub async fn get_livez() -> impl IntoResponse {
    "OK"
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use axum::{
        extract::{Path, State},
        http::StatusCode,
    };

    use crate::{
        decider::Decider,
        http::{
            chains::{Chain, Chains},
            healthz::{get_chain_healthz, get_healthz},
        },
        observer::MetricsObserver,
        proxy::Pipeline,
        upstream::Upstream,
    };

    struct Fixed(bool);

    impl Decider for Fixed {
        fn decide(&self, _max: usize) -> Vec<Arc<Upstream>> {
            Vec::new()
        }

        fn upstream_len(&self) -> usize {
            0
        }

        fn ready(&self) -> bool {
            self.0
        }
    }

    fn chains(entries: &[(&str, u64, bool)]) -> Arc<Chains> {
        Arc::new(Chains::new(
            entries
                .iter()
                .map(|&(name, chain_id, ready)| {
                    let observer = Arc::new(MetricsObserver::new([]));
                    Chain {
                        name: name.into(),
                        chain_id,
                        pipeline: Pipeline::builder()
                            .decider(Arc::new(Fixed(ready)))
                            .observer(observer.clone())
                            .build()
                            .expect("pipeline build failed"),
                        observer,
                    }
                })
                .collect(),
        ))
    }

    async fn chain_status(chains: Arc<Chains>, key: &str) -> StatusCode {
        get_chain_healthz(State(chains), Path(key.to_string()))
            .await
            .status()
    }

    #[tokio::test]
    async fn get_healthz_answers_ok_while_any_chain_is_ready() {
        let response = get_healthz(State(chains(&[("a", 1, false), ("b", 2, true)]))).await;

        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn get_healthz_answers_service_unavailable_when_no_chain_is_ready() {
        let response = get_healthz(State(chains(&[("a", 1, false), ("b", 2, false)]))).await;

        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn a_chain_probe_answers_for_that_chain_alone() {
        let chains = chains(&[("a", 1, false), ("b", 2, true)]);

        assert_eq!(
            chain_status(chains.clone(), "a").await,
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(chain_status(chains.clone(), "b").await, StatusCode::OK);
        assert_eq!(chain_status(chains, "2").await, StatusCode::OK);
    }

    #[tokio::test]
    async fn a_probe_for_an_unknown_chain_is_not_found() {
        let status = chain_status(chains(&[("a", 1, true)]), "nope").await;

        assert_eq!(status, StatusCode::NOT_FOUND);
    }
}
