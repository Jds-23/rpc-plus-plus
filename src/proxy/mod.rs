pub mod attempt;
mod hedge;
pub(crate) mod reply;
mod singleflight;

use axum::{
    body::Bytes,
    response::{IntoResponse, Response},
};
use reqwest::StatusCode;
use std::{
    fmt,
    sync::Arc,
    time::{Duration, Instant},
};
use tracing::{Instrument, Span, debug, error, info, info_span, instrument::Instrumented, warn};
use uuid::Uuid;

use crate::{
    decider::Decider,
    jsonrpc::{
        JSONRPC_INTERNAL_ERROR, Shape, dedup_key, is_write_method, method_label, readdress,
        request_id, shape,
    },
    observer::{Observer, snapshot::HedgeSnapshot},
    proxy::{
        attempt::try_once,
        hedge::{Cause, Won, race},
        reply::Reply,
        singleflight::{Role, SingleFlight},
    },
    upstream::{Upstream, UpstreamId, call::CallError},
};

const DEFAULT_MAX_ATTEMPT: u64 = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RequestId(Uuid);

impl RequestId {
    fn random() -> Self {
        RequestId(Uuid::new_v4())
    }
}

impl fmt::Display for RequestId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}
const DEFAULT_RETRY_AFTER: Duration = Duration::ZERO;

pub struct Pipeline {
    core: Arc<Core>,
    flights: Option<SingleFlight<Reply>>,
}

struct Core {
    observer: Arc<dyn Observer>,
    decider: Arc<dyn Decider>,
    max_attempt: usize,
    retry_after: Duration,
    dispatch: Dispatch,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Dispatch {
    #[default]
    Sequential,
    Hedged,
}

struct Finished<'c> {
    result: Result<Answered<'c>, Failure>,
    tried: Vec<&'c UpstreamId>,
    hedge: Option<HedgeSnapshot>,
}

struct Answered<'c> {
    reply: Reply,
    upstream: &'c UpstreamId,
}

#[derive(Debug, thiserror::Error)]
enum Failure {
    #[error("no upstream available")]
    NoUpstream,
    #[error(transparent)]
    Call(CallError),
}

#[derive(Debug, thiserror::Error)]
pub enum BuildError {
    #[error("max_attempt must be at least 1")]
    ZeroMaxAttempt,
}

#[bon::bon]
impl Pipeline {
    #[builder]
    pub fn new(
        decider: Arc<dyn Decider>,
        observer: Arc<dyn Observer>,
        #[builder(default = DEFAULT_MAX_ATTEMPT)] max_attempt: u64,
        #[builder(default = DEFAULT_RETRY_AFTER)] retry_after: Duration,
        #[builder(default)] dispatch: Dispatch,
        #[builder(default)] dedup: bool,
    ) -> Result<Self, BuildError> {
        if max_attempt == 0 {
            return Err(BuildError::ZeroMaxAttempt);
        }
        Ok(Self {
            core: Arc::new(Core {
                decider,
                observer,
                max_attempt: max_attempt as usize,
                retry_after,
                dispatch,
            }),
            flights: dedup.then(SingleFlight::default),
        })
    }
}

impl Pipeline {
    pub fn is_ready(&self) -> bool {
        self.core.decider.ready()
    }

    pub async fn proxy(&self, chain: &str, body: Bytes) -> Response {
        let request_id = RequestId::random();
        let span = info_span!("proxy", %request_id, chain);
        self.proxy_inner(body, request_id).instrument(span).await
    }

    async fn proxy_inner(&self, body: Bytes, request_id: RequestId) -> Response {
        let received_at = Instant::now();
        debug!(event = "request_received", body_bytes = body.len());
        match shape(&body) {
            Shape::Batch => {
                warn!(event = "batch_rejected", body_bytes = body.len());
                StatusCode::BAD_REQUEST.into_response()
            }
            Shape::Single => {
                let reply = match &self.flights {
                    Some(flights) => self.coalesce(flights, request_id, body, received_at).await,
                    None => self.core.start(body, received_at).await,
                };
                reply.into_response()
            }
            Shape::Malformed => {
                warn!(event = "batch_malformed", body_bytes = body.len());
                StatusCode::BAD_REQUEST.into_response()
            }
        }
    }

    async fn coalesce(
        &self,
        flights: &SingleFlight<Reply>,
        me: RequestId,
        body: Bytes,
        received_at: Instant,
    ) -> Reply {
        let (Some(key), Some(id)) = (dedup_key(&body), request_id(&body)) else {
            return self.core.start(body, received_at).await;
        };

        let core = self.core.clone();
        let leader_body = body.clone();
        let (flight, role) = flights.join(
            key,
            me,
            in_leader_span(move || core.start(leader_body, received_at)),
        );

        match role {
            Role::Leader => flight.await,
            Role::Follower { leader } => {
                info!(event = "request_coalesced", leader_request_id = %leader);
                let reply = flight.await;
                match readdress(&reply.body, &id) {
                    Some(body) => {
                        self.core.observer.record_coalesced();
                        Reply { body, ..reply }
                    }
                    None => {
                        warn!(event = "readdress_failed", leader_request_id = %leader);
                        self.core.start(body, received_at).await
                    }
                }
            }
        }
    }
}

async fn run(
    core: Arc<Core>,
    ranking: Vec<Arc<Upstream>>,
    body: Bytes,
    received_at: Instant,
) -> Reply {
    let method = method_label(&body);
    let finished = match (core.dispatch, is_write_method(method)) {
        (_, true) => core.send_once(&ranking, &body, method).await,
        (Dispatch::Hedged, false) => core.race(&ranking, &body, method).await,
        (Dispatch::Sequential, false) => core.walk(&ranking, &body, method).await,
    };
    core.observer.record_request(
        method,
        finished.result.is_ok(),
        finished.tried.len(),
        received_at.elapsed(),
    );
    finish(finished, received_at)
}

impl Core {
    fn start(
        self: &Arc<Self>,
        body: Bytes,
        received_at: Instant,
    ) -> impl Future<Output = Reply> + Send + use<> {
        let ranking = self.decider.decide(self.max_attempt);
        run(self.clone(), ranking, body, received_at)
    }

    async fn walk<'c>(
        &self,
        ranking: &'c [Arc<Upstream>],
        body: &Bytes,
        method: &str,
    ) -> Finished<'c> {
        let mut tried: Vec<&UpstreamId> = Vec::with_capacity(ranking.len());

        let mut last_failure: Option<CallError> = None;

        for upstream in ranking {
            if tried.len() >= self.max_attempt {
                break;
            }
            if let Some(from) = tried.last() {
                self.observer.record_failover(from);
                tokio::time::sleep(self.retry_after).await;
            }
            tried.push(upstream.id());

            match try_once(
                self.observer.as_ref(),
                upstream,
                body,
                method,
                tried.len() as u64,
                false,
            )
            .await
            {
                Ok(reply) => {
                    return Finished {
                        result: Ok(Answered {
                            reply,
                            upstream: upstream.id(),
                        }),
                        tried,
                        hedge: None,
                    };
                }
                Err(failure) => {
                    let retryable = failure.is_retryable();
                    last_failure = Some(failure);
                    if !retryable {
                        break;
                    }
                }
            }
        }

        Finished {
            result: Err(last_failure.map_or(Failure::NoUpstream, Failure::Call)),
            tried,
            hedge: None,
        }
    }

    async fn send_once<'c>(
        &self,
        ranking: &'c [Arc<Upstream>],
        body: &Bytes,
        method: &str,
    ) -> Finished<'c> {
        let no_hedge =
            (self.dispatch == Dispatch::Hedged).then_some(HedgeSnapshot { started: 0, won: 0 });
        let Some(upstream) = ranking.first() else {
            return Finished {
                result: Err(Failure::NoUpstream),
                tried: Vec::new(),
                hedge: no_hedge,
            };
        };
        let result = try_once(self.observer.as_ref(), upstream, body, method, 1, false).await;

        Finished {
            result: result
                .map(|reply| Answered {
                    reply,
                    upstream: upstream.id(),
                })
                .map_err(Failure::Call),
            tried: vec![upstream.id()],
            hedge: no_hedge,
        }
    }

    async fn race<'c>(
        &self,
        ranking: &'c [Arc<Upstream>],
        body: &Bytes,
        method: &str,
    ) -> Finished<'c> {
        let raced = race(ranking, self.max_attempt, |upstream, start| {
            let hedge = match start.cause {
                Cause::First => false,
                Cause::Hedge { overtaken } => {
                    self.observer.record_hedge(overtaken.id(), upstream.id());
                    true
                }
                Cause::Failover { from } => {
                    self.observer.record_failover(from.id());
                    false
                }
            };
            try_once(
                self.observer.as_ref(),
                upstream,
                body,
                method,
                start.index as u64 + 1,
                hedge,
            )
        })
        .await;
        if let Ok(Won {
            index,
            cause: Cause::Hedge { overtaken },
            ..
        }) = &raced.result
        {
            self.observer
                .record_hedge_win(overtaken.id(), ranking[*index].id());
        }

        Finished {
            result: raced.result.map(|Won { index, answer, .. }| Answered {
                reply: answer,
                upstream: ranking[index].id(),
            }),
            tried: ranking[..raced.started].iter().map(|u| u.id()).collect(),
            hedge: Some(raced.hedge),
        }
    }
}

fn finish(finished: Finished<'_>, received_at: Instant) -> Reply {
    let Finished {
        result,
        tried,
        hedge,
    } = finished;
    let hedges = hedge.map(|hedge| hedge.started);
    let hedge_won = hedge.map(|hedge| hedge.won > 0);

    match result {
        Ok(Answered { reply, upstream }) => {
            info!(
                event = "request_completed",
                attempts = tried.len(),
                upstream = %upstream,
                duration_ms = elapsed_ms(received_at),
                hedges,
                hedge_won,
            );
            reply
        }
        Err(failure) => {
            let error = failure.to_string();

            error!(
                event = "retries_exhausted",
                attempts = tried.len(),
                tried = ?tried,
                duration_ms = elapsed_ms(received_at),
                error = %error,
            );
            match failure {
                Failure::Call(CallError::RpcError {
                    http_status, body, ..
                }) => Reply { http_status, body },
                _ => Reply::rpc_error(JSONRPC_INTERNAL_ERROR, &error),
            }
        }
    }
}

fn in_leader_span<F: Future>(
    make: impl FnOnce() -> F + Send + 'static,
) -> impl FnOnce() -> Instrumented<F> + Send + 'static {
    let span = Span::current();
    move || make().instrument(span)
}

fn elapsed_ms(since: Instant) -> u64 {
    since.elapsed().as_millis() as u64
}
