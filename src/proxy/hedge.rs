use std::sync::Arc;

use futures_util::stream::{FuturesUnordered, StreamExt};
use tokio::time::Instant;
use tracing::debug;

use crate::{
    observer::snapshot::HedgeSnapshot,
    proxy::{Deadline, Failure, keep_failure},
    upstream::{Upstream, call::CallError},
};

pub(super) struct Start<'a> {
    pub index: usize,
    pub cause: Cause<'a>,
}

#[derive(Clone, Copy)]
pub(super) enum Cause<'a> {
    First,
    Hedge { overtaken: &'a Upstream },
    Failover { from: &'a Upstream },
    NullResult,
}

pub(super) struct Won<'a, T> {
    pub index: usize,
    pub cause: Cause<'a>,
    pub answer: T,
}

pub(super) struct Raced<'a, T> {
    pub result: Result<Won<'a, T>, Failure>,
    pub started: usize,
    pub hedge: HedgeSnapshot,
}

pub(super) async fn race<'a, T, F, Fut>(
    ranking: &'a [Arc<Upstream>],
    max_attempt: usize,
    mut null_retries: u64,
    deadline: Option<Deadline>,
    is_null: impl Fn(&T) -> bool,
    mut call: F,
) -> Raced<'a, T>
where
    F: FnMut(&'a Upstream, Start<'a>) -> Fut,
    Fut: Future<Output = Result<T, CallError>>,
{
    let limit = ranking.len().min(max_attempt);
    let expired = || deadline.filter(Deadline::passed);
    let launch = |call: &mut F, index: usize, cause: Cause<'a>| {
        let pending = call(&ranking[index], Start { index, cause });
        async move { (index, cause, pending.await) }
    };

    let mut inflight = FuturesUnordered::new();
    let mut next = 0;
    let mut last_start = Instant::now();
    let mut hedge = HedgeSnapshot { started: 0, won: 0 };
    let mut held_null = None;
    let mut last_failure = None;
    let mut final_failure = None;

    if limit > 0 && expired().is_none() {
        inflight.push(launch(&mut call, 0, Cause::First));
        next = 1;
    }

    let result = loop {
        let more = next < limit
            && final_failure.is_none()
            && (held_null.is_none() || null_retries > 0)
            && expired().is_none();
        if inflight.is_empty() && !more {
            break held_null.ok_or_else(|| {
                final_failure
                    .map(Failure::Call)
                    .or_else(|| expired().map(|deadline| deadline.error()))
                    .or(last_failure.map(Failure::Call))
                    .unwrap_or(Failure::NoUpstream)
            });
        }
        let hedge_after = ranking[next - 1].hedge_after();
        let hedge_at = last_start + hedge_after;
        let hedges = more && deadline.is_none_or(|deadline| !deadline.passed_by(hedge_at));

        let cause = tokio::select! {
            biased;
            Some((index, cause, result)) = inflight.next() => match result {
                Ok(answer) => {
                    let null = is_null(&answer);
                    let won = Won {
                        index,
                        cause,
                        answer,
                    };
                    if !null {
                        break Ok(won);
                    }
                    held_null.get_or_insert(won);
                    (inflight.is_empty() && null_retries > 0).then_some(Cause::NullResult)
                }
                Err(failure) if !failure.is_retryable() && !failure.is_method_not_found() => {
                    final_failure.get_or_insert(failure);
                    None
                }
                Err(failure) => {
                    keep_failure(&mut last_failure, failure);
                    Some(Cause::Failover { from: ranking[index].as_ref() })
                }
            },
            _ = tokio::time::sleep_until(hedge_at), if hedges => {
                Some(Cause::Hedge { overtaken: ranking[next - 1].as_ref() })
            }
        };

        if let Some(cause) = cause.filter(|_| more && expired().is_none()) {
            if let Cause::Hedge { .. } = cause {
                debug!(
                    event = "hedge_started",
                    attempt = next + 1,
                    upstream = %ranking[next].id(),
                    after_ms = hedge_after.as_millis() as u64,
                );
                hedge.started += 1;
            }
            null_retries -= u64::from(held_null.is_some());
            inflight.push(launch(&mut call, next, cause));
            next += 1;
            last_start = Instant::now();
        }
    };

    hedge.won = u64::from(matches!(
        result,
        Ok(Won {
            cause: Cause::Hedge { .. },
            ..
        })
    ));
    Raced {
        result,
        started: next,
        hedge,
    }
}

#[cfg(test)]
mod tests {
    use std::{
        cell::{Cell, RefCell},
        time::Duration,
    };

    use axum::body::Bytes;
    use reqwest::{Client, StatusCode};

    use super::*;

    #[derive(Clone, Copy)]
    enum Verdict {
        Succeeds,
        Fails,
        Final,
        NotFound,
        Null,
    }

    struct Fake {
        name: &'static str,
        latency: Duration,
        verdict: Verdict,
        entered: Cell<usize>,
        finished: Cell<usize>,
    }

    impl Fake {
        async fn call(&self, deadline: Option<Deadline>) -> Result<&'static str, CallError> {
            self.entered.set(self.entered.get() + 1);
            let answered_at = Instant::now() + self.latency;
            if let Some(deadline) = deadline.filter(|deadline| deadline.at < answered_at) {
                tokio::time::sleep_until(deadline.at).await;
                return Err(CallError::Unreachable {
                    error: "timed out".to_string(),
                });
            }
            tokio::time::sleep_until(answered_at).await;
            self.finished.set(self.finished.get() + 1);
            match self.verdict {
                Verdict::Succeeds | Verdict::Null => Ok(self.name),
                Verdict::Fails => Err(CallError::Unreachable {
                    error: self.name.to_string(),
                }),
                Verdict::Final => Err(CallError::RpcError {
                    http_status: StatusCode::OK,
                    code: 3,
                    retryable: false,
                    body: Bytes::new(),
                }),
                Verdict::NotFound => Err(CallError::RpcError {
                    http_status: StatusCode::OK,
                    code: -32601,
                    retryable: false,
                    body: Bytes::new(),
                }),
            }
        }
    }

    const NAMES: [&str; 3] = ["first", "second", "third"];

    fn ranking(lanes: &[(u64, Verdict)], hedge_after: u64) -> (Vec<Arc<Upstream>>, Vec<Fake>) {
        lanes
            .iter()
            .zip(NAMES)
            .map(|(&(latency, verdict), name)| {
                let upstream = Upstream::builder()
                    .label(name)
                    .url(format!("http://{name}.invalid"))
                    .http(Client::new())
                    .hedge_after_in_millis(hedge_after)
                    .build()
                    .expect("upstream build failed");
                let fake = Fake {
                    name,
                    latency: Duration::from_millis(latency),
                    verdict,
                    entered: Cell::new(0),
                    finished: Cell::new(0),
                };
                (Arc::new(upstream), fake)
            })
            .unzip()
    }

    async fn run<'a>(
        ranking: &'a [Arc<Upstream>],
        fakes: &[Fake],
        max_attempt: usize,
    ) -> Raced<'a, &'static str> {
        run_with_null_retries(ranking, fakes, max_attempt, 1).await
    }

    async fn run_with_null_retries<'a>(
        ranking: &'a [Arc<Upstream>],
        fakes: &[Fake],
        max_attempt: usize,
        null_retries: u64,
    ) -> Raced<'a, &'static str> {
        run_until(ranking, fakes, max_attempt, null_retries, None).await
    }

    async fn run_with_deadline<'a>(
        ranking: &'a [Arc<Upstream>],
        fakes: &[Fake],
        limit: u64,
    ) -> Raced<'a, &'static str> {
        let limit = Duration::from_millis(limit);
        let deadline = Deadline {
            at: Instant::now() + limit,
            limit,
        };
        run_until(ranking, fakes, 3, 1, Some(deadline)).await
    }

    async fn run_until<'a>(
        ranking: &'a [Arc<Upstream>],
        fakes: &[Fake],
        max_attempt: usize,
        null_retries: u64,
        deadline: Option<Deadline>,
    ) -> Raced<'a, &'static str> {
        let fake = |name: &str| {
            let fake = fakes.iter().find(|fake| fake.name == name);
            fake.expect("every upstream has a fake")
        };
        race(
            ranking,
            max_attempt,
            null_retries,
            deadline,
            |answer: &&'static str| matches!(fake(answer).verdict, Verdict::Null),
            |upstream, _| fake(upstream.id().as_str()).call(deadline),
        )
        .await
    }

    fn answer(raced: &Raced<'_, &'static str>) -> Result<&'static str, String> {
        raced
            .result
            .as_ref()
            .map(|won| won.answer)
            .map_err(ToString::to_string)
    }

    #[tokio::test(start_paused = true)]
    async fn a_fast_first_upstream_never_hedges() {
        let (ranking, fakes) = ranking(&[(10, Verdict::Succeeds), (10, Verdict::Succeeds)], 50);

        let out = run(&ranking, &fakes, 3).await;

        assert_eq!(answer(&out), Ok("first"), "the original answered in time");
        assert_eq!(out.hedge.started, 0, "the hedge timer never fired");
        assert_eq!(
            fakes[1].entered.get(),
            0,
            "hedging must cost nothing when the first upstream is healthy"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_first_upstream_is_overtaken() {
        let (ranking, fakes) = ranking(&[(200, Verdict::Succeeds), (20, Verdict::Succeeds)], 50);
        let started = Instant::now();

        let out = run(&ranking, &fakes, 3).await;

        assert_eq!(answer(&out), Ok("second"), "the hedge answered first");
        assert_eq!(out.hedge.started, 1, "exactly one extra call was started");
        assert_eq!(out.hedge.won, 1, "and it was the hedge that won");
        assert_eq!(
            started.elapsed(),
            Duration::from_millis(70),
            "50ms of patience, then a 20ms call — not the 200ms the original needed"
        );
        assert_eq!(fakes[0].entered.get(), 1, "the original was started");
        assert_eq!(
            fakes[0].finished.get(),
            0,
            "and dropped mid-flight when the hedge won"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_failure_pulls_the_next_upstream_in_early() {
        let (ranking, fakes) = ranking(&[(5, Verdict::Fails), (10, Verdict::Succeeds)], 50);
        let started = Instant::now();

        let causes = RefCell::new(Vec::new());

        let out = race(
            &ranking,
            3,
            1,
            None,
            |_| false,
            |upstream, start| {
                causes.borrow_mut().push(match start.cause {
                    Cause::First => "first".to_string(),
                    Cause::Hedge { overtaken } => format!("hedge from {}", overtaken.id()),
                    Cause::Failover { from } => format!("failover from {}", from.id()),
                    Cause::NullResult => "null result".to_string(),
                });
                let fake = fakes
                    .iter()
                    .find(|fake| fake.name == upstream.id().as_str());
                fake.expect("every upstream has a fake").call(None)
            },
        )
        .await;

        assert_eq!(answer(&out), Ok("second"), "the retry answered");
        assert_eq!(*causes.borrow(), ["first", "failover from first"]);
        assert_eq!(
            out.hedge.started, 0,
            "a call pulled in by a failure is a retry, not a hedge — the timer never fired"
        );
        assert_eq!(out.hedge.won, 0, "a retry winning is not a hedge winning");
        assert_eq!(
            started.elapsed(),
            Duration::from_millis(15),
            "no waiting for hedge_after once the first upstream has already failed"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn every_upstream_failing_returns_the_last_error() {
        let (ranking, fakes) = ranking(&[(5, Verdict::Fails), (5, Verdict::Fails)], 50);

        let out = run(&ranking, &fakes, 3).await;

        assert_eq!(
            answer(&out),
            Err("second".to_string()),
            "the ranking is exhausted"
        );
        assert_eq!(out.started, 2);
        assert_eq!(out.hedge.started, 0, "both were retries");
    }

    #[tokio::test(start_paused = true)]
    async fn max_attempt_caps_the_calls_hedges_included() {
        let (ranking, fakes) = ranking(
            &[
                (500, Verdict::Succeeds),
                (500, Verdict::Succeeds),
                (10, Verdict::Succeeds),
            ],
            50,
        );

        let out = run(&ranking, &fakes, 2).await;

        assert_eq!(
            answer(&out),
            Ok("first"),
            "nothing faster was allowed to start"
        );
        assert_eq!(out.started, 2);
        assert_eq!(out.hedge.started, 1);
        assert_eq!(
            fakes[2].entered.get(),
            0,
            "the third call would break the cap"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_final_error_with_nothing_in_flight_ends_the_race() {
        let (ranking, fakes) = ranking(&[(5, Verdict::Final), (10, Verdict::Succeeds)], 50);
        let started = Instant::now();

        let out = run(&ranking, &fakes, 3).await;

        assert!(
            matches!(
                out.result,
                Err(Failure::Call(CallError::RpcError { code: 3, .. }))
            ),
            "a revert is the answer every upstream would give"
        );
        assert_eq!(started.elapsed(), Duration::from_millis(5));
        assert_eq!(fakes[1].entered.get(), 0, "nothing else was started");
    }

    #[tokio::test(start_paused = true)]
    async fn a_final_error_waits_for_the_legs_still_running() {
        let (ranking, fakes) = ranking(&[(200, Verdict::Succeeds), (10, Verdict::Final)], 50);
        let started = Instant::now();

        let out = run(&ranking, &fakes, 3).await;

        assert_eq!(
            answer(&out),
            Ok("first"),
            "the hedge's final error threw away the original, which was still running"
        );
        assert_eq!(started.elapsed(), Duration::from_millis(200));
        assert_eq!(out.hedge.started, 1);
        assert_eq!(out.hedge.won, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_final_error_starts_no_new_call() {
        let (ranking, fakes) = ranking(
            &[
                (200, Verdict::Succeeds),
                (10, Verdict::Final),
                (10, Verdict::Succeeds),
            ],
            50,
        );

        let out = run(&ranking, &fakes, 3).await;

        assert_eq!(answer(&out), Ok("first"));
        assert_eq!(out.started, 2);
        assert_eq!(
            fakes[2].entered.get(),
            0,
            "after a final error the race only waits for the calls it already made"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_final_error_outlives_a_later_retryable_one() {
        let (ranking, fakes) = ranking(&[(200, Verdict::Fails), (10, Verdict::Final)], 50);

        let out = run(&ranking, &fakes, 3).await;

        assert!(
            matches!(
                out.result,
                Err(Failure::Call(CallError::RpcError { code: 3, .. }))
            ),
            "the caller gets the upstream's own answer, not the timeout that came after it"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_missing_method_pulls_the_next_upstream_in_early() {
        let (ranking, fakes) = ranking(&[(5, Verdict::NotFound), (10, Verdict::Succeeds)], 50);
        let started = Instant::now();

        let out = run(&ranking, &fakes, 3).await;

        assert_eq!(answer(&out), Ok("second"));
        assert_eq!(started.elapsed(), Duration::from_millis(15));
        assert_eq!(out.hedge.started, 0, "a failover, not a hedge");
    }

    #[tokio::test(start_paused = true)]
    async fn a_hedge_without_the_method_still_starts_the_next_upstream() {
        let (ranking, fakes) = ranking(
            &[
                (500, Verdict::Succeeds),
                (10, Verdict::NotFound),
                (10, Verdict::Succeeds),
            ],
            50,
        );
        let started = Instant::now();

        let out = run(&ranking, &fakes, 3).await;

        assert_eq!(answer(&out), Ok("third"));
        assert_eq!(started.elapsed(), Duration::from_millis(70));
    }

    #[tokio::test(start_paused = true)]
    async fn a_missing_method_never_hides_another_failure() {
        for (lanes, expected) in [
            ([Verdict::NotFound, Verdict::NotFound], Some(-32601)),
            ([Verdict::NotFound, Verdict::Fails], None),
            ([Verdict::Fails, Verdict::NotFound], None),
            ([Verdict::NotFound, Verdict::Final], Some(3)),
        ] {
            let (ranking, fakes) = ranking(&lanes.map(|verdict| (5, verdict)), 50);

            let out = run(&ranking, &fakes, 3).await;

            let code = match out.result {
                Err(Failure::Call(CallError::RpcError { code, .. })) => Some(code),
                Err(Failure::Call(CallError::Unreachable { .. })) => None,
                _ => panic!("every upstream failed"),
            };
            assert_eq!(code, expected);
            assert_eq!(out.started, 2);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_missing_method_after_a_final_error_starts_no_new_call() {
        let (ranking, fakes) = ranking(
            &[
                (200, Verdict::NotFound),
                (10, Verdict::Final),
                (10, Verdict::Succeeds),
            ],
            50,
        );

        let out = run(&ranking, &fakes, 3).await;

        assert!(matches!(
            out.result,
            Err(Failure::Call(CallError::RpcError { code: 3, .. }))
        ));
        assert_eq!(fakes[2].entered.get(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_null_starts_the_next_upstream_at_once() {
        let (ranking, fakes) = ranking(&[(5, Verdict::Null), (10, Verdict::Succeeds)], 50);
        let started = Instant::now();

        let out = run(&ranking, &fakes, 3).await;

        assert_eq!(answer(&out), Ok("second"));
        assert_eq!(started.elapsed(), Duration::from_millis(15));
        assert_eq!(out.hedge.started, 0, "a null is not a hedge");
    }

    #[tokio::test(start_paused = true)]
    async fn a_null_waits_for_the_running_call_and_starts_none() {
        let (ranking, fakes) = ranking(
            &[
                (90, Verdict::Succeeds),
                (10, Verdict::Null),
                (10, Verdict::Succeeds),
            ],
            50,
        );
        let started = Instant::now();

        let out = run(&ranking, &fakes, 3).await;

        assert_eq!(answer(&out), Ok("first"));
        assert_eq!(started.elapsed(), Duration::from_millis(90));
        assert_eq!(out.started, 2);
        assert_eq!(out.hedge.won, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_null_does_not_restart_the_hedge_timer() {
        let (ranking, fakes) = ranking(
            &[
                (60, Verdict::Null),
                (500, Verdict::Succeeds),
                (10, Verdict::Succeeds),
            ],
            50,
        );
        let started = Instant::now();

        let out = run(&ranking, &fakes, 3).await;

        assert_eq!(answer(&out), Ok("third"));
        assert_eq!(
            started.elapsed(),
            Duration::from_millis(110),
            "50ms after the second call started, plus a 10ms call"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn the_hedge_timer_spends_the_null_budget() {
        for (null_retries, expected_started) in [(1, 2), (2, 3)] {
            let (ranking, fakes) = ranking(
                &[
                    (5, Verdict::Null),
                    (500, Verdict::Null),
                    (500, Verdict::Null),
                ],
                50,
            );

            let out = run_with_null_retries(&ranking, &fakes, 3, null_retries).await;

            assert_eq!(answer(&out), Ok("first"), "the first null is kept");
            assert_eq!(out.started, expected_started);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn starts_before_the_first_null_leave_the_budget_whole() {
        let (ranking, fakes) = ranking(
            &[
                (5, Verdict::Fails),
                (5, Verdict::Null),
                (5, Verdict::Succeeds),
            ],
            50,
        );

        let out = run(&ranking, &fakes, 3).await;

        assert_eq!(answer(&out), Ok("third"));
    }

    #[tokio::test(start_paused = true)]
    async fn a_failure_after_a_null_spends_the_null_budget() {
        for (null_retries, expected) in [(1, "first"), (2, "third")] {
            let (ranking, fakes) = ranking(
                &[
                    (5, Verdict::Null),
                    (5, Verdict::Fails),
                    (5, Verdict::Succeeds),
                ],
                50,
            );

            let out = run_with_null_retries(&ranking, &fakes, 3, null_retries).await;

            assert_eq!(answer(&out), Ok(expected));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_null_beats_every_failure() {
        for failure in [Verdict::Fails, Verdict::Final, Verdict::NotFound] {
            for lanes in [
                [(5, Verdict::Null), (5, failure)],
                [(90, Verdict::Null), (10, failure)],
                [(90, failure), (10, Verdict::Null)],
            ] {
                let (ranking, fakes) = ranking(&lanes, 50);

                let out = run(&ranking, &fakes, 3).await;

                let null = lanes
                    .iter()
                    .position(|(_, verdict)| matches!(verdict, Verdict::Null))
                    .expect("one lane is null");
                assert_eq!(answer(&out), Ok(NAMES[null]));
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_null_after_a_final_error_starts_no_new_call() {
        let (ranking, fakes) = ranking(
            &[
                (90, Verdict::Null),
                (10, Verdict::Final),
                (10, Verdict::Succeeds),
            ],
            50,
        );

        let out = run(&ranking, &fakes, 3).await;

        assert_eq!(answer(&out), Ok("first"));
        assert_eq!(fakes[2].entered.get(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_hedge_wins_only_when_its_own_reply_is_returned() {
        for (lanes, expected, won) in [
            ([(90, Verdict::Fails), (10, Verdict::Null)], "second", 1),
            ([(60, Verdict::Null), (20, Verdict::Null)], "first", 0),
        ] {
            let (ranking, fakes) = ranking(&lanes, 50);

            let out = run(&ranking, &fakes, 3).await;

            assert_eq!(answer(&out), Ok(expected));
            assert_eq!(out.hedge.started, 1);
            assert_eq!(out.hedge.won, won);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn two_slow_calls_end_at_the_deadline() {
        let (ranking, fakes) = ranking(&[(500, Verdict::Succeeds), (500, Verdict::Succeeds)], 50);
        let started = Instant::now();

        let out = run_with_deadline(&ranking, &fakes, 100).await;

        assert_eq!(
            answer(&out),
            Err("request deadline of 100 ms expired".to_string())
        );
        assert_eq!(started.elapsed(), Duration::from_millis(100));
        assert_eq!(out.started, 2);
        assert_eq!(out.hedge.started, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn no_hedge_starts_at_or_after_the_deadline() {
        for limit in [40, 50] {
            let (ranking, fakes) =
                ranking(&[(500, Verdict::Succeeds), (10, Verdict::Succeeds)], 50);
            let started = Instant::now();

            let out = run_with_deadline(&ranking, &fakes, limit).await;

            assert!(matches!(out.result, Err(Failure::DeadlineExpired { .. })));
            assert_eq!(started.elapsed(), Duration::from_millis(limit));
            assert_eq!(out.hedge.started, 0);
            assert_eq!(fakes[1].entered.get(), 0);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_null_beats_the_deadline() {
        let (ranking, fakes) = ranking(&[(5, Verdict::Null), (500, Verdict::Succeeds)], 50);
        let started = Instant::now();

        let out = run_with_deadline(&ranking, &fakes, 100).await;

        assert_eq!(answer(&out), Ok("first"));
        assert_eq!(started.elapsed(), Duration::from_millis(100));
    }

    #[tokio::test(start_paused = true)]
    async fn a_final_error_beats_the_deadline() {
        let (ranking, fakes) = ranking(&[(500, Verdict::Succeeds), (10, Verdict::Final)], 50);
        let started = Instant::now();

        let out = run_with_deadline(&ranking, &fakes, 100).await;

        assert!(matches!(
            out.result,
            Err(Failure::Call(CallError::RpcError { code: 3, .. }))
        ));
        assert_eq!(started.elapsed(), Duration::from_millis(100));
    }

    #[tokio::test(start_paused = true)]
    async fn a_failure_at_the_deadline_starts_no_new_call() {
        let (ranking, fakes) = ranking(&[(40, Verdict::Fails), (10, Verdict::Succeeds)], 50);

        let out = run_with_deadline(&ranking, &fakes, 40).await;

        assert!(matches!(out.result, Err(Failure::DeadlineExpired { .. })));
        assert_eq!(out.started, 1);
        assert_eq!(fakes[1].entered.get(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_passed_deadline_starts_nothing() {
        let (ranking, fakes) = ranking(&[(10, Verdict::Succeeds)], 50);

        let out = run_with_deadline(&ranking, &fakes, 0).await;

        assert!(matches!(out.result, Err(Failure::DeadlineExpired { .. })));
        assert_eq!(out.started, 0);
        assert_eq!(fakes[0].entered.get(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn an_empty_chain_starts_nothing() {
        let out = run(&[], &[], 3).await;

        assert!(matches!(out.result, Err(Failure::NoUpstream)));
        assert_eq!(out.started, 0);
    }
}
