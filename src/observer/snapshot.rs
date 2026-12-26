use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use crate::upstream::DEFAULT_RPC_TIMEOUT_IN_MILLIS;

const MICROS_PER_SEC: u64 = 1_000_000;

pub const BUCKET_BOUNDS_MICROS: [u64; 10] = [
    5_000,
    10_000,
    25_000,
    50_000,
    100_000,
    250_000,
    500_000,
    MICROS_PER_SEC,
    DEFAULT_RPC_TIMEOUT_IN_MILLIS * 1_000,
    5 * MICROS_PER_SEC,
];

const _: () = {
    let mut i = 1;
    while i < BUCKET_BOUNDS_MICROS.len() {
        assert!(BUCKET_BOUNDS_MICROS[i - 1] < BUCKET_BOUNDS_MICROS[i]);
        i += 1;
    }
};

#[derive(Default)]
pub struct UpstreamStats {
    pub success: AtomicU64,
    pub unreachable: AtomicU64,
    pub read_failed: AtomicU64,
    pub error_status: AtomicU64,
    pub rpc_error: AtomicU64,
    pub rpc_caller_fault: AtomicU64,
    pub abandoned: AtomicU64,

    pub retryable_failures: AtomicU64,
    pub cancelled_hedges: AtomicU64,
    pub methods_not_found: AtomicU64,

    pub buckets: [AtomicU64; BUCKET_BOUNDS_MICROS.len()],
    pub duration_micros_total: AtomicU64,
    pub retryable_failures_micros_total: AtomicU64,
    pub cancelled_hedges_micros_total: AtomicU64,
    pub methods_not_found_micros_total: AtomicU64,
}

impl UpstreamStats {
    pub fn snapshot(&self) -> Snapshot {
        Snapshot {
            success: self.success.load(Ordering::Relaxed),
            unreachable: self.unreachable.load(Ordering::Relaxed),
            read_failed: self.read_failed.load(Ordering::Relaxed),
            error_status: self.error_status.load(Ordering::Relaxed),
            rpc_error: self.rpc_error.load(Ordering::Relaxed),
            rpc_caller_fault: self.rpc_caller_fault.load(Ordering::Relaxed),
            abandoned: self.abandoned.load(Ordering::Relaxed),
            retryable_failures: self.retryable_failures.load(Ordering::Relaxed),
            cancelled_hedges: self.cancelled_hedges.load(Ordering::Relaxed),
            methods_not_found: self.methods_not_found.load(Ordering::Relaxed),
            buckets: self
                .buckets
                .each_ref()
                .map(|bucket| bucket.load(Ordering::Relaxed)),
            duration_micros_total: self.duration_micros_total.load(Ordering::Relaxed),
            retryable_failures_micros_total: self
                .retryable_failures_micros_total
                .load(Ordering::Relaxed),
            cancelled_hedges_micros_total: self
                .cancelled_hedges_micros_total
                .load(Ordering::Relaxed),
            methods_not_found_micros_total: self
                .methods_not_found_micros_total
                .load(Ordering::Relaxed),
        }
    }
}

#[derive(Default)]
pub struct Snapshot {
    pub success: u64,
    pub unreachable: u64,
    pub read_failed: u64,
    pub error_status: u64,
    pub rpc_error: u64,
    pub rpc_caller_fault: u64,
    pub abandoned: u64,
    pub retryable_failures: u64,
    pub cancelled_hedges: u64,
    pub methods_not_found: u64,

    pub buckets: [u64; BUCKET_BOUNDS_MICROS.len()],
    pub duration_micros_total: u64,
    pub retryable_failures_micros_total: u64,
    pub cancelled_hedges_micros_total: u64,
    pub methods_not_found_micros_total: u64,
}

/// Hedges between one ordered pair of upstreams.
#[derive(Default)]
pub struct HedgeStats {
    pub started: AtomicU64,
    pub won: AtomicU64,
}

impl HedgeStats {
    pub fn snapshot(&self) -> HedgeSnapshot {
        HedgeSnapshot {
            started: self.started.load(Ordering::Relaxed),
            won: self.won.load(Ordering::Relaxed),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HedgeSnapshot {
    pub started: u64,
    pub won: u64,
}

/// Past the last bound only `+Inf` counts it, like the duration ladder.
pub const ATTEMPT_BOUNDS: [u64; 5] = [1, 2, 3, 5, 10];

/// Requests that ran their own ranking. Followers of a flight are not here.
#[derive(Default)]
pub struct RequestStats {
    pub answered: AtomicU64,
    pub failed: AtomicU64,
    pub attempt_buckets: [AtomicU64; ATTEMPT_BOUNDS.len()],
    pub attempts_total: AtomicU64,
    pub duration_buckets: [AtomicU64; BUCKET_BOUNDS_MICROS.len()],
    pub duration_micros_total: AtomicU64,
}

impl RequestStats {
    pub fn snapshot(&self) -> RequestSnapshot {
        RequestSnapshot {
            answered: self.answered.load(Ordering::Relaxed),
            failed: self.failed.load(Ordering::Relaxed),
            attempt_buckets: self
                .attempt_buckets
                .each_ref()
                .map(|bucket| bucket.load(Ordering::Relaxed)),
            attempts_total: self.attempts_total.load(Ordering::Relaxed),
            duration_buckets: self
                .duration_buckets
                .each_ref()
                .map(|bucket| bucket.load(Ordering::Relaxed)),
            duration_micros_total: self.duration_micros_total.load(Ordering::Relaxed),
        }
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct RequestSnapshot {
    pub answered: u64,
    pub failed: u64,
    pub attempt_buckets: [u64; ATTEMPT_BOUNDS.len()],
    pub attempts_total: u64,
    pub duration_buckets: [u64; BUCKET_BOUNDS_MICROS.len()],
    pub duration_micros_total: u64,
}

pub struct Diff {
    success: u64,
    unreachable: u64,
    read_failed: u64,
    error_status: u64,
    rpc_error: u64,
    rpc_caller_fault: u64,
    abandoned: u64,
    retryable_failures: u64,
    cancelled_hedges: u64,
    methods_not_found: u64,
    duration_micros: u64,
    retryable_failures_micros: u64,
    cancelled_hedges_micros: u64,
    methods_not_found_micros: u64,
}

impl Diff {
    pub fn error(&self) -> u64 {
        self.error_status + self.read_failed + self.unreachable + self.rpc_error
    }
    pub fn success(&self) -> u64 {
        (self.success + self.rpc_caller_fault).saturating_sub(self.methods_not_found)
    }
    pub fn answered(&self) -> u64 {
        self.error() + self.success()
    }
    pub fn calls(&self) -> u64 {
        (self.answered() + self.abandoned).saturating_sub(self.cancelled_hedges)
    }
    pub fn error_rate(&self) -> f64 {
        let answered = self.answered();
        if answered == 0 {
            0.0
        } else {
            self.error() as f64 / answered as f64
        }
    }
    /// The mean time of every counted call, with each retryable failure's own time left out, plus
    /// `penalty` times the share of answered calls that failed retryably. An abandoned call
    /// has no outcome, so it counts toward the mean but not toward the failure share.
    pub fn latency_score(&self, penalty: Duration) -> Option<Duration> {
        let calls = self.calls();
        if calls == 0 {
            return None;
        }
        let measured_micros = self
            .duration_micros
            .saturating_sub(self.retryable_failures_micros)
            .saturating_sub(self.cancelled_hedges_micros)
            .saturating_sub(self.methods_not_found_micros);
        let retryable_failures_cost_micros = self
            .retryable_failures
            .saturating_mul(penalty.as_micros() as u64)
            .checked_div(self.answered())
            .unwrap_or(0);
        Some(Duration::from_micros(
            (measured_micros / calls).saturating_add(retryable_failures_cost_micros),
        ))
    }
}

impl Snapshot {
    pub fn diff(&self, base: &Self) -> Diff {
        let d = |f: fn(&Self) -> u64| f(self).saturating_sub(f(base));
        Diff {
            success: d(|diff| diff.success),
            unreachable: d(|diff| diff.unreachable),
            read_failed: d(|diff| diff.read_failed),
            error_status: d(|diff| diff.error_status),
            rpc_error: d(|diff| diff.rpc_error),
            rpc_caller_fault: d(|diff| diff.rpc_caller_fault),
            abandoned: d(|diff| diff.abandoned),
            retryable_failures: d(|diff| diff.retryable_failures),
            cancelled_hedges: d(|diff| diff.cancelled_hedges),
            methods_not_found: d(|diff| diff.methods_not_found),
            duration_micros: d(|diff| diff.duration_micros_total),
            retryable_failures_micros: d(|diff| diff.retryable_failures_micros_total),
            cancelled_hedges_micros: d(|diff| diff.cancelled_hedges_micros_total),
            methods_not_found_micros: d(|diff| diff.methods_not_found_micros_total),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PENALTY: Duration = Duration::from_secs(3);

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    #[derive(Default)]
    struct Calls(Snapshot);

    impl Calls {
        fn ok(mut self, n: u64, each: Duration) -> Self {
            self.0.success += n;
            self.0.duration_micros_total += n * each.as_micros() as u64;
            self
        }

        fn client_errors(mut self, n: u64, each: Duration) -> Self {
            self.0.error_status += n;
            self.0.duration_micros_total += n * each.as_micros() as u64;
            self
        }

        fn abandoned(mut self, n: u64, each: Duration) -> Self {
            self.0.abandoned += n;
            self.0.duration_micros_total += n * each.as_micros() as u64;
            self
        }

        fn cancelled_hedges(mut self, n: u64, each: Duration) -> Self {
            let micros = n * each.as_micros() as u64;
            self.0.abandoned += n;
            self.0.cancelled_hedges += n;
            self.0.duration_micros_total += micros;
            self.0.cancelled_hedges_micros_total += micros;
            self
        }

        fn methods_not_found(mut self, n: u64, each: Duration) -> Self {
            let micros = n * each.as_micros() as u64;
            self.0.rpc_caller_fault += n;
            self.0.methods_not_found += n;
            self.0.duration_micros_total += micros;
            self.0.methods_not_found_micros_total += micros;
            self
        }

        fn retryable_failures(mut self, n: u64, each: Duration) -> Self {
            let micros = n * each.as_micros() as u64;
            self.0.error_status += n;
            self.0.retryable_failures += n;
            self.0.duration_micros_total += micros;
            self.0.retryable_failures_micros_total += micros;
            self
        }

        fn window(self) -> Diff {
            self.0.diff(&Snapshot::default())
        }
    }

    #[test]
    fn a_slow_now_is_not_hidden_by_a_fast_past() {
        let baseline = Calls::default().ok(1000, ms(10)).0;
        let current = Calls::default().ok(1000, ms(10)).ok(50, ms(800)).0;

        assert_eq!(
            current.diff(&baseline).latency_score(PENALTY),
            Some(ms(800)),
            "the window holds only the last 50 calls, and all of them took 800ms"
        );
    }

    #[test]
    fn a_fast_failure_does_not_win_the_head() {
        let broken = Calls::default().retryable_failures(100, ms(2)).window();
        let healthy = Calls::default().ok(100, ms(200)).window();

        assert!(
            broken.latency_score(PENALTY) > healthy.latency_score(PENALTY),
            "a call that failed in 2ms did not answer in 2ms"
        );
    }

    #[test]
    fn failures_cost_the_penalty_in_proportion() {
        let window = Calls::default()
            .ok(90, ms(100))
            .retryable_failures(10, ms(1))
            .window();

        assert_eq!(
            window.latency_score(PENALTY),
            Some(ms(390)),
            "(90×100ms + 10×3s) / 100; the failures' own 1ms is thrown away"
        );
    }

    #[test]
    fn a_client_error_counts_as_answered() {
        let window = Calls::default()
            .ok(4, ms(30))
            .client_errors(1, ms(80))
            .window();

        assert_eq!(
            window.latency_score(PENALTY),
            Some(ms(40)),
            "a 4xx is not retryable, so it pays no penalty"
        );
    }

    #[test]
    fn an_abandoned_call_counts_at_the_time_it_ran() {
        let window = Calls::default().ok(4, ms(30)).abandoned(1, ms(80)).window();

        assert_eq!(window.latency_score(PENALTY), Some(ms(40)));
        assert_eq!(
            window.error_rate(),
            0.0,
            "nobody waited for the answer, so it is neither a success nor an error"
        );
    }

    #[test]
    fn abandoned_calls_do_not_dilute_the_failure_penalty() {
        let window = Calls::default()
            .retryable_failures(10, ms(200))
            .abandoned(90, ms(50))
            .window();

        assert_eq!(
            window.latency_score(PENALTY),
            Some(ms(3045)),
            "90×50ms / 100 calls, plus 3s because every answered call failed"
        );
    }

    #[test]
    fn a_window_of_abandoned_calls_pays_no_penalty() {
        let window = Calls::default().abandoned(20, ms(50)).window();

        assert_eq!(window.latency_score(PENALTY), Some(ms(50)));
    }

    #[test]
    fn cancelled_hedge_calls_are_left_out_of_the_score() {
        let window = Calls::default()
            .ok(10, ms(400))
            .cancelled_hedges(30, ms(50))
            .window();

        assert_eq!(window.latency_score(PENALTY), Some(ms(400)));
        assert_eq!(window.calls(), 10);
    }

    #[test]
    fn method_not_found_answers_change_no_score() {
        let mixed = || {
            Calls::default()
                .ok(30, ms(400))
                .retryable_failures(10, ms(5))
        };
        let plain = mixed().window();
        let window = mixed().methods_not_found(60, ms(1)).window();

        assert_eq!(window.error_rate(), 0.25);
        assert_eq!(window.calls(), 40);
        assert_eq!(window.latency_score(PENALTY), plain.latency_score(PENALTY));
    }

    #[test]
    fn a_window_of_method_not_found_answers_has_no_score() {
        let window = Calls::default().methods_not_found(20, ms(1)).window();

        assert_eq!(window.latency_score(PENALTY), None);
        assert_eq!(window.error_rate(), 0.0);
    }

    #[test]
    fn an_empty_window_has_no_score() {
        assert_eq!(Calls::default().window().latency_score(PENALTY), None);
    }
}
