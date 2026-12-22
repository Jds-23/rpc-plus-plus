use std::{hint::black_box, sync::Arc, time::Duration};

use criterion::{Criterion, criterion_group, criterion_main};
use reqwest::StatusCode;
use rpc_plus_plus::{
    decider::{
        Decider, least_latency::LeastLatency, prefer_least_errors::PreferLeastErrors,
        round_robin::RoundRobin,
    },
    observer::{MetricsObserver, Observer},
    upstream::{
        Upstream,
        call::{CallError, CallRecord},
    },
};
use tokio::{runtime::Runtime, task::JoinSet};
use tokio_util::sync::CancellationToken;

const SIZES: [usize; 2] = [3, 10];
const REFRESH: Duration = Duration::from_millis(20);

fn upstreams(n: usize) -> Vec<Upstream> {
    let http = reqwest::Client::new();
    (0..n)
        .map(|i| {
            Upstream::builder()
                .label(format!("up{i}"))
                .url(format!("http://up{i}.invalid"))
                .http(http.clone())
                .build()
                .expect("upstream build failed")
        })
        .collect()
}

fn observer_for(upstreams: &[Upstream]) -> Arc<MetricsObserver> {
    Arc::new(MetricsObserver::new(
        upstreams.iter().map(|u| u.id().clone()),
    ))
}

fn feed(observer: &MetricsObserver, upstreams: &[Upstream], per_upstream: usize) {
    let failure = CallError::ErrorStatus {
        http_status: StatusCode::INTERNAL_SERVER_ERROR,
    };
    for (i, upstream) in upstreams.iter().enumerate() {
        let duration = Duration::from_millis(5 + (upstreams.len() - i) as u64 * 3);
        for call in 0..per_upstream {
            let outcome = if call % (i + 2) == 0 {
                Err(&failure)
            } else {
                Ok(StatusCode::OK)
            };
            observer.record(upstream.id(), CallRecord { duration, outcome });
        }
    }
}

fn settle(rt: &Runtime) {
    rt.block_on(tokio::time::sleep(REFRESH * 4));
}

fn bench_decide(c: &mut Criterion, group: &str, decider: &dyn Decider, n: usize) {
    let mut g = c.benchmark_group(group);
    for max in [1, 3] {
        g.bench_function(format!("{n}up/decide{max}"), |b| {
            b.iter(|| black_box(decider.decide(black_box(max))))
        });
    }
    g.finish();
}

fn round_robin(c: &mut Criterion) {
    for n in SIZES {
        let decider = RoundRobin::new(upstreams(n)).expect("decider build failed");
        bench_decide(c, "decider/round_robin", &decider, n);
    }
}

fn prefer_least_errors(c: &mut Criterion) {
    let rt = Runtime::new().expect("runtime build failed");
    for n in SIZES {
        let _guard = rt.enter();
        let ups = upstreams(n);
        let observer = observer_for(&ups);
        let shutdown = CancellationToken::new();
        let mut tasks = JoinSet::new();
        let decider = PreferLeastErrors::builder()
            .upstreams(upstreams(n))
            .observer(observer.clone())
            .tasks(&mut tasks)
            .shutdown(shutdown.clone())
            .refresh(REFRESH)
            .window(1)
            .spawn()
            .expect("decider build failed");
        feed(&observer, &ups, 200);
        settle(&rt);
        bench_decide(c, "decider/prefer_least_errors", decider.as_ref(), n);
        shutdown.cancel();
        rt.block_on(tasks.join_all());
    }
}

fn least_latency(c: &mut Criterion) {
    let rt = Runtime::new().expect("runtime build failed");
    for n in SIZES {
        let _guard = rt.enter();
        let ups = upstreams(n);
        let observer = observer_for(&ups);
        let shutdown = CancellationToken::new();
        let mut tasks = JoinSet::new();
        let decider = LeastLatency::builder()
            .upstreams(upstreams(n))
            .observer(observer.clone())
            .tasks(&mut tasks)
            .shutdown(shutdown.clone())
            .penalty(Duration::from_secs(1))
            .refresh(REFRESH)
            .window(1)
            .min_samples(20)
            .spawn()
            .expect("decider build failed");
        feed(&observer, &ups, 200);
        settle(&rt);
        bench_decide(c, "decider/least_latency", decider.as_ref(), n);
        shutdown.cancel();
        rt.block_on(tasks.join_all());
    }
}

criterion_group!(benches, round_robin, prefer_least_errors, least_latency);
criterion_main!(benches);
