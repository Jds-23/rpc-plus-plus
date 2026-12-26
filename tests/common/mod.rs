// Each integration test binary compiles this module in full, so whatever a given
// binary does not reach for reads as dead code.
#![allow(dead_code)]

pub mod mock_rpc_server;
use std::{sync::Arc, time::Duration};

use rpc_plus_plus::{
    app::{self, Application, build_pipeline},
    config::{
        ApplicationSettings, ChainSettings, CorsSettings, DeciderKind, DedupSettings,
        HedgeSettings, ProxySettings, Settings, UpstreamSettings,
    },
    decider::{
        Decider, least_latency::LeastLatency, prefer_least_errors::PreferLeastErrors,
        round_robin::RoundRobin,
    },
    http::chains::{Chain, Chains},
    observer::MetricsObserver,
    upstream::{Upstream, UpstreamId, build_all, build_http_client},
};
use tokio::task::{JoinHandle, JoinSet};
use tokio_util::sync::CancellationToken;

pub const TEST_CHAIN: &str = "test";
pub const TEST_CHAIN_ID: u64 = 1;

pub fn test_proxy() -> ProxySettings {
    ProxySettings {
        max_attempt: 3,
        max_null_retries: 1,
        retry_after_in_millis: 1000,
        rpc_timeout_in_millis: 1000,
        request_deadline_in_millis: None,
        max_response_bytes: 10 * 1024 * 1024,
        hedge: HedgeSettings {
            enabled: false,
            after_in_millis: 250,
        },
        dedup: DedupSettings { enabled: false },
    }
}

pub fn test_settings(upstreams: Vec<UpstreamSettings>) -> Settings {
    Settings {
        application: ApplicationSettings {
            host: "127.0.0.1".to_string(),
            port: 0,
            proxy: test_proxy(),
            cors: CorsSettings::default(),
        },
        chains: vec![ChainSettings {
            name: TEST_CHAIN.to_string(),
            chain_id: TEST_CHAIN_ID,
            upstreams,
            decider: DeciderKind::RoundRobin,
            proxy: test_proxy(),
        }],
    }
}

pub fn test_chain(name: &str, chain_id: u64, upstreams: Vec<UpstreamSettings>) -> ChainSettings {
    let mut proxy = test_proxy();
    proxy.retry_after_in_millis = 0;
    ChainSettings {
        name: name.to_string(),
        chain_id,
        upstreams,
        decider: DeciderKind::RoundRobin,
        proxy,
    }
}

pub fn test_multichain_settings(chains: Vec<ChainSettings>) -> Settings {
    let mut settings = test_settings(Vec::new());
    settings.chains = chains;
    settings
}

pub fn rpc(label: &str, url: impl Into<String>) -> UpstreamSettings {
    UpstreamSettings {
        label: label.to_string(),
        url: url.into(),
        hedge_after_in_millis: None,
    }
}

pub struct TestApp {
    pub addr: String,
    pub shutdown: CancellationToken,
    pub server: JoinHandle<anyhow::Result<()>>,
}

pub fn upstreams(settings: &Settings) -> Vec<Upstream> {
    let upstreams: Vec<UpstreamSettings> = settings.chains[0]
        .upstreams
        .iter()
        .map(|entry| UpstreamSettings {
            hedge_after_in_millis: entry.hedge_after_in_millis,
            ..rpc(&entry.label, entry.url.clone())
        })
        .collect();

    let http = build_http_client(&settings.application.proxy).expect("http client build failed");

    build_all(upstreams, http, &settings.application.proxy).expect("upstreams build failed")
}

fn round_robin(settings: &Settings) -> Arc<dyn Decider> {
    Arc::new(RoundRobin::new(upstreams(settings)).expect("decider build failed"))
}

pub fn prefer_least_errors(
    settings: &Settings,
    observer: Arc<MetricsObserver>,
    tasks: &mut JoinSet<()>,
    shutdown: CancellationToken,
    refresh: Duration,
    window: usize,
) -> Arc<dyn Decider> {
    PreferLeastErrors::builder()
        .upstreams(upstreams(settings))
        .observer(observer)
        .tasks(tasks)
        .shutdown(shutdown)
        .refresh(refresh)
        .window(window)
        .spawn()
        .expect("decider build failed")
}

pub fn least_latency(
    settings: &Settings,
    observer: Arc<MetricsObserver>,
    tasks: &mut JoinSet<()>,
    shutdown: CancellationToken,
    refresh: Duration,
    window: usize,
    min_samples: u64,
) -> Arc<dyn Decider> {
    LeastLatency::builder()
        .upstreams(upstreams(settings))
        .observer(observer)
        .tasks(tasks)
        .shutdown(shutdown)
        .penalty(Duration::from_millis(
            settings.application.proxy.rpc_timeout_in_millis,
        ))
        .refresh(refresh)
        .window(window)
        .min_samples(min_samples)
        .spawn()
        .expect("decider build failed")
}

pub fn observer_for(settings: &Settings) -> Arc<MetricsObserver> {
    Arc::new(MetricsObserver::new(
        settings.chains[0]
            .upstreams
            .iter()
            .map(|rpc| UpstreamId::new(rpc.label.as_str())),
    ))
}

pub async fn spawn_app_with_handle(settings: Settings) -> TestApp {
    let observer = observer_for(&settings);
    let decider = round_robin(&settings);
    build_app(settings.application, observer, decider).await
}

pub async fn spawn_app(settings: Settings) -> String {
    spawn_app_with_handle(settings).await.addr
}

pub async fn spawn_app_with_observer(settings: Settings, observer: Arc<MetricsObserver>) -> String {
    let decider = round_robin(&settings);
    spawn_app_with_observer_and_decider(settings, observer, decider).await
}

pub async fn spawn_app_with_decider(settings: Settings, decider: Arc<dyn Decider>) -> String {
    let observer = observer_for(&settings);
    spawn_app_with_observer_and_decider(settings, observer, decider).await
}

pub async fn spawn_app_with_observer_and_decider(
    settings: Settings,
    observer: Arc<MetricsObserver>,
    decider: Arc<dyn Decider>,
) -> String {
    build_app(settings.application, observer, decider)
        .await
        .addr
}

async fn build_app(
    application: ApplicationSettings,
    observer: Arc<MetricsObserver>,
    decider: Arc<dyn Decider>,
) -> TestApp {
    let chain = Chain {
        name: TEST_CHAIN.into(),
        chain_id: TEST_CHAIN_ID,
        pipeline: build_pipeline(&application.proxy, decider, observer.clone())
            .expect("pipeline build failed"),
        observer,
    };
    let app = Application::builder()
        .settings(application)
        .chains(Chains::new(vec![chain]))
        .tasks(JoinSet::new())
        .build()
        .await
        .expect("app build failed");
    serve(app, CancellationToken::new())
}

pub async fn spawn_settings(settings: Settings) -> TestApp {
    let shutdown = CancellationToken::new();
    let app = app::build(settings, &shutdown)
        .await
        .expect("app build failed");
    serve(app, shutdown)
}

fn serve(app: Application, shutdown: CancellationToken) -> TestApp {
    let addr = format!("http://127.0.0.1:{}", app.port());
    let server = tokio::spawn(app.run_until_stopped(shutdown.clone()));

    TestApp {
        addr,
        shutdown,
        server,
    }
}
