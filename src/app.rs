use std::{mem, sync::Arc, time::Duration};

use anyhow::{Context, Result};
use axum::Router;
use futures_util::future::join_all;
use prometheus::Registry;
use tokio::{net::TcpListener, task::JoinSet};
use tokio_util::sync::CancellationToken;

use crate::{
    config::{ApplicationSettings, ChainSettings, DeciderKind, ProxySettings, Settings},
    decider::{
        Decider, least_latency::LeastLatency, prefer_least_errors::PreferLeastErrors,
        round_robin::RoundRobin,
    },
    http::{
        self,
        chains::{Chain, Chains},
    },
    observer::{MetricsObserver, prometheus::Collector},
    proxy::{Dispatch, Pipeline},
    upstream::{Upstream, build_all, build_http_client, chain_id},
};

pub struct Application {
    listener: TcpListener,
    router: Router,
    port: u16,
    tasks: JoinSet<()>,
}

#[bon::bon]
impl Application {
    #[builder(finish_fn = build)]
    pub async fn new(
        settings: ApplicationSettings,
        chains: Chains,
        tasks: JoinSet<()>,
    ) -> Result<Self> {
        let collector = Collector::new(
            chains
                .all()
                .iter()
                .map(|chain| (chain.name.clone(), chain.observer.clone()))
                .collect(),
        )
        .context("failed to build the metrics collector")?;

        let registry = Registry::new();
        registry
            .register(Box::new(collector))
            .context("failed to register the metrics collector")?;

        let chain_count = chains.all().len();
        let cors = http::cors::layer(&settings.cors)?;
        let router = http::build_router(Arc::new(chains), Arc::new(registry), cors);

        let addr = format!("{}:{}", settings.host, settings.port);
        let listener = TcpListener::bind(&addr)
            .await
            .with_context(|| format!("failed to bind {addr}"))?;

        let port = listener
            .local_addr()
            .context("failed to read the bound address")?
            .port();

        tracing::info!(event = "startup_ready", chains = chain_count, port);

        Ok(Application {
            listener,
            router,
            port,
            tasks,
        })
    }
}

impl Application {
    pub fn port(&self) -> u16 {
        self.port
    }

    pub async fn run_until_stopped(mut self, shutdown: CancellationToken) -> Result<()> {
        let served = axum::serve(self.listener, self.router)
            .with_graceful_shutdown(shutdown.clone().cancelled_owned())
            .await
            .context("server error");

        shutdown.cancel();
        self.tasks.shutdown().await;

        served
    }
}

/// Builds the configured decider. `PreferLeastErrors` and `LeastLatency` own a
/// refresh task, so they take `tasks` and `shutdown`; `RoundRobin` needs neither
/// and ignores them. `rpc_timeout` is what `LeastLatency` charges a retryable
/// failure.
pub fn build_decider(
    chain: &str,
    kind: DeciderKind,
    upstreams: Vec<Upstream>,
    observer: Arc<MetricsObserver>,
    tasks: &mut JoinSet<()>,
    shutdown: CancellationToken,
    rpc_timeout: Duration,
) -> Result<Arc<dyn Decider>> {
    let decider: Arc<dyn Decider> = match kind {
        DeciderKind::RoundRobin => {
            Arc::new(RoundRobin::new(upstreams).context("failed to build the decider")?)
        }
        DeciderKind::PreferLeastErrors => PreferLeastErrors::builder()
            .upstreams(upstreams)
            .observer(observer)
            .tasks(tasks)
            .shutdown(shutdown)
            .spawn()
            .context("failed to build the decider")?,
        DeciderKind::LeastLatency => LeastLatency::builder()
            .upstreams(upstreams)
            .observer(observer)
            .tasks(tasks)
            .shutdown(shutdown)
            .penalty(rpc_timeout)
            .spawn()
            .context("failed to build the decider")?,
    };

    tracing::info!(event = "decider_selected", chain, decider = kind.as_str());

    Ok(decider)
}

pub fn build_pipeline(
    proxy: &ProxySettings,
    decider: Arc<dyn Decider>,
    observer: Arc<MetricsObserver>,
) -> Result<Pipeline> {
    let dispatch = if proxy.hedge.enabled {
        Dispatch::Hedged
    } else {
        Dispatch::Sequential
    };

    Ok(Pipeline::builder()
        .decider(decider)
        .observer(observer)
        .max_attempt(proxy.max_attempt)
        .max_null_retries(proxy.max_null_retries)
        .retry_after(Duration::from_millis(proxy.retry_after_in_millis))
        .maybe_request_deadline(proxy.request_deadline_in_millis.map(Duration::from_millis))
        .dispatch(dispatch)
        .dedup(proxy.dedup.enabled)
        .build()?)
}

pub async fn build(settings: Settings, shutdown: &CancellationToken) -> Result<Application> {
    let mut tasks = JoinSet::new();
    let Settings {
        application,
        chains,
    } = settings;

    let http = build_http_client(&application.proxy).context("failed to build the HTTP client")?;
    let built = chains
        .into_iter()
        .map(|mut chain| {
            let upstreams = build_all(mem::take(&mut chain.upstreams), http.clone(), &chain.proxy)
                .with_context(|| {
                    format!("failed to build the upstreams of chain {}", chain.name)
                })?;
            Ok((chain, upstreams))
        })
        .collect::<Result<Vec<_>>>()?;

    for checked in join_all(built.iter().map(|(chain, upstreams)| {
        chain_id::reject_mismatch(&chain.name, chain.chain_id, upstreams)
    }))
    .await
    {
        checked?;
    }

    let chains = built
        .into_iter()
        .map(|(chain, upstreams)| build_chain(chain, upstreams, &mut tasks, shutdown))
        .collect::<Result<_>>()?;

    Application::builder()
        .settings(application)
        .chains(Chains::new(chains))
        .tasks(tasks)
        .build()
        .await
}

fn build_chain(
    chain: ChainSettings,
    upstreams: Vec<Upstream>,
    tasks: &mut JoinSet<()>,
    shutdown: &CancellationToken,
) -> Result<Chain> {
    let observer = Arc::new(MetricsObserver::new(
        upstreams.iter().map(|upstream| upstream.id().clone()),
    ));
    let decider = build_decider(
        &chain.name,
        chain.decider,
        upstreams,
        observer.clone(),
        tasks,
        shutdown.clone(),
        Duration::from_millis(chain.proxy.rpc_timeout_in_millis),
    )?;

    Ok(Chain {
        pipeline: build_pipeline(&chain.proxy, decider, observer.clone())?,
        name: chain.name.into(),
        chain_id: chain.chain_id,
        observer,
    })
}
