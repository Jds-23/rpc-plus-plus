use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{Arc, atomic::AtomicBool},
    time::Duration,
};

use anyhow::{Context, Result};
use serde::Serialize;
use serde_json::{Value, json};

use crate::{
    fakeup, load,
    metrics::{self, Metrics},
    proc,
    scenarios::{self, Group, PROXY_PORT, Scenario},
};

pub struct Options {
    pub group: Group,
    pub tag: Option<String>,
    pub only: Vec<String>,
    pub secs: Option<u64>,
    pub load_cpus: Option<String>,
}

#[derive(Serialize)]
struct Doc<'a> {
    environment: &'a Value,
    results: &'a [Entry],
}

#[derive(Serialize)]
#[serde(untagged)]
enum Entry {
    Ran(Box<Run>),
    Failed {
        name: String,
        error: &'static str,
        log: String,
    },
}

#[derive(Serialize)]
struct Run {
    name: String,
    requests: u64,
    rps: u64,
    p50_ms: Option<f64>,
    p95_ms: Option<f64>,
    p99_ms: Option<f64>,
    p999_ms: Option<f64>,
    max_ms: Option<f64>,
    http: BTreeMap<String, u64>,
    transport_errors: BTreeMap<String, u64>,
    upstream_calls: BTreeMap<String, i64>,
    upstream_time_wait: usize,
    calls_per_request: Option<f64>,
    #[serde(flatten)]
    proxy: Option<ProxyRun>,
}

#[derive(Serialize)]
struct ProxyRun {
    rss_idle_mb: f64,
    rss_peak_mb: Option<f64>,
    rss_after_mb: f64,
    proxy_cpu_us_per_req: Option<f64>,
    outcomes: BTreeMap<String, f64>,
    coalesced: f64,
    failovers: f64,
    hedges: f64,
    hedge_wins: f64,
    hedges_to: BTreeMap<String, f64>,
    attempts_by_upstream: BTreeMap<String, f64>,
    shutdown_ms: Value,
    log_bytes_per_req: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_ranking: Option<String>,
}

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("xtask lives inside the repo")
        .to_path_buf()
}

fn round(v: f64, places: i32) -> f64 {
    let f = 10f64.powi(places);
    (v * f).round() / f
}

fn mb(kb: u64) -> f64 {
    round(kb as f64 / 1024.0, 1)
}

fn sorted(m: std::collections::HashMap<String, f64>) -> BTreeMap<String, f64> {
    m.into_iter().collect()
}

pub async fn run(opts: Options) -> Result<()> {
    let root = repo_root();
    let proxy_bin = std::env::var_os("PROXY_BIN")
        .map(PathBuf::from)
        .unwrap_or_else(|| root.join("target/release/rpc-plus-plus"));
    let out_dir = std::env::var_os("OUT_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| root.join("bench/results"));
    let quick = std::env::var("QUICK").is_ok_and(|v| v == "1");
    let proxy_cpus = proc::proxy_cpus();
    let tag = opts
        .tag
        .clone()
        .unwrap_or_else(|| format!("{:?}", opts.group).to_lowercase());
    let work = std::env::temp_dir().join(format!("rpcpp-bench-{}", std::process::id()));
    std::fs::create_dir_all(&work)?;
    std::fs::create_dir_all(&out_dir)?;
    let out_file = out_dir.join(format!("results-{tag}.json"));
    let env = environment(
        &proxy_bin,
        proxy_cpus.as_deref(),
        opts.load_cpus.as_deref(),
        quick,
    );
    let mut results = Vec::new();
    for mut sc in scenarios::group(opts.group) {
        if !opts.only.is_empty()
            && !opts
                .only
                .iter()
                .any(|p| sc.name.starts_with(&format!("{p} ")))
        {
            continue;
        }
        if let Some(secs) = opts.secs.or(quick.then_some(2)) {
            sc.secs = secs;
        }
        let entry = scenario(&sc, &proxy_bin, &work, proxy_cpus.as_deref()).await?;
        println!("{}", serde_json::to_string(&entry)?);
        results.push(entry);
        let doc = Doc {
            environment: &env,
            results: &results,
        };
        std::fs::write(&out_file, serde_json::to_string_pretty(&doc)? + "\n")
            .with_context(|| format!("write {}", out_file.display()))?;
    }
    let _ = std::fs::remove_dir_all(&work);
    eprintln!("wrote {}", out_file.display());
    Ok(())
}

async fn scenario(
    sc: &Scenario,
    proxy_bin: &Path,
    work: &Path,
    proxy_cpus: Option<&str>,
) -> Result<Entry> {
    proc::drain().await;
    let fake_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .thread_name("fakeup")
        .enable_all()
        .build()?;
    let result = drive(sc, proxy_bin, work, proxy_cpus, &fake_rt).await;
    tokio::task::spawn_blocking(move || fake_rt.shutdown_timeout(Duration::from_secs(1))).await?;
    result
}

async fn drive(
    sc: &Scenario,
    proxy_bin: &Path,
    work: &Path,
    proxy_cpus: Option<&str>,
    fake_rt: &tokio::runtime::Runtime,
) -> Result<Entry> {
    let mut stats = Vec::new();
    for &spec in &sc.ups {
        let (s, _) = fake_rt.spawn(fakeup::serve(spec)).await??;
        stats.push((spec.port, s));
    }
    let ports: Vec<u16> = sc.ups.iter().map(|u| u.port).collect();
    let client = load::client(sc.c.max(1));
    let proxy = if sc.direct {
        None
    } else {
        let yaml = scenarios::config_yaml(sc, PROXY_PORT);
        let proxy = proc::spawn(proxy_bin, work, &yaml, sc.log, proxy_cpus)?;
        if !wait_ok(&client, &format!("http://127.0.0.1:{PROXY_PORT}/healthz")).await {
            let log = std::fs::read(&proxy.log).unwrap_or_default();
            proxy.kill().await;
            let tail = &log[log.len().saturating_sub(2000)..];
            return Ok(Entry::Failed {
                name: sc.name.clone(),
                error: "proxy not ready",
                log: String::from_utf8_lossy(tail).into_owned(),
            });
        }
        Some(proxy)
    };
    let url = match proxy {
        Some(_) => format!("http://127.0.0.1:{PROXY_PORT}/rpc/ethereum"),
        None => format!("http://127.0.0.1:{}/", ports[0]),
    };
    for (_, s) in &stats {
        s.reset();
    }
    let pid = proxy.as_ref().map(|p| p.pid);
    let rss_idle = pid.map_or(0, proc::rss_kb);
    let cpu0 = pid.map_or(0.0, proc::cpu_secs);
    let stop = Arc::new(AtomicBool::new(false));
    let sampler = pid.map(|pid| proc::sample_peak_rss(pid, stop.clone()));
    let report = load::run(&client, &url, sc.c, sc.q, sc.secs).await;
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let peak = match sampler {
        Some(t) => tokio::task::spawn_blocking(move || t.join().ok().flatten()).await?,
        None => None,
    };
    let report = report?;
    let n = report.requests();
    let upstream_calls: BTreeMap<String, i64> = stats
        .iter()
        .map(|(port, s)| (port.to_string(), s.snapshot().total))
        .collect();
    let calls: i64 = upstream_calls.values().sum();
    let mut run = Run {
        name: sc.name.clone(),
        requests: n,
        rps: report.rps().round() as u64,
        p50_ms: report.quantile_ms(0.5),
        p95_ms: report.quantile_ms(0.95),
        p99_ms: report.quantile_ms(0.99),
        p999_ms: report.quantile_ms(0.999),
        max_ms: report.max_ms(),
        http: report.http,
        transport_errors: report.transport_errors,
        upstream_calls,
        upstream_time_wait: proc::time_wait(Some(&ports)),
        calls_per_request: (n > 0).then(|| round(calls as f64 / n as f64, 3)),
        proxy: None,
    };
    if let Some(proxy) = proxy {
        tokio::time::sleep(Duration::from_secs(2)).await;
        let rss_after = proc::rss_kb(proxy.pid);
        let cpu = proc::cpu_secs(proxy.pid) - cpu0;
        let m: Metrics = metrics::prom(
            &load::get_patiently(
                &client,
                &format!("http://127.0.0.1:{PROXY_PORT}/metrics"),
                Duration::from_secs(90),
            )
            .await?,
        );
        let log = proxy.log.clone();
        let shutdown_ms = match proxy.terminate().await {
            Some(ms) => json!(ms),
            None => json!("timeout"),
        };
        let log_text = std::fs::read_to_string(&log).unwrap_or_default();
        let last_ranking = log_text
            .lines()
            .rfind(|l| l.contains("\"ranking_rebuilt\""))
            .map(|l| l.trim().chars().take(400).collect());
        run.proxy = Some(ProxyRun {
            rss_idle_mb: mb(rss_idle),
            rss_peak_mb: peak.map(mb),
            rss_after_mb: mb(rss_after),
            proxy_cpu_us_per_req: (n > 0).then(|| round(cpu * 1e6 / n as f64, 1)),
            outcomes: sorted(metrics::by(&m, "rpc_requests_total", "outcome")),
            coalesced: metrics::total(&m, "rpc_requests_coalesced_total"),
            failovers: metrics::total(&m, "rpc_failovers_total"),
            hedges: metrics::total(&m, "rpc_hedges_total"),
            hedge_wins: metrics::total(&m, "rpc_hedge_wins_total"),
            hedges_to: sorted(metrics::by(&m, "rpc_hedges_total", "to")),
            attempts_by_upstream: sorted(metrics::by(&m, "rpc_attempts_total", "upstream")),
            shutdown_ms,
            log_bytes_per_req: (n > 0).then(|| (log_text.len() as f64 / n as f64).round() as u64),
            last_ranking,
        });
    }
    Ok(Entry::Ran(Box::new(run)))
}

async fn wait_ok(client: &load::HttpClient, url: &str) -> bool {
    let end = tokio::time::Instant::now() + Duration::from_secs(15);
    while tokio::time::Instant::now() < end {
        if matches!(load::get(client, url).await, Ok((200, _))) {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    false
}

fn environment(
    proxy_bin: &Path,
    proxy_cpus: Option<&str>,
    load_cpus: Option<&str>,
    quick: bool,
) -> Value {
    let uname = |flag: &str| {
        std::process::Command::new("uname")
            .arg(flag)
            .output()
            .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_owned())
            .unwrap_or_default()
    };
    let machine = uname("-m");
    let git_sha = std::env::var("BENCH_SHA").ok().or_else(|| {
        let dir = proxy_bin.parent()?;
        let out = std::process::Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(["rev-parse", "--short", "HEAD"])
            .output()
            .ok()?;
        out.status
            .success()
            .then(|| String::from_utf8_lossy(&out.stdout).trim().to_owned())
    });
    let mut env = json!({
        "platform": format!("{}-{}-{}", uname("-s"), uname("-r"), machine),
        "machine": machine,
        "cpus": proc::cpu_count(),
        "proxy_cpus": proxy_cpus,
        "load_cpus": load_cpus,
        "proxy_bin": proxy_bin.display().to_string(),
        "quick": quick,
        "git_sha": git_sha,
    });
    if proc::LINUX {
        let cpuinfo = std::fs::read_to_string("/proc/cpuinfo").unwrap_or_default();
        if let Some(model) = cpuinfo
            .lines()
            .find(|l| l.starts_with("model name"))
            .and_then(|l| l.split_once(':'))
        {
            env["cpu_model"] = json!(model.1.trim());
        }
        for k in ["net/ipv4/tcp_tw_reuse", "net/ipv4/ip_local_port_range"] {
            if let Ok(v) = std::fs::read_to_string(format!("/proc/sys/{k}")) {
                env[k] = json!(v.trim());
            }
        }
    }
    env
}
