use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result, bail};
use bytes::Bytes;
use hdrhistogram::Histogram;
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request, Uri, header::CONTENT_TYPE};
use hyper_util::{
    client::legacy::{Client, Error, connect::HttpConnector},
    rt::TokioExecutor,
};
use tokio::time::{Instant, sleep_until, timeout};

pub type HttpClient = Client<HttpConnector, Full<Bytes>>;

const BODY: &str = r#"{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}"#;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

pub fn client(idle_per_host: usize) -> HttpClient {
    let mut connector = HttpConnector::new();
    connector.set_nodelay(true);
    Client::builder(TokioExecutor::new())
        .pool_max_idle_per_host(idle_per_host)
        .build(connector)
}

pub struct Report {
    pub hist: Histogram<u64>,
    pub http: BTreeMap<String, u64>,
    pub transport_errors: BTreeMap<String, u64>,
    pub elapsed: Duration,
}

impl Report {
    pub fn requests(&self) -> u64 {
        self.http.values().sum::<u64>() + self.transport_errors.values().sum::<u64>()
    }

    pub fn rps(&self) -> f64 {
        self.requests() as f64 / self.elapsed.as_secs_f64()
    }

    pub fn quantile_ms(&self, q: f64) -> Option<f64> {
        (!self.hist.is_empty()).then(|| ms(self.hist.value_at_quantile(q)))
    }

    pub fn max_ms(&self) -> Option<f64> {
        (!self.hist.is_empty()).then(|| ms(self.hist.max()))
    }
}

fn ms(us: u64) -> f64 {
    us as f64 / 1000.0
}

struct Tally {
    hist: Histogram<u64>,
    http: HashMap<u16, u64>,
    errors: HashMap<String, u64>,
}

impl Tally {
    fn new() -> Self {
        Tally {
            hist: Histogram::new_with_bounds(1, 60_000_000, 3).expect("valid histogram bounds"),
            http: HashMap::new(),
            errors: HashMap::new(),
        }
    }
}

pub async fn run(
    client: &HttpClient,
    url: &str,
    c: usize,
    rate: Option<u64>,
    secs: u64,
) -> Result<Report> {
    let uri: Uri = url.parse().with_context(|| format!("bad url {url}"))?;
    let body = Bytes::from_static(BODY.as_bytes());
    let start = Instant::now();
    let deadline = start + Duration::from_secs(secs);
    let next = Arc::new(AtomicU64::new(0));
    let mut tasks = Vec::with_capacity(c);
    for _ in 0..c {
        let (client, uri, body, next) = (client.clone(), uri.clone(), body.clone(), next.clone());
        tasks.push(tokio::spawn(async move {
            let mut tally = Tally::new();
            loop {
                let begin = match rate {
                    Some(q) => {
                        let i = next.fetch_add(1, Ordering::Relaxed);
                        let at = start + Duration::from_secs_f64(i as f64 / q as f64);
                        if at >= deadline {
                            break;
                        }
                        sleep_until(at).await;
                        at
                    }
                    None => {
                        let now = Instant::now();
                        if now >= deadline {
                            break;
                        }
                        now
                    }
                };
                match timeout(REQUEST_TIMEOUT, send(&client, &uri, &body)).await {
                    Ok(Ok(status)) => {
                        tally
                            .hist
                            .saturating_record(begin.elapsed().as_micros() as u64);
                        *tally.http.entry(status).or_default() += 1;
                    }
                    Ok(Err(kind)) => *tally.errors.entry(kind).or_default() += 1,
                    Err(_) => *tally.errors.entry("timeout".to_owned()).or_default() += 1,
                }
            }
            tally
        }));
    }
    let mut hist = Tally::new().hist;
    let mut http = BTreeMap::new();
    let mut transport_errors = BTreeMap::new();
    for task in tasks {
        let tally = task.await?;
        hist.add(&tally.hist)?;
        for (status, n) in tally.http {
            *http.entry(status.to_string()).or_default() += n;
        }
        for (kind, n) in tally.errors {
            *transport_errors.entry(kind).or_default() += n;
        }
    }
    Ok(Report {
        hist,
        http,
        transport_errors,
        elapsed: start.elapsed(),
    })
}

async fn send(client: &HttpClient, uri: &Uri, body: &Bytes) -> Result<u16, String> {
    let req = Request::builder()
        .method(Method::POST)
        .uri(uri.clone())
        .header(CONTENT_TYPE, "application/json")
        .body(Full::new(body.clone()))
        .map_err(|e| e.to_string())?;
    let resp = client.request(req).await.map_err(|e| error_kind(&e))?;
    let status = resp.status().as_u16();
    resp.into_body()
        .collect()
        .await
        .map_err(|e| format!("body: {e}"))?;
    Ok(status)
}

fn error_kind(e: &Error) -> String {
    let mut root: &dyn std::error::Error = e;
    while let Some(src) = root.source() {
        root = src;
    }
    if e.is_connect() {
        format!("connect: {root}")
    } else {
        root.to_string()
    }
}

pub async fn get(client: &HttpClient, url: &str) -> Result<(u16, String)> {
    let req = Request::builder()
        .uri(url)
        .body(Full::new(Bytes::new()))
        .with_context(|| format!("bad url {url}"))?;
    let resp = client
        .request(req)
        .await
        .map_err(|e| anyhow::anyhow!("GET {url}: {}", error_kind(&e)))?;
    let status = resp.status().as_u16();
    let body = resp.into_body().collect().await?.to_bytes();
    Ok((status, String::from_utf8_lossy(&body).into_owned()))
}

pub async fn get_patiently(client: &HttpClient, url: &str, patience: Duration) -> Result<String> {
    let end = Instant::now() + patience;
    loop {
        match get(client, url).await {
            Ok((200, body)) => return Ok(body),
            Ok((status, _)) if Instant::now() >= end => bail!("GET {url}: status {status}"),
            Err(e) if Instant::now() >= end => return Err(e),
            _ => tokio::time::sleep(Duration::from_secs(1)).await,
        }
    }
}
