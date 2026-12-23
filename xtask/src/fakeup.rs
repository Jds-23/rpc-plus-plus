use std::{
    str::FromStr,
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result};
use axum::{
    Router,
    body::Bytes,
    extract::State,
    http::{HeaderValue, Method, StatusCode, Uri, header::CONTENT_TYPE},
    response::{IntoResponse, Response},
};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use tokio::{net::TcpListener, task::JoinHandle};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Rpc,
    Http,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Spec {
    pub port: u16,
    pub fail: f64,
    pub limit: f64,
    pub min_ms: u64,
    pub max_ms: u64,
    pub fail_every: i64,
    pub mode: Mode,
}

impl FromStr for Spec {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let parts: Vec<&str> = s.split(':').collect();
        let [port, fail, limit, min_ms, max_ms, fail_every, mode] = parts[..] else {
            return Err(format!(
                "expected port:failRate:limitRate:minMs:maxMs:failEvery:mode, got {s:?}"
            ));
        };
        let mode = match mode {
            "rpc" => Mode::Rpc,
            "http" => Mode::Http,
            other => return Err(format!("mode must be rpc or http, got {other:?}")),
        };
        let num = |name: &str, v: &str| format!("bad {name} {v:?} in {s:?}");
        Ok(Spec {
            port: port.parse().map_err(|_| num("port", port))?,
            fail: fail.parse().map_err(|_| num("failRate", fail))?,
            limit: limit.parse().map_err(|_| num("limitRate", limit))?,
            min_ms: min_ms.parse().map_err(|_| num("minMs", min_ms))?,
            max_ms: max_ms.parse().map_err(|_| num("maxMs", max_ms))?,
            fail_every: fail_every
                .parse()
                .map_err(|_| num("failEvery", fail_every))?,
            mode,
        })
    }
}

#[derive(Debug, Default)]
pub struct Stats {
    total: AtomicI64,
    ok: AtomicI64,
    failed: AtomicI64,
    limited: AtomicI64,
    seq: AtomicI64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct Snapshot {
    pub total: i64,
    pub ok: i64,
    pub failed: i64,
    pub limited: i64,
}

impl Stats {
    pub fn snapshot(&self) -> Snapshot {
        Snapshot {
            total: self.total.load(Ordering::Relaxed),
            ok: self.ok.load(Ordering::Relaxed),
            failed: self.failed.load(Ordering::Relaxed),
            limited: self.limited.load(Ordering::Relaxed),
        }
    }

    pub fn reset(&self) {
        for c in [
            &self.total,
            &self.ok,
            &self.failed,
            &self.limited,
            &self.seq,
        ] {
            c.store(0, Ordering::Relaxed);
        }
    }
}

struct Upstream {
    spec: Spec,
    stats: Arc<Stats>,
}

#[derive(Deserialize)]
struct Call<'a> {
    #[serde(borrow, default)]
    id: Option<&'a RawValue>,
    #[serde(default)]
    method: String,
}

pub async fn serve(spec: Spec) -> Result<(Arc<Stats>, JoinHandle<()>)> {
    let listener = TcpListener::bind(("127.0.0.1", spec.port))
        .await
        .with_context(|| format!("bind 127.0.0.1:{}", spec.port))?;
    let stats = Arc::new(Stats::default());
    let app = Router::new()
        .fallback(handle)
        .with_state(Arc::new(Upstream {
            spec,
            stats: stats.clone(),
        }));
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    Ok((stats, task))
}

fn json(status: StatusCode, body: String) -> Response {
    (
        status,
        [(CONTENT_TYPE, HeaderValue::from_static("application/json"))],
        body,
    )
        .into_response()
}

async fn handle(
    State(up): State<Arc<Upstream>>,
    method: Method,
    uri: Uri,
    body: Bytes,
) -> Response {
    let (spec, stats) = (&up.spec, &up.stats);
    if method == Method::GET && uri.path() == "/stats" {
        let out = serde_json::to_string(&stats.snapshot()).unwrap_or_default();
        if uri
            .query()
            .is_some_and(|q| q.split('&').any(|p| p == "reset=1"))
        {
            stats.reset();
        }
        return json(StatusCode::OK, format!("{out}\n"));
    }
    let Ok(call) = serde_json::from_slice::<Call>(&body) else {
        return (
            StatusCode::BAD_REQUEST,
            [(CONTENT_TYPE, "text/plain; charset=utf-8")],
            "bad json\n",
        )
            .into_response();
    };
    let id = call.id.map_or("null", |v| v.get());
    if call.method == "eth_chainId" {
        return json(
            StatusCode::OK,
            format!(r#"{{"jsonrpc":"2.0","id":{id},"result":"0x1"}}"#),
        );
    }
    stats.total.fetch_add(1, Ordering::Relaxed);
    if spec.max_ms > 0 {
        let mut ms = spec.min_ms;
        if spec.max_ms > spec.min_ms {
            ms += rand::random_range(0..spec.max_ms - spec.min_ms);
        }
        tokio::time::sleep(Duration::from_millis(ms)).await;
    }
    let n = stats.seq.fetch_add(1, Ordering::Relaxed) + 1;
    if rand::random::<f64>() < spec.limit {
        stats.limited.fetch_add(1, Ordering::Relaxed);
        return match spec.mode {
            Mode::Http => json(
                StatusCode::TOO_MANY_REQUESTS,
                r#"{"jsonrpc":"2.0","id":null,"error":{"code":-32005,"message":"rate limited"}}"#
                    .to_owned(),
            ),
            Mode::Rpc => json(
                StatusCode::OK,
                format!(
                    r#"{{"jsonrpc":"2.0","id":{id},"error":{{"code":-32000,"message":"simulated capacity exceeded"}}}}"#
                ),
            ),
        };
    }
    if rand::random::<f64>() < spec.fail || (spec.fail_every > 0 && n % spec.fail_every == 0) {
        stats.failed.fetch_add(1, Ordering::Relaxed);
        return match spec.mode {
            Mode::Http => json(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal error".to_owned(),
            ),
            Mode::Rpc => json(
                StatusCode::OK,
                format!(
                    r#"{{"jsonrpc":"2.0","id":{id},"error":{{"code":-32001,"message":"simulated internal server failure"}}}}"#
                ),
            ),
        };
    }
    stats.ok.fetch_add(1, Ordering::Relaxed);
    json(
        StatusCode::OK,
        format!(r#"{{"jsonrpc":"2.0","id":{id},"result":"0x1406f40"}}"#),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_spec() {
        let s: Spec = "19102:0.5:0.25:100:300:3:rpc".parse().unwrap();
        assert_eq!(s.port, 19102);
        assert_eq!(s.fail, 0.5);
        assert_eq!(s.limit, 0.25);
        assert_eq!((s.min_ms, s.max_ms, s.fail_every), (100, 300, 3));
        assert_eq!(s.mode, Mode::Rpc);
    }

    #[test]
    fn rejects_bad_specs() {
        assert!("19101:0:0:0:0:0".parse::<Spec>().is_err());
        assert!("19101:0:0:0:0:0:tcp".parse::<Spec>().is_err());
        assert!("x:0:0:0:0:0:http".parse::<Spec>().is_err());
    }

    #[tokio::test]
    async fn fails_every_nth_in_http_mode() {
        let spec: Spec = "19101:0:0:0:0:2:http".parse().unwrap();
        let stats = Arc::new(Stats::default());
        let up = Arc::new(Upstream {
            spec,
            stats: stats.clone(),
        });
        let mut codes = Vec::new();
        for _ in 0..4 {
            let r = handle(
                State(up.clone()),
                Method::POST,
                "/".parse().unwrap(),
                Bytes::from_static(br#"{"id":7,"method":"eth_blockNumber"}"#),
            )
            .await;
            codes.push(r.status().as_u16());
        }
        assert_eq!(codes, [200, 500, 200, 500]);
        assert_eq!(stats.snapshot().total, 4);
        stats.reset();
        assert_eq!(stats.snapshot().total, 0);
    }
}
