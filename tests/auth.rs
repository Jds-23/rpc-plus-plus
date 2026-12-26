use std::{
    io,
    sync::{Arc, Mutex},
};

use reqwest::{
    Method, RequestBuilder, StatusCode,
    header::{
        ACCESS_CONTROL_ALLOW_HEADERS, ACCESS_CONTROL_ALLOW_ORIGIN, AUTHORIZATION, WWW_AUTHENTICATE,
    },
};
use rpc_plus_plus::config::Settings;
use serde_json::{Value, json};

use crate::common::{
    mock_rpc_server::{self, proxied_calls},
    rpc, spawn_app, test_settings,
};

mod common;

const KEY_A: &str = "alpha-key";
const KEY_B: &str = "bravo-key";
const ORIGIN: &str = "https://app.example";
const DEAD_URL: &str = "http://127.0.0.1:1/";
const X_API_KEY: &str = "x-api-key";

fn settings_with_keys(keys: &[&str], upstream: &str) -> Settings {
    let mut settings = test_settings(vec![rpc("one", upstream)]);
    settings.application.auth.api_keys = keys.iter().map(|key| key.to_string()).collect();
    settings
}

async fn spawn_with_keys(keys: &[&str], upstream: &str) -> String {
    spawn_app(settings_with_keys(keys, upstream)).await
}

fn call(addr: &str, chain: &str) -> RequestBuilder {
    reqwest::Client::new()
        .post(format!("{addr}/rpc/{chain}"))
        .json(&json!({"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}))
}

async fn status(request: RequestBuilder) -> StatusCode {
    request.send().await.unwrap().status()
}

#[tokio::test]
async fn a_call_without_a_key_is_unauthorized() {
    let upstream = mock_rpc_server::ok("0x1").await;
    let addr = spawn_with_keys(&[KEY_A], &upstream.uri()).await;

    let res = call(&addr, "test").send().await.unwrap();

    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(res.headers()[WWW_AUTHENTICATE], "Bearer");
    let body: Value = res.json().await.unwrap();
    assert_eq!(
        body,
        json!({
            "jsonrpc": "2.0",
            "error": { "code": -32600, "message": "unauthorized" },
            "id": null,
        })
    );
    assert_eq!(proxied_calls(&upstream).await, 0);
}

#[tokio::test]
async fn a_key_that_is_not_configured_is_unauthorized() {
    let upstream = mock_rpc_server::ok("0x1").await;
    let addr = spawn_with_keys(&[KEY_A, KEY_B], &upstream.uri()).await;

    for key in ["wrong-key", "alpha-ke", "alpha-key2", "ALPHA-KEY", ""] {
        let bearer = call(&addr, "test").bearer_auth(key);
        let x_api_key = call(&addr, "test").header(X_API_KEY, key);

        assert_eq!(status(bearer).await, StatusCode::UNAUTHORIZED, "{key:?}");
        assert_eq!(status(x_api_key).await, StatusCode::UNAUTHORIZED, "{key:?}");
    }
    assert_eq!(proxied_calls(&upstream).await, 0);
}

#[tokio::test]
async fn every_configured_key_reaches_the_upstream_through_either_header() {
    let upstream = mock_rpc_server::ok("0x1").await;
    let addr = spawn_with_keys(&[KEY_A, KEY_B], &upstream.uri()).await;

    let requests = [
        call(&addr, "test").bearer_auth(KEY_A),
        call(&addr, "test").bearer_auth(KEY_B),
        call(&addr, "test").header(X_API_KEY, KEY_A),
        call(&addr, "test").header(X_API_KEY, KEY_B),
        call(&addr, "test").header(AUTHORIZATION, format!("bEARER {KEY_A}")),
    ];

    for (index, request) in requests.into_iter().enumerate() {
        let res = request.send().await.unwrap();

        assert_eq!(res.status(), StatusCode::OK, "request {index}");
        let body: Value = res.json().await.unwrap();
        assert_eq!(body["result"], "0x1", "request {index}");
        assert_eq!(proxied_calls(&upstream).await, index + 1);
    }
}

#[tokio::test]
async fn a_bearer_key_wins_over_x_api_key() {
    let upstream = mock_rpc_server::ok("0x1").await;
    let addr = spawn_with_keys(&[KEY_A], &upstream.uri()).await;

    let wrong_bearer = call(&addr, "test")
        .bearer_auth("wrong-key")
        .header(X_API_KEY, KEY_A);
    let right_bearer = call(&addr, "test")
        .bearer_auth(KEY_A)
        .header(X_API_KEY, "wrong-key");

    assert_eq!(status(wrong_bearer).await, StatusCode::UNAUTHORIZED);
    assert_eq!(status(right_bearer).await, StatusCode::OK);
}

#[tokio::test]
async fn another_authorization_scheme_falls_through_to_x_api_key() {
    let upstream = mock_rpc_server::ok("0x1").await;
    let addr = spawn_with_keys(&[KEY_A], &upstream.uri()).await;

    let basic = || call(&addr, "test").basic_auth("user", Some("pass"));

    assert_eq!(status(basic()).await, StatusCode::UNAUTHORIZED);
    assert_eq!(
        status(basic().header(X_API_KEY, KEY_A)).await,
        StatusCode::OK
    );
}

#[tokio::test]
async fn no_keys_means_no_auth() {
    let upstream = mock_rpc_server::ok("0x1").await;
    let addr = spawn_with_keys(&[], &upstream.uri()).await;

    assert_eq!(status(call(&addr, "test")).await, StatusCode::OK);
    assert_eq!(
        status(call(&addr, "test").bearer_auth("wrong-key")).await,
        StatusCode::OK
    );
    assert_eq!(proxied_calls(&upstream).await, 2);
}

#[tokio::test]
async fn health_and_metrics_stay_open() {
    let addr = spawn_with_keys(&[KEY_A], DEAD_URL).await;

    for route in ["healthz", "healthz/test", "livez", "metrics"] {
        let res = reqwest::get(format!("{addr}/{route}")).await.unwrap();

        assert_eq!(res.status(), StatusCode::OK, "{route}");
    }
}

#[tokio::test]
async fn an_unknown_chain_is_only_revealed_to_a_known_key() {
    let addr = spawn_with_keys(&[KEY_A], DEAD_URL).await;

    assert_eq!(status(call(&addr, "nope")).await, StatusCode::UNAUTHORIZED);
    assert_eq!(
        status(call(&addr, "nope").bearer_auth(KEY_A)).await,
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn cors_covers_preflights_and_rejections() {
    let mut settings = settings_with_keys(&[KEY_A], DEAD_URL);
    settings.application.cors.allowed_origins = vec![ORIGIN.to_string()];
    let addr = spawn_app(settings).await;

    let preflight = reqwest::Client::new()
        .request(Method::OPTIONS, format!("{addr}/rpc/test"))
        .header("Origin", ORIGIN)
        .header("Access-Control-Request-Method", "POST")
        .header("Access-Control-Request-Headers", "authorization,x-api-key")
        .send()
        .await
        .unwrap();
    let rejected = call(&addr, "test")
        .header("Origin", ORIGIN)
        .send()
        .await
        .unwrap();

    assert_eq!(preflight.status(), StatusCode::OK);
    assert_eq!(preflight.headers()[ACCESS_CONTROL_ALLOW_ORIGIN], ORIGIN);
    let mut allowed: Vec<&str> = preflight.headers()[ACCESS_CONTROL_ALLOW_HEADERS]
        .to_str()
        .unwrap()
        .split(',')
        .collect();
    allowed.sort();
    assert_eq!(allowed, ["authorization", "content-type", "x-api-key"]);
    assert_eq!(rejected.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(rejected.headers()[ACCESS_CONTROL_ALLOW_ORIGIN], ORIGIN);
}

#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<u8>>>);

impl Logs {
    fn event(&self, name: &str) -> Vec<Value> {
        String::from_utf8(self.0.lock().unwrap().clone())
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap()["fields"].take())
            .filter(|fields| fields["event"] == name)
            .collect()
    }

    fn contains(&self, text: &str) -> bool {
        String::from_utf8_lossy(&self.0.lock().unwrap()).contains(text)
    }
}

impl io::Write for Logs {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn capture_logs() -> (Logs, tracing::subscriber::DefaultGuard) {
    let logs = Logs::default();
    let writer = logs.clone();
    let subscriber = tracing_subscriber::fmt()
        .json()
        .with_max_level(tracing::Level::TRACE)
        .with_writer(move || writer.clone())
        .finish();
    (logs, tracing::subscriber::set_default(subscriber))
}

#[tokio::test]
async fn a_rejection_is_logged_without_the_key() {
    let (logs, _guard) = capture_logs();
    let addr = spawn_with_keys(&[KEY_A], DEAD_URL).await;

    status(call(&addr, "test")).await;
    status(call(&addr, "test").bearer_auth("wrong-bearer")).await;
    status(call(&addr, "test").header(X_API_KEY, "wrong-header")).await;

    let reasons: Vec<Value> = logs
        .event("auth_rejected")
        .into_iter()
        .map(|mut fields| fields["reason"].take())
        .collect();
    assert_eq!(reasons, ["missing_key", "unknown_key", "unknown_key"]);
    for key in ["wrong-bearer", "wrong-header", KEY_A] {
        assert!(!logs.contains(key), "{key}");
    }
}

#[tokio::test]
async fn the_startup_log_tells_whether_auth_is_on() {
    let (logs, _guard) = capture_logs();

    spawn_with_keys(&[KEY_A], DEAD_URL).await;
    spawn_with_keys(&[], DEAD_URL).await;

    let auth: Vec<Value> = logs
        .event("startup_ready")
        .into_iter()
        .map(|mut fields| fields["auth"].take())
        .collect();
    assert_eq!(auth, [true, false]);
}
