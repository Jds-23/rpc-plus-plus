use std::time::Duration;

use futures_util::future::join_all;
use reqwest::StatusCode;
use rpc_plus_plus::config::{ChainSettings, DeciderKind, Settings, UpstreamSettings};
use serde_json::{Value, json};
use wiremock::MockServer;

use crate::common::{mock_rpc_server, rpc, spawn_settings, test_proxy, test_settings};

mod common;

fn chain(name: &str, chain_id: u64, upstreams: Vec<UpstreamSettings>) -> ChainSettings {
    let mut proxy = test_proxy();
    proxy.retry_after_in_secs = 0;
    ChainSettings {
        name: name.to_string(),
        chain_id,
        upstreams,
        decider: DeciderKind::RoundRobin,
        proxy,
    }
}

fn settings(chains: Vec<ChainSettings>) -> Settings {
    let mut settings = test_settings(Vec::new());
    settings.chains = chains;
    settings
}

fn block_number(id: Value) -> Value {
    json!({"jsonrpc":"2.0","id":id,"method":"eth_blockNumber","params":[]})
}

async fn post(addr: &str, path: &str) -> (StatusCode, Value) {
    let res = reqwest::Client::new()
        .post(format!("{addr}{path}"))
        .json(&block_number(json!(1)))
        .send()
        .await
        .unwrap();
    let status = res.status();
    (status, res.json().await.unwrap())
}

async fn hits(server: &MockServer) -> usize {
    server.received_requests().await.unwrap().len()
}

async fn two_chains() -> (String, MockServer, MockServer) {
    let ethereum = mock_rpc_server::ok("0xeth").await;
    let unichain = mock_rpc_server::ok("0xuni").await;
    let app = spawn_settings(settings(vec![
        chain("ethereum", 1, vec![rpc("eth", ethereum.uri())]),
        chain("unichain-sepolia", 1301, vec![rpc("uni", unichain.uri())]),
    ]))
    .await;
    (app.addr, ethereum, unichain)
}

#[tokio::test]
async fn a_chain_is_reached_by_its_name_or_its_chain_id() {
    let (addr, _ethereum, _unichain) = two_chains().await;

    for (path, result) in [
        ("/rpc/ethereum", "0xeth"),
        ("/rpc/1", "0xeth"),
        ("/rpc/unichain-sepolia", "0xuni"),
        ("/rpc/1301", "0xuni"),
    ] {
        let (status, body) = post(&addr, path).await;

        assert_eq!(status, StatusCode::OK, "{path}");
        assert_eq!(body["result"], result, "{path}");
    }
}

#[tokio::test]
async fn an_unknown_chain_is_not_found_with_a_json_rpc_error() {
    let (addr, ethereum, unichain) = two_chains().await;

    for path in ["/rpc/nope", "/rpc/10"] {
        let (status, body) = post(&addr, path).await;

        assert_eq!(status, StatusCode::NOT_FOUND, "{path}");
        assert_eq!(body["error"]["code"], -32600, "{path}");
        assert_eq!(body["id"], Value::Null, "{path}");
    }
    assert_eq!(hits(&ethereum).await + hits(&unichain).await, 0);
}

#[tokio::test]
async fn failover_on_one_chain_leaves_the_other_untouched() {
    let broken = mock_rpc_server::failing(StatusCode::INTERNAL_SERVER_ERROR).await;
    let healthy = mock_rpc_server::ok("0xa").await;
    let other = mock_rpc_server::ok("0xb").await;
    let app = spawn_settings(settings(vec![
        chain(
            "a",
            1,
            vec![rpc("broken", broken.uri()), rpc("healthy", healthy.uri())],
        ),
        chain("b", 2, vec![rpc("other", other.uri())]),
    ]))
    .await;

    for _ in 0..4 {
        let (status, body) = post(&app.addr, "/rpc/a").await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["result"], "0xa");
    }

    assert!(hits(&broken).await > 0, "the broken upstream was tried");
    assert_eq!(hits(&healthy).await, 4);
    assert_eq!(hits(&other).await, 0);
}

#[tokio::test]
async fn identical_reads_on_two_chains_never_share_a_call() {
    let delay = Duration::from_millis(200);
    let a = mock_rpc_server::slow("0x1", delay).await;
    let b = mock_rpc_server::slow("0x1", delay).await;
    let mut chains = vec![
        chain("a", 1, vec![rpc("one", a.uri())]),
        chain("b", 2, vec![rpc("one", b.uri())]),
    ];
    for chain in &mut chains {
        chain.proxy.dedup.enabled = true;
    }
    let app = spawn_settings(settings(chains)).await;

    let replies = join_all(
        ["/rpc/a", "/rpc/a", "/rpc/b", "/rpc/b"]
            .into_iter()
            .map(|path| post(&app.addr, path)),
    )
    .await;

    assert!(replies.iter().all(|(status, _)| *status == StatusCode::OK));
    assert_eq!(hits(&a).await, 1, "chain a coalesced its own pair");
    assert_eq!(hits(&b).await, 1, "chain b coalesced its own pair");
}

#[tokio::test]
async fn each_chain_has_its_own_health_probe() {
    let (addr, _ethereum, _unichain) = two_chains().await;
    let client = reqwest::Client::new();

    for (path, status) in [
        ("/healthz", StatusCode::OK),
        ("/healthz/ethereum", StatusCode::OK),
        ("/healthz/1301", StatusCode::OK),
        ("/healthz/nope", StatusCode::NOT_FOUND),
    ] {
        let res = client.get(format!("{addr}{path}")).send().await.unwrap();

        assert_eq!(res.status(), status, "{path}");
    }
}
