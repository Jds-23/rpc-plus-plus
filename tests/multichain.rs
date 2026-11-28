use std::time::Duration;

use futures_util::future::join_all;
use reqwest::StatusCode;
use rpc_plus_plus::config::{ChainSettings, DeciderKind, Settings, UpstreamSettings};
use serde_json::{Value, json};
use wiremock::MockServer;

use rpc_plus_plus::app;
use tokio_util::sync::CancellationToken;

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
    mock_rpc_server::proxied_calls(server).await
}

async fn two_chains() -> (String, MockServer, MockServer) {
    let ethereum = mock_rpc_server::on_chain(1, "0xeth").await;
    let unichain = mock_rpc_server::on_chain(1301, "0xuni").await;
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
    let healthy = mock_rpc_server::on_chain(1, "0xa").await;
    let other = mock_rpc_server::on_chain(2, "0xb").await;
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
    let a = mock_rpc_server::slow_on_chain(1, "0x1", delay).await;
    let b = mock_rpc_server::slow_on_chain(2, "0x1", delay).await;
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

#[tokio::test]
async fn an_upstream_on_the_wrong_chain_fails_startup_by_label() {
    let right = mock_rpc_server::on_chain(1, "0x1").await;
    let wrong = mock_rpc_server::on_chain(1301, "0x1").await;
    let settings = settings(vec![chain(
        "ethereum",
        1,
        vec![rpc("right", right.uri()), rpc("wrong", wrong.uri())],
    )]);

    let error = match app::build(settings, &CancellationToken::new()).await {
        Ok(_) => panic!("startup should fail"),
        Err(error) => format!("{error:#}"),
    };

    assert!(error.contains("wrong"), "{error}");
    assert!(error.contains("ethereum"), "{error}");
    assert!(error.contains("1301"), "{error}");
    assert!(!error.contains(&wrong.uri()), "{error}");
}

#[tokio::test]
async fn an_upstream_that_cannot_tell_its_chain_still_lets_startup_finish() {
    let dead = rpc("dead", "http://127.0.0.1:1");
    let erroring = mock_rpc_server::failing(StatusCode::INTERNAL_SERVER_ERROR).await;
    let unparsable = mock_rpc_server::ok("0xeth").await;
    let app = spawn_settings(settings(vec![chain(
        "ethereum",
        1,
        vec![
            dead,
            rpc("erroring", erroring.uri()),
            rpc("unparsable", unparsable.uri()),
        ],
    )]))
    .await;

    let res = reqwest::Client::new()
        .get(format!("{}/healthz/ethereum", app.addr))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), StatusCode::OK);
}

#[tokio::test]
async fn every_upstream_of_every_chain_is_asked_once_at_startup() {
    let ethereum = mock_rpc_server::on_chain(1, "0x1").await;
    let unichain = mock_rpc_server::on_chain(1301, "0x1").await;
    spawn_settings(settings(vec![
        chain("ethereum", 1, vec![rpc("eth", ethereum.uri())]),
        chain("unichain-sepolia", 1301, vec![rpc("uni", unichain.uri())]),
    ]))
    .await;

    for server in [&ethereum, &unichain] {
        let asked = server.received_requests().await.unwrap().len();
        assert_eq!(asked, 1);
        assert_eq!(hits(server).await, 0);
    }
}
