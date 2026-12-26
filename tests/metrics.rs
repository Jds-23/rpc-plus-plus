use reqwest::{StatusCode, header::CONTENT_TYPE};
use serde_json::json;

use crate::common::{
    mock_rpc_server, rpc, spawn_app, spawn_settings, test_chain, test_multichain_settings,
    test_settings,
};

mod common;

async fn post(client: &reqwest::Client, addr: &str, chain: &str) -> StatusCode {
    client
        .post(format!("{addr}/rpc/{chain}"))
        .json(&json!({"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}))
        .send()
        .await
        .unwrap()
        .status()
}

async fn metrics(client: &reqwest::Client, addr: &str) -> String {
    let res = client.get(format!("{addr}/metrics")).send().await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    res.text().await.unwrap()
}

fn assert_has_lines(body: &str, lines: &[&str]) {
    for line in lines {
        assert!(
            body.lines().any(|l| l == *line),
            "missing {line:?} in:\n{body}"
        );
    }
}

#[tokio::test]
async fn metrics_expose_what_the_proxy_did() {
    let upstream = mock_rpc_server::ok("0x1").await;
    let addr = spawn_app(test_settings(vec![rpc("one", upstream.uri())])).await;
    let client = reqwest::Client::new();

    post(&client, &addr, "test").await;

    let res = client.get(format!("{addr}/metrics")).send().await.unwrap();

    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(res.headers()[CONTENT_TYPE], "text/plain; version=0.0.4");
    assert_has_lines(
        &res.text().await.unwrap(),
        &[
            r#"rpc_attempts_total{chain="test",outcome="success",upstream="one"} 1"#,
            r#"rpc_requests_total{chain="test",method="eth_blockNumber",outcome="success"} 1"#,
            r#"rpc_requests_coalesced_total{chain="test"} 0"#,
        ],
    );
}

#[tokio::test]
async fn a_failover_counts_only_on_its_own_chain() {
    let broken = mock_rpc_server::failing(StatusCode::INTERNAL_SERVER_ERROR).await;
    let healthy = mock_rpc_server::on_chain(1, "0xa").await;
    let other = mock_rpc_server::on_chain(2, "0xb").await;
    let app = spawn_settings(test_multichain_settings(vec![
        test_chain(
            "a",
            1,
            vec![rpc("broken", broken.uri()), rpc("healthy", healthy.uri())],
        ),
        test_chain("b", 2, vec![rpc("other", other.uri())]),
    ]))
    .await;
    let client = reqwest::Client::new();

    for _ in 0..4 {
        assert_eq!(post(&client, &app.addr, "a").await, StatusCode::OK);
    }

    let body = metrics(&client, &app.addr).await;
    let failovers = |chain: &str, upstream: &str| -> f64 {
        let series = format!(r#"rpc_failovers_total{{chain="{chain}",upstream="{upstream}"}} "#);
        body.lines()
            .find_map(|line| line.strip_prefix(&series))
            .unwrap_or_else(|| panic!("missing {series:?} in:\n{body}"))
            .parse()
            .unwrap()
    };

    assert!(failovers("a", "broken") > 0.0);
    assert_eq!(failovers("a", "healthy"), 0.0);
    assert_eq!(failovers("b", "other"), 0.0);
}

#[tokio::test]
async fn a_null_retry_counts_as_an_attempt_but_not_as_a_failover_or_a_hedge() {
    for hedge in [false, true] {
        let lagging = mock_rpc_server::ok(serde_json::Value::Null).await;
        let live = mock_rpc_server::ok("0x1").await;
        let mut settings = test_settings(vec![rpc("one", lagging.uri()), rpc("two", live.uri())]);
        settings.application.proxy.hedge.enabled = hedge;
        settings.application.proxy.hedge.after_in_millis = 5000;
        let addr = spawn_app(settings).await;
        let client = reqwest::Client::new();

        client
            .post(format!("{addr}/rpc/test"))
            .json(&json!({"jsonrpc":"2.0","id":1,"method":"eth_getTransactionReceipt","params":["0xaa"]}))
            .send()
            .await
            .unwrap();

        assert_has_lines(
            &metrics(&client, &addr).await,
            &[
                r#"rpc_attempts_total{chain="test",outcome="success",upstream="one"} 1"#,
                r#"rpc_attempts_total{chain="test",outcome="success",upstream="two"} 1"#,
                r#"rpc_failovers_total{chain="test",upstream="one"} 0"#,
                r#"rpc_hedges_total{chain="test",upstream="one",to="two"} 0"#,
                r#"rpc_request_attempts_sum{chain="test",method="eth_getTransactionReceipt"} 2"#,
            ],
        );
    }
}

#[tokio::test]
async fn one_upstream_label_on_two_chains_is_two_series() {
    let a = mock_rpc_server::on_chain(1, "0x1").await;
    let b = mock_rpc_server::on_chain(2, "0x2").await;
    let app = spawn_settings(test_multichain_settings(vec![
        test_chain("a", 1, vec![rpc("alchemy", a.uri())]),
        test_chain("b", 2, vec![rpc("alchemy", b.uri())]),
    ]))
    .await;
    let client = reqwest::Client::new();

    post(&client, &app.addr, "a").await;
    post(&client, &app.addr, "b").await;
    post(&client, &app.addr, "b").await;

    assert_has_lines(
        &metrics(&client, &app.addr).await,
        &[
            r#"rpc_attempts_total{chain="a",outcome="success",upstream="alchemy"} 1"#,
            r#"rpc_attempts_total{chain="b",outcome="success",upstream="alchemy"} 2"#,
        ],
    );
}
