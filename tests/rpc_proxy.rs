use std::time::{Duration, Instant};

use futures_util::future::join_all;
use reqwest::StatusCode;
use rpc_plus_plus::config::{Settings, UpstreamSettings};
use serde_json::{Value, json};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::common::{
    least_latency, mock_rpc_server, observer_for, rpc, spawn_app,
    spawn_app_with_observer_and_decider, test_settings,
};

mod common;

#[tokio::test]
async fn proxies_reponse_from_upstream() {
    let mock_rpc_server = mock_rpc_server::ok("0x1").await;
    let settings = test_settings(vec![rpc("one", mock_rpc_server.uri())]);
    let addr = spawn_app(settings).await;

    let res = reqwest::Client::new()
        .post(format!("{addr}/rpc/test"))
        .json(&json!({"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    let body: serde_json::Value = res.json().await.unwrap();
    assert_eq!(body["result"], "0x1");
}

#[tokio::test]
async fn round_robin_distributes_evenly() {
    let a = mock_rpc_server::ok("0xa").await;
    let b = mock_rpc_server::ok("0xb").await;
    let settings = test_settings(vec![rpc("one", a.uri()), rpc("two", b.uri())]);
    let addr = spawn_app(settings).await;

    let client = reqwest::Client::new();
    for index in 0..4 {
        let res = client
            .post(format!("{addr}/rpc/test"))
            .json(&json!({"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[]}))
            .send()
            .await
            .unwrap();
        assert!(res.status().is_success());
        let body: serde_json::Value = res.json().await.unwrap();
        if index % 2 == 0 {
            assert_eq!(body["result"], "0xa");
        } else {
            assert_eq!(body["result"], "0xb");
        }
    }

    assert_eq!(a.received_requests().await.unwrap().len(), 2);
    assert_eq!(b.received_requests().await.unwrap().len(), 2);
}

#[tokio::test]
async fn works_fine_when_one_uptream_works() {
    let a = mock_rpc_server::ok("0xa").await;
    let b = mock_rpc_server::failing(StatusCode::SERVICE_UNAVAILABLE).await;
    let mut settings = test_settings(vec![rpc("one", a.uri()), rpc("two", b.uri())]);
    settings.application.proxy.retry_after_in_millis = 0;
    let addr = spawn_app(settings).await;

    let client = reqwest::Client::new();
    for _ in 0..4 {
        let res = client
            .post(format!("{addr}/rpc/test"))
            .json(&json!({"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[]}))
            .send()
            .await
            .unwrap();
        assert!(res.status().is_success());
        let body: serde_json::Value = res.json().await.unwrap();
        assert_eq!(body["result"], "0xa");
    }

    assert_eq!(a.received_requests().await.unwrap().len(), 4);
    assert_eq!(b.received_requests().await.unwrap().len(), 2);
}

#[tokio::test]
async fn every_upstream_failing_returns_the_last_error() {
    let a = mock_rpc_server::failing(StatusCode::SERVICE_UNAVAILABLE).await;
    let b = mock_rpc_server::failing(StatusCode::BAD_GATEWAY).await;
    let mut settings = test_settings(vec![rpc("one", a.uri()), rpc("two", b.uri())]);
    settings.application.proxy.max_attempt = 2;
    settings.application.proxy.retry_after_in_millis = 0;
    let addr = spawn_app(settings).await;

    let client = reqwest::Client::new();
    for index in 0..4 {
        let res = client
            .post(format!("{addr}/rpc/test"))
            .json(&json!({"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[]}))
            .send()
            .await
            .unwrap();
        assert!(res.status().is_success());
        let body: serde_json::Value = res.json().await.unwrap();
        assert_eq!(body["error"]["code"], -32603);
        let (last, first) = if index % 2 == 0 {
            ("502", "503")
        } else {
            ("503", "502")
        };
        let message = body["error"]["message"].as_str().unwrap();
        assert!(
            message.contains(last) && !message.contains(first),
            "request {index}: expected the second upstream's {last}, got {message:?}"
        );
    }

    assert_eq!(a.received_requests().await.unwrap().len(), 4);
    assert_eq!(b.received_requests().await.unwrap().len(), 4);
}

#[tokio::test]
async fn single_upstream_is_tried_once() {
    let a = mock_rpc_server::failing(StatusCode::SERVICE_UNAVAILABLE).await;
    let mut settings = test_settings(vec![rpc("one", a.uri())]);
    settings.application.proxy.max_attempt = 3;
    settings.application.proxy.retry_after_in_millis = 3000;
    let addr = spawn_app(settings).await;

    let started_at = Instant::now();
    let res = reqwest::Client::new()
        .post(format!("{addr}/rpc/test"))
        .json(&json!({"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[]}))
        .send()
        .await
        .unwrap();
    let elapsed = started_at.elapsed();

    assert!(res.status().is_success());
    let body: serde_json::Value = res.json().await.unwrap();
    assert_eq!(body["error"]["code"], -32603);

    assert_eq!(a.received_requests().await.unwrap().len(), 1);
    assert!(
        elapsed < std::time::Duration::from_secs(1),
        "answered in {elapsed:?}, expected no retry_after sleep"
    );
}

#[tokio::test]
async fn a_json_rpc_error_moves_to_the_next_upstream() {
    let limited = mock_rpc_server::rpc_erroring(-32005, "limit exceeded").await;
    let live = mock_rpc_server::ok("0xb").await;
    let mut settings = test_settings(vec![rpc("one", limited.uri()), rpc("two", live.uri())]);
    settings.application.proxy.retry_after_in_millis = 0;
    let addr = spawn_app(settings).await;

    let res = reqwest::Client::new()
        .post(format!("{addr}/rpc/test"))
        .json(&json!({"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
    let body: serde_json::Value = res.json().await.unwrap();
    assert_eq!(body["result"], "0xb");

    assert_eq!(limited.received_requests().await.unwrap().len(), 1);
    assert_eq!(live.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn a_non_retryable_rpc_error_returns_the_upstream_body() {
    const INVALID: &str =
        r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32602,"message":"invalid params"}}"#;
    let invalid = mock_rpc_server::raw(INVALID).await;
    let live = mock_rpc_server::ok("0xb").await;
    let mut settings = test_settings(vec![rpc("one", invalid.uri()), rpc("two", live.uri())]);
    settings.application.proxy.retry_after_in_millis = 0;
    let addr = spawn_app(settings).await;

    let res = reqwest::Client::new()
        .post(format!("{addr}/rpc/test"))
        .json(&json!({"jsonrpc":"2.0","id":1,"method":"eth_getBalance","params":[]}))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
    assert_eq!(res.bytes().await.unwrap(), INVALID.as_bytes());
    assert_eq!(invalid.received_requests().await.unwrap().len(), 1);
    assert_eq!(live.received_requests().await.unwrap().len(), 0);
}

#[tokio::test]
async fn a_revert_keeps_its_data() {
    const REVERTED: &str = r#"{"jsonrpc":"2.0","id":1,"error":{"code":3,"message":"execution reverted: nope","data":"0x08c379a0"}}"#;
    let reverting = mock_rpc_server::raw(REVERTED).await;
    let live = mock_rpc_server::ok("0xb").await;
    let mut settings = test_settings(vec![rpc("one", reverting.uri()), rpc("two", live.uri())]);
    settings.application.proxy.retry_after_in_millis = 0;
    let addr = spawn_app(settings).await;

    let res = reqwest::Client::new()
        .post(format!("{addr}/rpc/test"))
        .json(&json!({"jsonrpc":"2.0","id":1,"method":"eth_call","params":[]}))
        .send()
        .await
        .unwrap();

    let body: Value = res.json().await.unwrap();
    assert_eq!(body["error"]["code"], 3);
    assert_eq!(body["error"]["message"], "execution reverted: nope");
    assert_eq!(body["error"]["data"], "0x08c379a0");
    assert_eq!(live.received_requests().await.unwrap().len(), 0);
}

#[tokio::test]
async fn an_exhausted_rpc_error_chain_returns_the_last_upstream_error() {
    let a = mock_rpc_server::rpc_erroring(-32005, "a limit exceeded").await;
    let b = mock_rpc_server::rpc_erroring(-32005, "b limit exceeded").await;
    let mut settings = test_settings(vec![rpc("one", a.uri()), rpc("two", b.uri())]);
    settings.application.proxy.max_attempt = 2;
    settings.application.proxy.retry_after_in_millis = 0;
    let addr = spawn_app(settings).await;

    let res = reqwest::Client::new()
        .post(format!("{addr}/rpc/test"))
        .json(&json!({"jsonrpc":"2.0","id":7,"method":"eth_blockNumber","params":[]}))
        .send()
        .await
        .unwrap();

    let body: Value = res.json().await.unwrap();
    assert_eq!(body["error"]["code"], -32005);
    assert_eq!(body["error"]["message"], "b limit exceeded");
    assert_eq!(body["id"], 7);
    assert_eq!(a.received_requests().await.unwrap().len(), 1);
    assert_eq!(b.received_requests().await.unwrap().len(), 1);
}

const SEND_RAW: &str = "eth_sendRawTransaction";

#[tokio::test]
async fn a_slow_write_is_not_hedged() {
    let slow = mock_rpc_server::slow("0xa", std::time::Duration::from_millis(500)).await;
    let fast = mock_rpc_server::ok("0xb").await;
    let mut settings = test_settings(vec![rpc("one", slow.uri()), rpc("two", fast.uri())]);
    settings.application.proxy.hedge.enabled = true;
    settings.application.proxy.hedge.after_in_millis = 50;
    let addr = spawn_app(settings).await;

    let res = reqwest::Client::new()
        .post(format!("{addr}/rpc/test"))
        .json(&json!({"jsonrpc":"2.0","id":1,"method":SEND_RAW,"params":["0x00"]}))
        .send()
        .await
        .unwrap();

    let body: serde_json::Value = res.json().await.unwrap();
    assert_eq!(body["result"], "0xa", "we waited for the only legal call");
    assert_eq!(slow.received_requests().await.unwrap().len(), 1);
    assert_eq!(
        fast.received_requests().await.unwrap().len(),
        0,
        "a write must never reach a second upstream"
    );
}

#[tokio::test]
async fn a_failed_write_is_not_retried_while_hedging() {
    let down = mock_rpc_server::failing(StatusCode::SERVICE_UNAVAILABLE).await;
    let live = mock_rpc_server::ok("0xb").await;
    let mut settings = test_settings(vec![rpc("one", down.uri()), rpc("two", live.uri())]);
    settings.application.proxy.hedge.enabled = true;
    settings.application.proxy.retry_after_in_millis = 0;
    let addr = spawn_app(settings).await;

    let res = reqwest::Client::new()
        .post(format!("{addr}/rpc/test"))
        .json(&json!({"jsonrpc":"2.0","id":1,"method":SEND_RAW,"params":["0x00"]}))
        .send()
        .await
        .unwrap();

    let body: serde_json::Value = res.json().await.unwrap();
    assert_eq!(body["error"]["code"], -32603, "its own failure");
    assert_eq!(down.received_requests().await.unwrap().len(), 1);
    assert_eq!(
        live.received_requests().await.unwrap().len(),
        0,
        "the first send may already have landed"
    );
}

async fn assert_not_retried_with_hedging_off(method: &str) {
    let down = mock_rpc_server::failing(StatusCode::SERVICE_UNAVAILABLE).await;
    let live = mock_rpc_server::ok("0xb").await;
    let mut settings = test_settings(vec![rpc("one", down.uri()), rpc("two", live.uri())]);
    settings.application.proxy.hedge.enabled = false;
    settings.application.proxy.retry_after_in_millis = 0;
    let addr = spawn_app(settings).await;

    let request = json!({"jsonrpc":"2.0","id":1,"method":method,"params":["0x00"]});
    let body = post(&reqwest::Client::new(), &addr, request).await;

    assert_eq!(body["error"]["code"], -32603, "its own failure");
    let message = body["error"]["message"].as_str().unwrap();
    assert!(message.contains("503"), "got {message:?}");
    assert_eq!(hits(&down).await, 1);
    assert_eq!(
        hits(&live).await,
        0,
        "the first send may already have landed"
    );
}

#[tokio::test]
async fn a_failed_write_is_not_retried_with_hedging_off() {
    assert_not_retried_with_hedging_off(SEND_RAW).await;
}

#[tokio::test]
async fn a_failed_unknown_method_is_not_retried_with_hedging_off() {
    assert_not_retried_with_hedging_off("eth_notARealMethod").await;
}

const READ: &str = "eth_blockNumber";
const TRACE: &str = "debug_traceTransaction";

async fn lacking_method() -> wiremock::MockServer {
    mock_rpc_server::rpc_erroring(-32601, "method not found").await
}

async fn ask(upstreams: &[&wiremock::MockServer], hedge: bool, method: &str) -> Value {
    ask_with_null_retries(upstreams, hedge, method, 1).await
}

fn labelled(upstreams: &[&wiremock::MockServer]) -> Vec<UpstreamSettings> {
    ["one", "two", "three"]
        .iter()
        .zip(upstreams)
        .map(|(label, upstream)| rpc(label, upstream.uri()))
        .collect()
}

async fn ask_with_null_retries(
    upstreams: &[&wiremock::MockServer],
    hedge: bool,
    method: &str,
    max_null_retries: u64,
) -> Value {
    let mut settings = test_settings(labelled(upstreams));
    settings.application.proxy.max_attempt = 3;
    settings.application.proxy.max_null_retries = max_null_retries;
    settings.application.proxy.retry_after_in_millis = 0;
    settings.application.proxy.hedge.enabled = hedge;
    settings.application.proxy.hedge.after_in_millis = 5000;
    let addr = spawn_app(settings).await;

    let request = json!({"jsonrpc":"2.0","id":1,"method":method,"params":[]});
    post(&reqwest::Client::new(), &addr, request).await
}

fn assert_failed_with_503(body: &Value) {
    assert_eq!(body["error"]["code"], -32603, "got {body}");
    let message = body["error"]["message"].as_str().unwrap();
    assert!(message.contains("503"), "got {message:?}");
}

#[tokio::test]
async fn a_missing_method_moves_to_the_next_upstream() {
    for hedge in [false, true] {
        for method in [READ, TRACE, SEND_RAW] {
            let lacking = lacking_method().await;
            let live = mock_rpc_server::ok("0xb").await;

            let body = ask(&[&lacking, &live], hedge, method).await;

            assert_eq!(body["result"], "0xb", "{method}, hedge {hedge}");
            assert_eq!(hits(&lacking).await, 1);
            assert_eq!(hits(&live).await, 1);
        }
    }
}

#[tokio::test]
async fn a_method_missing_everywhere_returns_the_upstream_error() {
    for hedge in [false, true] {
        for method in [READ, TRACE] {
            let (a, b) = (lacking_method().await, lacking_method().await);

            let body = ask(&[&a, &b], hedge, method).await;

            assert_eq!(body["error"]["code"], -32601, "{method}, hedge {hedge}");
            assert_eq!(body["error"]["message"], "method not found");
            assert_eq!((hits(&a).await, hits(&b).await), (1, 1));
        }
    }
}

#[tokio::test]
async fn a_write_that_fails_after_a_missing_method_goes_no_further() {
    for hedge in [false, true] {
        for method in [SEND_RAW, TRACE] {
            let lacking = lacking_method().await;
            let down = mock_rpc_server::failing(StatusCode::SERVICE_UNAVAILABLE).await;
            let live = mock_rpc_server::ok("0xc").await;

            let body = ask(&[&lacking, &down, &live], hedge, method).await;

            assert_failed_with_503(&body);
            assert_eq!(hits(&down).await, 1);
            assert_eq!(
                hits(&live).await,
                0,
                "{method}, hedge {hedge}: the second send may already have landed"
            );
        }
    }
}

#[tokio::test]
async fn a_missing_method_never_hides_an_outage() {
    for hedge in [false, true] {
        for lacking_first in [false, true] {
            let lacking = lacking_method().await;
            let down = mock_rpc_server::failing(StatusCode::SERVICE_UNAVAILABLE).await;
            let upstreams = if lacking_first {
                [&lacking, &down]
            } else {
                [&down, &lacking]
            };

            let body = ask(&upstreams, hedge, READ).await;

            assert_failed_with_503(&body);
            assert_eq!((hits(&lacking).await, hits(&down).await), (1, 1));
        }
    }
}

#[tokio::test]
async fn missing_methods_stop_at_max_attempt() {
    for method in [READ, TRACE] {
        let (a, b) = (lacking_method().await, lacking_method().await);
        let live = mock_rpc_server::ok("0xc").await;
        let mut settings = test_settings(vec![
            rpc("one", a.uri()),
            rpc("two", b.uri()),
            rpc("three", live.uri()),
        ]);
        settings.application.proxy.max_attempt = 2;
        let addr = spawn_app(settings).await;

        let request = json!({"jsonrpc":"2.0","id":1,"method":method,"params":[]});
        let body = post(&reqwest::Client::new(), &addr, request).await;

        assert_eq!(body["error"]["code"], -32601);
        assert_eq!(hits(&live).await, 0);
    }
}

#[tokio::test]
async fn only_an_ordinary_failure_waits_retry_after() {
    const RETRY_AFTER: Duration = Duration::from_millis(1500);
    let lacking = lacking_method().await;
    let down = mock_rpc_server::failing(StatusCode::SERVICE_UNAVAILABLE).await;

    for (first, waits) in [(&lacking, false), (&down, true)] {
        let live = mock_rpc_server::ok("0xb").await;
        let mut settings = test_settings(vec![rpc("one", first.uri()), rpc("two", live.uri())]);
        settings.application.proxy.retry_after_in_millis = RETRY_AFTER.as_millis() as u64;
        let addr = spawn_app(settings).await;

        let started_at = Instant::now();
        let body = post(&reqwest::Client::new(), &addr, block_number(json!(1))).await;

        assert_eq!(body["result"], "0xb");
        assert_eq!(started_at.elapsed() >= RETRY_AFTER, waits);
    }
}

const RECEIPT: &str = "eth_getTransactionReceipt";

async fn null() -> wiremock::MockServer {
    mock_rpc_server::ok(Value::Null).await
}

fn assert_null_result(body: &Value) {
    assert_eq!(body, &json!({"jsonrpc":"2.0","id":1,"result":null}));
}

#[tokio::test]
async fn a_null_result_asks_a_second_upstream() {
    for hedge in [false, true] {
        for method in [
            RECEIPT,
            "eth_getTransactionByHash",
            "eth_getBlockByHash",
            "eth_getBlockByNumber",
        ] {
            let lagging = null().await;
            let live = mock_rpc_server::ok(json!({"status":"0x1","to":null})).await;

            let body = ask(&[&lagging, &live], hedge, method).await;

            assert_eq!(
                body["result"],
                json!({"status":"0x1","to":null}),
                "{method}, hedge {hedge}"
            );
            assert_eq!((hits(&lagging).await, hits(&live).await), (1, 1));
        }
    }
}

#[tokio::test]
async fn null_retries_stop_at_the_budget() {
    for hedge in [false, true] {
        for (max_null_retries, expected) in [(0, (1, 0, 0)), (1, (1, 1, 0)), (2, (1, 1, 1))] {
            let (a, b, c) = (null().await, null().await, null().await);

            let body = ask_with_null_retries(&[&a, &b, &c], hedge, RECEIPT, max_null_retries).await;

            assert_null_result(&body);
            assert_eq!(
                (hits(&a).await, hits(&b).await, hits(&c).await),
                expected,
                "budget {max_null_retries}, hedge {hedge}"
            );
        }
    }
}

#[tokio::test]
async fn a_null_from_any_other_method_is_final() {
    for hedge in [false, true] {
        for method in ["eth_call", "eth_getCode", "eth_getBlockReceipts", TRACE] {
            let empty = null().await;
            let live = mock_rpc_server::ok("0xb").await;

            let body = ask(&[&empty, &live], hedge, method).await;

            assert_null_result(&body);
            assert_eq!(hits(&live).await, 0, "{method}, hedge {hedge}");
        }
    }
}

#[tokio::test]
async fn a_failure_after_a_null_returns_the_null() {
    for hedge in [false, true] {
        let lagging = null().await;
        let down = mock_rpc_server::failing(StatusCode::SERVICE_UNAVAILABLE).await;
        let live = mock_rpc_server::ok("0xc").await;

        let body = ask(&[&lagging, &down, &live], hedge, RECEIPT).await;

        assert_null_result(&body);
        assert_eq!(hits(&down).await, 1);
        assert_eq!(hits(&live).await, 0, "hedge {hedge}: the budget is spent");
    }
}

#[tokio::test]
async fn a_final_error_after_a_null_returns_the_null() {
    for hedge in [false, true] {
        let lagging = null().await;
        let invalid = mock_rpc_server::rpc_erroring(-32602, "invalid params").await;

        let body = ask(&[&lagging, &invalid], hedge, RECEIPT).await;

        assert_null_result(&body);
        assert_eq!(hits(&invalid).await, 1);
    }
}

#[tokio::test]
async fn a_failure_before_a_null_leaves_the_budget_whole() {
    for hedge in [false, true] {
        let down = mock_rpc_server::failing(StatusCode::SERVICE_UNAVAILABLE).await;
        let lagging = null().await;
        let live = mock_rpc_server::ok("0xc").await;

        let body = ask(&[&down, &lagging, &live], hedge, RECEIPT).await;

        assert_eq!(body["result"], "0xc", "hedge {hedge}");
    }
}

#[tokio::test]
async fn nothing_waits_retry_after_once_a_null_is_held() {
    const RETRY_AFTER: Duration = Duration::from_millis(1500);
    let lagging = null().await;
    let down = mock_rpc_server::failing(StatusCode::SERVICE_UNAVAILABLE).await;
    let live = mock_rpc_server::ok("0xc").await;
    let mut settings = test_settings(vec![
        rpc("one", lagging.uri()),
        rpc("two", down.uri()),
        rpc("three", live.uri()),
    ]);
    settings.application.proxy.max_null_retries = 2;
    settings.application.proxy.retry_after_in_millis = RETRY_AFTER.as_millis() as u64;
    let addr = spawn_app(settings).await;

    let started_at = Instant::now();
    let body = post(&reqwest::Client::new(), &addr, receipt(1)).await;

    assert_eq!(body["result"], "0xc");
    assert!(started_at.elapsed() < RETRY_AFTER);
}

#[tokio::test]
async fn a_fast_null_from_the_hedge_does_not_beat_a_slow_receipt() {
    let slow = mock_rpc_server::slow("0xa", Duration::from_millis(500)).await;
    let lagging = null().await;
    let mut settings = test_settings(vec![rpc("one", slow.uri()), rpc("two", lagging.uri())]);
    settings.application.proxy.hedge.enabled = true;
    settings.application.proxy.hedge.after_in_millis = 50;
    let addr = spawn_app(settings).await;

    let body = post(&reqwest::Client::new(), &addr, receipt(1)).await;

    assert_eq!(body["result"], "0xa");
    assert_eq!(hits(&lagging).await, 1);
}

#[tokio::test]
async fn followers_share_a_null_under_their_own_id() {
    let slow_null = mock_rpc_server::slow(Value::Null, UPSTREAM_DELAY).await;
    let lagging = null().await;
    let mut settings = test_settings(vec![rpc("one", slow_null.uri()), rpc("two", lagging.uri())]);
    settings.application.proxy.dedup.enabled = true;
    let addr = spawn_app(settings).await;

    let answers = all_at_once(&addr, (0..5).map(receipt).collect()).await;

    for (id, answer) in answers.iter().enumerate() {
        assert_eq!(answer, &json!({"jsonrpc":"2.0","id":id,"result":null}));
    }
    assert_eq!((hits(&slow_null).await, hits(&lagging).await), (1, 1));
}

fn receipt(id: u64) -> Value {
    json!({"jsonrpc":"2.0","id":id,"method":RECEIPT,"params":["0xaa"]})
}

#[tokio::test]
async fn a_slow_read_is_hedged() {
    let slow = mock_rpc_server::slow("0xa", std::time::Duration::from_millis(500)).await;
    let fast = mock_rpc_server::ok("0xb").await;
    let mut settings = test_settings(vec![rpc("one", slow.uri()), rpc("two", fast.uri())]);
    settings.application.proxy.hedge.enabled = true;
    settings.application.proxy.hedge.after_in_millis = 50;
    let addr = spawn_app(settings).await;

    let res = reqwest::Client::new()
        .post(format!("{addr}/rpc/test"))
        .json(&json!({"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}))
        .send()
        .await
        .unwrap();

    let body: serde_json::Value = res.json().await.unwrap();
    assert_eq!(body["result"], "0xb", "the hedge answered first");
}

const UPSTREAM_DELAY: Duration = Duration::from_millis(300);

async fn slow_proxy(dedup: bool) -> (String, wiremock::MockServer) {
    let upstream = mock_rpc_server::slow("0x10", UPSTREAM_DELAY).await;
    let mut settings = test_settings(vec![rpc("one", upstream.uri())]);
    settings.application.proxy.dedup.enabled = dedup;
    (spawn_app(settings).await, upstream)
}

async fn post(client: &reqwest::Client, addr: &str, request: Value) -> Value {
    let res = client
        .post(format!("{addr}/rpc/test"))
        .json(&request)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    res.json().await.unwrap()
}

async fn all_at_once(addr: &str, requests: Vec<Value>) -> Vec<Value> {
    let client = reqwest::Client::new();
    join_all(requests.into_iter().map(|r| post(&client, addr, r))).await
}

fn block_number(id: Value) -> Value {
    json!({"jsonrpc":"2.0","id":id,"method":"eth_blockNumber","params":[]})
}

async fn hits(upstream: &wiremock::MockServer) -> usize {
    upstream.received_requests().await.unwrap().len()
}

#[tokio::test]
async fn concurrent_identical_reads_share_one_upstream_call() {
    let (addr, upstream) = slow_proxy(true).await;
    let mut ids: Vec<Value> = (0..10).map(Value::from).collect();
    ids.push(json!("abc"));

    let answers = all_at_once(&addr, ids.iter().cloned().map(block_number).collect()).await;

    assert_eq!(
        hits(&upstream).await,
        1,
        "11 identical reads, one upstream call"
    );
    for (answer, id) in answers.iter().zip(&ids) {
        assert_eq!(&answer["id"], id, "every caller gets its own id back");
        assert_eq!(answer["result"], "0x10");
    }
}

#[tokio::test]
async fn identical_writes_are_never_coalesced() {
    let (addr, upstream) = slow_proxy(true).await;
    let send = |id: u64| json!({"jsonrpc":"2.0","id":id,"method":"eth_sendRawTransaction","params":["0xf86c"]});

    all_at_once(&addr, vec![send(1), send(2)]).await;

    assert_eq!(hits(&upstream).await, 2, "two sends are two intents");
}

#[tokio::test]
async fn different_params_are_different_questions() {
    let (addr, upstream) = slow_proxy(true).await;
    let balance = |who: &str| json!({"jsonrpc":"2.0","id":1,"method":"eth_getBalance","params":[who, "latest"]});

    all_at_once(&addr, vec![balance("0xaa"), balance("0xbb")]).await;

    assert_eq!(hits(&upstream).await, 2);
}

#[tokio::test]
async fn the_leader_hanging_up_strands_no_follower() {
    let (addr, upstream) = slow_proxy(true).await;
    let client = reqwest::Client::new();

    let leader = tokio::spawn({
        let (client, addr) = (client.clone(), addr.clone());
        async move { post(&client, &addr, block_number(json!(0))).await }
    });
    tokio::time::sleep(UPSTREAM_DELAY / 6).await;
    let followers: Vec<_> = (1..4)
        .map(|id| {
            let (client, addr) = (client.clone(), addr.clone());
            tokio::spawn(async move { post(&client, &addr, block_number(json!(id))).await })
        })
        .collect();
    tokio::time::sleep(UPSTREAM_DELAY / 6).await;
    leader.abort();

    for (id, follower) in (1..4).zip(followers) {
        let answer = follower.await.expect("follower panicked");
        assert_eq!(
            answer["id"], id,
            "a follower is answered after the leader left"
        );
        assert_eq!(answer["result"], "0x10");
    }
    assert_eq!(hits(&upstream).await, 1, "and it is still the one call");
}

#[tokio::test]
async fn a_finished_flight_is_not_a_cache() {
    let (addr, upstream) = slow_proxy(true).await;

    all_at_once(&addr, vec![block_number(json!(1))]).await;
    all_at_once(&addr, vec![block_number(json!(2))]).await;

    assert_eq!(hits(&upstream).await, 2, "a later request asks again");
}

#[tokio::test]
async fn dedup_off_sends_every_request() {
    let (addr, upstream) = slow_proxy(false).await;

    all_at_once(&addr, (0..5).map(|id| block_number(json!(id))).collect()).await;

    assert_eq!(
        hits(&upstream).await,
        5,
        "off by default, and off means today's path"
    );
}

#[tokio::test]
async fn a_follower_whose_reply_cannot_be_readdressed_runs_alone() {
    let upstream = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::method("POST"))
        .respond_with(
            wiremock::ResponseTemplate::new(200)
                .set_body_string("[]")
                .set_delay(UPSTREAM_DELAY),
        )
        .mount(&upstream)
        .await;
    let mut settings = test_settings(vec![rpc("one", upstream.uri())]);
    settings.application.proxy.dedup.enabled = true;
    let addr = spawn_app(settings).await;

    let client = reqwest::Client::new();
    let bodies = join_all((0..3).map(|id| {
        let client = client.clone();
        let addr = addr.clone();
        async move {
            let res = client
                .post(format!("{addr}/rpc/test"))
                .json(&block_number(json!(id)))
                .send()
                .await
                .unwrap();
            assert_eq!(res.status(), 200);
            res.text().await.unwrap()
        }
    }))
    .await;

    assert!(bodies.iter().all(|body| body == "[]"));
    assert_eq!(
        hits(&upstream).await,
        3,
        "the leader's call plus one of its own per follower"
    );
}

#[tokio::test]
async fn dedup_and_hedging_compose() {
    let slow = mock_rpc_server::slow("0xa", Duration::from_millis(500)).await;
    let fast = mock_rpc_server::ok("0xb").await;
    let mut settings = test_settings(vec![rpc("one", slow.uri()), rpc("two", fast.uri())]);
    settings.application.proxy.hedge.enabled = true;
    settings.application.proxy.hedge.after_in_millis = 50;
    settings.application.proxy.dedup.enabled = true;
    let addr = spawn_app(settings).await;

    let ids: Vec<Value> = (0..5).map(Value::from).collect();
    let answers = all_at_once(&addr, ids.iter().cloned().map(block_number).collect()).await;

    for (answer, id) in answers.iter().zip(&ids) {
        assert_eq!(&answer["id"], id);
        assert_eq!(answer["result"], "0xb", "the flight's hedge answered first");
    }
    assert_eq!(hits(&slow).await, 1, "one flight, one first call");
    assert_eq!(hits(&fast).await, 1, "and one hedge");
}

#[tokio::test]
async fn least_latency_routes_away_from_an_upstream_that_slows_down() {
    let a = mock_rpc_server::ok("0xa").await;
    let b = mock_rpc_server::ok("0xb").await;
    let c = mock_rpc_server::ok("0xc").await;
    let settings = test_settings(vec![
        rpc("a", a.uri()),
        rpc("b", b.uri()),
        rpc("c", c.uri()),
    ]);
    let observer = observer_for(&settings);
    let shutdown = CancellationToken::new();
    let mut tasks = JoinSet::new();
    let decider = least_latency(
        &settings,
        observer.clone(),
        &mut tasks,
        shutdown.clone(),
        Duration::from_millis(100),
        10,
        1,
    );
    let addr = spawn_app_with_observer_and_decider(settings, observer, decider).await;

    mock_rpc_server::slow_down(&a, "0xa", UPSTREAM_DELAY).await;

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let before = hits(&a).await;
        all_at_once(&addr, (0..20).map(|id| block_number(id.into())).collect()).await;
        if hits(&a).await - before <= 1 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "`a` answers in {UPSTREAM_DELAY:?} and still takes the head"
        );
    }

    shutdown.cancel();
    tasks.join_all().await;
}

const STALLED: Duration = Duration::from_secs(2);
const DEADLINE: Duration = Duration::from_millis(300);

async fn stalled() -> wiremock::MockServer {
    mock_rpc_server::slow("0xa", STALLED).await
}

fn deadline_settings(
    upstreams: &[&wiremock::MockServer],
    hedge: bool,
    deadline: Duration,
) -> Settings {
    let mut settings = test_settings(labelled(upstreams));
    settings.application.proxy.request_deadline_in_millis = Some(deadline.as_millis() as u64);
    settings.application.proxy.retry_after_in_millis = 0;
    settings.application.proxy.hedge.enabled = hedge;
    settings.application.proxy.hedge.after_in_millis = 50;
    settings
}

async fn timed_post(addr: &str, request: Value) -> (Value, Duration) {
    let client = reqwest::Client::new();
    let started_at = Instant::now();
    let body = post(&client, addr, request).await;
    (body, started_at.elapsed())
}

fn assert_deadline_expired(body: &Value, deadline: Duration) {
    assert_eq!(body["error"]["code"], -32603, "got {body}");
    let message = body["error"]["message"].as_str().unwrap();
    let expired = format!("deadline of {} ms expired", deadline.as_millis());
    assert!(message.contains(&expired), "got {message:?}");
}

#[tokio::test]
async fn slow_upstreams_end_at_the_request_deadline() {
    for hedge in [false, true] {
        let first = stalled().await;
        let second = stalled().await;
        let addr = spawn_app(deadline_settings(&[&first, &second], hedge, DEADLINE)).await;

        let (body, elapsed) = timed_post(&addr, block_number(json!(1))).await;

        assert_deadline_expired(&body, DEADLINE);
        assert!(elapsed >= DEADLINE, "hedge {hedge}: {elapsed:?}");
        assert!(elapsed < STALLED / 2, "hedge {hedge}: {elapsed:?}");
        assert_eq!(hits(&first).await, 1);
        assert_eq!(hits(&second).await, usize::from(hedge));
    }
}

#[tokio::test]
async fn the_last_attempt_is_clipped_to_the_request_deadline() {
    const RPC_TIMEOUT: Duration = Duration::from_millis(400);
    const DEADLINE: Duration = Duration::from_millis(500);
    let first = stalled().await;
    let second = stalled().await;
    let third = mock_rpc_server::ok("0xc").await;
    let mut settings = deadline_settings(&[&first, &second, &third], false, DEADLINE);
    settings.application.proxy.rpc_timeout_in_millis = RPC_TIMEOUT.as_millis() as u64;
    let addr = spawn_app(settings).await;

    let (body, elapsed) = timed_post(&addr, block_number(json!(1))).await;

    assert_deadline_expired(&body, DEADLINE);
    assert!(elapsed >= DEADLINE, "{elapsed:?}");
    assert!(elapsed < RPC_TIMEOUT * 2, "{elapsed:?}");
    assert_eq!(hits(&first).await, 1);
    assert_eq!(hits(&second).await, 1);
    assert_eq!(hits(&third).await, 0);
}

#[tokio::test]
async fn a_retry_wait_past_the_request_deadline_is_never_started() {
    const DEADLINE: Duration = Duration::from_secs(1);
    let down = mock_rpc_server::failing(StatusCode::SERVICE_UNAVAILABLE).await;
    let live = mock_rpc_server::ok("0xb").await;
    let mut settings = deadline_settings(&[&down, &live], false, DEADLINE);
    settings.application.proxy.retry_after_in_millis = 5000;
    let addr = spawn_app(settings).await;

    let (body, elapsed) = timed_post(&addr, block_number(json!(1))).await;

    assert_deadline_expired(&body, DEADLINE);
    assert!(elapsed < DEADLINE, "{elapsed:?}");
    assert_eq!(hits(&down).await, 1);
    assert_eq!(hits(&live).await, 0);
}

#[tokio::test]
async fn a_retry_wait_inside_the_request_deadline_still_retries() {
    const RETRY_AFTER: Duration = Duration::from_millis(100);
    let down = mock_rpc_server::failing(StatusCode::SERVICE_UNAVAILABLE).await;
    let live = mock_rpc_server::ok("0xb").await;
    let mut settings = deadline_settings(&[&down, &live], false, STALLED);
    settings.application.proxy.retry_after_in_millis = RETRY_AFTER.as_millis() as u64;
    let addr = spawn_app(settings).await;

    let (body, elapsed) = timed_post(&addr, block_number(json!(1))).await;

    assert_eq!(body["result"], "0xb");
    assert!(elapsed >= RETRY_AFTER, "{elapsed:?}");
}

#[tokio::test]
async fn a_held_null_is_returned_at_the_request_deadline() {
    for hedge in [false, true] {
        let lagging = null().await;
        let slow = stalled().await;
        let addr = spawn_app(deadline_settings(&[&lagging, &slow], hedge, DEADLINE)).await;

        let (body, elapsed) = timed_post(&addr, receipt(1)).await;

        assert_null_result(&body);
        assert!(elapsed >= DEADLINE, "hedge {hedge}: {elapsed:?}");
        assert!(elapsed < STALLED / 2, "hedge {hedge}: {elapsed:?}");
        assert_eq!(hits(&slow).await, 1, "hedge {hedge}");
    }
}

#[tokio::test]
async fn a_slow_write_ends_at_the_request_deadline_on_one_upstream() {
    for hedge in [false, true] {
        let slow = stalled().await;
        let live = mock_rpc_server::ok("0xb").await;
        let addr = spawn_app(deadline_settings(&[&slow, &live], hedge, DEADLINE)).await;

        let send = json!({"jsonrpc":"2.0","id":1,"method":SEND_RAW,"params":["0x00"]});
        let (body, elapsed) = timed_post(&addr, send).await;

        assert_deadline_expired(&body, DEADLINE);
        assert!(elapsed >= DEADLINE, "hedge {hedge}: {elapsed:?}");
        assert!(elapsed < STALLED / 2, "hedge {hedge}: {elapsed:?}");
        assert_eq!(hits(&slow).await, 1);
        assert_eq!(hits(&live).await, 0, "hedge {hedge}");
    }
}

#[tokio::test]
async fn an_answer_inside_the_request_deadline_is_returned() {
    for hedge in [false, true] {
        let first = mock_rpc_server::slow("0xa", Duration::from_millis(100)).await;
        let second = mock_rpc_server::slow("0xa", Duration::from_millis(100)).await;
        let addr = spawn_app(deadline_settings(&[&first, &second], hedge, STALLED)).await;

        let body = post(&reqwest::Client::new(), &addr, block_number(json!(1))).await;

        assert_eq!(body, json!({"jsonrpc":"2.0","id":1,"result":"0xa"}));
        assert_eq!(hits(&second).await, usize::from(hedge));
    }
}

#[tokio::test]
async fn a_follower_shares_the_leaders_request_deadline() {
    const DEADLINE: Duration = Duration::from_millis(900);
    let slow = stalled().await;
    let mut settings = deadline_settings(&[&slow], false, DEADLINE);
    settings.application.proxy.dedup.enabled = true;
    let addr = spawn_app(settings).await;

    let leader = timed_post(&addr, block_number(json!(1)));
    let follower = async {
        tokio::time::sleep(DEADLINE / 3).await;
        timed_post(&addr, block_number(json!(2))).await
    };
    let ((led, _), (followed, waited)) = tokio::join!(leader, follower);

    assert_deadline_expired(&led, DEADLINE);
    assert_deadline_expired(&followed, DEADLINE);
    assert!(waited < DEADLINE, "{waited:?}");
    assert_eq!(hits(&slow).await, 1);
    assert_eq!((&led["id"], &followed["id"]), (&Value::Null, &json!(2)));
}
