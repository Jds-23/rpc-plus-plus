use std::{borrow::Cow, collections::BTreeMap, io, sync::LazyLock};

use axum::body::Bytes;
use memchr::{memchr2, memmem};
use serde::{Deserialize, Deserializer};
use serde_json::{Value, value::RawValue};
use xxhash_rust::xxh3::Xxh3;

pub(crate) const JSONRPC_INVALID_REQUEST: i64 = -32600;
pub(crate) const METHOD_NOT_FOUND: i64 = -32601;
pub(crate) const JSONRPC_INTERNAL_ERROR: i64 = -32603;
const LIMIT_EXCEEDED: i64 = -32005;
const RESOURCE_UNAVAILABLE: i64 = -32002;
const RESOURCE_NOT_FOUND: i64 = -32001;
const GETH_SERVER_ERROR: i64 = -32000;

pub enum Shape {
    Batch,
    Single,
    Malformed,
}

pub(crate) fn shape(body: &Bytes) -> Shape {
    match memchr2(b'{', b'[', body) {
        Some(i) if body[..i].iter().all(u8::is_ascii_whitespace) => {
            if body[i] == b'[' {
                Shape::Batch
            } else {
                Shape::Single
            }
        }
        _ => Shape::Malformed,
    }
}

static ERROR_KEY: LazyLock<memmem::Finder<'static>> =
    LazyLock::new(|| memmem::Finder::new(br#""error""#));

static RESULT_KEY: LazyLock<memmem::Finder<'static>> =
    LazyLock::new(|| memmem::Finder::new(br#""result""#));

static REVERTED: LazyLock<memmem::Finder<'static>> =
    LazyLock::new(|| memmem::Finder::new(b"execution reverted"));

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RpcFault {
    pub code: i64,
    pub retryable: bool,
}

#[derive(serde::Deserialize)]
struct ErrorEnvelope<'a> {
    #[serde(borrow, default)]
    error: Option<ErrorObject<'a>>,
}

#[derive(serde::Deserialize)]
struct ErrorObject<'a> {
    code: i64,
    #[serde(borrow, default)]
    message: Cow<'a, str>,
}

pub(crate) fn rpc_fault_in(body: &Bytes) -> Option<RpcFault> {
    ERROR_KEY.find(body)?;

    let envelope: ErrorEnvelope = serde_json::from_slice(body).ok()?;
    let error = envelope.error?;
    Some(RpcFault {
        code: error.code,
        retryable: is_retryable(error.code, error.message.as_bytes()),
    })
}

fn is_retryable(code: i64, message: &[u8]) -> bool {
    match code {
        LIMIT_EXCEEDED | RESOURCE_UNAVAILABLE | JSONRPC_INTERNAL_ERROR => true,
        // A node behind the head answers this for data the rest of the fleet has.
        RESOURCE_NOT_FOUND => true,
        // geth's catch-all. A revert is deterministic — every upstream reverts it.
        GETH_SERVER_ERROR => REVERTED.find(message).is_none(),
        _ => false,
    }
}

#[derive(serde::Deserialize)]
struct ResultEnvelope<'a> {
    #[serde(borrow, default, deserialize_with = "present")]
    result: Option<&'a RawValue>,
}

pub(crate) fn is_null_result(body: &Bytes) -> bool {
    RESULT_KEY
        .find_iter(body)
        .any(|at| starts_null_value(&body[at + RESULT_KEY.needle().len()..]))
        && serde_json::from_slice::<ResultEnvelope>(body)
            .is_ok_and(|envelope| envelope.result.is_some_and(|result| result.get() == "null"))
}

fn starts_null_value(after_key: &[u8]) -> bool {
    after_key
        .trim_ascii_start()
        .strip_prefix(b":")
        .is_some_and(|value| value.trim_ascii_start().starts_with(b"null"))
}

#[derive(serde::Deserialize)]
struct MethodEnvelope<'a> {
    #[serde(borrow)]
    method: Cow<'a, str>,
}

pub(crate) fn is_write_method(method: &str) -> bool {
    !is_idempotent_read(method)
}

pub(crate) fn method_label(body: &Bytes) -> &'static str {
    let Ok(envelope) = serde_json::from_slice::<MethodEnvelope>(body) else {
        return OTHER_METHOD;
    };
    method_labels()
        .find(|label| *label == envelope.method)
        .unwrap_or(OTHER_METHOD)
}

pub(crate) fn method_labels() -> impl Iterator<Item = &'static str> {
    IDEMPOTENT_READS
        .iter()
        .chain(SENDS)
        .copied()
        .chain([OTHER_METHOD])
}

pub(crate) const OTHER_METHOD: &str = "other";

const SENDS: &[&str] = &[
    "eth_sendRawTransaction",
    "eth_sendTransaction",
    "eth_sendRawTransactionConditional",
    "eth_sendBundle",
    "eth_sendPrivateTransaction",
];

// Filters are out on purpose — each node keeps its own, and polling one consumes it.
const IDEMPOTENT_READS: &[&str] = &[
    "eth_blockNumber",
    "eth_call",
    "eth_chainId",
    "eth_estimateGas",
    "eth_createAccessList",
    "eth_feeHistory",
    "eth_gasPrice",
    "eth_maxPriorityFeePerGas",
    "eth_blobBaseFee",
    "eth_getBalance",
    "eth_getCode",
    "eth_getStorageAt",
    "eth_getProof",
    "eth_getTransactionCount",
    "eth_getLogs",
    "eth_getBlockByHash",
    "eth_getBlockByNumber",
    "eth_getBlockReceipts",
    "eth_getBlockTransactionCountByHash",
    "eth_getBlockTransactionCountByNumber",
    "eth_getTransactionByHash",
    "eth_getTransactionByBlockHashAndIndex",
    "eth_getTransactionByBlockNumberAndIndex",
    "eth_getTransactionReceipt",
    "eth_getUncleCountByBlockHash",
    "eth_getUncleCountByBlockNumber",
    "eth_getUncleByBlockHashAndIndex",
    "eth_getUncleByBlockNumberAndIndex",
    "eth_syncing",
    "eth_protocolVersion",
    "net_version",
    "net_listening",
    "net_peerCount",
    "web3_clientVersion",
    "web3_sha3",
];

const NULL_WHEN_MISSING: &[&str] = &[
    "eth_getTransactionReceipt",
    "eth_getTransactionByHash",
    "eth_getBlockByHash",
    "eth_getBlockByNumber",
];

pub(crate) fn is_null_when_missing(method: &str) -> bool {
    NULL_WHEN_MISSING.contains(&method)
}

fn is_idempotent_read(method: &str) -> bool {
    IDEMPOTENT_READS.contains(&method)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct DedupKey(u128);

/// Object keys are sorted: `Map` is a `BTreeMap` without
/// `preserve_order`.
pub(crate) fn dedup_key(body: &Bytes) -> Option<DedupKey> {
    let Value::Object(mut request) = serde_json::from_slice(body).ok()? else {
        return None;
    };
    let params = request
        .remove("params")
        .unwrap_or_else(|| Value::Array(Vec::new()));
    let Some(Value::String(method)) = request.get("method") else {
        return None;
    };
    if !is_idempotent_read(method) {
        return None;
    }

    let mut hasher = Xxh3Writer(Xxh3::new());
    serde_json::to_writer(&mut hasher, method).ok()?;
    serde_json::to_writer(&mut hasher, &params).ok()?;
    Some(DedupKey(hasher.0.digest128()))
}

struct Xxh3Writer(Xxh3);

impl io::Write for Xxh3Writer {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.update(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(crate) fn rpc_error_body(code: i64, msg: &str) -> Bytes {
    let body = serde_json::json!({
        "jsonrpc": "2.0",
        "error": { "code": code, "message": msg },
        "id": null,
    });
    Bytes::from(body.to_string())
}

#[derive(serde::Deserialize)]
struct IdEnvelope<'a> {
    #[serde(borrow, default, deserialize_with = "present")]
    id: Option<&'a RawValue>,
}

// Without it a `null` value reads as `None`, the same as a missing one.
fn present<'de, D: Deserializer<'de>>(d: D) -> Result<Option<&'de RawValue>, D::Error> {
    <&RawValue>::deserialize(d).map(Some)
}

pub(crate) fn request_id(body: &Bytes) -> Option<Box<RawValue>> {
    if !matches!(shape(body), Shape::Single) {
        return None;
    }
    let envelope: IdEnvelope = serde_json::from_slice(body).ok()?;
    envelope.id.map(RawValue::to_owned)
}

pub(crate) fn readdress(body: &Bytes, id: &RawValue) -> Option<Bytes> {
    let mut envelope: BTreeMap<&str, &RawValue> = serde_json::from_slice(body).ok()?;
    envelope.insert("id", id);
    serde_json::to_vec(&envelope).ok().map(Bytes::from)
}

#[cfg(test)]
mod test;
