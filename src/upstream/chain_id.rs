use axum::body::Bytes;
use futures_util::future::join_all;
use tracing::warn;

use crate::upstream::{Upstream, UpstreamId, call::CallError};

const ETH_CHAIN_ID: &str = r#"{"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[]}"#;

#[derive(Debug, thiserror::Error)]
pub enum ChainIdError {
    #[error(transparent)]
    Call(#[from] CallError),
    #[error("eth_chainId answered without a hex quantity result")]
    Malformed,
}

#[derive(Debug, thiserror::Error)]
#[error("upstream {upstream} of chain {chain} answers chain_id {actual}, expected {expected}")]
pub struct ChainIdMismatch {
    pub chain: String,
    pub upstream: UpstreamId,
    pub expected: u64,
    pub actual: u64,
}

#[derive(serde::Deserialize)]
struct Answer {
    result: String,
}

pub async fn query(upstream: &Upstream) -> Result<u64, ChainIdError> {
    let outcome = upstream
        .call(&Bytes::from_static(ETH_CHAIN_ID.as_bytes()), None)
        .await
        .result?;
    let answer: Answer =
        serde_json::from_slice(&outcome.response_body).map_err(|_| ChainIdError::Malformed)?;
    parse_quantity(&answer.result).ok_or(ChainIdError::Malformed)
}

pub async fn reject_mismatch(
    chain: &str,
    expected: u64,
    upstreams: &[Upstream],
) -> Result<(), ChainIdMismatch> {
    let answers = join_all(
        upstreams
            .iter()
            .map(|upstream| async move { (upstream, query(upstream).await) }),
    )
    .await;

    for (upstream, answer) in answers {
        match answer {
            Ok(actual) if actual == expected => {}
            Ok(actual) => {
                return Err(ChainIdMismatch {
                    chain: chain.to_string(),
                    upstream: upstream.id().clone(),
                    expected,
                    actual,
                });
            }
            Err(error) => warn!(
                event = "chain_id_unverified",
                chain,
                upstream = %upstream.id(),
                error = %error,
            ),
        }
    }

    Ok(())
}

fn parse_quantity(hex: &str) -> Option<u64> {
    let digits = hex.strip_prefix("0x")?;
    if digits.is_empty() {
        return None;
    }
    u64::from_str_radix(digits, 16).ok()
}

#[cfg(test)]
mod tests {
    use super::parse_quantity;

    #[test]
    fn a_hex_quantity_parses() {
        assert_eq!(parse_quantity("0x1"), Some(1));
        assert_eq!(parse_quantity("0x515"), Some(1301));
    }

    #[test]
    fn anything_but_a_hex_quantity_is_rejected() {
        for raw in ["1", "0x", "0xzz", "", "0x1ffffffffffffffff"] {
            assert_eq!(parse_quantity(raw), None, "{raw:?}");
        }
    }
}
