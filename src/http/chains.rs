use std::sync::Arc;

use crate::{observer::MetricsObserver, proxy::Pipeline};

pub struct Chain {
    pub name: Arc<str>,
    pub chain_id: u64,
    pub observer: Arc<MetricsObserver>,
    pub pipeline: Pipeline,
}

pub struct Chains(Vec<Chain>);

impl Chains {
    pub fn new(chains: Vec<Chain>) -> Self {
        Chains(chains)
    }

    pub fn all(&self) -> &[Chain] {
        &self.0
    }

    pub(crate) fn find(&self, key: &str) -> Option<&Chain> {
        if let Some(chain) = self.0.iter().find(|chain| &*chain.name == key) {
            return Some(chain);
        }
        let chain_id: u64 = key.parse().ok()?;
        self.0.iter().find(|chain| chain.chain_id == chain_id)
    }

    pub(crate) fn any_ready(&self) -> bool {
        self.0.iter().any(|chain| chain.pipeline.is_ready())
    }
}
