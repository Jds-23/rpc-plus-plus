use std::{
    collections::{BTreeMap, HashMap, HashSet},
    path::Path,
};

use anyhow::{Context, Result};
use axum::http::{HeaderValue, Uri};
use config::{Config, Source};

const DEFAULT_CONFIG_FILE: &str = "settings.yaml";
const CONFIG_PATH_ENV: &str = "RPC_CONFIG_PATH";

#[derive(serde::Deserialize, Clone)]
pub struct HedgeSettings {
    pub enabled: bool,
    pub after_in_millis: u64,
}

#[derive(serde::Deserialize, Clone)]
pub struct DedupSettings {
    pub enabled: bool,
}

#[derive(serde::Deserialize, Clone)]
pub struct ProxySettings {
    pub max_attempt: u64,
    pub retry_after_in_millis: u64,
    pub rpc_timeout_in_millis: u64,
    pub max_response_bytes: u64,
    pub hedge: HedgeSettings,
    pub dedup: DedupSettings,
}
#[derive(serde::Deserialize, Default)]
pub struct CorsSettings {
    pub allowed_origins: Vec<String>,
}

#[derive(serde::Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct AuthSettings {
    pub api_keys: Vec<String>,
}

#[derive(serde::Deserialize)]
pub struct ApplicationSettings {
    pub port: u16,
    pub host: String,
    pub proxy: ProxySettings,
    pub cors: CorsSettings,
    pub auth: AuthSettings,
}

pub struct Settings {
    pub application: ApplicationSettings,
    pub chains: Vec<ChainSettings>,
}

pub struct ChainSettings {
    pub name: String,
    pub chain_id: u64,
    pub upstreams: Vec<UpstreamSettings>,
    pub decider: DeciderKind,
    pub proxy: ProxySettings,
}

#[derive(serde::Deserialize)]
struct RawSettings {
    application: ApplicationSettings,
    #[serde(default, alias = "rpcs")]
    upstreams: Option<serde::de::IgnoredAny>,
    #[serde(default)]
    chains: Option<BTreeMap<String, RawChain>>,
    #[serde(default)]
    rpc_timeout_in_secs: Option<serde::de::IgnoredAny>,
    decider: DeciderKind,
}

#[derive(serde::Deserialize)]
struct RawChain {
    #[serde(default)]
    chain_id: Option<u64>,
    upstreams: Vec<UpstreamSettings>,
    #[serde(default)]
    decider: Option<DeciderKind>,
    #[serde(default)]
    proxy: ProxyOverrides,
}

#[derive(serde::Deserialize, Default)]
struct ProxyOverrides {
    max_attempt: Option<u64>,
    retry_after_in_millis: Option<u64>,
    rpc_timeout_in_millis: Option<u64>,
    max_response_bytes: Option<u64>,
    retry_after_in_secs: Option<serde::de::IgnoredAny>,
    rpc_timeout_in_secs: Option<serde::de::IgnoredAny>,
    #[serde(default)]
    hedge: HedgeOverrides,
    #[serde(default)]
    dedup: DedupOverrides,
}

#[derive(serde::Deserialize, Default)]
struct HedgeOverrides {
    enabled: Option<bool>,
    after_in_millis: Option<u64>,
}

#[derive(serde::Deserialize, Default)]
struct DedupOverrides {
    enabled: Option<bool>,
}

impl ProxyOverrides {
    fn retired_key(&self) -> Option<(&'static str, &'static str)> {
        if self.retry_after_in_secs.is_some() {
            return Some(("retry_after_in_secs", "retry_after_in_millis"));
        }
        if self.rpc_timeout_in_secs.is_some() {
            return Some(("rpc_timeout_in_secs", "rpc_timeout_in_millis"));
        }
        None
    }

    fn over(self, default: &ProxySettings) -> ProxySettings {
        ProxySettings {
            max_attempt: self.max_attempt.unwrap_or(default.max_attempt),
            retry_after_in_millis: self
                .retry_after_in_millis
                .unwrap_or(default.retry_after_in_millis),
            rpc_timeout_in_millis: self
                .rpc_timeout_in_millis
                .unwrap_or(default.rpc_timeout_in_millis),
            max_response_bytes: self
                .max_response_bytes
                .unwrap_or(default.max_response_bytes),
            hedge: HedgeSettings {
                enabled: self.hedge.enabled.unwrap_or(default.hedge.enabled),
                after_in_millis: self
                    .hedge
                    .after_in_millis
                    .unwrap_or(default.hedge.after_in_millis),
            },
            dedup: DedupSettings {
                enabled: self.dedup.enabled.unwrap_or(default.dedup.enabled),
            },
        }
    }
}

#[derive(serde::Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DeciderKind {
    RoundRobin,
    PreferLeastErrors,
    LeastLatency,
}

impl DeciderKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            DeciderKind::RoundRobin => "ROUND_ROBIN",
            DeciderKind::PreferLeastErrors => "PREFER_LEAST_ERRORS",
            DeciderKind::LeastLatency => "LEAST_LATENCY",
        }
    }
}

#[derive(serde::Deserialize)]
pub struct UpstreamSettings {
    pub label: String,
    #[serde(alias = "rpc_url")]
    pub url: String,
    /// Overrides `application.proxy.hedge.after_in_millis` for this upstream.
    #[serde(default)]
    pub hedge_after_in_millis: Option<u64>,
}

#[derive(Debug, thiserror::Error)]
pub enum SettingsError {
    #[error("environment variable {0} is unset")]
    UnsetEnvVar(String),
    #[error("upstream {label} still holds an unexpanded ${{...}} placeholder")]
    ResidualPlaceholder { label: String },
    #[error("top-level upstreams are no longer read; move them under chains.<name>.upstreams")]
    FlatUpstreams,
    #[error("{key} is no longer read; set {replacement} in milliseconds")]
    RetiredKey { key: String, replacement: String },
    #[error("chains is required")]
    MissingChains,
    #[error("chains must not be empty")]
    EmptyChains,
    #[error("chain name {name:?} {reason}")]
    InvalidChainName { name: String, reason: &'static str },
    #[error("chain {0} has no chain_id")]
    MissingChainId(String),
    #[error("chains {first} and {second} share chain_id {chain_id}")]
    DuplicateChainId {
        chain_id: u64,
        first: String,
        second: String,
    },
    #[error("chain {chain}: {source}")]
    InChain {
        chain: String,
        #[source]
        source: Box<SettingsError>,
    },
    #[error("upstreams must not be empty")]
    EmptyUpstreams,
    #[error("upstreams[{index}] has an empty label")]
    EmptyLabel { index: usize },
    #[error("upstream {label} has an empty url")]
    EmptyUrl { label: String },
    #[error("duplicate label {0}")]
    DuplicateLabel(String),
    #[error("upstreams {first} and {second} share an url")]
    DuplicateUrl { first: String, second: String },
    #[error("hedge.after_in_millis must be at least 1")]
    ZeroHedgeAfter,
    #[error("upstream {label} has hedge_after_in_millis 0, must be at least 1")]
    ZeroUpstreamHedgeAfter { label: String },
    #[error("cors origin {origin:?} {reason}")]
    InvalidCorsOrigin {
        origin: String,
        reason: &'static str,
    },
    #[error("duplicate cors origin {0}")]
    DuplicateCorsOrigin(String),
    #[error("cors origin \"*\" must be the only entry")]
    WildcardCorsOriginMixed,
    #[error("application.auth.api_keys[{index}] must be exactly one ${{VAR}} reference")]
    LiteralApiKey { index: usize },
    #[error("application.auth.api_keys[{index}] must expand to visible ASCII without whitespace")]
    UnusableApiKey { index: usize },
}

pub fn get_settings() -> Result<Settings> {
    let path = std::env::var(CONFIG_PATH_ENV).ok();
    let source = match path.as_deref() {
        Some(path) => config::File::from(Path::new(path)),
        None => config::File::with_name(DEFAULT_CONFIG_FILE),
    };

    settings_from(source, &|key| std::env::var(key).ok())
}

fn settings_from<S>(source: S, get: &dyn Fn(&str) -> Option<String>) -> Result<Settings>
where
    S: Source + Send + Sync + 'static,
{
    let config = Config::builder()
        .set_default("application.host", "127.0.0.1")?
        .set_default("application.proxy.max_attempt", 3)?
        .set_default("application.proxy.retry_after_in_millis", 0)?
        .set_default("application.proxy.rpc_timeout_in_millis", 3000)?
        .set_default("application.proxy.max_response_bytes", 10 * 1024 * 1024)?
        .set_default("application.proxy.hedge.enabled", false)?
        .set_default("application.proxy.hedge.after_in_millis", 250)?
        .set_default("application.proxy.dedup.enabled", false)?
        .set_default("application.cors.allowed_origins", Vec::<String>::new())?
        .set_default("application.auth.api_keys", Vec::<String>::new())?
        .set_default("decider", "ROUND_ROBIN")?
        .add_source(source)
        .build()?;
    reject_retired_proxy_keys(&config).context("invalid settings")?;
    let mut raw = config
        .try_deserialize::<RawSettings>()
        .context("invalid settings")?;

    expand_env(&mut raw, get).context("invalid settings")?;
    let settings = into_chains(raw).context("invalid settings")?;
    validate_settings(&settings).context("invalid settings")?;

    Ok(settings)
}

fn reject_retired_proxy_keys(config: &Config) -> Result<(), SettingsError> {
    let proxy: ProxyOverrides = config.get("application.proxy").unwrap_or_default();
    match proxy.retired_key() {
        Some((key, replacement)) => Err(SettingsError::RetiredKey {
            key: format!("application.proxy.{key}"),
            replacement: format!("application.proxy.{replacement}"),
        }),
        None => Ok(()),
    }
}

fn expand_env(
    raw: &mut RawSettings,
    get: &dyn Fn(&str) -> Option<String>,
) -> Result<(), SettingsError> {
    raw.application.host = expand_str(&raw.application.host, get)?;

    let upstreams = raw
        .chains
        .iter_mut()
        .flat_map(|chains| chains.values_mut())
        .flat_map(|chain| chain.upstreams.iter_mut());
    for rpc in upstreams {
        rpc.label = expand_str(&rpc.label, get)?;
        rpc.url = expand_str(&rpc.url, get)?;
    }

    for origin in &mut raw.application.cors.allowed_origins {
        *origin = expand_str(origin, get)?;
    }

    for (index, key) in raw.application.auth.api_keys.iter_mut().enumerate() {
        if !is_env_reference(key) {
            return Err(SettingsError::LiteralApiKey { index });
        }
        *key = expand_str(key, get)?;
    }

    Ok(())
}

fn is_env_reference(raw: &str) -> bool {
    raw.strip_prefix("${")
        .and_then(|rest| rest.strip_suffix('}'))
        .is_some_and(|name| !name.trim().is_empty() && !name.contains(['$', '{', '}']))
}

fn expand_str(raw: &str, get: &dyn Fn(&str) -> Option<String>) -> Result<String, SettingsError> {
    let mut out = String::with_capacity(raw.len());
    let mut rest = raw;

    while let Some(start) = rest.find("${") {
        let (before, marker) = rest.split_at(start);
        let body = &marker[2..];
        let Some(end) = body.find('}') else {
            break;
        };

        out.push_str(before);

        let name = &body[..end];
        if name.trim().is_empty() {
            out.push_str(&marker[..end + 3]);
        } else {
            match get(name) {
                Some(value) if !value.is_empty() => out.push_str(&value),
                _ => return Err(SettingsError::UnsetEnvVar(name.to_string())),
            }
        }

        rest = &body[end + 1..];
    }

    out.push_str(rest);
    Ok(out)
}

fn into_chains(raw: RawSettings) -> Result<Settings, SettingsError> {
    let RawSettings {
        application,
        upstreams,
        chains,
        rpc_timeout_in_secs,
        decider,
    } = raw;

    if upstreams.is_some() {
        return Err(SettingsError::FlatUpstreams);
    }
    if rpc_timeout_in_secs.is_some() {
        return Err(SettingsError::RetiredKey {
            key: "rpc_timeout_in_secs".to_string(),
            replacement: "application.proxy.rpc_timeout_in_millis".to_string(),
        });
    }
    let chains = chains.ok_or(SettingsError::MissingChains)?;
    if chains.is_empty() {
        return Err(SettingsError::EmptyChains);
    }

    let chains = chains
        .into_iter()
        .map(|(name, chain)| {
            let Some(chain_id) = chain.chain_id else {
                return Err(SettingsError::MissingChainId(name));
            };
            if let Some((key, replacement)) = chain.proxy.retired_key() {
                return Err(SettingsError::RetiredKey {
                    key: format!("chains.{name}.proxy.{key}"),
                    replacement: format!("chains.{name}.proxy.{replacement}"),
                });
            }
            Ok(ChainSettings {
                chain_id,
                upstreams: chain.upstreams,
                decider: chain.decider.unwrap_or(decider),
                proxy: chain.proxy.over(&application.proxy),
                name,
            })
        })
        .collect::<Result<_, _>>()?;

    Ok(Settings {
        application,
        chains,
    })
}

fn validate_settings(settings: &Settings) -> Result<(), SettingsError> {
    if settings.application.proxy.hedge.after_in_millis == 0 {
        return Err(SettingsError::ZeroHedgeAfter);
    }

    validate_cors(&settings.application.cors)?;
    validate_auth(&settings.application.auth)?;

    let mut chain_ids: HashMap<u64, &str> = HashMap::new();
    for chain in &settings.chains {
        let chain_id = chain.chain_id;
        validate_chain_name(&chain.name).map_err(|reason| SettingsError::InvalidChainName {
            name: chain.name.clone(),
            reason,
        })?;
        if let Some(first) = chain_ids.insert(chain_id, chain.name.as_str()) {
            return Err(SettingsError::DuplicateChainId {
                chain_id,
                first: first.to_string(),
                second: chain.name.clone(),
            });
        }
        validate_chain(chain).map_err(|source| SettingsError::InChain {
            chain: chain.name.clone(),
            source: Box::new(source),
        })?;
    }

    Ok(())
}

fn validate_chain_name(name: &str) -> Result<(), &'static str> {
    if name.is_empty() {
        return Err("must not be empty");
    }
    if !name
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
    {
        return Err("may only hold ASCII letters, digits, '-', '_' and '.'");
    }
    if name.chars().all(|c| c.is_ascii_digit()) {
        return Err("must not be all digits, which routes as a chain_id");
    }
    Ok(())
}

fn validate_chain(chain: &ChainSettings) -> Result<(), SettingsError> {
    if chain.upstreams.is_empty() {
        return Err(SettingsError::EmptyUpstreams);
    }

    let proxy = &chain.proxy;
    if proxy.hedge.after_in_millis == 0 {
        return Err(SettingsError::ZeroHedgeAfter);
    }
    let rpc_timeout_in_millis = proxy.rpc_timeout_in_millis;

    let mut labels: HashSet<&str> = HashSet::new();
    let mut urls: HashMap<&str, &str> = HashMap::new();

    for (index, rpc) in chain.upstreams.iter().enumerate() {
        if rpc.label.trim().is_empty() {
            return Err(SettingsError::EmptyLabel { index });
        }
        if rpc.url.trim().is_empty() {
            return Err(SettingsError::EmptyUrl {
                label: rpc.label.clone(),
            });
        }
        if rpc.label.contains("${") || rpc.url.contains("${") {
            return Err(SettingsError::ResidualPlaceholder {
                label: rpc.label.clone(),
            });
        }
        if !labels.insert(rpc.label.as_str()) {
            return Err(SettingsError::DuplicateLabel(rpc.label.clone()));
        }
        if let Some(first) = urls.insert(rpc.url.as_str(), rpc.label.as_str()) {
            return Err(SettingsError::DuplicateUrl {
                first: first.to_string(),
                second: rpc.label.clone(),
            });
        }

        let hedge_after_in_millis = match rpc.hedge_after_in_millis {
            Some(0) => {
                return Err(SettingsError::ZeroUpstreamHedgeAfter {
                    label: rpc.label.clone(),
                });
            }
            Some(millis) => millis,
            None => proxy.hedge.after_in_millis,
        };
        if hedge_after_in_millis >= rpc_timeout_in_millis {
            tracing::warn!(
                event = "hedge_after_unreachable",
                chain = %chain.name,
                upstream = %rpc.label,
                hedge_after_in_millis,
                rpc_timeout_in_millis,
            );
        }
    }

    Ok(())
}

pub(crate) const WILDCARD_ORIGIN: &str = "*";

fn validate_cors(cors: &CorsSettings) -> Result<(), SettingsError> {
    let origins = &cors.allowed_origins;
    if origins.iter().any(|origin| origin == WILDCARD_ORIGIN) {
        return match origins.len() {
            1 => Ok(()),
            _ => Err(SettingsError::WildcardCorsOriginMixed),
        };
    }

    let mut seen: HashSet<&str> = HashSet::new();
    for origin in origins {
        validate_origin(origin).map_err(|reason| SettingsError::InvalidCorsOrigin {
            origin: origin.clone(),
            reason,
        })?;
        if !seen.insert(origin.as_str()) {
            return Err(SettingsError::DuplicateCorsOrigin(origin.clone()));
        }
    }

    Ok(())
}

fn validate_auth(auth: &AuthSettings) -> Result<(), SettingsError> {
    for (index, key) in auth.api_keys.iter().enumerate() {
        if key.is_empty() || !key.bytes().all(|byte| byte.is_ascii_graphic()) {
            return Err(SettingsError::UnusableApiKey { index });
        }
    }

    Ok(())
}

fn validate_origin(origin: &str) -> Result<(), &'static str> {
    if origin.trim() != origin {
        return Err("has surrounding whitespace");
    }
    if HeaderValue::from_str(origin).is_err() {
        return Err("is not a valid header value");
    }
    let uri: Uri = origin.parse().map_err(|_| "must be scheme://host[:port]")?;

    let scheme = match uri.scheme_str() {
        Some(scheme @ ("http" | "https")) => scheme,
        Some(_) => return Err("must use http or https"),
        None => return Err("must be scheme://host[:port]"),
    };
    let Some(authority) = uri.authority() else {
        return Err("must be scheme://host[:port]");
    };
    if authority.host().is_empty() {
        return Err("must be scheme://host[:port]");
    }
    if origin.ends_with('/') {
        return Err("must not end with a slash");
    }
    if origin != origin.to_ascii_lowercase() {
        return Err("must be lowercase");
    }
    let port = authority.port_u16();
    if let ("https", Some(443)) | ("http", Some(80)) = (scheme, port) {
        return Err("must omit the default port");
    }

    let canonical = match port {
        Some(port) => format!("{scheme}://{}:{port}", authority.host()),
        None => format!("{scheme}://{}", authority.host()),
    };
    if origin != canonical {
        return Err("must be exactly scheme://host[:port]");
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use config::{File, FileFormat};

    const MINIMAL: &str = r#"
chains:
  test:
    chain_id: 1
    upstreams:
      - label: one
        url: http://127.0.0.1:9001
application:
  port: 8080
"#;

    fn parse(yaml: &str) -> Result<Settings> {
        parse_with_env(yaml, &[])
    }

    fn parse_with_env(yaml: &str, env: &[(&str, &str)]) -> Result<Settings> {
        let env: HashMap<String, String> = env
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect();

        settings_from(File::from_str(yaml, FileFormat::Yaml), &|key| {
            env.get(key).cloned()
        })
    }

    fn error_of(yaml: &str, env: &[(&str, &str)]) -> String {
        match parse_with_env(yaml, env) {
            Ok(_) => panic!("the config should be rejected"),
            Err(err) => format!("{err:#}"),
        }
    }

    fn chain_rejection_in(yaml: &str, env: &[(&str, &str)]) -> SettingsError {
        match parse_with_env(yaml, env) {
            Ok(_) => panic!("the config should be rejected"),
            Err(err) => err
                .downcast::<SettingsError>()
                .unwrap_or_else(|err| panic!("expected a SettingsError, got {err:#}")),
        }
    }

    fn rejection(yaml: &str, env: &[(&str, &str)]) -> SettingsError {
        match chain_rejection_in(yaml, env) {
            SettingsError::InChain { source, .. } => *source,
            error => error,
        }
    }

    fn upstreams(entries: &[(&str, &str)]) -> String {
        let mut yaml = String::from("chains:\n  test:\n    chain_id: 1\n    upstreams:\n");
        for (label, url) in entries {
            yaml.push_str(&format!("      - label: {label}\n        url: {url}\n"));
        }
        yaml.push_str("application:\n  port: 8080\n");
        yaml
    }

    #[test]
    fn optional_fields_fall_back_to_their_defaults() {
        let settings = parse(MINIMAL).expect("the minimal config should load");

        assert_eq!(settings.application.host, "127.0.0.1");
        assert_eq!(settings.application.proxy.max_attempt, 3);
        assert_eq!(settings.application.proxy.rpc_timeout_in_millis, 3000);
        assert_eq!(
            settings.application.proxy.max_response_bytes,
            10 * 1024 * 1024
        );
        assert_eq!(settings.application.proxy.retry_after_in_millis, 0);
        assert_eq!(settings.chains[0].decider, DeciderKind::RoundRobin);
        assert!(!settings.application.proxy.hedge.enabled);
        assert_eq!(settings.application.proxy.hedge.after_in_millis, 250);
        assert_eq!(settings.chains[0].upstreams[0].hedge_after_in_millis, None);
        assert!(!settings.application.proxy.dedup.enabled);
        assert!(settings.application.cors.allowed_origins.is_empty());
        assert!(settings.application.auth.api_keys.is_empty());
    }

    #[test]
    fn the_dedup_is_read_from_the_proxy_block() {
        let yaml = format!("{MINIMAL}  proxy:\n    dedup:\n      enabled: true\n");
        let settings = parse(&yaml).expect("the config should load");

        assert!(settings.application.proxy.dedup.enabled);
    }

    #[test]
    fn the_hedge_is_read_from_the_proxy_block() {
        let yaml = format!(
            "{MINIMAL}  proxy:\n    hedge:\n      enabled: true\n      after_in_millis: 400\n"
        );
        let settings = parse(&yaml).expect("the config should load");

        assert!(settings.application.proxy.hedge.enabled);
        assert_eq!(settings.application.proxy.hedge.after_in_millis, 400);
    }

    #[test]
    fn an_upstream_can_override_the_hedge_threshold() {
        let yaml = "chains:\n  test:\n    chain_id: 1\n    upstreams:\n      - label: one\n        url: http://127.0.0.1:9001\n        hedge_after_in_millis: 400\napplication:\n  port: 8080\n";
        let settings = parse(yaml).expect("the config should load");

        assert_eq!(
            settings.chains[0].upstreams[0].hedge_after_in_millis,
            Some(400)
        );
    }

    #[test]
    fn a_zero_hedge_threshold_is_an_error() {
        let yaml = format!("{MINIMAL}  proxy:\n    hedge:\n      after_in_millis: 0\n");
        let error = rejection(&yaml, &[]);

        assert!(matches!(error, SettingsError::ZeroHedgeAfter), "{error}");
    }

    #[test]
    fn a_zero_upstream_hedge_threshold_is_rejected_by_label() {
        let yaml = "chains:\n  test:\n    chain_id: 1\n    upstreams:\n      - label: alchemy\n        url: https://eth-mainnet.g.alchemy.com/v2/key\n        hedge_after_in_millis: 0\napplication:\n  port: 8080\n";
        let error = rejection(yaml, &[]);

        assert!(
            matches!(&error, SettingsError::ZeroUpstreamHedgeAfter { label } if label == "alchemy"),
            "{error}"
        );
        assert!(!error.to_string().contains("alchemy.com"), "{error}");
    }

    #[test]
    fn the_timeout_and_retry_are_read_in_millis_from_the_proxy_block() {
        let yaml = format!(
            "{MINIMAL}  proxy:\n    rpc_timeout_in_millis: 900\n    retry_after_in_millis: 50\n"
        );
        let settings = parse(&yaml).expect("the config should load");

        assert_eq!(settings.application.proxy.rpc_timeout_in_millis, 900);
        assert_eq!(settings.chains[0].proxy.rpc_timeout_in_millis, 900);
        assert_eq!(settings.chains[0].proxy.retry_after_in_millis, 50);
    }

    #[test]
    fn a_chain_overrides_the_timeout_and_retry_in_millis() {
        let yaml = "chains:\n  test:\n    chain_id: 1\n    proxy:\n      rpc_timeout_in_millis: 400\n      retry_after_in_millis: 0\n    upstreams:\n      - label: one\n        url: http://127.0.0.1:9001\napplication:\n  port: 8080\n";
        let settings = parse(yaml).expect("the config should load");

        assert_eq!(settings.application.proxy.rpc_timeout_in_millis, 3000);
        assert_eq!(settings.chains[0].proxy.rpc_timeout_in_millis, 400);
        assert_eq!(settings.chains[0].proxy.retry_after_in_millis, 0);
    }

    #[test]
    fn the_secs_keys_are_rejected_with_their_millis_replacement() {
        let chain_proxy = |key: &str| {
            format!(
                "chains:\n  test:\n    chain_id: 1\n    proxy:\n      {key}: 1\n    upstreams:\n      - label: one\n        url: http://127.0.0.1:9001\napplication:\n  port: 8080\n"
            )
        };
        let cases = [
            (
                format!("{MINIMAL}  proxy:\n    retry_after_in_secs: 1\n"),
                "application.proxy.retry_after_in_secs",
                "application.proxy.retry_after_in_millis",
            ),
            (
                format!("{MINIMAL}  proxy:\n    rpc_timeout_in_secs: 1\n"),
                "application.proxy.rpc_timeout_in_secs",
                "application.proxy.rpc_timeout_in_millis",
            ),
            (
                format!("{MINIMAL}rpc_timeout_in_secs: 9\n"),
                "rpc_timeout_in_secs",
                "application.proxy.rpc_timeout_in_millis",
            ),
            (
                chain_proxy("retry_after_in_secs"),
                "chains.test.proxy.retry_after_in_secs",
                "chains.test.proxy.retry_after_in_millis",
            ),
            (
                chain_proxy("rpc_timeout_in_secs"),
                "chains.test.proxy.rpc_timeout_in_secs",
                "chains.test.proxy.rpc_timeout_in_millis",
            ),
        ];

        for (yaml, expected_key, expected_replacement) in cases {
            let error = rejection(&yaml, &[]);

            assert!(
                matches!(
                    &error,
                    SettingsError::RetiredKey { key, replacement }
                        if key == expected_key && replacement == expected_replacement
                ),
                "{expected_key}: {error}"
            );
        }
    }

    #[test]
    fn the_legacy_url_key_still_loads() {
        let yaml = "chains:\n  test:\n    chain_id: 1\n    upstreams:\n      - label: one\n        rpc_url: http://127.0.0.1:9001\napplication:\n  port: 8080\n";
        let settings = parse(yaml).expect("the config should load");

        assert_eq!(settings.chains[0].upstreams[0].label, "one");
        assert_eq!(settings.chains[0].upstreams[0].url, "http://127.0.0.1:9001");
    }

    #[test]
    fn the_decider_is_read_by_its_configured_spelling() {
        let yaml = format!("{MINIMAL}decider: PREFER_LEAST_ERRORS\n");
        let settings = parse(&yaml).expect("the config should load");

        assert_eq!(settings.chains[0].decider, DeciderKind::PreferLeastErrors);

        let yaml = format!("{MINIMAL}decider: LEAST_LATENCY\n");
        let settings = parse(&yaml).expect("the config should load");

        assert_eq!(settings.chains[0].decider, DeciderKind::LeastLatency);
    }

    /// `config` writes its own message here and does not list the valid variants,
    /// so the assertion is on the key and the offending value.
    #[test]
    fn an_unrecognised_decider_is_rejected_by_name() {
        let error = error_of(&format!("{MINIMAL}decider: FASTEST\n"), &[]);

        assert!(error.contains("FASTEST"), "{error}");
        assert!(error.contains("decider"), "{error}");
    }

    #[test]
    fn an_explicit_host_overrides_the_loopback_default() {
        let yaml = format!("{MINIMAL}  host: 0.0.0.0\n");
        let settings = parse(&yaml).expect("the config should load");

        assert_eq!(settings.application.host, "0.0.0.0");
    }

    #[test]
    fn a_missing_port_is_an_error() {
        let yaml = "chains:\n  test:\n    chain_id: 1\n    upstreams:\n      - label: one\n        url: http://127.0.0.1:9001\n";

        assert!(parse(yaml).is_err(), "application.port has no default");
    }

    #[test]
    fn missing_chains_are_an_error() {
        let error = rejection("application:\n  port: 8080\n", &[]);

        assert!(matches!(error, SettingsError::MissingChains), "{error}");
    }

    #[test]
    fn the_flat_upstreams_shape_is_rejected() {
        for key in ["upstreams", "rpcs"] {
            let yaml = format!(
                "application:\n  port: 8080\n{key}:\n  - label: one\n    url: http://127.0.0.1:9001\n"
            );
            let error = rejection(&yaml, &[]);

            assert!(
                matches!(error, SettingsError::FlatUpstreams),
                "{key}: {error}"
            );
        }
    }

    #[test]
    fn a_placeholder_is_expanded_from_the_environment() {
        let yaml = upstreams(&[("one", "https://provider.example/v2/${ALCHEMY_KEY}")]);
        let settings =
            parse_with_env(&yaml, &[("ALCHEMY_KEY", "secret")]).expect("the config should load");

        assert_eq!(
            settings.chains[0].upstreams[0].url,
            "https://provider.example/v2/secret"
        );
    }

    #[test]
    fn every_string_field_is_expanded() {
        let yaml = format!(
            "{}  host: ${{HOST}}\n  cors:\n    allowed_origins: [\"https://${{DAPP}}\"]\n",
            upstreams(&[("${NAME}", "https://provider.example/${A}/${B}")])
        );
        let settings = parse_with_env(
            &yaml,
            &[
                ("HOST", "0.0.0.0"),
                ("DAPP", "app.example"),
                ("NAME", "alchemy"),
                ("A", "v2"),
                ("B", "key"),
            ],
        )
        .expect("the config should load");

        assert_eq!(settings.application.host, "0.0.0.0");
        assert_eq!(settings.chains[0].upstreams[0].label, "alchemy");
        assert_eq!(
            settings.chains[0].upstreams[0].url,
            "https://provider.example/v2/key"
        );
        assert_eq!(
            settings.application.cors.allowed_origins,
            ["https://app.example"]
        );
    }

    #[test]
    fn a_bare_dollar_variable_is_left_alone() {
        let yaml = upstreams(&[("one", "https://provider.example/$ALCHEMY_KEY")]);
        let settings =
            parse_with_env(&yaml, &[("ALCHEMY_KEY", "secret")]).expect("the config should load");

        assert_eq!(
            settings.chains[0].upstreams[0].url,
            "https://provider.example/$ALCHEMY_KEY"
        );
    }

    #[test]
    fn an_unset_variable_fails_startup_and_names_the_variable() {
        let yaml = upstreams(&[("one", "https://provider.example/v2/${ALCHEMY_KEY}")]);
        let error = rejection(&yaml, &[]);

        assert!(
            matches!(&error, SettingsError::UnsetEnvVar(name) if name == "ALCHEMY_KEY"),
            "{error}"
        );
    }

    #[test]
    fn an_empty_variable_counts_as_unset() {
        let yaml = upstreams(&[("one", "https://provider.example/v2/${ALCHEMY_KEY}")]);
        let error = rejection(&yaml, &[("ALCHEMY_KEY", "")]);

        assert!(
            matches!(&error, SettingsError::UnsetEnvVar(name) if name == "ALCHEMY_KEY"),
            "{error}"
        );
    }

    #[test]
    fn an_expansion_failure_never_reveals_the_url() {
        let yaml = upstreams(&[(
            "alchemy",
            "https://eth-mainnet.g.alchemy.com/v2/${ALCHEMY_KEY}",
        )]);
        let error = error_of(&yaml, &[]);

        assert!(!error.contains("alchemy.com"), "{error}");
        assert!(!error.contains("eth-mainnet"), "{error}");
    }

    #[test]
    fn an_unterminated_placeholder_is_rejected_by_label() {
        let yaml = upstreams(&[("alchemy", "https://provider.example/v2/${ALCHEMY_KEY")]);
        let error = rejection(&yaml, &[("ALCHEMY_KEY", "secret")]);

        assert!(
            matches!(&error, SettingsError::ResidualPlaceholder { label } if label == "alchemy"),
            "{error}"
        );
        assert!(!error.to_string().contains("provider.example"), "{error}");
    }

    #[test]
    fn a_duplicate_label_is_an_error() {
        let yaml = upstreams(&[
            ("one", "https://provider.example/a"),
            ("one", "https://provider.example/b"),
        ]);
        let error = rejection(&yaml, &[]);

        assert!(
            matches!(&error, SettingsError::DuplicateLabel(label) if label == "one"),
            "{error}"
        );
    }

    #[test]
    fn a_duplicate_url_names_both_labels_and_neither_url() {
        let yaml = upstreams(&[
            ("alchemy", "https://eth-mainnet.g.alchemy.com/v2/key"),
            ("alchemy-2", "https://eth-mainnet.g.alchemy.com/v2/key"),
        ]);
        let error = rejection(&yaml, &[]);

        assert!(
            matches!(
                &error,
                SettingsError::DuplicateUrl { first, second } if first == "alchemy" && second == "alchemy-2"
            ),
            "{error}"
        );
        assert!(!error.to_string().contains("alchemy.com"), "{error}");
    }

    #[test]
    fn an_empty_label_is_an_error() {
        let yaml = upstreams(&[("\"\"", "https://provider.example/a")]);
        let error = rejection(&yaml, &[]);

        assert!(
            matches!(error, SettingsError::EmptyLabel { index: 0 }),
            "{error}"
        );
    }

    #[test]
    fn an_empty_url_is_an_error() {
        let yaml = upstreams(&[("one", "\"\"")]);
        let error = rejection(&yaml, &[]);

        assert!(
            matches!(&error, SettingsError::EmptyUrl { label } if label == "one"),
            "{error}"
        );
    }

    fn with_origins(origins: &[&str]) -> String {
        let list = origins
            .iter()
            .map(|origin| format!("{origin:?}"))
            .collect::<Vec<_>>()
            .join(", ");
        format!("{MINIMAL}  cors:\n    allowed_origins: [{list}]\n")
    }

    #[test]
    fn cors_origins_are_read_from_the_application_block() {
        let settings = parse(&with_origins(&[
            "https://app.example",
            "http://localhost:3000",
        ]))
        .expect("the config should load");

        assert_eq!(
            settings.application.cors.allowed_origins,
            ["https://app.example", "http://localhost:3000"]
        );
    }

    #[test]
    fn a_lone_wildcard_origin_is_allowed() {
        let settings = parse(&with_origins(&["*"])).expect("the config should load");

        assert_eq!(settings.application.cors.allowed_origins, ["*"]);
    }

    #[test]
    fn a_wildcard_mixed_with_origins_is_an_error() {
        let error = rejection(&with_origins(&["https://app.example", "*"]), &[]);

        assert!(
            matches!(error, SettingsError::WildcardCorsOriginMixed),
            "{error}"
        );
    }

    #[test]
    fn a_duplicate_cors_origin_is_an_error() {
        let error = rejection(
            &with_origins(&["https://app.example", "https://app.example"]),
            &[],
        );

        assert!(
            matches!(&error, SettingsError::DuplicateCorsOrigin(origin) if origin == "https://app.example"),
            "{error}"
        );
    }

    #[test]
    fn a_malformed_cors_origin_is_rejected_by_value() {
        let cases = [
            "https://app.example/",
            "https://app.example/dapp",
            "https://app.example?x=1",
            "app.example",
            "ftp://app.example",
            "null",
            " https://app.example",
            "https://App.Example",
            "https://app.example:443",
            "http://app.example:80",
            "https://user@app.example",
            "https://app.example:08443",
            "https://app.example#x",
            "https://app.example:",
        ];

        for origin in cases {
            let error = rejection(&with_origins(&[origin]), &[]);

            assert!(
                matches!(&error, SettingsError::InvalidCorsOrigin { origin: rejected, .. } if rejected == origin),
                "{origin:?}: {error}"
            );
        }
    }

    #[test]
    fn a_non_default_port_is_kept() {
        let settings =
            parse(&with_origins(&["https://app.example:8443"])).expect("the config should load");

        assert_eq!(
            settings.application.cors.allowed_origins,
            ["https://app.example:8443"]
        );
    }

    #[test]
    fn an_empty_cors_block_means_no_origins() {
        let settings = parse(&format!("{MINIMAL}  cors: {{}}\n")).expect("the config should load");

        assert!(settings.application.cors.allowed_origins.is_empty());
    }

    fn with_api_keys(keys: &[&str]) -> String {
        let mut yaml = format!("{MINIMAL}  auth:\n    api_keys:\n");
        for key in keys {
            yaml.push_str(&format!("      - {key:?}\n"));
        }
        yaml
    }

    #[test]
    fn api_keys_are_expanded_from_the_environment() {
        let settings = parse_with_env(
            &with_api_keys(&["${KEY_A}", "${KEY_B}"]),
            &[("KEY_A", "alpha"), ("KEY_B", "br${avo}")],
        )
        .expect("the config should load");

        assert_eq!(settings.application.auth.api_keys, ["alpha", "br${avo}"]);
    }

    #[test]
    fn a_literal_api_key_is_rejected_without_revealing_it() {
        let cases = [
            "hunter2",
            "hunter2${KEY}",
            "${KEY}hunter2",
            "${KEY}${KEY}",
            " ${KEY}",
            "${KEY",
            "${}",
            "${ }",
            "",
        ];

        for key in cases {
            let yaml = with_api_keys(&["${KEY}", key]);
            let env = [("KEY", "alpha")];
            let error = rejection(&yaml, &env);

            assert!(
                matches!(error, SettingsError::LiteralApiKey { index: 1 }),
                "{key:?}: {error}"
            );
            assert!(!error_of(&yaml, &env).contains("hunter2"), "{error}");
        }
    }

    #[test]
    fn an_api_key_from_an_unset_or_empty_variable_is_an_error() {
        for env in [&[][..], &[("KEY", "")]] {
            let error = rejection(&with_api_keys(&["${KEY}"]), env);

            assert!(
                matches!(&error, SettingsError::UnsetEnvVar(name) if name == "KEY"),
                "{error}"
            );
        }
    }

    #[test]
    fn an_unusable_api_key_is_rejected_without_revealing_it() {
        for value in ["hunter2\n", " hunter2", "hunter2 x", "hunter2é", " "] {
            let yaml = with_api_keys(&["${KEY}"]);
            let error = rejection(&yaml, &[("KEY", value)]);

            assert!(
                matches!(error, SettingsError::UnusableApiKey { index: 0 }),
                "{value:?}: {error}"
            );
            assert!(
                !error_of(&yaml, &[("KEY", value)]).contains("hunter2"),
                "{error}"
            );
        }
    }

    #[test]
    fn an_unknown_auth_field_is_an_error() {
        let error = error_of(
            &format!("{MINIMAL}  auth:\n    api_key:\n      - ${{KEY}}\n"),
            &[("KEY", "alpha")],
        );

        assert!(error.contains("api_key"), "{error}");
    }

    #[test]
    fn a_null_auth_block_or_key_list_is_an_error() {
        for auth in ["  auth:\n", "  auth:\n    api_keys:\n"] {
            let error = error_of(&format!("{MINIMAL}{auth}"), &[]);

            assert!(error.contains("application.auth"), "{error}");
        }
    }

    #[test]
    fn an_empty_auth_block_means_no_keys() {
        let settings = parse(&format!("{MINIMAL}  auth: {{}}\n")).expect("the config should load");

        assert!(settings.application.auth.api_keys.is_empty());
    }

    const TWO_CHAINS: &str = r#"
application:
  port: 8080
  proxy:
    max_attempt: 4
    hedge:
      after_in_millis: 300
chains:
  ethereum:
    chain_id: 1
    upstreams:
      - label: alchemy
        url: https://eth.example/${ETH_KEY}
      - label: drpc
        url: https://eth.drpc.example
  unichain-sepolia:
    chain_id: 1301
    decider: LEAST_LATENCY
    proxy:
      max_attempt: 2
      hedge:
        enabled: true
      dedup:
        enabled: true
    upstreams:
      - label: unichain
        url: https://sepolia.unichain.example
"#;

    fn chain<'s>(settings: &'s Settings, name: &str) -> &'s ChainSettings {
        settings
            .chains
            .iter()
            .find(|chain| chain.name == name)
            .unwrap_or_else(|| panic!("chain {name} should load"))
    }

    fn chains(body: &str) -> String {
        format!("application:\n  port: 8080\nchains:\n{body}")
    }

    fn chain_rejection(body: &str) -> SettingsError {
        chain_rejection_in(&chains(body), &[])
    }

    #[test]
    fn every_chain_loads_under_its_own_name_and_id() {
        let settings =
            parse_with_env(TWO_CHAINS, &[("ETH_KEY", "secret")]).expect("the config should load");

        let ethereum = chain(&settings, "ethereum");
        let unichain = chain(&settings, "unichain-sepolia");
        assert_eq!(settings.chains.len(), 2);
        assert_eq!(ethereum.chain_id, 1);
        assert_eq!(unichain.chain_id, 1301);
        assert_eq!(ethereum.upstreams[0].url, "https://eth.example/secret");
        assert_eq!(unichain.upstreams[0].label, "unichain");
    }

    #[test]
    fn a_chain_without_overrides_inherits_the_application_proxy_and_decider() {
        let settings =
            parse_with_env(TWO_CHAINS, &[("ETH_KEY", "secret")]).expect("the config should load");

        let ethereum = chain(&settings, "ethereum");
        assert_eq!(ethereum.decider, DeciderKind::RoundRobin);
        assert_eq!(ethereum.proxy.max_attempt, 4);
        assert_eq!(ethereum.proxy.hedge.after_in_millis, 300);
        assert!(!ethereum.proxy.hedge.enabled);
        assert!(!ethereum.proxy.dedup.enabled);
    }

    #[test]
    fn a_chain_overrides_the_proxy_field_by_field() {
        let settings =
            parse_with_env(TWO_CHAINS, &[("ETH_KEY", "secret")]).expect("the config should load");

        let unichain = chain(&settings, "unichain-sepolia");
        assert_eq!(unichain.decider, DeciderKind::LeastLatency);
        assert_eq!(unichain.proxy.max_attempt, 2);
        assert!(unichain.proxy.hedge.enabled);
        assert_eq!(unichain.proxy.hedge.after_in_millis, 300);
        assert!(unichain.proxy.dedup.enabled);
        assert_eq!(unichain.proxy.rpc_timeout_in_millis, 3000);
        assert_eq!(settings.application.proxy.max_attempt, 4);
    }

    #[test]
    fn flat_upstreams_beside_chains_are_rejected() {
        let yaml = format!("{MINIMAL}upstreams:\n  - label: two\n    url: http://127.0.0.1:9002\n");
        let error = rejection(&yaml, &[]);

        assert!(matches!(error, SettingsError::FlatUpstreams), "{error}");
    }

    #[test]
    fn an_empty_chain_map_is_an_error() {
        let error = rejection("application:\n  port: 8080\nchains: {}\n", &[]);

        assert!(matches!(error, SettingsError::EmptyChains), "{error}");
    }

    #[test]
    fn a_chain_without_a_chain_id_is_an_error() {
        let error = chain_rejection(
            "  ethereum:\n    upstreams:\n      - label: one\n        url: http://127.0.0.1:9001\n",
        );

        assert!(
            matches!(&error, SettingsError::MissingChainId(name) if name == "ethereum"),
            "{error}"
        );
    }

    #[test]
    fn a_shared_chain_id_names_both_chains() {
        let error = chain_rejection(
            "  a:\n    chain_id: 1\n    upstreams:\n      - label: one\n        url: http://127.0.0.1:9001\n  b:\n    chain_id: 1\n    upstreams:\n      - label: two\n        url: http://127.0.0.1:9002\n",
        );

        assert!(
            matches!(
                &error,
                SettingsError::DuplicateChainId { chain_id: 1, first, second } if first == "a" && second == "b"
            ),
            "{error}"
        );
    }

    #[test]
    fn a_malformed_chain_name_is_rejected_by_name() {
        for name in ["\"1301\"", "\"eth/main\"", "\"eth main\""] {
            let error = chain_rejection(&format!(
                "  {name}:\n    chain_id: 1\n    upstreams:\n      - label: one\n        url: http://127.0.0.1:9001\n"
            ));

            assert!(
                matches!(&error, SettingsError::InvalidChainName { name: rejected, .. } if format!("{rejected:?}") == name),
                "{name}: {error}"
            );
        }
    }

    #[test]
    fn upstream_errors_inside_a_chain_name_the_chain() {
        let error = chain_rejection(
            "  ethereum:\n    chain_id: 1\n    upstreams:\n      - label: one\n        url: http://127.0.0.1:9001\n      - label: one\n        url: http://127.0.0.1:9002\n",
        );

        assert!(
            matches!(
                &error,
                SettingsError::InChain { chain, source }
                    if chain == "ethereum" && matches!(&**source, SettingsError::DuplicateLabel(label) if label == "one")
            ),
            "{error}"
        );
    }

    #[test]
    fn a_chain_with_no_upstreams_is_an_error() {
        let error = chain_rejection("  ethereum:\n    chain_id: 1\n    upstreams: []\n");

        assert!(
            matches!(
                &error,
                SettingsError::InChain { chain, source }
                    if chain == "ethereum" && matches!(**source, SettingsError::EmptyUpstreams)
            ),
            "{error}"
        );
    }

    #[test]
    fn a_zero_chain_hedge_override_is_an_error() {
        let error = chain_rejection(
            "  ethereum:\n    chain_id: 1\n    proxy:\n      hedge:\n        after_in_millis: 0\n    upstreams:\n      - label: one\n        url: http://127.0.0.1:9001\n",
        );

        assert!(
            matches!(
                &error,
                SettingsError::InChain { chain, source }
                    if chain == "ethereum" && matches!(**source, SettingsError::ZeroHedgeAfter)
            ),
            "{error}"
        );
    }

    #[test]
    fn the_same_label_and_url_may_appear_on_two_chains() {
        let settings = parse(&chains(
            "  a:\n    chain_id: 1\n    upstreams:\n      - label: one\n        url: http://127.0.0.1:9001\n  b:\n    chain_id: 2\n    upstreams:\n      - label: one\n        url: http://127.0.0.1:9001\n",
        ))
        .expect("the config should load");

        assert_eq!(settings.chains.len(), 2);
    }
}
