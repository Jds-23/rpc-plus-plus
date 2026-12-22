use crate::fakeup::{Mode, Spec};

pub const PROXY_PORT: u16 = 18080;

const fn spec(
    port: u16,
    fail: f64,
    limit: f64,
    min_ms: u64,
    max_ms: u64,
    fail_every: i64,
    mode: Mode,
) -> Spec {
    Spec {
        port,
        fail,
        limit,
        min_ms,
        max_ms,
        fail_every,
        mode,
    }
}

pub const UP0: Spec = spec(19101, 0.0, 0.0, 0, 0, 0, Mode::Http);

pub const FLEET_RPC: [Spec; 3] = [
    spec(19101, 0.0, 0.005, 50, 200, 0, Mode::Rpc),
    spec(19102, 1.0, 0.2, 100, 300, 0, Mode::Rpc),
    spec(19103, 0.05, 0.01, 300, 500, 0, Mode::Rpc),
];

pub const FLEET_HTTP: [Spec; 3] = [
    spec(19101, 0.0, 0.005, 50, 200, 0, Mode::Http),
    spec(19102, 1.0, 0.2, 100, 300, 0, Mode::Http),
    spec(19103, 0.05, 0.01, 300, 500, 0, Mode::Http),
];

#[derive(Clone, Debug)]
pub struct Scenario {
    pub name: String,
    pub direct: bool,
    pub ups: Vec<Spec>,
    pub c: usize,
    pub q: Option<u64>,
    pub secs: u64,
    pub log: &'static str,
    pub retry: u64,
    pub max_attempt: u32,
    pub hedge: u64,
    pub dedup: bool,
    pub decider: &'static str,
}

impl Scenario {
    fn new(name: impl Into<String>, ups: &[Spec], c: usize, secs: u64) -> Self {
        Scenario {
            name: name.into(),
            direct: false,
            ups: ups.to_vec(),
            c,
            q: None,
            secs,
            log: "info",
            retry: 20,
            max_attempt: 3,
            hedge: 0,
            dedup: false,
            decider: "ROUND_ROBIN",
        }
    }

    fn direct(mut self) -> Self {
        self.direct = true;
        self
    }

    fn log(mut self, log: &'static str) -> Self {
        self.log = log;
        self
    }

    fn retry(mut self, retry: u64) -> Self {
        self.retry = retry;
        self
    }

    fn dedup(mut self) -> Self {
        self.dedup = true;
        self
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum Group {
    Core,
    Fleet,
}

pub fn group(group: Group) -> Vec<Scenario> {
    match group {
        Group::Core => core(),
        Group::Fleet => fleet(),
    }
}

fn core() -> Vec<Scenario> {
    let flaky = Spec {
        fail_every: 3,
        ..UP0
    };
    let flaky_pair = [flaky, spec(19102, 0.0, 0.0, 0, 0, 0, Mode::Http)];
    let slow = [spec(19101, 0.0, 0.0, 50, 50, 0, Mode::Http)];
    vec![
        Scenario::new(
            "A direct-to-upstream c=32 (harness ceiling)",
            &[UP0],
            32,
            10,
        )
        .direct(),
        Scenario::new("B proxy c=32 log=info", &[UP0], 32, 10).log("info"),
        Scenario::new("C proxy c=32 log=warn", &[UP0], 32, 10).log("warn"),
        Scenario::new("B256 proxy c=256 log=warn (3s)", &[UP0], 256, 3).log("warn"),
        Scenario::new("D1 direct-to-upstream c=1", &[UP0], 1, 10).direct(),
        Scenario::new("D2 proxy c=1 log=info", &[UP0], 1, 10).log("info"),
        Scenario::new(
            "E failover: primary 500s every 3rd, retry 20ms",
            &flaky_pair,
            32,
            10,
        )
        .retry(20),
        Scenario::new(
            "F failover: same, default retry 1000ms",
            &flaky_pair,
            32,
            10,
        )
        .retry(1000),
        Scenario::new(
            "G dedup OFF: 1 upstream 50ms, identical reads c=32",
            &slow,
            32,
            10,
        ),
        Scenario::new("H dedup ON: same", &slow, 32, 10).dedup(),
    ]
}

fn fleet() -> Vec<Scenario> {
    let mut out = Vec::new();
    for (mode, ups) in [("rpc", FLEET_RPC), ("http", FLEET_HTTP)] {
        for (decider, hedge) in [
            ("ROUND_ROBIN", 0),
            ("PREFER_LEAST_ERRORS", 0),
            ("LEAST_LATENCY", 0),
            ("LEAST_LATENCY", 100),
        ] {
            let suffix = if hedge > 0 { " +hedge100" } else { "" };
            let mut sc = Scenario::new(format!("fleet-{mode} {decider}{suffix}"), &ups, 256, 30);
            sc.q = Some(500);
            sc.decider = decider;
            sc.hedge = hedge;
            out.push(sc);
        }
    }
    out
}

pub fn config_yaml(sc: &Scenario, port: u16) -> String {
    let ups: Vec<String> = sc
        .ups
        .iter()
        .enumerate()
        .map(|(i, u)| {
            format!(
                "      - label: up{}\n        url: http://127.0.0.1:{}",
                i + 1,
                u.port
            )
        })
        .collect();
    let ups = ups.join("\n");
    let after = if sc.hedge > 0 { sc.hedge } else { 250 };
    format!(
        "application:
  port: {port}
  host: 127.0.0.1
  proxy:
    max_attempt: {max_attempt}
    retry_after_in_millis: {retry}
    rpc_timeout_in_millis: 3000
    hedge:
      enabled: {hedge_on}
      after_in_millis: {after}
    dedup:
      enabled: {dedup}
decider: {decider}
chains:
  ethereum:
    chain_id: 1
    upstreams:
{ups}
",
        max_attempt = sc.max_attempt,
        retry = sc.retry,
        hedge_on = sc.hedge > 0,
        dedup = sc.dedup,
        decider = sc.decider,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn core_has_ten_scenarios() {
        assert_eq!(group(Group::Core).len(), 10);
        assert_eq!(group(Group::Fleet).len(), 8);
    }

    #[test]
    fn renders_dedup_config() {
        let sc = &group(Group::Core)[9];
        let yaml = config_yaml(sc, PROXY_PORT);
        assert!(yaml.contains("    dedup:\n      enabled: true\n"));
        assert!(yaml.contains("      enabled: false\n      after_in_millis: 250\n"));
        assert!(yaml.ends_with("        url: http://127.0.0.1:19101\n"));
    }
}
