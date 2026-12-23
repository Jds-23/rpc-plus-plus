use std::collections::HashMap;

pub type Labels = HashMap<String, String>;
pub type Metrics = HashMap<String, Vec<(Labels, f64)>>;

pub fn prom(text: &str) -> Metrics {
    let mut out = Metrics::new();
    for line in text.lines() {
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((name_labels, val)) = line.rsplit_once(' ') else {
            continue;
        };
        let Ok(val) = val.parse::<f64>() else {
            continue;
        };
        let (name, labels) = name_labels.split_once('{').unwrap_or((name_labels, ""));
        let labels = labels
            .trim_end_matches('}')
            .split(',')
            .filter_map(|kv| kv.split_once('='))
            .map(|(k, v)| (k.to_owned(), v.trim_matches('"').to_owned()))
            .collect();
        out.entry(name.to_owned()).or_default().push((labels, val));
    }
    out
}

pub fn total(m: &Metrics, name: &str) -> f64 {
    m.get(name).map_or(0.0, |v| v.iter().map(|(_, v)| v).sum())
}

pub fn by(m: &Metrics, name: &str, key: &str) -> HashMap<String, f64> {
    let mut res = HashMap::new();
    for (labels, v) in m.get(name).into_iter().flatten() {
        let k = labels.get(key).cloned().unwrap_or_default();
        *res.entry(k).or_insert(0.0) += v;
    }
    res
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEXT: &str = "# HELP rpc_requests_total x\n\
# TYPE rpc_requests_total counter\n\
rpc_requests_total{chain=\"ethereum\",outcome=\"ok\"} 7\n\
rpc_requests_total{chain=\"ethereum\",outcome=\"failed\"} 2\n\
rpc_requests_total{chain=\"base\",outcome=\"ok\"} 1\n\
rpc_failovers_total 4\n";

    #[test]
    fn sums_across_labels() {
        let m = prom(TEXT);
        assert_eq!(total(&m, "rpc_requests_total"), 10.0);
        assert_eq!(total(&m, "rpc_failovers_total"), 4.0);
        assert_eq!(total(&m, "missing"), 0.0);
    }

    #[test]
    fn groups_by_label() {
        let m = prom(TEXT);
        let by_outcome = by(&m, "rpc_requests_total", "outcome");
        assert_eq!(by_outcome["ok"], 8.0);
        assert_eq!(by_outcome["failed"], 2.0);
        assert_eq!(by(&m, "rpc_requests_total", "chain")["ethereum"], 9.0);
    }
}
