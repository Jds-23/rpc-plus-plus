use std::{
    collections::BTreeMap,
    fmt::Write,
    fs,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result};
use serde_json::Value;

#[derive(Clone, Copy)]
enum Rule {
    Lower(f64),
    Higher(f64),
    Failures { abs: f64 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Flag {
    Worse,
    Better,
    None,
}

struct Measure {
    label: &'static str,
    value: fn(&[Value]) -> Option<f64>,
    fmt: fn(f64) -> String,
    rule: Rule,
}

const MINUS: char = '\u{2212}';
const WARN: &str = "\u{26a0}\u{fe0f}";
const GOOD: &str = "\u{2705}";
const DASH: &str = "\u{2013}";

pub fn run(base: &Path, head: &Path, criterion: Option<&Path>) -> Result<()> {
    let base = load(base)?;
    let head = load(head)?;
    print!("{}", render(&base, &head, criterion));
    Ok(())
}

fn load(path: &Path) -> Result<Value> {
    let text = fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
    serde_json::from_str(&text).with_context(|| format!("parse {}", path.display()))
}

fn results(doc: &Value) -> &[Value] {
    doc["results"].as_array().map_or(&[], Vec::as_slice)
}

fn scenario<'a>(rs: &'a [Value], id: &str) -> Option<&'a Value> {
    let prefix = format!("{id} ");
    rs.iter()
        .find(|r| r["name"].as_str().is_some_and(|n| n.starts_with(&prefix)))
}

fn field(rs: &[Value], id: &str, key: &str) -> Option<f64> {
    scenario(rs, id)?[key].as_f64()
}

fn failed(rs: &[Value], id: &str) -> Option<f64> {
    scenario(rs, id)?["outcomes"]["failed"].as_f64()
}

fn failed_pct(rs: &[Value], id: &str) -> Option<f64> {
    let requests = field(rs, id, "requests").filter(|r| *r > 0.0)?;
    Some(failed(rs, id)? / requests * 100.0)
}

fn proxy_overhead_us(rs: &[Value]) -> Option<f64> {
    Some((field(rs, "D2", "p50_ms")? - field(rs, "D1", "p50_ms")?) * 1000.0)
}

fn trimmed(v: f64, decimals: usize) -> String {
    let s = format!("{v:.decimals$}");
    if s.contains('.') {
        s.trim_end_matches('0').trim_end_matches('.').to_string()
    } else {
        s
    }
}

fn thousands(v: f64) -> String {
    let digits = format!("{:.0}", v.abs());
    let mut out = String::new();
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i) % 3 == 0 {
            out.push(',');
        }
        out.push(c);
    }
    if v < 0.0 && digits != "0" {
        out.insert(0, MINUS);
    }
    out
}

fn fmt_ms(v: f64) -> String {
    format!("{} ms", trimmed(v, 2))
}

fn fmt_us(v: f64) -> String {
    format!("{} \u{b5}s", thousands(v))
}

fn fmt_rps(v: f64) -> String {
    format!("{} rps", thousands(v))
}

fn fmt_mb(v: f64) -> String {
    format!("{v:.1} MB")
}

fn fmt_bytes(v: f64) -> String {
    format!("{} B", thousands(v))
}

fn fmt_ratio(v: f64) -> String {
    format!("{v:.3}")
}

fn fmt_count(v: f64) -> String {
    thousands(v)
}

fn fmt_pct(v: f64) -> String {
    format!("{}%", trimmed(v, 2))
}

fn change(rule: Rule, base: f64, head: f64) -> (String, Flag) {
    if base == 0.0 && head == 0.0 {
        return ("0".into(), Flag::None);
    }
    if base == 0.0 {
        let flag = match rule {
            Rule::Lower(_) | Rule::Failures { .. } => Flag::Worse,
            Rule::Higher(_) => Flag::Better,
        };
        return ("new".into(), flag);
    }
    let rel = (head - base) / base.abs();
    let text = if rel < 0.0 && format!("{:.1}", rel * 100.0) != "-0.0" {
        format!("{MINUS}{:.1}%", -rel * 100.0)
    } else if rel > 0.0 {
        format!("+{:.1}%", rel * 100.0)
    } else {
        "0.0%".to_string()
    };
    let flag = match rule {
        Rule::Lower(t) if rel > t => Flag::Worse,
        Rule::Lower(t) if rel < -t => Flag::Better,
        Rule::Higher(t) if rel < -t => Flag::Worse,
        Rule::Higher(t) if rel > t => Flag::Better,
        Rule::Failures { abs } if rel > 0.15 && head - base > abs => Flag::Worse,
        Rule::Failures { abs } if rel < -0.15 && base - head > abs => Flag::Better,
        _ => Flag::None,
    };
    (text, flag)
}

fn mark(text: String, flag: Flag) -> String {
    match flag {
        Flag::Worse => format!("{WARN} {text}"),
        Flag::Better => format!("{GOOD} {text}"),
        Flag::None => text,
    }
}

fn row(m: &Measure, base: &[Value], head: &[Value]) -> Option<(String, Flag)> {
    let b = (m.value)(base);
    let h = (m.value)(head);
    if b.is_none() && h.is_none() {
        return None;
    }
    let cell = |v: Option<f64>| v.map_or_else(|| DASH.to_string(), m.fmt);
    let (text, flag) = match (b, h) {
        (Some(b), Some(h)) => change(m.rule, b, h),
        _ => (DASH.to_string(), Flag::None),
    };
    Some((
        format!(
            "| {} | {} | {} | {} |\n",
            m.label,
            cell(b),
            cell(h),
            mark(text, flag)
        ),
        flag,
    ))
}

fn shutdown_range(rs: &[Value]) -> Option<String> {
    let times: Vec<f64> = rs
        .iter()
        .filter_map(|r| r["shutdown_ms"].as_f64())
        .collect();
    let min = times.iter().copied().reduce(f64::min)?;
    let max = times.iter().copied().reduce(f64::max)?;
    Some(format!("{}\u{2013}{} ms", trimmed(min, 1), trimmed(max, 1)))
}

fn measures() -> Vec<Measure> {
    let lat = Rule::Lower(0.15);
    let thr = Rule::Higher(0.15);
    let calls = Rule::Lower(0.05);
    vec![
        Measure {
            label: "Latency the proxy adds, c=1, p50",
            value: proxy_overhead_us,
            fmt: fmt_us,
            rule: lat,
        },
        Measure {
            label: "Throughput, c=32, `warn`",
            value: |r| field(r, "C", "rps"),
            fmt: fmt_rps,
            rule: thr,
        },
        Measure {
            label: "Throughput, c=32, `info`",
            value: |r| field(r, "B", "rps"),
            fmt: fmt_rps,
            rule: thr,
        },
        Measure {
            label: "Throughput, c=256",
            value: |r| field(r, "B256", "rps"),
            fmt: fmt_rps,
            rule: thr,
        },
        Measure {
            label: "Failed at c=256",
            value: |r| failed_pct(r, "B256"),
            fmt: fmt_pct,
            rule: Rule::Failures { abs: 0.1 },
        },
        Measure {
            label: "p99, c=32, `warn`",
            value: |r| field(r, "C", "p99_ms"),
            fmt: fmt_ms,
            rule: Rule::Lower(0.40),
        },
        Measure {
            label: "Log volume at `info`",
            value: |r| field(r, "B", "log_bytes_per_req"),
            fmt: fmt_bytes,
            rule: lat,
        },
        Measure {
            label: "RSS idle",
            value: |r| field(r, "B", "rss_idle_mb"),
            fmt: fmt_mb,
            rule: lat,
        },
        Measure {
            label: "RSS at c=32",
            value: |r| field(r, "B", "rss_peak_mb"),
            fmt: fmt_mb,
            rule: lat,
        },
        Measure {
            label: "RSS at c=256",
            value: |r| field(r, "B256", "rss_peak_mb"),
            fmt: fmt_mb,
            rule: lat,
        },
        Measure {
            label: "Failover failed requests",
            value: |r| failed(r, "E"),
            fmt: fmt_count,
            rule: Rule::Failures { abs: 0.0 },
        },
        Measure {
            label: "Failover upstream calls per request",
            value: |r| field(r, "E", "calls_per_request"),
            fmt: fmt_ratio,
            rule: calls,
        },
        Measure {
            label: "Dedup on, upstream calls per request",
            value: |r| field(r, "H", "calls_per_request"),
            fmt: fmt_ratio,
            rule: calls,
        },
        Measure {
            label: "Dedup off, upstream calls per request",
            value: |r| field(r, "G", "calls_per_request"),
            fmt: fmt_ratio,
            rule: calls,
        },
        Measure {
            label: "Dedup on, p50",
            value: |r| field(r, "H", "p50_ms"),
            fmt: fmt_ms,
            rule: lat,
        },
        Measure {
            label: "Proxy CPU per request, c=32, `warn`",
            value: |r| field(r, "C", "proxy_cpu_us_per_req"),
            fmt: fmt_us,
            rule: lat,
        },
    ]
}

fn header(base: &Value, head: &Value) -> String {
    let sha = |d: &Value| {
        d["environment"]["git_sha"]
            .as_str()
            .unwrap_or("?")
            .to_string()
    };
    let env = &head["environment"];
    let cpu = env["cpu_model"]
        .as_str()
        .or_else(|| env["machine"].as_str())
        .unwrap_or("unknown CPU");
    let cpus = env["cpus"]
        .as_u64()
        .map_or(String::new(), |c| format!(", {c} cpus"));
    format!(
        "### Bench\n\n`{}` \u{2192} `{}` on {cpu}{cpus}. Numbers are relative to this runner. The README numbers come from a laptop.\n\n",
        sha(base),
        sha(head)
    )
}

fn all_scenarios(base: &[Value], head: &[Value]) -> String {
    let mut names: Vec<&str> = Vec::new();
    for r in head.iter().chain(base) {
        if let Some(n) = r["name"].as_str()
            && !names.contains(&n)
        {
            names.push(n);
        }
    }
    let by_name = |rs: &'_ [Value], n: &str| -> Option<Value> {
        rs.iter().find(|r| r["name"].as_str() == Some(n)).cloned()
    };
    let num = |v: &Option<Value>, key: &str, fmt: fn(f64) -> String| {
        v.as_ref()
            .and_then(|v| v[key].as_f64())
            .map_or_else(|| DASH.to_string(), fmt)
    };
    let fails = |v: &Option<Value>| {
        v.as_ref()
            .and_then(|v| v["outcomes"]["failed"].as_f64())
            .map_or_else(|| DASH.to_string(), thousands)
    };
    let mut out = String::from(
        "<details><summary>All scenarios</summary>\n\n| Scenario | Base rps | Head rps | Base p50 | Head p50 | Base p99 | Head p99 | Failed base/head |\n|---|---|---|---|---|---|---|---|\n",
    );
    for n in names {
        let b = by_name(base, n);
        let h = by_name(head, n);
        let _ = writeln!(
            out,
            "| {n} | {} | {} | {} | {} | {} | {} | {} / {} |",
            num(&b, "rps", thousands),
            num(&h, "rps", thousands),
            num(&b, "p50_ms", fmt_ms),
            num(&h, "p50_ms", fmt_ms),
            num(&b, "p99_ms", fmt_ms),
            num(&h, "p99_ms", fmt_ms),
            fails(&b),
            fails(&h),
        );
    }
    out.push_str("\n</details>\n");
    out
}

fn estimates(dir: &Path) -> BTreeMap<String, [Option<f64>; 2]> {
    let mut found = BTreeMap::new();
    let mut stack: Vec<PathBuf> = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        let Ok(entries) = fs::read_dir(&d) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
                continue;
            }
            if path.file_name().is_none_or(|n| n != "estimates.json") {
                continue;
            }
            let Some(side) = path.parent() else { continue };
            let slot = match side.file_name().and_then(|n| n.to_str()) {
                Some("base") => 0,
                Some("head") => 1,
                _ => continue,
            };
            let Some(bench) = side.parent().and_then(|p| p.strip_prefix(dir).ok()) else {
                continue;
            };
            let point = fs::read_to_string(&path)
                .ok()
                .and_then(|t| serde_json::from_str::<Value>(&t).ok())
                .and_then(|v| v["median"]["point_estimate"].as_f64());
            if point.is_some() {
                found
                    .entry(bench.display().to_string())
                    .or_insert([None, None])[slot] = point;
            }
        }
    }
    found
}

fn fmt_ns(ns: f64) -> String {
    if ns < 1_000.0 {
        format!("{} ns", trimmed(ns, 1))
    } else if ns < 1_000_000.0 {
        format!("{} \u{b5}s", trimmed(ns / 1_000.0, 2))
    } else {
        format!("{} ms", trimmed(ns / 1_000_000.0, 2))
    }
}

fn micro(dir: &Path) -> String {
    let found = estimates(dir);
    if found.is_empty() {
        return String::new();
    }
    let mut out = String::from(
        "\n#### Micro-benchmarks\n\n| Bench | Base | Head | Change |\n|---|---|---|---|\n",
    );
    for (id, [b, h]) in found {
        let cell = |v: Option<f64>| v.map_or_else(|| DASH.to_string(), fmt_ns);
        let text = match (b, h) {
            (Some(b), Some(h)) => {
                let (t, f) = change(Rule::Lower(0.25), b, h);
                mark(t, f)
            }
            _ => DASH.to_string(),
        };
        let _ = writeln!(out, "| {id} | {} | {} | {text} |", cell(b), cell(h));
    }
    out
}

pub fn render(base: &Value, head: &Value, criterion: Option<&Path>) -> String {
    let (b, h) = (results(base), results(head));
    let mut out = header(base, head);
    out.push_str("| Measure | Base | Head | Change |\n|---|---|---|---|\n");
    let mut regressions = 0;
    for m in measures() {
        if let Some((line, flag)) = row(&m, b, h) {
            out.push_str(&line);
            regressions += usize::from(flag == Flag::Worse);
        }
    }
    if let (Some(bs), Some(hs)) = (shutdown_range(b), shutdown_range(h)) {
        let _ = writeln!(out, "| Shutdown after SIGTERM | {bs} | {hs} | {DASH} |");
    }
    out.push('\n');
    if regressions == 0 {
        out.push_str("No regressions past the thresholds.\n\n");
    } else {
        let noun = if regressions == 1 {
            "regression"
        } else {
            "regressions"
        };
        let _ = write!(out, "{regressions} {noun} flagged.\n\n");
    }
    out.push_str(&all_scenarios(b, h));
    if let Some(dir) = criterion.filter(|d| d.is_dir()) {
        out.push_str(&micro(dir));
    }
    out
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn flag_of(rule: Rule, base: f64, head: f64) -> Flag {
        change(rule, base, head).1
    }

    #[test]
    fn lower_is_better_flags_increase_past_threshold() {
        let r = Rule::Lower(0.15);
        assert!(flag_of(r, 100.0, 116.0) == Flag::Worse);
        assert!(flag_of(r, 100.0, 114.0) == Flag::None);
        assert!(flag_of(r, 100.0, 80.0) == Flag::Better);
        assert!(flag_of(r, 100.0, 90.0) == Flag::None);
    }

    #[test]
    fn higher_is_better_flags_drop_past_threshold() {
        let r = Rule::Higher(0.15);
        assert!(flag_of(r, 100.0, 80.0) == Flag::Worse);
        assert!(flag_of(r, 100.0, 90.0) == Flag::None);
        assert!(flag_of(r, 100.0, 120.0) == Flag::Better);
    }

    #[test]
    fn calls_per_request_uses_five_percent() {
        let r = Rule::Lower(0.05);
        assert!(flag_of(r, 1.0, 1.06) == Flag::Worse);
        assert!(flag_of(r, 1.0, 1.04) == Flag::None);
        assert!(flag_of(r, 1.0, 0.9) == Flag::Better);
    }

    #[test]
    fn failures_need_relative_and_absolute_increase() {
        let r = Rule::Failures { abs: 0.1 };
        assert!(flag_of(r, 0.0, 0.5) == Flag::Worse);
        assert!(flag_of(r, 1.0, 1.05) == Flag::None);
        assert!(flag_of(r, 0.5, 0.7) == Flag::Worse);
        assert!(flag_of(r, 0.5, 0.2) == Flag::Better);
        assert!(flag_of(Rule::Failures { abs: 0.0 }, 10.0, 12.0) == Flag::Worse);
    }

    #[test]
    fn zero_cases() {
        assert_eq!(
            change(Rule::Lower(0.15), 0.0, 0.0),
            ("0".into(), Flag::None)
        );
        assert_eq!(
            change(Rule::Lower(0.15), 0.0, 3.0),
            ("new".into(), Flag::Worse)
        );
        assert_eq!(
            change(Rule::Higher(0.15), 0.0, 3.0),
            ("new".into(), Flag::Better)
        );
    }

    #[test]
    fn change_text_uses_real_minus() {
        assert_eq!(change(Rule::Lower(10.0), 100.0, 96.0).0, "\u{2212}4.0%");
        assert_eq!(change(Rule::Lower(10.0), 100.0, 112.34).0, "+12.3%");
        assert_eq!(change(Rule::Lower(10.0), 100.0, 100.0).0, "0.0%");
    }

    #[test]
    fn thousands_separators() {
        assert_eq!(thousands(80100.0), "80,100");
        assert_eq!(thousands(999.0), "999");
        assert_eq!(thousands(1234567.0), "1,234,567");
    }

    fn doc(sha: &str, c_rps: f64, c_p99: f64, e_failed: f64) -> Value {
        json!({
            "environment": {"git_sha": sha, "machine": "x86_64", "cpus": 4},
            "results": [
                {"name": "C proxy c=32 log=warn", "rps": c_rps, "p99_ms": c_p99,
                 "p50_ms": 0.4, "proxy_cpu_us_per_req": 50.0, "requests": 1000,
                 "outcomes": {"failed": 0.0}, "shutdown_ms": 2},
                {"name": "E failover", "calls_per_request": 1.167, "requests": 1000,
                 "outcomes": {"failed": e_failed}, "shutdown_ms": 4}
            ]
        })
    }

    #[test]
    fn renders_table_flags_and_details() {
        let base = doc("aaa", 80000.0, 0.7, 0.0);
        let head = doc("bbb", 40000.0, 1.4, 5.0);
        let md = render(&base, &head, None);
        assert!(md.starts_with("### Bench\n"));
        assert!(md.contains("`aaa` \u{2192} `bbb` on x86_64, 4 cpus"));
        assert!(md.contains("| Throughput, c=32, `warn` | 80,000 rps | 40,000 rps | \u{26a0}\u{fe0f} \u{2212}50.0% |"));
        assert!(md.contains("| p99, c=32, `warn` | 0.7 ms | 1.4 ms | \u{26a0}\u{fe0f} +100.0% |"));
        assert!(md.contains("| Failover failed requests | 0 | 5 | \u{26a0}\u{fe0f} new |"));
        assert!(
            md.contains("| Shutdown after SIGTERM | 2\u{2013}4 ms | 2\u{2013}4 ms | \u{2013} |")
        );
        assert!(!md.contains("Throughput, c=256"));
        assert!(md.contains("3 regressions flagged"));
        assert!(md.contains("<details><summary>All scenarios</summary>"));
        assert!(md.contains("| E failover |"));
    }

    #[test]
    fn identical_runs_flag_nothing() {
        let d = doc("aaa", 80000.0, 0.7, 0.0);
        assert!(render(&d, &d, None).contains("No regressions past the thresholds."));
    }
}
