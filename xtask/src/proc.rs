use std::{
    collections::BTreeSet,
    fs::File,
    path::{Path, PathBuf},
    process::{Command as StdCommand, Stdio},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result};
use tokio::process::{Child, Command};

pub const LINUX: bool = cfg!(target_os = "linux");

pub struct Proxy {
    child: Child,
    pub pid: u32,
    pub log: PathBuf,
}

pub fn spawn(
    bin: &Path,
    work: &Path,
    yaml: &str,
    rust_log: &str,
    cpus: Option<&str>,
) -> Result<Proxy> {
    let cfg = work.join("settings.yaml");
    std::fs::write(&cfg, yaml).with_context(|| format!("write {}", cfg.display()))?;
    let log = work.join("proxy.log");
    let out = File::create(&log).with_context(|| format!("create {}", log.display()))?;
    let mut cmd = match cpus {
        Some(cpus) => {
            let mut cmd = Command::new("taskset");
            cmd.arg("-c").arg(cpus).arg(bin);
            cmd
        }
        None => Command::new(bin),
    };
    let child = cmd
        .current_dir(work)
        .env("RPC_CONFIG_PATH", &cfg)
        .env("RUST_LOG", rust_log)
        .stdin(Stdio::null())
        .stdout(out.try_clone()?)
        .stderr(out)
        .kill_on_drop(true)
        .spawn()
        .with_context(|| format!("spawn {}", bin.display()))?;
    let pid = child.id().context("proxy exited at spawn")?;
    Ok(Proxy { child, pid, log })
}

impl Proxy {
    pub async fn terminate(mut self) -> Option<u64> {
        unsafe {
            libc::kill(self.pid as libc::pid_t, libc::SIGTERM);
        }
        let t0 = Instant::now();
        match tokio::time::timeout(Duration::from_secs(10), self.child.wait()).await {
            Ok(_) => Some(t0.elapsed().as_millis() as u64),
            Err(_) => {
                let _ = self.child.kill().await;
                None
            }
        }
    }

    pub async fn kill(mut self) {
        let _ = self.child.kill().await;
    }
}

fn output(cmd: &str, args: &[&str]) -> String {
    StdCommand::new(cmd)
        .args(args)
        .output()
        .map(|o| String::from_utf8_lossy(&o.stdout).into_owned())
        .unwrap_or_default()
}

pub fn rss_kb(pid: u32) -> u64 {
    if LINUX {
        return std::fs::read_to_string(format!("/proc/{pid}/status"))
            .ok()
            .and_then(|s| {
                s.lines()
                    .find_map(|l| l.strip_prefix("VmRSS:"))
                    .and_then(|v| v.split_whitespace().next()?.parse().ok())
            })
            .unwrap_or(0);
    }
    output("ps", &["-o", "rss=", "-p", &pid.to_string()])
        .trim()
        .parse()
        .unwrap_or(0)
}

pub fn cpu_secs(pid: u32) -> f64 {
    if LINUX {
        let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
        let fields: Vec<&str> = stat
            .rsplit_once(')')
            .map_or("", |(_, rest)| rest)
            .split_whitespace()
            .collect();
        let ticks = |i: usize| {
            fields
                .get(i)
                .and_then(|v| v.parse::<f64>().ok())
                .unwrap_or(0.0)
        };
        let hz = unsafe { libc::sysconf(libc::_SC_CLK_TCK) } as f64;
        return (ticks(11) + ticks(12)) / hz;
    }
    output("ps", &["-o", "time=", "-p", &pid.to_string()])
        .trim()
        .split(':')
        .fold(0.0, |s, p| s * 60.0 + p.parse::<f64>().unwrap_or(0.0))
}

pub fn sample_peak_rss(pid: u32, stop: Arc<AtomicBool>) -> thread::JoinHandle<Option<u64>> {
    thread::spawn(move || {
        let mut peak = None;
        while !stop.load(Ordering::Relaxed) {
            let v = rss_kb(pid);
            if v > 0 {
                peak = peak.max(Some(v));
            }
            thread::sleep(Duration::from_millis(250));
        }
        peak
    })
}

pub fn time_wait(ports: Option<&[u16]>) -> usize {
    if LINUX {
        let out = output("ss", &["-Htan", "state", "time-wait"]);
        return match ports {
            None => out.lines().count(),
            Some(ports) => out
                .lines()
                .filter(|l| {
                    let l = format!("{l} ");
                    ports.iter().any(|p| l.contains(&format!(":{p} ")))
                })
                .count(),
        };
    }
    let out = output("netstat", &["-an", "-p", "tcp"]);
    let lines = out.lines().filter(|l| l.contains("TIME_WAIT"));
    match ports {
        None => lines.count(),
        Some(ports) => lines
            .filter(|l| ports.iter().any(|p| l.contains(&format!("127.0.0.1.{p} "))))
            .count(),
    }
}

pub async fn drain() {
    while tokio::task::spawn_blocking(|| time_wait(None))
        .await
        .unwrap_or(0)
        > 500
    {
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

pub fn cpu_count() -> usize {
    unsafe { libc::sysconf(libc::_SC_NPROCESSORS_ONLN) }.max(1) as usize
}

pub fn parse_cpus(spec: &str) -> BTreeSet<usize> {
    let mut cpus = BTreeSet::new();
    for part in spec.split(',').map(str::trim) {
        match part.split_once('-') {
            Some((a, b)) => {
                if let (Ok(a), Ok(b)) = (a.parse::<usize>(), b.parse()) {
                    cpus.extend(a..=b);
                }
            }
            None => cpus.extend(part.parse::<usize>().ok()),
        }
    }
    cpus
}

pub fn proxy_cpus() -> Option<String> {
    std::env::var("PROXY_CPUS")
        .ok()
        .filter(|s| LINUX && !s.is_empty())
}

pub fn load_cpus(proxy: Option<&str>) -> Option<String> {
    if !LINUX {
        return None;
    }
    if let Some(spec) = std::env::var("LOAD_CPUS").ok().filter(|s| !s.is_empty()) {
        return Some(spec);
    }
    let pinned = parse_cpus(proxy?);
    let mut reserved = pinned.clone();
    for c in &pinned {
        if let Ok(sib) = std::fs::read_to_string(format!(
            "/sys/devices/system/cpu/cpu{c}/topology/thread_siblings_list"
        )) {
            reserved.extend(parse_cpus(sib.trim()));
        }
    }
    let outside = |set: &BTreeSet<usize>| -> Vec<String> {
        (0..cpu_count())
            .filter(|c| !set.contains(c))
            .map(|c| c.to_string())
            .collect()
    };
    let rest = Some(outside(&reserved))
        .filter(|r| !r.is_empty())
        .unwrap_or_else(|| outside(&pinned));
    (!rest.is_empty()).then(|| rest.join(","))
}

#[cfg(target_os = "linux")]
pub fn pin_self(spec: &str) -> Result<()> {
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_ZERO(&mut set);
        for c in parse_cpus(spec) {
            libc::CPU_SET(c, &mut set);
        }
        if libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set) != 0 {
            return Err(std::io::Error::last_os_error()).context(format!("pin to cpus {spec}"));
        }
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
pub fn pin_self(_spec: &str) -> Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_cpu_lists() {
        assert_eq!(parse_cpus("0-2,5,7-8"), BTreeSet::from([0, 1, 2, 5, 7, 8]));
        assert_eq!(parse_cpus(""), BTreeSet::new());
    }
}
