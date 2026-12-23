use std::path::PathBuf;

use anyhow::{Result, bail};
use clap::{Parser, Subcommand};
use xtask::{
    fakeup::{self, Spec},
    scenarios::{self, Group, PROXY_PORT},
};

#[derive(Parser)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    Bench {
        #[arg(long, value_enum, default_value = "core")]
        group: Group,
        #[arg(long)]
        tag: Option<String>,
        #[arg(long, value_delimiter = ',')]
        only: Vec<String>,
        #[arg(long)]
        secs: Option<u64>,
    },
    BenchCompare {
        base: PathBuf,
        head: PathBuf,
        #[arg(long)]
        criterion: Option<PathBuf>,
    },
    #[command(hide = true)]
    Fakeup {
        #[arg(required = true)]
        specs: Vec<Spec>,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    match Cli::parse().command {
        Command::Bench {
            group, only, secs, ..
        } => {
            for mut sc in scenarios::group(group) {
                if !only.is_empty() && !only.iter().any(|p| sc.name.starts_with(&format!("{p} "))) {
                    continue;
                }
                if let Some(secs) = secs {
                    sc.secs = secs;
                }
                println!("{} ({}s)", sc.name, sc.secs);
                if !sc.direct {
                    println!("{}", scenarios::config_yaml(&sc, PROXY_PORT));
                }
            }
            Ok(())
        }
        Command::BenchCompare { .. } => bail!("bench-compare is not implemented yet"),
        Command::Fakeup { specs } => {
            let mut tasks = Vec::new();
            for spec in specs {
                let (_, task) = fakeup::serve(spec).await?;
                eprintln!("fakeup listening on 127.0.0.1:{}", spec.port);
                tasks.push(task);
            }
            tokio::signal::ctrl_c().await?;
            for t in tasks {
                t.abort();
            }
            Ok(())
        }
    }
}
