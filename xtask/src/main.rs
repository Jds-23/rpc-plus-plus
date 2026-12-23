use std::path::PathBuf;

use anyhow::Result;
use clap::{Parser, Subcommand};
use xtask::{
    bench, compare,
    fakeup::{self, Spec},
    proc,
    scenarios::Group,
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

fn main() -> Result<()> {
    match Cli::parse().command {
        Command::Bench {
            group,
            tag,
            only,
            secs,
        } => {
            let load_cpus = proc::load_cpus(proc::proxy_cpus().as_deref());
            if let Some(cpus) = &load_cpus {
                proc::pin_self(cpus)?;
            }
            tokio::runtime::Runtime::new()?.block_on(bench::run(bench::Options {
                group,
                tag,
                only,
                secs,
                load_cpus,
            }))
        }
        Command::BenchCompare {
            base,
            head,
            criterion,
        } => compare::run(&base, &head, criterion.as_deref()),
        Command::Fakeup { specs } => tokio::runtime::Runtime::new()?.block_on(async {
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
        }),
    }
}
