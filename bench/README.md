# Benchmarks

`xtask` runs the load tests behind the numbers in the top-level README. `benches/hot_paths.rs` holds the micro-benchmarks.

`cargo xtask bench` starts the proxy and a fake JSON-RPC upstream for each scenario. The fake upstream runs in the `xtask` process and is modeled on eRPC's [`test/fake_server.go`](https://github.com/erpc/erpc/blob/main/test/fake_server.go). It can fail a share of calls, rate-limit a share, and add a delay. An in-process load generator sends the requests. After each scenario, `xtask` reads `/metrics`, the proxy's memory and CPU time, and the upstream call counts, and writes `results-<tag>.json`.

The `core` group measures throughput, latency, failover, and dedup. The `fleet` group runs each decider against eRPC's three-upstream fleet at 500 requests per second.

## Run on your laptop

```sh
cargo build --release
cargo xtask bench
```

Results go to `bench/results/results-core.json`. Options:

- `--group core|fleet` selects the group. The default is `core`.
- `--tag <name>` sets the result file name.
- `--only B,C` runs only those scenarios.
- `--secs <n>` sets the duration of each run.
- `QUICK=1` shortens every run, to check the setup.

To compare two result files:

```sh
cargo xtask bench-compare a.json b.json
```

On one machine, the load generator, the fake upstream, and the proxy share the CPU, so treat the numbers as relative. CPU pinning with `PROXY_CPUS` and `LOAD_CPUS` works on Linux only. `PROXY_BIN` and `OUT_DIR` override the proxy binary and the output directory.

## Micro-benchmarks

```sh
just bench-micro
```

This runs the Criterion benchmarks in `benches/hot_paths.rs`. Set `CRITERION_HOME` to change where Criterion stores its data. To keep a run for later comparison, add `--save-baseline <name>`:

```sh
just bench-micro -- --save-baseline base
```

## Run on a Linux server

`server.sh` sets up a fresh Ubuntu 24.04 server, runs every scenario, and packs the results. It builds the proxy twice: once at `REF` (default `main`), and once with `POOL_MAX_IDLE_PER_HOST` set to 256 for the pool comparison in issue #94. It pins the proxy to `PROXY_CPUS` (default `0-3`) and gives the load generator the other CPUs. A full run needs about 5 GB of free disk.

1. Copy the directory to the server:

	```sh
	scp -r bench ubuntu@<server-ip>:
	```

2. Log in and start a `tmux` session, so that the run survives a dropped SSH connection:

	```sh
	ssh ubuntu@<server-ip>
	tmux new -s bench
	```

3. Run the script:

	```sh
	bash bench/server.sh
	```

	To check the setup first, use `QUICK=1 bash bench/server.sh`.

4. Copy the results to your laptop. The last line of the script's output prints the file name:

	```sh
	scp 'ubuntu@<server-ip>:rpcpp-results-*.tar.gz' .
	```

The tarball holds one JSON file for each group, `machine.txt`, and the full log.

## On pull requests

A CI job builds the merge base of the pull request and its base branch, and the head. It runs the `core` scenarios for 5 seconds each and the micro-benchmarks on both, then posts the comparison as a comment. The comment flags micro-benchmark changes above 25% and only reports; it never fails the check. The job skips pull requests from forks. The numbers are relative to the CI runner.
