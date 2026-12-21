# rpc-plus-plus

```
██████╗  ██████╗   ██████╗
██╔══██╗ ██╔══██╗ ██╔════╝     ██╗       ██╗
██████╔╝ ██████╔╝ ██║       ████████╗ ████████╗
██╔══██╗ ██╔═══╝  ██║       ╚══██╔══╝ ╚══██╔══╝
██║  ██║ ██║      ╚██████╗     ╚═╝       ╚═╝
╚═╝  ╚═╝ ╚═╝       ╚═════╝
  one RPC URL in front of every Ethereum provider you use
```

[![CI](https://github.com/Jds-23/rpc-plus-plus/actions/workflows/ci.yml/badge.svg)](https://github.com/Jds-23/rpc-plus-plus/actions/workflows/ci.yml)

rpc-plus-plus is an Ethereum JSON-RPC proxy written in Rust. Your app sends its calls to the proxy. The proxy picks an upstream for each call, such as Alchemy, dRPC, or your own node, and moves to the next upstream when one fails.

```mermaid
flowchart LR
	app[Your app] -->|"POST /rpc/{chain}"| proxy[rpc-plus-plus]
	proxy -->|attempt 1| a[alchemy]
	proxy -.->|attempt 2, after a 429 or 5xx| b[drpc]
	proxy -.->|attempt 3| c[your node]
	proxy -->|GET /metrics| prom[Prometheus and Grafana]
```

## Why a proxy in front of your providers

Most apps hardcode one RPC URL. That one provider then decides your uptime. When it returns `429`, takes two seconds to answer, or stops answering, your users see the failure. The fix is a manual URL swap and a redeploy, made while the outage is still happening.

Adding a second URL to the app does not solve the problem. Every service then carries its own list of URLs and its own retry code. When a call fails, no single place records which provider failed, with what error, or how long it took.

rpc-plus-plus moves the list of providers and the retry rules out of the app and into one service. The app keeps one URL. The proxy picks a provider for each call, and it moves to the next provider when a call fails. The proxy also logs and counts every call that it makes. A provider outage becomes a line on a dashboard instead of an incident.

## What you can do with it

With rpc-plus-plus in front of your providers, you can do the following:

- **Survive a provider outage.** If an upstream times out, can't be reached, or returns HTTP `429` or `5xx`, the proxy retries the call on the next upstream, up to `max_attempt` attempts. A JSON-RPC error that the upstream marks as not retryable, such as a reverted call, goes straight back to the caller.
- **Route to the fastest provider.** The `LEAST_LATENCY` decider ranks upstreams by their recent response time and sends new calls to the fastest one. `PREFER_LEAST_ERRORS` ranks them by error rate instead. `ROUND_ROBIN` gives each upstream a turn.
- **Cut tail latency.** With hedging on, the proxy sends a read to a second upstream when the first one is slow to answer. The first answer wins. The proxy never hedges writes.
- **Send fewer duplicate calls.** With dedup on, concurrent calls that have the same `method` and `params` share one upstream call. Each caller still gets a response with its own `id`.
- **Debug one call from the logs.** Every log line carries a `request_id`. Follow it to see which upstream the proxy tried, what each one returned, and how long each attempt took. Logs name an upstream by its `label` and never print its URL, so API keys stay out of the logs.
- **Watch the whole fleet on one dashboard.** `GET /metrics` serves Prometheus metrics, and `docker compose` starts a Grafana dashboard that already shows them.
- **Serve many chains from one process.** The proxy serves each chain under `chains:` at `/rpc/{chain}`, where `{chain}` is the chain name or its `chain_id`. Each chain has its own upstreams, decider, hedge state, and dedup state. At startup, the proxy sends `eth_chainId` to every upstream and refuses to start if one returns a different chain ID.
- **Serve browser dapps.** CORS settings let pages on the origins that you list call `/rpc/{chain}`.

## How a call moves through rpc-plus-plus

```
            your app
               │  POST /rpc/{chain}
               ▼
 ┌──────────────────────────────────────────────────────────────┐
 │ http/        CORS check, then pick the chain's Pipeline      │
 │              unknown chain ────────────────────▶ HTTP 404    │
 ├──────────────────────────────────────────────────────────────┤
 │ proxy/       new request_id                                  │
 │              batch or malformed body ──────────▶ HTTP 400    │
 ├──────────────────────────────────────────────────────────────┤
 │ dedup        same read method and params in flight?          │
 │ (opt-in)       yes ──▶ wait for that call, reply with own id │
 │                no  ──▶ continue                              │
 ├──────────────────────────────────────────────────────────────┤
 │ decider/     order the upstreams, cut to max_attempt         │
 │              ROUND_ROBIN, PREFER_LEAST_ERRORS, LEAST_LATENCY │
 ├──────────────────────────────────────────────────────────────┤
 │ dispatch     hedge off       ──▶ walk the ranking, fail over │
 │              hedge on, read  ──▶ race the next upstream      │
 │              hedge on, write ──▶ one upstream, no retry      │
 └──────────────┬──────────────────┬──────────────────┬─────────┘
                ▼                  ▼                  ▼
           ┌─────────┐        ┌─────────┐        ┌───────────┐
           │ alchemy │        │  drpc   │        │ your node │
           └─────────┘        └─────────┘        └───────────┘

 observer/    every attempt and request ──▶ GET /metrics
              every step               ──▶ logs tagged with request_id
```

## See a failover in the logs

Here is one `eth_blockNumber` call during an Alchemy rate limit, as JSON logs with the `timestamp` and `target` fields removed. All four lines carry the same `request_id`.

```json
{"level":"INFO","event":"attempt_started","attempt":1,"upstream":"alchemy","hedge":false,"span":{"chain":"ethereum","request_id":"6f0c2a9e-4b1d-4f7a-9c3e-2d8b5a1e7f40","name":"proxy"}}
{"level":"WARN","event":"attempt_failed","attempt":1,"upstream":"alchemy","duration_ms":41,"http_status":429,"error":"upstream returned error status","span":{"chain":"ethereum","request_id":"6f0c2a9e-4b1d-4f7a-9c3e-2d8b5a1e7f40","name":"proxy"}}
{"level":"INFO","event":"attempt_started","attempt":2,"upstream":"drpc","hedge":false,"span":{"chain":"ethereum","request_id":"6f0c2a9e-4b1d-4f7a-9c3e-2d8b5a1e7f40","name":"proxy"}}
{"level":"INFO","event":"attempt_succeeded","attempt":2,"upstream":"drpc","duration_ms":87,"http_status":200,"response_bytes":42,"span":{"chain":"ethereum","request_id":"6f0c2a9e-4b1d-4f7a-9c3e-2d8b5a1e7f40","name":"proxy"}}
```

The app got a normal response from `drpc`. The logs show why Alchemy didn't answer and how long each attempt took. `rpc_failovers_total{chain="ethereum",upstream="alchemy"}` goes up by one.

## Try it

In this section, you start the proxy against two public Ethereum endpoints and send it a call. You need a Rust toolchain.

1. Create `settings.yaml` with one chain and two upstreams:

    ```yaml
    application:
      port: 8080
    decider: LEAST_LATENCY
    chains:
      ethereum:
        chain_id: 1
        upstreams:
          - label: publicnode
            url: https://ethereum-rpc.publicnode.com
          - label: drpc
            url: https://eth.drpc.org
    ```

2. Start the proxy:

    ```sh
    cargo run
    ```

    The last startup line has `event="startup_ready"` and `chains=1`. In a terminal, the logs are text. When stdout is not a terminal, the logs are JSON lines.

3. In a second terminal, ask for the latest block number:

    ```sh
    curl -s http://127.0.0.1:8080/rpc/ethereum \
    	-H 'Content-Type: application/json' \
    	-d '{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}'
    ```

    The response is a normal JSON-RPC response, for example `{"jsonrpc":"2.0","id":1,"result":"0x15f3a2c"}`.

4. Look at the proxy logs. One `attempt_started` line and one `attempt_succeeded` line share the `request_id` of your call, and they name the upstream that answered.

To use your own providers, copy `settings.example.yaml` to `settings.yaml`. Put API keys in environment variables, or in a `.env` file in the working directory, and refer to them as `${ALCHEMY_KEY}` in the URL. `settings.yaml` is gitignored because a URL with a key in it is a secret.

## Upgrade a config with a top-level `upstreams` list

The proxy no longer loads a top-level `upstreams` or `rpcs` list. A config that has one stops startup with the error `top-level upstreams are no longer read; move them under chains.<name>.upstreams`. To upgrade the config and its clients:

1. Move the list under `chains.<name>.upstreams`. For example, use `chains.ethereum.upstreams`.
2. Add `chain_id` to the chain. For Ethereum mainnet, the value is `1`.
3. Send calls to `/rpc/{chain}` instead of `/rpc`, for example `/rpc/ethereum`. A call to `/rpc` gets HTTP `404`.

## Numbers

These numbers come from one run on 2026-12-21 at commit `6e8c015`. The release build, the load generator [`oha`](https://github.com/hatoo/oha) 1.15.0, and a fake JSON-RPC upstream all ran on one Apple M3 Pro laptop with 11 cores and 18 GB of memory, on macOS 15.6.1. They talked over plain HTTP on `127.0.0.1`. A Linux host with HTTPS upstreams gives different absolute numbers. Issue [#94](https://github.com/Jds-23/rpc-plus-plus/issues/94) tracks the problems that the load tests found.

| Measure | Result |
|---|---|
| Tests | 236 tests pass in 0.9 s. The full suite passed 20 runs in a row. |
| Line coverage of production code | 93.95%. Test modules are left out. |
| `unsafe`, `unwrap()`, and `panic!` in production code | None. There are four `expect` calls. |
| Latency that the proxy adds, one request at a time | 55 µs at p50. A call takes 43 µs direct and 98 µs through the proxy. |
| Throughput, 32 concurrent requests | 68k req/s at `RUST_LOG=warn`. 31k req/s at the default `info`. |
| Throughput, 256 concurrent requests | 30k req/s, and 4.1% of requests fail. See [#94](https://github.com/Jds-23/rpc-plus-plus/issues/94). |
| Log volume at `info` | About 1.1 KB for each request. |
| Memory, as RSS | 9 MB idle, 16 MB at 32 concurrent requests, and 35 MB at 256. |
| Shutdown after `SIGTERM` | 4 to 9 ms. |
| Failover, with a primary that returns HTTP 500 on every 3rd call | No failed requests out of 85,053, with `retry_after_in_millis: 20`. 1.17 upstream calls for each request. |
| Dedup on, 32 concurrent identical reads | 0.031 upstream calls for each request, against 1.0 with dedup off. p50 stays at 53 ms. |

The next table runs each decider against eRPC's fake fleet from [`test/config.yaml`](https://github.com/erpc/erpc/blob/523aff271e56dea63a5ada8f4c23a5db2fe2cd04/test/config.yaml). The fleet has three upstreams. One is healthy and answers in 50 to 200 ms. One fails every call. One answers in 300 to 500 ms and fails 5% of calls. Each run sends 500 req/s for 30 s, with `max_attempt: 3` and `retry_after_in_millis: 20`. In the first four result columns, the fake upstreams report errors as HTTP 429 and 500. In the last column, they report errors as JSON-RPC `-32000` and `-32001` on HTTP 200, as eRPC's fake upstreams do.

| Decider | p50 | p99 | Upstream calls for each request | Failed | Failed, with JSON-RPC errors |
|---|---|---|---|---|---|
| `ROUND_ROBIN` | 408 ms | 808 ms | 1.38 | 0.03% | 28.8% |
| `PREFER_LEAST_ERRORS` | 126 ms | 203 ms | 1.01 | 0.04% | 0.38% |
| `LEAST_LATENCY` | 131 ms | 473 ms | 1.03 | 0.03% | 2.3% |
| `LEAST_LATENCY`, hedge after 100 ms | 130 ms | 288 ms | 1.72 | 0.01% | 25.2% |

Each number comes from one of these methods:

- Tests: `just ci`, then `cargo nextest run --all-targets --all-features` 20 times.
- Coverage: a build with `RUSTFLAGS="-C instrument-coverage"` on the 1.88.0 toolchain, read with that toolchain's `llvm-cov`. The count leaves out the lines after each file's `#[cfg(test)]`. `cargo tarpaulin` 0.35.5 can't read the profiles that rustc 1.100.1 writes.
- Load: `oha` against a fake JSON-RPC upstream modeled on eRPC's [`test/fake_server.go`](https://github.com/erpc/erpc/blob/523aff271e56dea63a5ada8f4c23a5db2fe2cd04/test/fake_server.go). The fake upstream and the script that drives the runs are not in the repo yet.

## Know the limits before you deploy

The proxy has no authentication. If the proxy is reachable from outside your network, anyone can send calls that spend your upstream API keys. `application.host` defaults to `127.0.0.1` for this reason. Change it only when something in front of the proxy controls access.

The proxy does not do the following yet:

- It does not cache responses. Dedup shares a call only while it is still in flight.
- It does not accept JSON-RPC batches. A batch gets HTTP `400`.

Each design doc under [docs/design/](docs/design/) lists the known gaps of its release.

## Find the details

- [Configuration reference](docs/configuration.md): every setting, its default, and the startup checks.
- [Metrics and dashboard reference](docs/metrics.md): every metric, its labels, and the Grafana panels.
- [Source layout](docs/layout.md): what each module in `src/` does, and the names that changed in v0.2.1.
- [Product spec](docs/spec.md): the full feature set the project aims at.
- [Comparison with eRPC](docs/erpc-comparison.md) and [eRPC gaps ranked by value for effort](docs/erpc-gap-priorities.md).
- Design docs: [v0.1](docs/design/v0.1.md) with the log schema, [error-rate decider](docs/design/v0.2.1-DECIDER.md), [hedging](docs/design/v0.3-HEDGING.md), [dedup](docs/design/v0.4-DEDUP.md), and [least-latency decider](docs/design/v0.5-LATENCY.md).

## Contribute

The checks run through [`just`](https://github.com/casey/just) and [`cargo-nextest`](https://nexte.st). CI runs the same recipes.

```sh
just ci                  # fmt-check, clippy, tests, and doctests
just test observer       # tests that match a filter
just test-file cors      # one tests/<name>.rs file
just fix                 # cargo fmt and clippy --fix
```

Commit messages follow [docs/commit-style.md](docs/commit-style.md).
