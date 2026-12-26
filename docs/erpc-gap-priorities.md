# eRPC gaps, ranked by importance

This page lists what [eRPC](https://github.com/erpc/erpc) has and rpc-plus-plus does not, most important first. For the full feature comparison, see [erpc-comparison.md](erpc-comparison.md).

The rpc-plus-plus column was checked against `src/` on `main` on 2026-12-25. The eRPC column comes from [docs.erpc.cloud](https://docs.erpc.cloud/), read on the same date, not from running eRPC.

The ranking puts wrong or failed answers first, then security, cost, scale, and convenience. Gap 5 keeps its place although static API keys now cover its most serious part. Effort is an estimate against the current code: **S** fits in one PR, **M** needs a design doc, and **L** spans releases.

## Critical

| # | Gap | rpc-plus-plus today | eRPC | Why it matters | Effort | Issue |
|---|---|---|---|---|---|---|
| 1 | Circuit breaker | `PREFER_LEAST_ERRORS` and `LEAST_LATENCY` re-rank every 15 seconds and never drop an upstream. `ROUND_ROBIN` keeps sending to a dead one. | Removes an upstream at a failure threshold, probes it after a cooldown, and re-admits it. Can apply per method. | With the default settings, a dead upstream can cost a request a 3-second timeout. Spec §4.2 asks for immediate removal. | M | #38, #82 |
| 2 | Block-head tracking | None. A lagging node looks healthy. | Polls the latest and finalized blocks of each upstream, benches stalled heads, and serves a block that a quorum has. | `LEAST_LATENCY` can prefer a fast node with old data, and the block number can go backward between calls. The cache (#6) also needs the finalized block. | M | #107 |
| 3 | Missing-data retry | `"result": null` counts as a success and goes back to the caller. A not-found error (`-32001`) does move to the next upstream. | Retries empty results, paced to block time. | A lagging node can report that a receipt or block does not exist when another node has it. | S to M | #109 |
| 4 | JSON-RPC batches | HTTP `400` | Splits a batch, runs the calls in parallel, and merges the results in order. | A client that sends batches can't use the proxy. | M | #43 |
| 5 | Authentication beyond static API keys | Opt-in static API keys on `/rpc/{chain}`, read at startup (#37). No JWT, SIWE, or IP allowlist. | Token, JWT, SIWE, and IP allowlist. | A static key has no expiry, and rotating it takes a restart. Auth is off by default, so without keys anyone who can reach the proxy can spend the upstream API keys. | M | none |

## High

| # | Gap | rpc-plus-plus today | eRPC | Why it matters | Effort | Issue |
|---|---|---|---|---|---|---|
| 6 | Finality-aware cache | None. Dedup shares a call only while it is in flight. | Caches by finality, with a choice of storage drivers. | Repeated reads of finalized data cost an upstream call each time. Spec §3.3. | L | #46 |
| 7 | Rate limits and budgets | None | Limits per auth strategy, project, network, and upstream, with auto-tuning on `429`. | Hedges and retries use up provider quota. | M | #45 |
| 8 | Method-aware routing | Error `-32601` is not retryable, so it goes straight to the caller. | Tries other upstreams, and can skip an upstream for that method for 10 minutes. | One node without `debug_` or `trace_` methods fails a call that another node can serve. | S for failover, M for routing | #108, #23 (part) |
| 9 | Request deadline and per-method limits | One timeout per attempt, the same for all methods. | Nested timeouts, per method, that can adapt to observed latency. | With the default settings, a request without hedging can take about 9 seconds: three 3-second attempts. | S for a deadline, M for per-method limits | #110, #23 (part) |
| 10 | Working readiness probe | `/healthz` exists, but no decider overrides `Decider::ready()`, so it always returns `200`. | Eight probe strategies, and `503` while draining. | A load balancer keeps sending traffic to a proxy whose upstreams are all down. | S, after #1 | #82 |

## Medium

| # | Gap | rpc-plus-plus today | eRPC | Why it matters | Effort | Issue |
|---|---|---|---|---|---|---|
| 11 | `eth_getLogs` splitting | None | Splits by block range, and bisects when an upstream rejects the range. | Indexers hit provider range caps. | M | #50 |
| 12 | WebSocket and `eth_subscribe` | HTTP only | Available, off by default. Clients share upstream subscriptions. | Live dapps and bots need it. Spec §5 puts it out of MVP scope. | L | none |
| 13 | Hedged `eth_sendRawTransaction` | A write goes to one upstream with no retry, with hedging on or off. | Can hedge it. | One failing upstream loses the send. | S | #42 |
| 14 | Error normalization | Passed through | The same codes across providers. | Callers must handle the error format of each provider. | M | #47 |
| 15 | Integrity checks and consensus | None | Opt-in structural checks, and agreement across upstreams. | Protects against a node that returns wrong data. Bridges and oracles need it. Consensus multiplies upstream cost. | L | none |

## Low

| # | Gap | rpc-plus-plus today | eRPC | Why it matters | Effort | Issue |
|---|---|---|---|---|---|---|
| 16 | OpenTelemetry tracing | Logs that share a `request_id` | Available | The logs already make one request debuggable. | M | #48 |
| 17 | `validate` and `dump` commands | Startup validates the config. | Available | CI can check a config before a deploy. | S | #49 |
| 18 | Per-request directives | None | HTTP headers and query parameters change routing, caching, or validation for one request. | Useful to advanced callers. | M | none |
| 19 | State shared between replicas | Each process keeps its own | Shared through Redis | Matters only with many replicas. | M | none |
| 20 | Provider auto-config | URLs by hand | One key covers every chain of a provider. | Saves setup time. Spec §5 puts auto-discovery out of scope. | L | none |
| 21 | Admin API, cordoning, shadow upstreams, projects | None | Available | Operator and multi-tenant features. Spec §5 puts a control plane out of scope. | L | none |
| 22 | TLS listener, Solana | None | Available | A reverse proxy can handle TLS. The spec covers Ethereum only. | M for TLS, L for Solana | none |

## Suggested order of work

Start with 1, 3, 2, 4, then 6. Gap 3 is small, and gap 2 comes before gap 6 because the cache needs the finalized block.
