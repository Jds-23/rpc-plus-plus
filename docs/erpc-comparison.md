# rpc-plus-plus vs eRPC

Feature comparison against [eRPC](https://github.com/erpc/erpc). rpc-plus-plus as of v0.5 (least-latency) plus multichain;
eRPC from its README and [docs.erpc.cloud](https://docs.erpc.cloud/), read 2026-12-25.
For the gaps in order of importance, see [erpc-gap-priorities.md](erpc-gap-priorities.md).

| Feature | rpc-plus-plus | eRPC |
|---|---|---|
| Language | Rust (tokio, axum) | Go |
| Chains | Many EVM chains per process, one upstream set each; `/rpc/{name\|chain_id}` | 2,000+ EVM chains plus Solana; `/<project>/<arch>/<chainId>` |
| Multi-tenant (projects) | ✗ | ✓ each project has its own networks, upstreams, auth and budgets |
| Provider auto-config | ✗ URLs by hand, `${VAR}` expansion | ✓ 23 vendor integrations, 4,000+ public endpoints |
| Upstream selection | `ROUND_ROBIN`, `PREFER_LEAST_ERRORS` (rolling error rate), `LEAST_LATENCY` (rolling mean response time); the last two re-rank every 15s | Scored on latency, errors and block lag every 15s; selection policies, lanes, admin cordon |
| Method routing | ✗ `-32601` moves the call to the next upstream, but nothing remembers which upstream lacks the method | ✓ routes each method to upstreams that support it |
| Block-head tracking | ✗ | ✓ polls latest and finalized per upstream; benches stalled heads; serves a block that a quorum has |
| Retry / failover | ✓ serial; reads after any retryable failure, all methods after `-32601`; `max_attempt`, `retry_after_in_millis` | ✓ rotates upstream |
| Missing-data retry | Partial: a `null` receipt, transaction, or block is checked on another upstream at once; `max_null_retries`; not paced to block time | ✓ paced to block time |
| Timeout | ✓ per call, `rpc_timeout_in_millis`; per request, `request_deadline_in_millis`, off by default; no per-method limits | ✓ three nested layers |
| Hedging | ✓ opt-in; global threshold, per-upstream override; never hedges writes | ✓ can hedge `eth_sendRawTransaction` on EVM |
| Circuit breaker | ✗ | ✓ |
| In-flight dedup | ✓ opt-in; reads only; each caller gets its own `id` | ✓ |
| Caching | ✗ Redis cache planned (spec §3.3) | ✓ re-org and finality aware; memory, Redis, Postgres, DynamoDB, gRPC |
| Consensus / integrity | ✗ | ✓ cross-upstream agreement, drops stale or malformed responses, penalizes disagreeing nodes |
| JSON-RPC batches | ✗ rejected with HTTP 400 | ✓ split and run in parallel, re-batched for upstreams that support it |
| `eth_getLogs` splitting | ✗ | ✓ |
| WebSocket / `eth_subscribe` | ✗ | ✓ off by default |
| Per-request directives | ✗ | ✓ HTTP headers or query parameters |
| Rate limits / budgets | ✗ | ✓ four layers, compute-unit budgets, auto-tuning |
| Auth | ✗ deprioritized (spec §3.5) | ✓ token, JWT, SIWE, basic auth, IP allowlist |
| CORS | ✓ `/rpc/{chain}` only, allow-listed origins or `*` | ✓ |
| Error normalization | ✗ passed through | ✓ same codes across providers |
| Health endpoint | Partial: `GET /healthz`, `GET /healthz/{chain}`, `GET /livez`; no decider reports not-ready yet, so a known chain always gets `200` | ✓ 8 probe strategies; ready, draining or broken |
| Metrics | ✓ Prometheus `/metrics`: attempts by outcome, attempt duration, hedges, hedge wins; Grafana dashboard | ✓ ~141 metrics, Grafana dashboard (80+ panels), alert rules |
| Tracing / logs | ✓ structured logs; one `request_id` across every attempt | ✓ plus OpenTelemetry |
| Graceful shutdown | ✓ SIGINT / SIGTERM | ✓ draining state |
| Admin API | ✗ | ✓ JSON-RPC admin API |
| Shadow upstreams / static responses | ✗ | ✓ |
| Config | YAML, validated at startup; `RPC_CONFIG_PATH` | YAML, TS or JS; `erpc validate`, `erpc dump` |
| Deploy | Dockerfile, docker-compose with Prometheus and Grafana | Docker image, npx, Railway, Kubernetes manifests |
