# Configuration reference

The proxy reads its settings from `./settings.yaml` at startup. To read them from another file, set `RPC_CONFIG_PATH`. `settings.yaml` is gitignored because a URL with a key in it is a secret.

## Full example with defaults

Only `application.port` and `chains` are required. Each chain needs `chain_id` and `upstreams`. The keys under `application` and the top-level `decider` show their defaults. The `unichain-sepolia` chain shows the optional per-chain overrides.

```yaml
application:
  port: 8080                  # required
  host: 127.0.0.1
  proxy:                      # default for every chain
    max_attempt: 3
    retry_after_in_millis: 0
    rpc_timeout_in_millis: 3000
    max_response_bytes: 10485760
    hedge:
      enabled: false
      after_in_millis: 250
    dedup:
      enabled: false
  auth:
    api_keys: []              # empty turns auth off
  cors:
    allowed_origins: []

decider: ROUND_ROBIN          # default for every chain

chains:                       # required, at least one
  ethereum:                   # served at /rpc/ethereum and /rpc/1
    chain_id: 1               # required
    upstreams:                # required, at least one
      - label: alchemy
        url: https://eth-mainnet.g.alchemy.com/v2/${ALCHEMY_KEY}
        hedge_after_in_millis: 400  # optional, overrides hedge.after_in_millis
      - label: drpc
        url: https://lb.drpc.org/ogrpc?network=ethereum&dkey=${DRPC_KEY}
  unichain-sepolia:
    chain_id: 1301
    decider: LEAST_LATENCY    # optional, replaces the top-level decider
    proxy:                    # optional, overrides application.proxy field by field
      max_attempt: 2
      hedge:
        enabled: true
    upstreams:
      - label: unichain
        url: https://sepolia.unichain.org
```

## `application`

`port` is the port the proxy listens on.

`host` is the address the proxy binds to. The default is loopback. Inside a container, `host` must be `0.0.0.0`. Auth is off by default. Without it, a proxy that other hosts can reach is an open relay that spends your upstream API keys. To require a key from callers, set [`application.auth`](#applicationauth).

## `application.proxy`

`application.proxy` is the default for every chain. `chains.<name>.proxy` overrides it field by field. The HTTP client that all chains share takes its connect timeout from `application.proxy.rpc_timeout_in_millis`.

`max_attempt` is the largest number of upstream calls that one request can make.

`retry_after_in_millis` is the wait before the proxy retries a read on the next upstream, in milliseconds. The default is `0`, which retries at once. The next upstream is a different provider, so a wait rarely helps it answer.

`rpc_timeout_in_millis` is how long the proxy waits for one upstream call, in milliseconds. The value must be at least 1. The `LEAST_LATENCY` decider also scores a failed call as this long.

`max_response_bytes` is the largest upstream response the proxy reads. The default is 10 MiB. A larger response fails the call as `read_failed`, and the proxy tries the next upstream if the call is a read. The value must be at least 1.

### `hedge`

When `enabled` is `true`, the proxy sends a read to the next upstream in the ranking after the current upstream has gone `after_in_millis` without an answer. The proxy returns the first answer. The proxy never hedges writes. With hedging on or off, a write goes to the first upstream in the ranking only, and the proxy does not retry it on another upstream. The proxy treats a method that it does not recognize as a write.

`after_in_millis` must be at least 1. `chains.<name>.upstreams[].hedge_after_in_millis` overrides it for one upstream and must also be at least 1. Design: [v0.3-HEDGING.md](design/v0.3-HEDGING.md).

### `dedup`

When `enabled` is `true`, concurrent requests with the same `method` and `params` share one upstream call. Each caller gets a response with its own `id`. The proxy coalesces only idempotent reads. Writes, notifications, and unknown methods always make their own call.

Dedup is not a cache. A request that arrives after the shared call has finished makes a new call. Hedging and dedup work together. Each coalesced request logs a `request_coalesced` line with the `leader_request_id` of the request whose upstream attempts it shared. Design: [v0.4-DEDUP.md](design/v0.4-DEDUP.md).

## `application.auth`

`api_keys` lists the keys that callers can use on `/rpc/{chain}`. An empty list, the default, turns auth off, and the proxy accepts any caller.

```yaml
application:
  auth:
    api_keys:
      - ${PROXY_API_KEY}
```

Each entry must be exactly one `${VAR}` reference, so keys stay out of the file. The proxy reads the values at startup, from the environment or from [the `.env` file](#environment-variables). These settings stop startup:

- A literal key, or an entry with any text around the `${VAR}` reference.
- An unset or empty variable.
- A value that contains whitespace or anything other than visible ASCII characters.
- An unknown field under `auth`.

An error about an entry names it by its index in the list and never prints the value.

A caller sends its key in one of two headers:

- `Authorization: Bearer <key>`
- `X-Api-Key: <key>`

If a request has a Bearer token, the proxy checks that token and ignores `X-Api-Key`.

A call with a missing or unknown key gets HTTP `401` with a `WWW-Authenticate: Bearer` header and this JSON-RPC error:

```json
{"error":{"code":-32600,"message":"unauthorized"},"id":null,"jsonrpc":"2.0"}
```

The proxy checks the key before it looks up the chain, and a rejected call never reaches an upstream. Each rejected call logs an `auth_rejected` line whose `reason` is `missing_key` or `unknown_key`. The line never contains the key. The `startup_ready` line has a boolean `auth` field that shows whether auth is on.

`/healthz`, `/healthz/{chain}`, `/livez`, and `/metrics` never require a key.

A change to the keys takes effect only after a restart. To rotate a key without rejecting callers, list the old key and the new key together and restart the proxy. After every caller uses the new key, remove the old one and restart again.

Every key can call every chain, and the proxy has no rate limit per key. The proxy does not terminate TLS. Unless something in front of it does, keys cross the network in clear text.

## `application.cors`

`allowed_origins` lists the origins whose pages can call `/rpc/{chain}` from a browser.

- An empty list sends no CORS headers.
- `["*"]` allows any origin. `*` must be the only entry.
- Write each origin exactly as a browser sends it in `Origin`: lowercase `scheme://host[:port]`, with no path, no trailing slash, and no default port. Any other spelling can never match, so it stops startup.

The proxy allows only `POST` with a `Content-Type` header. When auth is on, the proxy also allows the `Authorization` and `X-Api-Key` headers. A preflight request needs no key. Browsers can cache the preflight response for one hour. CORS controls only which pages can read the responses. CORS is not access control, because curl and backends ignore it. For access control, use [`application.auth`](#applicationauth).

## `chains`

`chains` maps a chain name to its settings. The proxy serves each chain at `POST /rpc/{chain}`, where `{chain}` is the chain name or its `chain_id`. `GET /healthz/{chain}` probes one chain. Each chain has its own upstreams, decider, hedge state, and dedup state. Identical reads on two chains never share an upstream call.

A call to an unknown chain gets HTTP `404` with this JSON-RPC error:

```json
{"error":{"code":-32600,"message":"unknown chain"},"id":null,"jsonrpc":"2.0"}
```

A chain name can contain only ASCII letters, digits, `-`, `_`, and `.`. The proxy rejects a name that is all digits, because the route reads it as a `chain_id`.

`chain_id` is the number that the chain's upstreams return for `eth_chainId`, such as `1` for Ethereum mainnet. It is required, and two chains can't share one.

`decider` is optional. It replaces the top-level `decider` for this chain.

`proxy` is optional. Each field that it sets replaces the same field of `application.proxy`, and each field that it leaves out keeps the `application.proxy` value. The fields are `max_attempt`, `retry_after_in_millis`, `rpc_timeout_in_millis`, `max_response_bytes`, `hedge.enabled`, `hedge.after_in_millis`, and `dedup.enabled`. For example, a chain that sets only `hedge.enabled: true` keeps the default `hedge.after_in_millis`.

The proxy rejects these `chains` settings at startup:

- A missing or empty `chains`.
- A chain name that is empty, contains any other character, or is all digits.
- A chain without `chain_id`.
- Two chains with the same `chain_id`.
- A chain whose `hedge.after_in_millis` is 0 after the merge.

### `chains.<name>.upstreams`

Each upstream has a `label` and a `url`. Logs and metrics name an upstream by its `label`. The proxy never logs the URL.

The proxy rejects these lists at startup:

- An empty list.
- An empty `label` or an empty `url`.
- Two upstreams with the same `label`. A duplicate label would merge two providers into one identity.
- Two upstreams with the same `url`. A duplicate URL would make failover call the same provider twice.

Each check applies inside one chain. Two chains can use the same `label` or the same `url`. An error inside a chain starts with the chain name, for example `chain ethereum: duplicate label drpc`.

### `eth_chainId` check at startup

At startup, the proxy sends `eth_chainId` to every upstream of every chain, concurrently.

- If an upstream returns a different chain ID, startup stops. The `startup_failed` line names the chain, the upstream label, the expected ID, and the actual ID.
- If an upstream can't be reached or returns something other than a hex chain ID, the proxy logs a `chain_id_unverified` warning with `chain`, `upstream`, and `error`, and startup continues.

### Environment variables

The proxy expands `${VAR}` in upstream URLs and in `application.auth.api_keys` from the environment at startup, so keys stay out of the file. In a URL, an unset or empty variable stops startup with a `startup_failed` line that names the variable and not the URL. The rules for `api_keys` entries are in [`application.auth`](#applicationauth). A bare `$VAR` is literal text. The braces are required.

At startup, the proxy also reads a `.env` file from the working directory, if there is one. A variable that is already set in the environment keeps its value. `.env` is gitignored.

## `decider`

`decider` picks the order in which the proxy tries the upstreams. It is the default for every chain, and `chains.<name>.decider` replaces it. An unknown value stops startup. At startup, the proxy logs one `decider_selected` line for each chain, with `chain` and `decider`.

| Value | Order |
|---|---|
| `ROUND_ROBIN` | Each upstream in turn. |
| `PREFER_LEAST_ERRORS` | Lowest error rate first, over a rolling window. The ranking rebuilds every 15 seconds and logs a `ranking_rebuilt` line. Design: [v0.2.1-DECIDER.md](design/v0.2.1-DECIDER.md). |
| `LEAST_LATENCY` | Lowest mean response time first, over a rolling window. A failed call counts as `rpc_timeout_in_millis`. A hedge call that the proxy cancels counts at the time it ran, and it does not lower the share of failed calls. The ranking rebuilds every 15 seconds. One request in 20 goes to a lower-ranked upstream first, so the proxy keeps a current time for every upstream. Design: [v0.5-LATENCY.md](design/v0.5-LATENCY.md). |

## Old key names

A top-level `upstreams` list, or its older alias `rpcs`, stops startup with `top-level upstreams are no longer read; move them under chains.<name>.upstreams`. The list now goes under `chains.<name>.upstreams`, next to the chain's `chain_id`. Clients call `/rpc/{chain}`. The bare `/rpc` route no longer exists. The steps are in [Upgrade a config with a top-level `upstreams` list](../README.md#upgrade-a-config-with-a-top-level-upstreams-list).

`rpc_url:` from before v0.2.1 still loads as an alias for `url:`.

`retry_after_in_secs` and `rpc_timeout_in_secs` are no longer read, in `application.proxy`, in `chains.<name>.proxy`, or at the top level. Each one stops startup with a message that names the `_in_millis` key to set instead. Multiply the old value by 1000.
