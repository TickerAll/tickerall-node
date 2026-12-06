# TickerAll Node API

The node serves one API over two transports: HTTP/JSON (default port 8080) and gRPC (default
port 8081). Both run the same handlers, so a value read over gRPC is the value the HTTP route
returns for the same session at the same moment. The gRPC contract is
[`proto/tickerall/node/v1/node.proto`](../proto/tickerall/node/v1/node.proto); HTTP JSON uses
the same field names.

- [Node grants](#node-grants)
- [Sessions](#sessions)
- [HTTP API](#http-api)
- [gRPC API](#grpc-api)
- [Streams and grant renewal](#streams-and-grant-renewal)
- [Errors](#errors)
- [Limits](#limits)

## Node grants

Every call except `GET /healthz` and gRPC `HealthService.Check` must carry a node grant:

```
Authorization: Bearer <grant>        (or)        X-Node-Grant: <grant>
```

On gRPC, send the same as metadata (`authorization` or `x-node-grant`).

### Getting a grant

```
POST https://api.tickerall.com/v1/node/grant
Authorization: Bearer <your TickerAll API key>
Content-Type: application/json
```

On staging (early access), use `https://api.staging.tickerall.com/v1/node/grant`. Your API key is
the same on both environments (it is a production credential either way). A grant only works on
a node of the same environment
([Production or staging](../README.md#production-or-staging)).

Body (every field optional):

| Field | Type | Meaning |
|---|---|---|
| `accountRefs` | string[] | Accounts the grant may use, each `"<server name lower-cased>/<login>"`, e.g. `"metaquotes-demo/12345678"`. Default `["*"]`: every account. Up to 500 entries. |
| `readOnly` | boolean | `true`: the grant cannot place, change or close orders. |
| `maxLots` | number | Largest volume (lots) a single order may have. |
| `ttlSeconds` | integer | Lifetime, clamped to 60..300. Default 300. |

Response `200`:

```json
{ "token": "eyJ...", "exp": 1767225600 }
```

`exp` is the expiry as a Unix timestamp (seconds). Request a new grant before it passes, e.g. at
half the lifetime, and use it for all calls in between. The node accepts a grant up to 30 s past
`exp` to absorb clock differences.

| Status | `error` | Meaning |
|---|---|---|
| 400 | `VALIDATION_ERROR` | The body is not valid. |
| 401 | `UNAUTHORIZED` | Missing or invalid API key. |
| 403 | `NOT_LICENSED` | This account holds no active licence, or its node has never started. |
| 503 | `FAT_SDK_DISABLED` | The self-hosted node is not available right now. |
| 502 | | Temporary failure on TickerAll's side; retry with backoff. |

Grants can be requested only by the account that holds the licence, with any of its API keys.
Keep the API key on your server; only the grant needs to reach the node.

### Scope checks on the node

The node checks the grant on every call:

- The session's account must be listed in `accountRefs` (or the grant has `"*"`). The key is
  built from the `server` and `account` you gave when opening the session.
- A `readOnly` grant gets `403` / `PERMISSION_DENIED` on every trade call.
- An order above `maxLots` is refused with `403` / `PERMISSION_DENIED`.
- A grant from another TickerAll account is refused.

## Sessions

A session is one connected broker account held by the node. Open it once, use its
`session_id` for every call, and close it when done. Sessions live in the node's memory: a node
restart closes them, and your app opens them again.

Opening a session (HTTP `POST /v1/sessions`, gRPC `SessionService.CreateSession`):

| Field | Meaning |
|---|---|
| `account` | Broker login (number). |
| `password` | Broker password. Held in the node's memory only, never written to disk or logs. |
| `server` | Broker server name exactly as your MT5 app shows it, e.g. `MetaQuotes-Demo`. Required: it is matched (lower-cased) against the grant's `accountRefs`, so an empty `server` is refused with `403` even when `host` is set. |
| `host` | Optional. Pins one trade server address. Leave it out and the node looks up the addresses for `server` (the same directory the MT5 app uses, cached for 6 hours) and tries them in order. |
| `port` | Optional, with `host` only. Trade server port, default 443. |

Errors specific to opening a session (over HTTP the body is the usual session body with
`session_id: null` and the reason in `detail`):

| HTTP | gRPC | `code` | Meaning |
|---|---|---|---|
| `422` | `NOT_FOUND` | `BROKER_NOT_FOUND` | No server with that name. The message suggests close names when there are any. Check the spelling against your MT5 app. |
| `503` | `UNAVAILABLE` | `DISCOVERY_UNAVAILABLE` | The server directory could not be reached, so the name was neither found nor rejected. Retry later, or pass `host`. |
| `502` | `UNAVAILABLE` | `BROKER_UNREACHABLE` | No trade server address answered, or the broker did not accept the login. `detail` says which address and why. |
| `403` | `PERMISSION_DENIED` | `FORBIDDEN` | `server` is empty or not in the grant's `accountRefs` (checked first, so an empty `server` is a `403`, not a `400`). |

If an address does not answer, the node tries the next one. It never retries a login the
broker refused, so a wrong password costs one failed login, not one per address.

Give the call a deadline of at least 30 s, and do not retry it automatically: a failure is
often a wrong password, and brokers count repeated failed logins.

## HTTP API

All routes except `/healthz` need a grant. Request and response bodies are JSON. `{id}` is the
`session_id`.

| Method and path | Body / query | Returns |
|---|---|---|
| `GET /healthz` | | `{status, node_version, sessions, ...}`; `200` with `status: "ok"` when ready. |
| `POST /v1/sessions` | `{account, password, server, host?, port?}` | `{session_id, warm, account, detail}`. On failure the same body with `session_id: null`. |
| `GET /v1/sessions` | | The sessions this grant may see (array of session info). |
| `GET /v1/sessions/{id}` | | Session info, including `account_info` (balance, equity, margin, leverage, `account_type`). |
| `DELETE /v1/sessions/{id}` | | `{closed, session_id}` |
| `GET /v1/sessions/{id}/positions` | | Open positions. |
| `GET /v1/sessions/{id}/history/positions` | | Closed positions. |
| `GET /v1/sessions/{id}/history/deals` | | Deals. |
| `POST /v1/sessions/{id}/subscribe` | `{symbol}` | `{ok, symbol, detail}`; an unknown symbol is `ok: false`. |
| `GET /v1/sessions/{id}/ticks` | | Latest `{symbol, bid, ask}` of every subscribed symbol. |
| `GET /v1/sessions/{id}/symbols` | `?q=` (optional, case-insensitive substring) | Symbol names. |
| `GET /v1/sessions/{id}/candles` | `?symbol=&timeframe=M5&hours=24` or `&from=&to=` (Unix seconds) | `[{timestamp, open, high, low, close, volume}]`, oldest first. `hours` is clamped to 0.1..720. |
| `POST /v1/sessions/{id}/trades/open` | `{symbol, buy, volume, sl?, tp?, comment?}` | Trade result. |
| `POST /v1/sessions/{id}/trades/close` | `{ticket, volume?}` (no volume = whole position) | Trade result. |

Trade result: `{ok, accepted, position_ticket, order_ticket, retcode, reject_reason, detail}`.
`ok` means the command ran; `accepted` means the broker executed it; `retcode` is the MT5 trade
server return code (e.g. 10009 done, 10018 market closed).

Field meanings are documented on the matching messages in the `.proto` (`SessionInfo`,
`AccountInfo`, `Position`, `HistoryPosition`, `HistoryDeal`, `Candle`, `TradeResult`). Times
ending in `_ms` are epoch milliseconds in broker time.

**Null and zero.** A field that is `null` (HTTP) or absent (gRPC `optional`) has not been
received yet. A `0` is a real zero: an unfunded account has balance `0`.

Pending orders (`ListOrders`, `PlacePendingOrder`, `ModifyOrder`, `CancelOrder`), position
SL/TP changes (`ModifyPosition`) and the live streams are on gRPC only.

**Trading** is currently executed only on accounts the broker reports as demo accounts
(`account_type` `"Demo"`). On any other account a trade call returns `ok: false` with the
reason in `detail`.

## gRPC API

| Service | RPCs | Notes |
|---|---|---|
| `HealthService` | `Check` | No grant needed. |
| `SessionService` | `CreateSession`, `ListSessions`, `GetSession`, `CloseSession`, `RenewStreamGrant` | |
| `AccountService` | `GetAccount`, `ListPositions`, `ListOrders`, `StreamEvents` (server stream) | |
| `QuoteService` | `Subscribe`, `GetTicks`, `StreamTicks` (server stream), `ListSymbols` | |
| `HistoryService` | `ListHistoryPositions`, `ListHistoryDeals` | |
| `CandleService` | `GetCandles` | |
| `TradeService` | `OpenMarket`, `ClosePosition`, `ModifyPosition`, `PlacePendingOrder`, `ModifyOrder`, `CancelOrder` | Refused for a `readOnly` grant. |

Plaintext gRPC (h2c) is served on loopback only; anywhere else the node serves TLS, and can
require client certificates (`NODE_GRPC_TLS_CLIENT_CA`).

## Streams and grant renewal

`StreamTicks` sends the current quote of each requested symbol, then one `Tick` each time a
symbol's bid or ask changes. `StreamEvents` sends the current state (every open position as
`OPENED`, the account, the pending order book), then one event per change. Both push as changes
arrive, not on a timer, and end with `FAILED_PRECONDITION` / `SESSION_GONE` when the session
ends.

A stream is opened under one grant but may run for hours. To keep it alive:

1. Read the stream id from the response header `x-tickerall-stream-id` (gRPC initial metadata).
2. Keep requesting fresh grants as you do for unary calls.
3. Hand each fresh grant to the stream: call `SessionService.RenewStreamGrant { stream_id }`
   with the **new** grant in that call's metadata. The reply's `valid_until_unix` is the expiry
   the stream now runs on.

Rules:

- Renew well before `exp` (half the grant's lifetime works) and retry on failure. With no valid
  renewal by the current grant's `exp` + 30 s, the stream ends with `UNAUTHENTICATED`.
- The renewing grant must belong to the same TickerAll account as the one that opened the
  stream; any other stream id is `NOT_FOUND`.
- A renewal whose grant no longer covers the stream's account ends the stream with
  `PERMISSION_DENIED`, unless that grant is older than the newest one the stream has seen; then
  only the renewal call fails and the stream runs on.
- An invalid grant on the renewal (`UNAUTHENTICATED`) leaves the stream on its current lease.
- Send renewals on a separate connection (channel). One connection carries at most 256
  concurrent streams, unary calls included; calls past that wait until a stream ends, so a
  connection full of streams cannot carry the renewal that keeps them alive. Spread many
  accounts over several connections, around 100 per connection (one `StreamTicks` and one
  `StreamEvents` each).

## Errors

**HTTP.** A refused call returns its status code; the grant check returns a short text body
(e.g. `missing node-grant ...`, `node-grant rejected: ...`). `POST /v1/sessions` always returns
its JSON body, with the reason in `detail`, and the candles route returns a JSON error body
with the code.

| Status | Code | Meaning |
|---|---|---|
| 400 | `VALIDATION_ERROR` | Bad request. |
| 401 | `UNAUTHORIZED` | Missing, malformed or expired grant. |
| 403 | `FORBIDDEN` | The grant does not allow this account or action. |
| 404 | `NOT_FOUND`, `SYMBOL_NOT_FOUND` | Unknown session or symbol. |
| 409 | `HISTORY_BUDGET_EXHAUSTED` | Candles: this session has used up its deep-history allowance. Close and reopen the session to reset it. |
| 410 | `SESSION_GONE` | The session ended (e.g. the broker closed it). Open a new one. |
| 422 | `BROKER_NOT_FOUND` | Opening a session: no broker server with that name. |
| 502 | `BROKER_UNREACHABLE` | The broker refused or could not be reached. |
| 502 | `DATA_UNAVAILABLE` | The node could not read the requested data from the broker connection; retry, or reopen the session. (Earlier images called it `ENGINE_ERROR`.) |
| 503 | `DISCOVERY_UNAVAILABLE` | Opening a session: the server directory could not be reached. Retry later, or pass `host`. |
| 503 | `HISTORY_UNAVAILABLE` | Candles: the symbol list is still loading; retry in a few seconds (`Retry-After`). |
| 504 | `TIMEOUT` | The broker did not answer in time. |
| 500 | `INTERNAL` | Unexpected failure. |

**gRPC.** A failed call returns a status whose details (`grpc-status-details-bin`) carry a
`google.rpc.ErrorInfo`: `reason` is the code above, `domain` is `tickerall.com`, and
`metadata.httpStatus` is the HTTP status of the same failure. The code is also sent in the
`x-tickerall-error-code` header. Statuses from the transport itself carry no `ErrorInfo`:
`RESOURCE_EXHAUSTED` (too many `Health` calls in flight), `OUT_OF_RANGE` (request too large),
`UNIMPLEMENTED` (unknown method).

A trade the broker or the node refused is **not** an error on either transport: the call
succeeds and the result says `ok: false` or `accepted: false`.

## Limits

- At most 512 connections per listener at once, and at most 32 from one public source address
  (an IPv4 address or an IPv6 /64). Private and loopback sources are exempt.
- A new connection must complete its TLS handshake within 10 s and carry an authorized call
  within 30 s, or it is closed.
- HTTPS is HTTP/1.1; an idle keep-alive connection closes after 30 s. Keep your client's idle
  pool timeout under 30 s, or retry a request that races the close.
- `HealthService.Check`: at most 4 calls in flight per connection.
