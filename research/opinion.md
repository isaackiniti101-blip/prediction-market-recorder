# Opinion collector requirements

Research date: 2026-07-20 UTC. This document uses only Opinion's official
documentation and official SDK documentation. It distinguishes documented
protocol facts from implementation policy and unresolved blockers.

## Decision summary

Opinion can provide event-level order-book observations through its public-data
WebSocket, but it does **not currently document enough information to guarantee
lossless book reconstruction**. The depth frames have no exchange timestamp,
sequence number, snapshot identifier, or checksum. The documentation also does
not say whether `size` is an absolute level size or a delta, or how a deleted
level is encoded.

The first implementation should therefore:

1. record every WebSocket frame verbatim with high-resolution local receipt
   timestamps;
2. take REST snapshots for bootstrap, reconnect recovery, and integrity probes;
3. retain explicit connection/gap epochs;
4. expose a reconstructed book only with `integrity = "unverified"` until the
   missing delta semantics are confirmed by Opinion or verified by a controlled
   test; and
5. never describe this feed as exchange-time millisecond data. It is
   local-receipt-time event data, with local time resolution finer than one
   millisecond but unknown transport latency.

An API key is mandatory for REST and WebSocket access. Opinion asks developers
to apply using its linked form. The docs do not publish a price for access or
for higher limits, so neither free nor paid enhanced access should be assumed.

## Official interfaces

### Authentication and endpoints

| Purpose | Interface | Authentication |
| --- | --- | --- |
| Market discovery and book snapshots | `https://openapi.opinion.trade/openapi` | HTTP header `apikey: <API_KEY>` |
| Real-time public market data | `wss://ws.opinion.trade?apikey=<API_KEY>` | `apikey` query parameter during the handshake |
| Trading | Opinion CLOB SDK | Out of scope for this read-only recorder |

The generated OpenAPI pages name `https://openapi.opinion.trade/openapi` as the
production server. The older overview examples still use
`https://proxy.opinion.trade:8443/openapi`; both hosts returned `401` without a
key on 2026-07-20, but the collector should default to the server in the current
generated specification and make the host configurable.

The same API key is documented as valid for OpenAPI, WebSocket, and the CLOB
SDK. Store it in a secret provider and redact it from URLs, exception messages,
proxy logs, and telemetry because WebSocket authentication puts it in the query
string.

Official sources:

- [OpenAPI overview](https://docs.opinion.trade/developer-guide/opinion-open-api/overview.md)
- [OpenAPI authentication](https://docs.opinion.trade/developer-guide/opinion-open-api/authentication.md)
- [WebSocket overview and API-key application](https://docs.opinion.trade/developer-guide/opinion-websocket/overview.md)
- [WebSocket quickstart](https://docs.opinion.trade/developer-guide/opinion-websocket/quickstart.md)

### REST rate limit

The documented HTTP limit is **15 requests per second per API key**. The
OpenAPI overview says an exceeded limit returns HTTP `429`. Maximum page size
is 20. No burst window, rate-limit response headers, or retry policy is
documented. Higher-rate inquiries are directed to `nik@opinionlabs.xyz`.

Implementation policy:

- Put every Opinion REST request through one process-independent token bucket
  keyed by API key, including discovery and recovery calls.
- Default to 12 requests/second with no burst to leave capacity for urgent
  recovery; make this configurable up to, but not above, the approved limit.
- Honor `Retry-After` if present. Otherwise use capped exponential backoff with
  jitter on `429` and `5xx`.
- Prioritize reconnect snapshots over discovery polling and periodic integrity
  snapshots.
- Do not rotate keys, accounts, or IP addresses to evade the limit.

Official source: [OpenAPI rate limiting](https://docs.opinion.trade/developer-guide/opinion-open-api/rate-limiting.md).

WebSocket connection count, subscriptions per connection, subscription-message
rate, and inbound-message rate limits are **not published**. The HTTP 15 rps
limit must not be projected onto WebSocket traffic. Obtain written limits from
Opinion before scaling beyond a small measured canary.

## Market discovery

Use:

```http
GET /market?status=activated&marketType=2&page=1&limit=20
apikey: <API_KEY>
```

Important parameters:

- `status`: `activated` or `resolved`;
- `marketType`: `0` binary, `1` categorical, `2` all; the documented default is
  `0`, so the collector must explicitly send `2`;
- `page`: starts at 1;
- `limit`: maximum 20;
- optional `sortBy`, `chainId`, and stable `labelId` filters.

Paginate until the number of collected root records reaches the response
`result.total`. Since listings can change during pagination, deduplicate by
`marketId`, record the discovery time, and repeat the full activated-market scan
periodically. Do not use page position as identity.

Each market record supplies, among other fields:

- `marketId`, `marketType`, status and title;
- `yesTokenId`, `noTokenId`, `conditionId`, `questionId`;
- `quoteToken`, `chainId`;
- `createdAt`, `cutoffAt`, `resolvedAt`; and
- `childMarkets` for a categorical root.

Available detail endpoints are:

```http
GET /market/{marketId}
GET /market/categorical/{marketId}
GET /market/slug/{slug}
```

There is no documented all-market WebSocket wildcard and no documented market
creation/status channel in the detailed market-channel page. Market discovery
therefore remains REST polling. The WebSocket overview's broad mention of
"market events" is not an implementable contract without a channel name and
schema.

Official source: [OpenAPI market endpoints and schemas](https://docs.opinion.trade/developer-guide/opinion-open-api/market.md).

## Current-book snapshot and recovery

Fetch a token-specific full book with:

```http
GET /token/orderbook?token_id=<TOKEN_ID>
apikey: <API_KEY>
```

The documented response contains:

```json
{
  "code": 0,
  "msg": "success",
  "result": {
    "market": "<condition-id>",
    "tokenId": "<token-id>",
    "timestamp": 1733312400000,
    "bids": [{"price": "0.64", "size": "5000.00"}],
    "asks": [{"price": "0.66", "size": "3000.00"}]
  }
}
```

`timestamp` is documented as milliseconds. Bids are sorted descending and asks
ascending. Prices and sizes are decimal strings and must remain decimal/string
values; do not pass them through binary floating point.

Snapshot both `yesTokenId` and `noTokenId`. Do not infer one token's depth by
complementing the other. Persist the raw response plus local request-start,
first-byte/response-complete, wall-clock, and monotonic timestamps.

Official source: [OpenAPI token endpoints](https://docs.opinion.trade/developer-guide/opinion-open-api/token.md).

## WebSocket protocol

### Connection and keepalive

Connect to:

```text
wss://ws.opinion.trade?apikey=<API_KEY>
```

Send a documented application heartbeat approximately every 30 seconds:

```json
{"action":"HEARTBEAT"}
```

The TypeScript SDK also documents a default `heartbeatInterval` of 30 seconds
and a default URL of `wss://ws.opinion.trade`. The docs do not state the server
timeout, whether a heartbeat acknowledgement is returned, or whether WebSocket
ping/pong substitutes for the application heartbeat. Send the application
heartbeat exactly as documented and record any responses.

Official sources:

- [WebSocket quickstart](https://docs.opinion.trade/developer-guide/opinion-websocket/quickstart.md)
- [TypeScript SDK methods: `createWebSocketClient`](https://docs.opinion.trade/developer-guide/opinion-clob-typescript-sdk/api-references/methods.md)

### Depth subscription

For every active binary market, including every child of a categorical root,
send one subscription:

```json
{"action":"SUBSCRIBE","channel":"market.depth.diff","marketId":1274}
```

Unsubscribe with the same fields and `"action":"UNSUBSCRIBE"`.

`market.depth.diff` applies to one binary market only. For categorical markets,
the documentation explicitly requires subscribing to every child `marketId`;
`rootMarketId` aggregation is documented only for last-price and last-trade
channels. A market subscription emits outcome-specific changes identified by
`tokenId` and `outcomeSide`, so route state by token rather than by market alone.

No acknowledgement schema is documented. Record all inbound frames and do not
consider a subscription live merely because the client successfully sent the
request. Operational readiness requires observing a documented data frame or a
separately confirmed acknowledgement contract.

### Documented depth event

The documented event is sent when an order-book change occurs due to a new,
cancelled, or matched order:

```json
{
  "marketId": 2764,
  "tokenId": "19120407572139442221452465677574895365338028945317996490376653704877573103648",
  "outcomeSide": 1,
  "side": "bids",
  "price": "0.2",
  "size": "50",
  "msgType": "market.depth.diff"
}
```

Documented fields:

| Field | Type | Meaning |
| --- | --- | --- |
| `marketId` | number | Binary/child market ID |
| `rootMarketId` | number | Present when the binary market belongs to a categorical root |
| `tokenId` | string | Conditional outcome token that changed |
| `outcomeSide` | number | `1` yes, `2` no |
| `side` | string | `bids` or `asks` |
| `price` | string | Price level |
| `size` | string | Shares of conditional tokens |
| `msgType` | string | `market.depth.diff` in the sample |

There is **no documented exchange timestamp, sequence, previous-sequence,
snapshot ID, checksum, event ID, or operation type**. `rootMarketId` appears in
the schema but not the sample. Preserve unknown fields for forward compatibility.

Official source: [WebSocket market channels](https://docs.opinion.trade/developer-guide/opinion-websocket/market-channels.md).

### Optional trade observations

If capacity permits, also record `market.last.trade` for independent trade
evidence. It supports `marketId` for binary markets and `rootMarketId` for a
categorical root. Its documented payload includes `marketId`, optional
`rootMarketId`, `tokenId`, `side` (`Buy`, `Sell`, `Split`, `Merge`),
`outcomeSide`, `price`, `shares`, `amount`, and `msgType`, but no timestamp or
sequence. Opinion warns that a matched trade is not guaranteed to execute
successfully on-chain and final amount/share may differ after fees. Do not use
this channel as final-settlement evidence.

## Timestamping and raw event record

Timestamp a frame at the earliest callback boundary, before JSON decoding or
queueing. Each durable raw record should contain at least:

```text
venue                    = "opinion"
connection_id            = random UUID
connection_epoch         = incremented on every reconnect/resubscribe cycle
local_event_seq          = process-local strictly increasing integer
recv_unix_ns             = disciplined wall-clock receipt time
recv_monotonic_ns        = monotonic receipt time
remote_ip_or_pop         = non-secret connection metadata if available
channel                  = parsed msgType/channel, nullable
market_id/root_market_id = parsed identifiers, nullable
token_id                 = parsed identifier, nullable
raw_payload              = exact received text/bytes
parse_status/error       = decoding outcome
collector_version        = immutable build identifier
integrity                = "raw_observation"
```

Run the host with monitored clock synchronization and record clock offset and
uncertainty as separate telemetry. `recv_unix_ns` provides resolution, not a
guarantee that the event occurred at the exchange at that instant.

Never discard a frame because it is unknown, malformed, a heartbeat response,
or an apparent duplicate. A decoded normalized row is a derivative of the raw
record and must point back to it.

## Reconstruction and gap policy

### What can be guaranteed

The raw arrival log can be exact for what this collector received. A locally
maintained book cannot currently be proven complete or correctly reconstructed
from the public documented contract because:

1. no sequence/checksum reveals silent message loss;
2. no exchange timestamp or snapshot cursor orders buffered diffs relative to a
   REST snapshot;
3. the docs do not define `size` as absolute versus incremental; and
4. deletion encoding is undocumented.

### Required collector behavior

- Treat socket close, socket error, heartbeat failure, parser failure, writer
  queue overflow, or process restart as a gap boundary.
- Close the current `connection_epoch`, write a durable gap record, reconnect,
  re-subscribe, and fetch fresh snapshots for both tokens of every affected
  market.
- Do not splice pre-gap and post-gap reconstructed states as if continuous.
- A periodic REST snapshot mismatch starts a new integrity epoch even if the
  socket never disconnected; silent loss is otherwise undetectable.
- If the durable writer cannot keep up, fail closed: mark a gap and restart the
  connection rather than silently dropping selected frames.
- Preserve diffs received while snapshots are in flight, but do not claim a
  deterministic snapshot/diff merge until Opinion supplies a cursor or ordering
  rule. Store the ambiguity window explicitly.

### Provisional book view for the game

A game may consume a best-effort view only behind an explicit feature flag and
must display/propagate its integrity status. The likely hypothesis—that `size`
is the new absolute size at `(tokenId, side, price)` and zero deletes a level—
is **not an official documented fact** and must not be baked into canonical
storage.

Before enabling that view:

1. compare every observed diff with REST snapshots immediately before/after
   controlled new-order, amend/match, partial-fill, cancel, and full-level-delete
   cases;
2. verify behavior separately for bids/asks, yes/no tokens, binary markets, and
   categorical child markets;
3. repeat across reconnects and multiple active markets; and
4. ask Opinion to confirm the interpretation in writing.

## Scaling to all active markets

There is no documented wildcard subscription. Enumerate active roots by REST,
expand categorical roots to child markets, deduplicate binary `marketId`s, and
subscribe each one individually.

Do **not** assume that one socket can carry all markets. Opinion publishes no
maximum connections or subscriptions, and no support for arbitrary sharding
across keys/IPs. Start with one canary connection and a small subscription set;
measure acknowledgement behavior, disconnects, inbound rate, and lag. Increase
only within limits confirmed by Opinion. If sharding is approved, use stable
consistent hashing of `marketId` across connection workers so reconnects do not
reshuffle the whole universe.

REST capacity is a separate bottleneck. With `T` active outcome tokens and a
safe snapshot budget of `R` requests/second, the fastest possible full snapshot
sweep is at least `T / R` seconds, excluding discovery and retries. Record this
computed staleness budget; do not promise per-market millisecond snapshots.
Millisecond granularity comes from WebSocket event receipt, not REST polling.

## Precise blockers to production-grade reconstruction

These questions are not answered by the official docs as of the research date:

1. Is depth `size` the absolute remaining aggregate at the price level or an
   incremental/signed change?
2. How is a removed level encoded: `size = "0"`, a missing level, or another
   operation?
3. Are frames ordered per market, per token, or per connection? Can they be
   duplicated or coalesced?
4. Is there an initial snapshot on subscription? The docs only promise a frame
   when the book changes.
5. Is any subscription acknowledgement/error frame returned, and what is its
   schema?
6. Is there a sequence, checksum, replay cursor, snapshot cursor, or recovery
   endpoint not documented publicly?
7. What instant does REST `timestamp` represent, and can it be related to a
   WebSocket event?
8. What are the maximum connections, subscriptions per connection, outbound
   subscription rate, and inbound message rate per API key/account/IP?
9. May one API key be used concurrently by several approved collector workers?
10. What disconnect timeout and heartbeat acknowledgement behavior apply?
11. Is there an official channel for market activation, cutoff, resolution, or
    token-list changes?
12. Are higher limits paid, and what service-level guarantees or redistribution
    rights attach to recorded data?

Until blockers 1–7 are resolved, the deliverable is a high-fidelity **raw event
archive plus snapshots**, not a provably lossless historical order book.

## Implementation acceptance checklist

- [ ] API key obtained through Opinion's application process and loaded only
  from a secret provider.
- [ ] REST client uses current configurable base URL and shared <= approved-rate
  limiter.
- [ ] Discovery explicitly uses `marketType=2`, expands categorical children,
  paginates to `total`, and deduplicates IDs.
- [ ] WebSocket URL and all logs redact `apikey`.
- [ ] Application `HEARTBEAT` sent every 30 seconds.
- [ ] One `market.depth.diff` subscription sent per binary/child market.
- [ ] Raw frame is timestamped before parsing and durably stored before derived
  processing.
- [ ] Prices/sizes remain exact decimals; token IDs remain strings.
- [ ] Disconnect, overflow, parse failure, and snapshot mismatch create explicit
  gap/integrity epochs.
- [ ] Fresh yes and no token snapshots are captured after every reconnect.
- [ ] Reconstructed output remains `unverified` until delta/delete semantics are
  confirmed.
- [ ] Canary load test remains within limits confirmed by Opinion; no IP/key
  rotation is used.

## Source index

- [Opinion OpenAPI overview](https://docs.opinion.trade/developer-guide/opinion-open-api/overview.md)
- [Authentication](https://docs.opinion.trade/developer-guide/opinion-open-api/authentication.md)
- [Rate limiting](https://docs.opinion.trade/developer-guide/opinion-open-api/rate-limiting.md)
- [Market API](https://docs.opinion.trade/developer-guide/opinion-open-api/market.md)
- [Token/order-book API](https://docs.opinion.trade/developer-guide/opinion-open-api/token.md)
- [WebSocket overview](https://docs.opinion.trade/developer-guide/opinion-websocket/overview.md)
- [WebSocket quickstart](https://docs.opinion.trade/developer-guide/opinion-websocket/quickstart.md)
- [WebSocket market channels](https://docs.opinion.trade/developer-guide/opinion-websocket/market-channels.md)
- [TypeScript SDK methods](https://docs.opinion.trade/developer-guide/opinion-clob-typescript-sdk/api-references/methods.md)
- [Official Python package metadata](https://pypi.org/project/opinion-clob-sdk/)
