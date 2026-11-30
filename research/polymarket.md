# Polymarket Global CLOB adapter requirements

Verified against Polymarket's official documentation and public endpoints on 2026-07-20. This note covers the Global prediction-market CLOB only. It does not cover Polymarket Perps, the sports-results socket, RTDS reference-price feeds, or the authenticated user channel.

## Implementation decision

Use the public market WebSocket as the authoritative high-granularity feed. Do not poll REST for millisecond data. REST is for discovery, bootstrap/recovery checks, and slow integrity reconciliation.

The public socket is:

```text
wss://ws-subscriptions-clob.polymarket.com/ws/market
```

It requires no authentication. Immediately after opening, send:

```json
{
  "assets_ids": ["<yes_token_id>", "<no_token_id>"],
  "type": "market",
  "custom_feature_enabled": false
}
```

Subscribe to every outcome token ID, not only the condition/market ID. Keep one designated lifecycle socket with `custom_feature_enabled: true` to receive `new_market` and `market_resolved`. Depth shards do not need the custom feature: `price_change` already carries `best_bid` and `best_ask`, while lifecycle broadcasts need only be recorded once.

Send the literal text frame `PING` every 10 seconds and accept the literal `PONG` response. Send the subscription immediately after connect; the server may close an idle, unsubscribed connection.

Dynamic subscription is supported without reconnecting:

```json
{"assets_ids":["<token_id>"],"operation":"subscribe"}
```

Unsubscribe with `operation: "unsubscribe"`. The documented dynamic-subscribe example includes `custom_feature_enabled: true`, but that flag is unnecessary on ordinary depth shards.

## Discovery

Use Gamma only for the market catalog:

```text
GET https://gamma-api.polymarket.com/events/keyset?closed=false&limit=500
```

Follow the opaque `next_cursor` as `after_cursor` until it is absent. Keyset pagination is preferable to offset pagination while the catalog is changing. The keyset endpoint explicitly rejects `offset`.

Each event contains nested markets. Filter each nested market independently; do not assume an open event means every child market is open. Retain only markets meeting all of these conditions:

- `active == true`
- `closed == false`
- `enableOrderBook == true`
- `acceptingOrders != false` (nullable; a missing value should not erase an otherwise active book)
- `clobTokenIds` is present and parses to a non-empty array

Gamma's `Market.clobTokenIds` is documented and observed as a JSON-encoded string, not a native JSON array, so it requires a second JSON parse. Persist `conditionId`, market ID, event ID, question, outcomes, token IDs, `negRisk`, `secondsDelay`, tick/minimum-size fields, fee fields, and all lifecycle timestamps as metadata.

Operational observations from the public endpoint on 2026-07-20:

- `events?active=true&closed=false` returned an event containing both closed and open nested markets. Per-market filtering is mandatory.
- The older discovery page's `order=volume_24hr` example returned a validation error. Do not make discovery depend on that sort. Rank locally from returned volume/liquidity fields if needed.

Poll the catalog at a low cadence (for example 30-60 seconds) and also consume `new_market`/`market_resolved`. On a new market, assign both outcome tokens to stable depth shards and dynamically subscribe. Periodically refresh even when lifecycle events appear healthy, because the WebSocket has no replay cursor.

## Event semantics and normalized handling

Preserve every raw WebSocket frame before parsing. A robust decoder should accept either a single JSON object or an array of objects, even though the current AsyncAPI models individual messages.

All monetary and size fields arrive as decimal strings. Keep them as strings or fixed-point decimals; never parse them through binary floating point.

### `book`

Required documented fields are `event_type`, `asset_id`, `market`, `bids`, `asks`, `timestamp`, and `hash`.

- This is a full level-2 snapshot for one asset.
- It is emitted on initial subscription and may be emitted again when a trade affects the book.
- Replace the complete local book for that asset whenever it arrives.
- Index by numeric price and sort during materialization. Do not trust wire array order: the WebSocket example shows bids ascending, while the REST OpenAPI describes bids descending.
- Store the supplied `hash`, but do not attempt to recompute it: the official documentation does not specify the canonicalization/hash algorithm.

### `price_change`

The top-level event contains `market`, `timestamp`, and a `price_changes` array. Each change contains `asset_id`, `price`, `size`, `side`, `hash`, `best_bid`, and `best_ask`.

- Treat the nonzero `size` as the new aggregate size for that price level, not as a delta.
- `size == "0"` deletes the level.
- `side == "BUY"` addresses bids; `side == "SELL"` addresses asks.
- A single frame can update multiple assets. Give every exploded normalized row the same raw-frame ID so frame-level provenance is retained.
- Store each change's hash and BBO fields. The hash's computation and its usefulness as a continuity token are undocumented.

### `last_trade_price`

Fields include `asset_id`, `market`, `price`, `size`, `side`, `fee_rate_bps`, and `timestamp`. Store `side` as venue-provided data; the public page does not define it precisely enough to relabel it as maker or aggressor side.

### `tick_size_change`

Fields include `asset_id`, `market`, `old_tick_size`, `new_tick_size`, and `timestamp`. Apply it to metadata immediately and retain the event. Polymarket says it occurs when price crosses the extreme ranges above 0.96 or below 0.04.

### Optional custom events

- `best_bid_ask`: asset, market, bid, ask, spread, timestamp.
- `new_market`: IDs, description, outcomes/token IDs, tags, active state, tick size, fee fields, and event metadata.
- `market_resolved`: market IDs, token IDs, winning asset/outcome, timestamp, and event metadata.

These require `custom_feature_enabled: true`.

## Timestamps and granularity

WebSocket examples use string Unix timestamps with millisecond-looking precision (for example `1757908892351`). Do not use them as sequence numbers and do not assume every payload will always use 13 digits; store the raw string plus the parsed value and unit decision.

For every frame record:

- wall-clock receive time in nanoseconds, disciplined by NTP/PTP where available;
- monotonic receive time in nanoseconds;
- connection ID, shard ID, and a local per-connection frame counter;
- raw venue timestamp string;
- raw bytes and a content hash.

`GET https://clob.polymarket.com/time` returns server Unix time in whole seconds. It is useful as a coarse health check, not millisecond clock calibration. Millisecond-level capture means retaining every event and local receive time; the venue does not promise sub-millisecond timestamps, one update per millisecond, or a latency SLA.

## Continuity, gaps, and recovery

The market-channel schema has no documented sequence number, offset, resume token, or replay endpoint. The `timestamp` can repeat and the `hash` algorithm is undocumented. Therefore the collector cannot prove that no update was missed while a socket appeared open.

Required state machine per asset:

1. `UNSYNCED` on process start, shard reconnect, subscription change, parse failure, heartbeat timeout, or receive-queue overflow.
2. Buffer/raw-log frames but do not publish executable depth until the first `book` for that asset.
3. Replace state from that `book`; mark `SYNCED`.
4. Apply subsequent `price_change` messages as absolute level replacements/deletions.
5. Treat every later `book` as an authoritative full rebase.

On any socket loss, discard the shard's materialized state, reconnect with exponential backoff plus jitter, resubscribe, and wait for fresh `book` events for every asset. There is no supported resume-from-sequence flow.

For silent-corruption detection, periodically fetch REST books and compare canonical `(side, price, size)` sets, timestamps, and supplied hashes. Because REST and WebSocket have no documented atomic snapshot/delta boundary, do not overwrite the live book on a single mismatch. Recheck; on a persistent mismatch, mark the asset degraded and reconnect/resubscribe its shard to obtain a fresh WebSocket `book`.

REST recovery endpoints:

```text
GET  https://clob.polymarket.com/book?token_id=<asset_id>
POST https://clob.polymarket.com/books
```

`/books` accepts an array of `{ "token_id": "..." }` objects, but the public specification does not state a maximum batch size. Probe conservatively in a canary and make the batch size configurable.

## Sharding for maximum legitimate coverage

Polymarket does not publish a prediction-market WebSocket connection count, subscription count, or assets-per-socket limit on the reviewed pages/spec. Do not invent one.

- Make assets per socket configurable; begin conservatively and raise it through a canary while monitoring snapshot completion time, message lag, heartbeat health, reconnect rate, and receive-queue occupancy.
- Assign token IDs by consistent hash so scaling does not reshuffle the entire universe.
- Shard for bounded failure domains and CPU/network capacity, not to evade venue controls.
- For the highest-priority adjacent-market clusters, an independent mirror connection can improve loss detection. Deduplicate only in the derived layer; keep both raw streams and their receive timestamps.
- Use a bounded parser queue and raw-spool writer. Queue overflow is a hard gap: mark the shard unsynced and reconnect rather than silently dropping messages.
- Place collectors near the venue and archive asynchronously. Benchmark Azure UK South and North Europe with the regional canary rather than assuming cloud-to-cloud latency.

## Rate limits

Official limits are Cloudflare sliding-window throttles. Excess requests may be delayed/queued rather than immediately rejected, so high-rate REST polling produces both worse data and ambiguous latency.

Relevant public limits:

| Service/endpoint | Official limit |
| --- | ---: |
| Gamma general | 4,000 requests / 10 seconds |
| Gamma `/events` | 500 / 10 seconds |
| Gamma `/markets` | 300 / 10 seconds |
| CLOB general | 9,000 / 10 seconds |
| CLOB `/book` | 1,500 / 10 seconds |
| CLOB `/books` | 500 / 10 seconds |
| CLOB `/prices-history` | 1,000 / 10 seconds |

These are ceilings, not target rates. Use WebSockets for normal depth capture and reserve REST capacity for discovery and recovery. Implement jitter, bounded concurrency, and `retry_after_seconds`/HTTP retry handling. The official prediction-market rate-limit page does not list WebSocket limits.

## Compliance and terms-sensitive constraints

- The market-data WebSocket and REST market-data endpoints are explicitly public and require no authentication.
- Public accessibility is not itself a grant to resell or redistribute an archive. Before exposing raw Polymarket data in a commercial game or external API, review the current Terms of Use and obtain any required permission. The MIT label in the OpenAPI document licenses the specification, not necessarily the underlying market data.
- Do not rotate IPs, accounts, proxies, or cloud regions to bypass throttling. Respect Cloudflare throttling and any limits communicated by Polymarket.
- Geographic restrictions documented by Polymarket apply to order placement. This adapter is read-only. Any later execution component must call the official geoblock endpoint and must not use the data network to circumvent trading restrictions.
- Store source attribution and retrieval timestamps, and keep a configurable retention/export policy in case Polymarket changes its terms or requests limits.

## Acceptance checks for the adapter

1. Discover all pages through `/events/keyset` and successfully parse both token IDs for every eligible market.
2. Receive an initial `book` for at least 99.9% of subscribed assets within a configured startup deadline; isolate/retry missing assets.
3. Replay captured raw frames to reproduce the in-memory normalized book byte-for-byte.
4. Correctly replace/delete levels from `price_change`, including multi-asset frames.
5. Rebase on every `book` and tick-size change.
6. Demonstrate that a forced disconnect leaves all affected assets unavailable until fresh snapshots arrive.
7. Detect parser/spool queue overflow as a gap; never silently drop.
8. Compare sampled books with REST and reconnect after a persistent mismatch.
9. Emit lag metrics based on venue timestamp and local receive time without treating venue timestamp as sequence.
10. Stay materially below documented REST limits during bootstrap, normal operation, and a full-shard recovery drill.

## Official sources

- WebSocket overview, subscription updates, and heartbeat: https://docs.polymarket.com/market-data/websocket/overview
- Market-channel event schemas: https://docs.polymarket.com/market-data/websocket/market-channel
- Official AsyncAPI: https://docs.polymarket.com/asyncapi.json
- Market discovery guidance: https://docs.polymarket.com/market-data/fetching-markets
- Stable keyset event listing: https://docs.polymarket.com/api-reference/events/list-events-keyset-pagination
- Gamma OpenAPI: https://docs.polymarket.com/api-spec/gamma-openapi.yaml
- Single REST book: https://docs.polymarket.com/api-reference/market-data/get-order-book
- Batch REST books: https://docs.polymarket.com/api-reference/market-data/get-order-books-request-body
- CLOB OpenAPI: https://docs.polymarket.com/api-spec/clob-openapi.yaml
- Server time: https://docs.polymarket.com/api-reference/data/get-server-time
- Rate limits: https://docs.polymarket.com/api-reference/rate-limits
- Geographic restrictions and infrastructure location: https://docs.polymarket.com/api-reference/geoblock
- Terms of Use: https://polymarket.com/tos
