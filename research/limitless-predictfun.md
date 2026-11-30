# Limitless and Predict.fun market-data adapter requirements

Verified against the venues' official documentation on 2026-07-20. This note is intentionally limited to compliant public/API-key access. It does not recommend account, key, or IP rotation to evade limits.

## Decision summary

| Venue | Production adapter | Book update type | Market-data auth | Server event time | Sequence | Snapshot/recovery |
| --- | --- | --- | --- | --- | --- | --- |
| Limitless | **True streaming** via Socket.IO/WebSocket | Full aggregated YES-side book on every `orderbookUpdate` | None | ISO-8601 `timestamp` | None documented | Public REST snapshot plus full WS replacements; resubscribe after reconnect |
| Predict.fun | **True streaming** via native WebSocket | Full aggregated YES-side book on every `predictOrderbook/{marketId}` message | API key required at handshake | Epoch-ms `updateTimestampMs` | None; `version: 1` is a schema version, not a sequence | Best-effort immediate WS snapshot, then full replacements; REST snapshot if no cached WS value |

Both streams are materially better than high-rate REST polling. The collectors should retain raw frames and apply each book message as a full replacement, not as a delta. Neither venue documents a monotonic public book sequence, so exact missed-frame detection is impossible. A reconnect must create a new connection epoch and reset from a snapshot/full book rather than pretending continuity.

## Common recording contract

Every received frame should be persisted before normalization with:

- `venue`, `connection_id`, monotonically increasing local `connection_epoch`, and a local `frame_index`;
- `received_at_utc_ns` from the local wall clock and `received_at_mono_ns` from a monotonic clock, taken immediately after the frame crosses the WebSocket boundary;
- the venue's event timestamp, when present;
- subscription topic/market identifier, raw UTF-8 frame bytes, and a hash of those bytes;
- message type (`snapshot_or_full`, `subscription_ack`, `heartbeat`, `error`, `connect`, or `disconnect`);
- normalization version and any validation flags.

Do not manufacture millisecond precision from the venue clock. Local receipt time measures when our collector saw a frame; it is not exchange matching-engine time. Synchronize hosts with NTP/PTP, monitor offset, and preserve both venue and local clocks.

For normalized books, parse decimal values through decimal/string-safe logic even when the venue sends JSON numbers. Store prices and sizes as canonical decimal strings or fixed-point integers. Never round through binary floating point before archival.

## Limitless

### Production interface: true streaming adapter

Connection:

- URL: `wss://ws.limitless.exchange`
- Socket.IO namespace: `/markets`
- Transport: WebSocket only; the official guide explicitly says there is no Socket.IO polling fallback.
- Public market data needs no authentication.
- Use a Socket.IO v4-compatible client rather than treating the endpoint as a raw RFC 6455 JSON protocol.

Subscribe by emitting this event on `/markets`:

```json
{
  "event": "subscribe_market_prices",
  "data": {
    "marketSlugs": ["btc-100k-weekly"]
  }
}
```

In actual Socket.IO clients, `event` is the emitted event name and `data` is the payload, for example `socket.emit("subscribe_market_prices", {"marketSlugs": [...]})`. `marketSlugs` selects CLOB books. `marketAddresses` is for AMM price events and may be included in the same payload.

Important subscription semantics:

- a `subscribe_market_prices` call **replaces** the entire previous subscription set on that connection;
- always send the complete desired slug set in one call;
- subscriptions are not persisted across reconnects, so re-emit from the `connect` handler;
- the official docs do not state a maximum slugs-per-subscription or connections-per-key/IP limit. Begin with one connection and empirically load-test conservatively; obtain written guidance from `help@limitless.network` before sharding beyond documented behavior.

Listen for `orderbookUpdate` on `/markets`. The documented payload is:

```json
{
  "marketSlug": "btc-100k-weekly",
  "orderbook": {
    "bids": [
      { "price": 0.53, "size": 100 },
      { "price": 0.52, "size": 250 }
    ],
    "asks": [
      { "price": 0.55, "size": 80 },
      { "price": 0.56, "size": 300 }
    ]
  },
  "timestamp": "2024-01-01T00:00:00.000Z"
}
```

Semantics:

- `orderbook` is the **full updated book**, not a delta;
- bids are highest price first; asks are lowest price first;
- values are JSON numbers, despite needing decimal-safe ingestion;
- the stream is the merged YES-side book. Native NO liquidity is already converted to the YES equivalent;
- derive a display-only NO book with `no_bids = invert(yes_asks)` and `no_asks = invert(yes_bids)`, where price becomes `1 - p` and size is unchanged. Preserve the original YES book as the canonical venue record;
- there is an ISO-8601 event timestamp but no documented sequence/revision or event ID on public book messages.

Listen to `system`, `exception`, `disconnect`, and `connect`. Treat `exception` as a health failure even for a nominally open socket. The docs do not document a heartbeat payload, initial-book-on-subscribe guarantee, or public subscription acknowledgement shape for market data; do not build correctness around an assumed one.

### Market discovery

Use public REST at `https://api.limitless.exchange`:

- `GET /markets/active/slugs` returns all active market and group slugs, with group children nested under `markets`; no authentication is required.
- For richer metadata use `GET /markets/active` with pagination, then `GET /markets/{slug}` as needed.
- Subscribe once per collector cluster to `subscribe_market_lifecycle` and process public `marketCreated` and `marketResolved` events. This reduces discovery lag but does not replace periodic REST reconciliation.

Recommended discovery loop:

1. Fetch and flatten `GET /markets/active/slugs` at startup.
2. Classify CLOB versus AMM using full market metadata; only CLOB slugs belong on `marketSlugs`.
3. Replace the WS subscription with the full current CLOB slug set.
4. Consume lifecycle events immediately.
5. Reconcile active slugs at a conservative interval (initial default: 60 seconds) with jitter, changing the subscription only when the set differs.

The discovery interval is a configuration ceiling, not permission to exceed unpublished limits.

### Snapshot and reconnect recovery

Public snapshot endpoint:

```text
GET https://api.limitless.exchange/markets/{slug}/orderbook
```

It returns the current full YES-side book with top-level `bids` and `asks`, plus fields such as `tokenId`, `lastTradePrice`, `adjustedMidpoint`, `maxSpread`, and `minSize`. It returns `400` for AMM markets and `404` for unknown markets. The documented REST response does not include a sequence/revision or snapshot timestamp.

Recovery algorithm:

1. On connection loss, close the current connection epoch and mark every subscribed book stale.
2. Reconnect with exponential backoff plus jitter and re-emit the complete subscription set.
3. Fetch one REST snapshot per stale market through a bounded work queue; persist the HTTP request start/end times with the snapshot.
4. Every later `orderbookUpdate` is a full replacement and supersedes the REST snapshot for that market.
5. A WS update after a gap self-heals the current book, but the missing historical interval remains explicitly marked as a gap.

Because neither REST nor WS has a common revision, a REST/WS race cannot be perfectly ordered from venue metadata. Do not merge levels from the two. Prefer the most recently *received* full WS replacement after reconnect and retain provenance so replays expose the uncertainty.

### Rate limits and bounded polling fallback

The official API introduction publishes no numeric REST or WS limits and says to contact `help@limitless.network` for current details. Public browsing/orderbook access is unauthenticated, but unauthenticated does not mean unlimited.

The production adapter is the WebSocket stream. A bounded REST fallback may be enabled only when WS is unavailable:

- default no faster than one orderbook request per active market every 5 seconds;
- global token bucket and small bounded concurrency;
- honor `429`, `Retry-After`, `5xx`, timeouts, and maintenance status with exponential backoff and jitter;
- stop polling a market once fresh WS full books resume;
- do not add IPs, accounts, or keys to evade throttling.

The 5-second value is an intentionally conservative engineering default, not a venue-published entitlement; tune only after Limitless confirms limits.

### Limitless documentation gaps that must remain explicit

- no public book sequence or revision;
- no guarantee of an immediate initial orderbook frame on subscription;
- no documented maximum markets per subscription, WebSocket connections, frames, or bandwidth;
- no numeric REST rate limit;
- no documented book-event heartbeat/idle timeout behavior;
- no stated timestamp clock source or precision guarantee;
- no documented retention/replay endpoint for missed WebSocket books.

## Predict.fun

### Production interface: true streaming adapter

Connection:

- URL: `wss://ws.predict.fun/ws`
- Protocol: native WebSocket JSON text frames over TLS, port 443; only `/ws` is accepted.
- Every connection requires a Predict API key at handshake time. Preferred: `x-api-key: <key>` header. Alternative: `?apiKey=<key>` query parameter.
- Obtain a mainnet key by opening a support ticket in Predict's official Discord, linked from its developer FAQ.
- Invalid keys reject the handshake with HTTP `401`; temporary unavailability may return `503`.

Subscribe to one topic per request:

```json
{
  "method": "subscribe",
  "requestId": 1,
  "params": ["predictOrderbook/123"]
}
```

`requestId` is a client-chosen unique non-negative integer. The server acknowledges with:

```json
{ "type": "R", "requestId": 1, "success": true }
```

Errors use `success: false` and `error.code` of `invalid_json`, `invalid_topic`, `invalid_credentials`, or `internal_server_error`. Maintain an in-flight request map and do not consider a topic active until its matching acknowledgement succeeds.

Orderbook messages use topic `predictOrderbook/{marketId}`:

```json
{
  "type": "M",
  "topic": "predictOrderbook/123",
  "data": {
    "version": 1,
    "marketId": 123,
    "updateTimestampMs": 1736696400000,
    "orderCount": 42,
    "asks": [[0.62, 1500.0], [0.63, 800.0]],
    "bids": [[0.61, 2000.0], [0.60, 1200.0]],
    "lastOrderSettled": {
      "id": "987654321",
      "price": "0.62",
      "kind": "LIMIT",
      "marketId": 123,
      "side": "Ask",
      "outcome": "Yes"
    },
    "settlementsPending": {
      "asks": [[0.62, 310.0]],
      "bids": []
    }
  }
}
```

Semantics:

- the arrays are the complete aggregated YES-side book: asks ascending, bids descending;
- each pair is `[price, quantity]`, price in `[0,1]`, size in shares;
- `updateTimestampMs` is the venue's UTC epoch-millisecond event time;
- `version: 1` identifies the payload/schema version. It is not documented as an incrementing book sequence;
- `lastOrderSettled` is nullable until a settlement exists;
- preserve `settlementsPending` separately. The docs describe it as settlement-in-flight levels but do not state whether those quantities are also represented in `asks`/`bids`; never add them into executable depth without venue confirmation;
- the WebSocket general-information page says messages are delivered in event order, but there is no exposed sequence for detecting omissions or proving order across reconnects.

Most market-data topics immediately emit the latest cached value as a normal `type: "M"` message, followed by live updates. It is best-effort and may be absent when nothing has been cached. Snapshot and live messages have the same shape and no snapshot flag. That is safe for current-state assembly because every message is a full replacement; record the first frame after subscription as `snapshot_or_full`, not as a proven point-in-time snapshot.

Also subscribe as needed to:

- `predictTradingStatus/{marketId}` for `OPEN`, `MATCHING_NOT_ENABLED`, `CANCEL_ONLY`, or `CLOSED`;
- `predictMarketStatus/{marketId}` for lifecycle/outcome prices;
- `predictMarketChanged/{marketId}` to trigger metadata refetches. This is a notification topic and has no initial snapshot.

### Heartbeat and reconnect

Every approximately 15 seconds, the server sends:

```json
{ "type": "M", "topic": "heartbeat", "data": 1736696400000 }
```

Before the next probe, echo the exact timestamp:

```json
{ "method": "heartbeat", "data": 1736696400000 }
```

A missing, stale, or mismatched value causes closure on the next probe. Heartbeat handling must bypass storage backpressure: respond immediately, then enqueue the heartbeat record.

On any close/error:

1. mark all books stale and end the connection epoch;
2. reconnect with capped exponential backoff and full jitter;
3. re-subscribe every desired topic, one request per topic, using fresh request IDs;
4. replace each market state with the first new full book message;
5. if no full book arrives within a configurable timeout after a successful acknowledgement (initial default: 2 seconds), obtain a REST snapshot;
6. preserve a historical gap from the last pre-disconnect frame through the first post-reconnect frame.

### Market discovery and REST snapshot

Mainnet REST base URL: `https://api.predict.fun`. Every documented market endpoint requires `x-api-key`.

Discovery endpoint:

```text
GET /v1/markets?first={page_size}&after={cursor}&status=OPEN
```

The response is `{success, cursor, data}`. Follow `cursor` until exhausted; retain at least `id`, `title`, `question`, `tradingStatus`, `status`, `isVisible`, `outcomes`, `categorySlug`, `createdAt`, `decimalPrecision`, `marketVariant`, and outcome `bestBid`/`bestAsk`. The official schema describes `first` and `after` but does not document a maximum page size in the page reviewed.

Snapshot endpoint:

```text
GET /v1/markets/{id}/orderbook
```

It returns `{success, data}` with `marketId`, `updateTimestampMs`, nullable `lastOrderSettled`, `asks`, and `bids`. The documented REST shape omits WS-only `version`, `orderCount`, and `settlementsPending`, so preserve the source shape rather than filling those fields with invented values.

Recommended discovery loop:

1. Fully paginate open markets at startup.
2. Subscribe to book, trading-status, market-status, and market-changed topics for visible relevant markets.
3. On `predictMarketChanged`, refetch only that market's metadata.
4. Fully reconcile open markets every 60 seconds with jitter. At 240 REST requests/minute, reserve budget for snapshots and recovery before increasing discovery frequency.

### Rate limits and bounded polling fallback

Predict's official FAQ states:

- testnet: 240 REST requests/minute without an API key;
- mainnet: default 240 REST requests/minute per API key.

The WebSocket docs say each key carries its own rate limits but do not publish numeric connection, subscription, or message limits. Ask Predict support for topic/connection ceilings before broad mainnet subscription.

The production adapter is the WebSocket stream. REST polling is only a bounded fallback:

- use one API key according to its granted quota; do not rotate keys to multiply the allowance;
- global token bucket hard-capped below 240/minute, initially 180/minute to reserve recovery capacity;
- prioritize recovery snapshots, then discovery, then fallback refreshes;
- honor `429`/`Retry-After`, `5xx`, and timeouts with exponential backoff plus jitter;
- a safe all-market fallback interval is computed, not fixed: `ceil(active_markets / fallback_budget_per_minute) * 60s`, with jitter, and must never exceed the token bucket;
- stop polling a market after fresh WS full books resume.

### Predict.fun documentation gaps that must remain explicit

- no monotonically increasing public book sequence; `version` is not documented as one;
- no numeric WebSocket rate limits, maximum topics per connection, or maximum simultaneous connections;
- no documented guarantee that the acknowledgement precedes the best-effort snapshot;
- no flag distinguishing the initial cached snapshot from a live update;
- no statement whether `settlementsPending` overlaps with displayed `asks`/`bids`;
- no documented timestamp clock source beyond UTC epoch milliseconds or precision/latency guarantee;
- no retention/replay API for missed WebSocket books;
- no documented REST pagination maximum for `first` in the reviewed market endpoint.

## Acceptance tests for both adapters

The implementation is not production-ready until it passes these tests against testnet or a small mainnet set:

1. **Full-replacement test:** place/add/cancel a small order where permitted and confirm every received book message independently reconstructs the complete visible book.
2. **Ordering test:** verify venue timestamps never regress within one market/connection during a controlled run; record rather than discard regressions.
3. **Precision test:** round-trip every observed price/size through the normalized fixed-point representation without changing its decimal value.
4. **Reconnect test:** forcibly sever the socket, verify a new connection epoch, automatic resubscription, stale marking, and snapshot replacement.
5. **Gap test:** confirm archived replay exposes the disconnect interval rather than interpolating it.
6. **Backpressure test:** saturate the storage queue while heartbeat/Socket.IO liveness continues; raw frame loss must trip a fatal health alarm.
7. **Discovery test:** introduce or observe a newly created market and verify it enters subscriptions without restarting the collector.
8. **Limit test:** gradually increase topic count on one sanctioned connection and record acknowledgement latency/errors. Stop on throttling; do not work around it.

## Official sources

Limitless:

- API introduction, auth and rate-limit statement: https://docs.limitless.exchange/api-reference/introduction
- WebSocket quickstart: https://docs.limitless.exchange/developers/quickstart/websocket
- WebSocket events and full `orderbookUpdate` schema: https://docs.limitless.exchange/developers/websocket-events
- REST orderbook and YES/NO transformation: https://docs.limitless.exchange/api-reference/trading/orderbook
- Active market slugs: https://docs.limitless.exchange/api-reference/markets/active-slugs
- Browse active markets: https://docs.limitless.exchange/api-reference/markets/browse-active
- Official Python SDK WebSocket behavior: https://docs.limitless.exchange/developers/sdk/python/websocket

Predict.fun:

- Developer FAQ, base URLs, API-key application, and 240/minute REST limit: https://dev.predict.fun/faqs-684248m0
- WebSocket connection/auth/timing: https://dev.predict.fun/general-information-1915499m0
- Request and acknowledgement format: https://dev.predict.fun/request-format-1915501m0
- Response envelope: https://dev.predict.fun/response-format-1915502m0
- Topics and orderbook payload: https://dev.predict.fun/subscription-topics-1915507m0
- Heartbeat protocol: https://dev.predict.fun/heartbeats-1915508m0
- Official reconnecting client example: https://dev.predict.fun/client-example-1915523m0
- Market discovery endpoint: https://dev.predict.fun/get-markets-25326905e0
- REST orderbook endpoint: https://dev.predict.fun/get-the-orderbook-for-a-market-25326908e0
