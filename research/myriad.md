# Myriad public market-data contract

Official documentation checked on 2026-07-21:

- Production REST: `https://api-v2.myriadprotocol.com/`
- Production WebSocket: `wss://ws.myriadprotocol.com/ws`
- Public REST quota: 30 requests per 10 seconds per IP
- API-key REST quota: 200 requests per second per IP and/or key
- Public WebSocket channels require no token or API key
- Open Order Book discovery: `GET /markets?trading_model=ob&state=open`
- Full book per binary outcome: `GET /markets/:id/orderbook?network_id=:chain&outcome=0|1`
- Depth channel: `orderbook:{networkId}:{marketId}`
- Trade channel: `trades:{networkId}:{marketId}`
- Optimistic pre-confirmation settlement: `settlements:{networkId}:{marketId}`
- Price channel: `prices:{networkId}:{marketId}`

The feed uses Centrifugo's newline-packable JSON protocol. Order-book
publications are absolute price-level changes; amount `"0"` removes the level.
Publication offsets are recorded as venue sequences and gaps trigger fresh REST
snapshots. Prices and amounts are integer strings; normalized books scale prices
by 1e18 and amounts by the collateral token's declared decimals.

The venue documents server-side publication coalescing in approximately 100 ms
windows. Local nanosecond receive timestamps do not undo that venue-side limit.

## Live operational findings

The `/markets` endpoint caps `limit` at 100 and rejected `limit=200` with HTTP
400 on 2026-07-21. With 135 open order-book markets, discovery therefore needs
two pages. The requested `sort=volume_24h` is live: rows moved between pages
during sequential scans, causing both repeated IDs and incomplete 123-135
market results. The adapter now unions up to three bounded sweeps until it
reaches the API's declared `pagination.total`, then applies the strict market
selection policy. Five consecutive West Europe probes returned exactly 135
unique markets after this change.

The pre-fix service restarted once when market `1545` appeared on both pages.
After deploying the stable-pagination fix and resetting the historical counter,
the v2 live verifier passed with `NRestarts=0`, SHA-256 metadata, raw replay,
both REST and WebSocket sources, and normalized books. The later verification
sample covered 47 blobs, 3,679 recent records, 132 recently active markets, and
4,251 normalized book events. The lower recent-market count is a ten-segment
activity window, not the discovery universe.
