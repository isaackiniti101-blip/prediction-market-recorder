# Preparing recorded books for the depth game

Compressed NDJSON segments are the immutable evidence layer. Convert them to
columnar Parquet without deleting the source:

    .venv/Scripts/python -m rika_pipeline.compact data parquet

Compaction writes a .partial file, file-syncs it, and atomically replaces the
final Parquet path. It strictly validates payload base64; corruption fails the
conversion instead of silently changing bytes.

Replay one asset book and calculate executable depth for a quantity:

    .venv/Scripts/python -m rika_pipeline.depth       data polymarket CONDITION_ID TOKEN_ID --quantity 100

Use --at-ns RECEIPT_TIMESTAMP to stop at a historical local wall-clock receipt
time. The output includes best bid, best ask, cost to buy the requested
quantity, and proceeds from selling it. A null cost/proceeds means recorded
depth was insufficient.

## Identity and time

Use the market_id and asset_id stored in raw records; user-facing slugs and
titles are not always replay identities. Receive time is collector time, not
exchange time. Monotonic timestamps are comparable only within one process
lifetime. Cross-venue and cross-host gameplay must retain clock-offset
uncertainty rather than presenting sub-millisecond ordering as fact.

## Venue materialization status

- Polymarket full snapshots and documented absolute level updates can be
  materialized.
- Limitless and Predict.fun order-book messages are treated as full-book
  replacements.
- Opinion WebSocket diffs are preserved but excluded from canonical
  materialization until Opinion defines size and deletion semantics and exposes
  a continuity mechanism. Opinion REST snapshots can be replayed, but they are
  unverified and not atomically linked to the WebSocket stream.

The current depth CLI does not display raw integrity metadata. A game-facing
service must join the replayed result back to raw connection epochs and
integrity flags before labeling a view canonical or awarding latency-sensitive
results.

## Evidence handling

Keep raw segments after Parquet conversion. Parquet is a derived index, not the
source of truth. Never edit a closed segment; record parser fixes and game
transform versions separately so a historical result can be reproduced.
