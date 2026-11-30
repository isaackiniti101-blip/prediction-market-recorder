# Public collect

Read-only collection tasks against public, unauthenticated prediction-market
APIs, split into shards by a stable hash of each work item. Requests carry a
fixed research user agent and back off on 429 and 5xx responses, honoring
`Retry-After`. Standard library only.

## Tasks

| Name | What it collects |
| --- | --- |
| `polymarket_events` | Open Gamma events (catalog sample) |
| `polymarket_combinatorial` | Multi-outcome markets whose YES prices do not sum to $1 |
| `polymarket_negrisk_bags` | Wallets holding YES on every outcome of a multi-outcome event, a basket guaranteed to pay $1 that cannot be merged before resolution |
| `kalshi_markets` | Kalshi open-market volume, open interest, and liquidity (benchmark only) |

## Quick start

```bash
cd public-collect
python3 -m unittest discover -s tests -v

# Discover the work universe, run 4 local shards, and merge
python3 -m public_collect run-local \
  --task polymarket_combinatorial \
  --shards 4 \
  --output-dir data/combinatorial-local
```

For `polymarket_negrisk_bags`, build the wallet universe once and bake the
event specs into the config shared by every shard:

```bash
python3 -m public_collect manifest \
  --task polymarket_negrisk_bags \
  --config '{"max_events":40,"holders_per_market":40,"seed_legs":3,"minimum_q":10}' \
  --output data/wallets.jsonl \
  --bake-config data/bags-config.json
```

Holder seeding is not a full-chain census. Pass an explicit universe with
`wallets`, `wallets_path`, or `wallets_url` in the config instead.

## Worker contract

| Env / flag | Meaning |
| --- | --- |
| `PC_TASK` | Registered task name |
| `PC_SHARD_INDEX` | `0 .. N-1` |
| `PC_SHARD_COUNT` | `N` |
| `PC_OUTPUT_DIR` | Directory for `shard-NNN-part-*.jsonl` and `shard-NNN.meta.json` |
| `PC_CONFIG_JSON` | Optional task config object |

## Analysis scripts

`scripts/` holds the studies run over merged outputs: how long complete
baskets stay open (`negrisk_temporal_study.py`, `negrisk_range_study.py`),
capital held by calendar week (`stackables_calendar_held.py`,
`ablate_floor_local.py`), and summary metrics (`pmf_metrics.py`). The
`merge_*_episodes.py` scripts read shard outputs from an Azure Blob container
you supply with `--blob-base` and a SAS file.
