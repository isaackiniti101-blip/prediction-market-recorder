# Datasets

Outputs from the pipeline's July 2026 runs against public Polymarket and
Limitless APIs (plus a small Kalshi overlap checkpoint). Run logs are omitted.

| Path | Contents |
| --- | --- |
| `claim-graph/claims-accepted.json` | 19,323 accepted claims linking Polymarket and Limitless contracts, with the evidence for each |
| `convergence/` | 30-day cross-venue convergence runs and their aligned-window manifests |
| `cross-venue/` | Active contract catalogs for both venues, matched pairs, 65 cross-venue floor baskets, depth summaries, and an overnight monitoring sample |
| `discrepancy/live/catalog/` | Full active-contract catalogs (about 14,300 contracts) |
| `discrepancy/live/` | Matched pairs, streamed quotes, price-gap opportunities, and a near-term depth snapshot |
| `discrepancy/wire-smoke/` | Small end-to-end smoke test of the quote stream |

Paths inside JSON summaries are relative to the original monorepo
(`pipeline/data/...`), which corresponds to `datasets/...` here.

## Claim-graph database

The full SQLite study database is too large for git and is attached to the
[`data-2026-07` release](https://github.com/isaackiniti101-blip/prediction-market-recorder/releases/tag/data-2026-07)
as `claim-graph-study.sqlite3.zst`. Decompress with `zstd -d`.

| Table | Rows |
| --- | ---: |
| `convergence_contracts` | 14,314 |
| `convergence_embedding_cache` | 86,597 |
| `convergence_candidates` | 34,364 |
| `convergence_verdicts` | 34,655 |
| `claim_event_nodes` | 28,628 |
| `claim_claims` | 19,347 |
| `claim_mece_groups` | 1,177 |
| `claim_relation_labels` | 791 |
