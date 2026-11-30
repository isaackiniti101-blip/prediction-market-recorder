# Prediction-market recorder

The market-data pipeline behind [Emmett Labs](https://github.com/Emmett-Labs)
research on capital locked in prediction-market positions. "Rika" is its
internal name and the Python package name.

Also here: [`prototype/`](prototype/) (reference identity codec and model batch runner for checking market relationships), [`public-collect/`](public-collect/) (sharded collection tasks and the wallet-basket studies), and [`datasets/`](datasets/) (outputs from the July 2026 runs).

Rika records the highest-fidelity public feed each supported venue exposes
without evading rate limits. It supports Polymarket, Opinion, Limitless, and
Predict.fun and writes the exact received payload before any normalization.

This is an evidence recorder, not a guarantee that every venue event was
delivered. Local nanosecond timestamps describe clock resolution at receipt;
they do not establish nanosecond accuracy or exchange time.

## What the recorder guarantees

- Every accepted event stores UTC wall-clock receipt time, monotonic receipt
  time, connection provenance, and the venue timestamp/sequence when supplied.
- Arbitrary payload bytes round-trip through strict base64 encoding.
- A bounded queue applies backpressure. Recorder or uploader task failure stops
  the supervised pipeline instead of letting collectors run without storage.
- Zstandard NDJSON segments are flushed, file-synced, and atomically renamed
  from .partial before they become uploadable.
- Segment names include a UUID, so identical receive timestamps and process
  restarts cannot overwrite an older segment.
- Azure uploads use immutable blob names plus SHA-256 and byte-count metadata.
  An already-existing blob is accepted only when its metadata and size match.
- Local deletion is opt-in and occurs only after a successful or verified
  idempotent Azure upload.

## Important limits

- A WebSocket frame without a venue sequence/checksum cannot prove that no
  earlier frame was missed.
- Connection IDs and venue-specific epoch metadata expose reconnect boundaries,
  but snapshot/delta atomicity depends on the venue contract.
- Opinion depth deltas remain unmaterialized because their absolute-versus-delta
  and deletion semantics are undocumented. Opinion REST snapshots are marked
  unverified.
- RIKA_MARKET_ALLOWLIST_JSON, RIKA_MAX_MARKETS_PER_VENUE, and
  RIKA_ALLOW_UNBOUNDED_MARKETS are enforced before subscriptions and snapshots
  for all four venues. An allowlist omitting an enabled venue selects zero
  markets for that venue; the maximum remains enforced unless unbounded mode is
  explicitly enabled.
- Closed files left locally after a failed Azure upload are not automatically
  rediscovered on the next process start. Retain and reconcile them manually.

## Local validation and run

Python 3.11 or newer is required.

    python -m venv .venv
    .venv/Scripts/pip install -e .[dev]
    copy .env.example .env
    .venv/Scripts/rika-recorder --validate-config
    .venv/Scripts/rika-recorder

The example environment enables only Polymarket for a safer credential-free
canary. Opinion and Predict.fun require API keys when enabled.

For Docker:

    copy .env.example .env
    docker compose run --rm recorder --validate-config
    docker compose up --build

The Compose service runs as a non-root user, writes only to /data, receives a
two-minute graceful-stop window, and stores data in the recorder-data named
volume. That volume has no configured size or retention limit.

## Storage layout

    data/<venue>/YYYY/MM/DD/HH/<venue>-<opened>-<nanoseconds>-<uuid>.ndjson.zst

Segments contain the original WebSocket or REST body as base64, not merely a
normalized book. Keep the raw segments even after producing Parquet; parser and
venue-contract conclusions may change.

## Azure template

infra/main.bicep creates:

- a StorageV2 account using configurable LRS/ZRS/GRS redundancy;
- a non-public market-events blob container;
- deletion after a configurable number of days; and
- optional Cool-tier transition, disabled by default.

“Non-public container” is not the same as a private network. The default
storage endpoint remains reachable over the public network and requires TLS and
authentication. Setting publicNetworkAccess=Disabled requires private
connectivity provisioned outside this template.

The template does not reserve or cap storage at 1 TB. Lifecycle is time-based
and asynchronous. Actual retained bytes depend on event rate, compression, and
lifecycle lag. See [OPERATIONS.md](OPERATIONS.md) for capacity, pricing, clock,
credential, recovery, and rollout guidance.

## Compliance boundary

Do not rotate IP addresses, keys, or identities to defeat venue quotas.
Increase coverage through documented WebSocket subscriptions and
venue-approved limits. Never commit .env, API keys, or Azure connection
strings.

## Wallet and guaranteed-basket research index

\`rika-wallet-index\` is a separate, resumable research path. It does not run in
the order-book recorder process and does not place orders or move positions.

It enumerates actual Polymarket ERC-1155 holders from Polygon
\`TransferSingle\`/\`TransferBatch\` logs, screens their open-position value through
the public Data API, fetches detailed positions only for wallets above a chosen
threshold, and matches holdings against platform-declared or certified semantic
relationships. Similarity-generated relationships must be stored as
\`candidate\`; candidates are deliberately excluded from guaranteed-basket
results.

Example bounded canary:

\`\`\`text
rika-wallet-index --database data/wallet-index/canary.sqlite3 init
rika-wallet-index --database data/wallet-index/canary.sqlite3 enumerate \
  --from-block <recent-block> --max-chunks 1 --chunk-size 1000
rika-wallet-index --database data/wallet-index/canary.sqlite3 \
  enumerate-factories --factory all --max-chunks 1
rika-wallet-index --database data/wallet-index/canary.sqlite3 screen --limit 100
rika-wallet-index --database data/wallet-index/canary.sqlite3 positions \
  --threshold 10000 --limit 20
rika-wallet-index --database data/wallet-index/canary.sqlite3 match \
  --minimum-floor 10000
rika-wallet-index --database data/wallet-index/canary.sqlite3 report \
  --minimum-floor 10000
rika-wallet-index --database data/wallet-index/canary.sqlite3 run-pipeline \
  --threshold 10000 --screen-batch 10000
\`\`\`

Factory enumeration uses the official deposit-proxy and Safe-proxy deployment
events and maintains one checkpoint per factory. The report keeps
same-contract complete sets separate from cross-market certified semantic
baskets, counts unique wallets, and shows mergeable/redeemable state plus
historical acquisition-cost estimates. Use \`positions --refresh\` to refresh
that operational metadata for wallets fetched previously.

For a resumable full proxy-factory pass followed by rolling screening,
position enrichment, matching, and a final report, run
\`./run-wallet-overnight.ps1\`. Its default database and logs are local under
\`data/wallet-index/\`; rerunning resumes from factory and enrichment
checkpoints.

### Holdings-prioritized semantic graph

The graph builder starts with contracts actually present in wallets above the
screening threshold, prioritizing current non-redeemable holdings by wallet
count and position value. It snapshots the exact Gamma question, resolution
rules, resolution sources, event grouping, outcome labels, and token IDs. A
changed semantic snapshot produces new event nodes and prevents an older
certification from being published as active.

\`graph-candidates\` uses a bounded sparse TF-IDF encoding for retrieval and
adds structured cross-contract candidates for monotone thresholds. Negative-
risk contracts are excluded. Similarity links are only \`related\`; structured
logical proposals remain \`candidate\`. Neither is a guaranteed relationship.

Wallet matching is cross-market-only by default. Same-contract complete sets
are available only with \`match --include-same-contract\` or
\`run-pipeline --include-same-contract\` as a separate diagnostic.

\`\`\`text
rika-wallet-index --database data/wallet-index/canary.sqlite3 graph-ingest \
  --threshold 10000
rika-wallet-index --database data/wallet-index/canary.sqlite3 graph-candidates
rika-wallet-index --database data/wallet-index/canary.sqlite3 graph-report
rika-wallet-index --database data/wallet-index/canary.sqlite3 \
  graph-export-candidates data/wallet-index/subset-review.json
rika-wallet-index --database data/wallet-index/canary.sqlite3 graph-hits \
  --minimum-floor 10000
rika-wallet-index --database data/wallet-index/canary.sqlite3 graph-review \
  semantic-reviews.json
rika-wallet-index --database data/wallet-index/canary.sqlite3 \
  graph-sync-certified
rika-wallet-index --database data/wallet-index/canary.sqlite3 match \
  --minimum-floor 10000
\`\`\`

\`graph-review\` is a local research import, not a production validation or
identity mechanism. It requires an explicit reviewer and attestation and can
certify only an atomic \`subset\` candidate. The repository's protocol review
correctly leaves committee independence, appeals, and finality unresolved;
therefore no model, embedding, threshold template, or CLI command silently
promotes a relationship.

The default no-credential Polygon RPC is intended only for bounded canaries.
Use \`POLYGON_RPC_URL\` with an approved archival/indexed provider for a complete
historical backfill. The database checkpoint makes repeated enumeration resume
from the first unprocessed block.

## Historical resolution convergence

`rika-convergence` is a separate offline study path for matching resolved
contracts across venues and measuring pair, triple, and larger-combination
resolution agreement. Embeddings retrieve candidates; a blinded verifier must
establish exact equivalence and polarity before outcomes are compared. See
[CONVERGENCE.md](CONVERGENCE.md) for the input schema, commands, statistical
unit, scale guidance, and current historical-catalog gaps.
