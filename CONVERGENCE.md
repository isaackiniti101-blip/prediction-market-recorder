# Cross-platform resolution convergence study

`rika-convergence` measures whether prediction-market venues resolve contracts
that describe the same event the same way. It is an offline, resumable analysis
path; it does not change the live order-book collectors.

## What is available now

The five current collectors preserve live raw data for Polymarket, Opinion,
Limitless, Predict.fun, and Myriad. They do **not** constitute a complete
historical resolved-market catalog. In particular, the deployed capture began
recently and the collectors intentionally discover open/active markets. A
historical study must therefore backfill venue catalogs or ingest venue data
exports into the normalized JSONL contract below.

Known catalog paths already documented in this repository include Polymarket's
Gamma event catalog and Opinion's `GET /market?status=resolved`. Predict.fun's
catalog supports a status filter, but the exact terminal-status vocabulary and
winning-outcome fields must be checked against the live schema before a
backfiller is treated as canonical. Historical endpoints and terminal outcome
semantics for Limitless and Myriad still need venue-specific verification. Do
not infer a result from a final order-book price when an authoritative
resolution is unavailable.

## Unit of analysis

The denominator is a **verified equivalent event group for one venue
combination**, not a contract pair produced by an embedding search. One event
is counted at most once for `(Polymarket, Opinion)`, once for
`(Polymarket, Opinion, Predict.fun)`, and so on. A triple or larger combination
is included only when every pair is independently verified (a clique). This
prevents a weak transitive match from turning A≈B and B≈C into an unreviewed
A≈C claim.

The workflow deliberately separates three questions:

1. Embeddings retrieve plausible cross-venue candidates.
2. A verifier, blinded to eventual outcomes, decides exact semantic identity
   and whether YES/NO polarity is the same or inverted.
3. Only accepted equivalences are allowed to expose and compare resolutions.

`void` and `unknown` resolutions remain visible in exclusion counts but never
enter a binary convergence denominator. The report includes Wilson 95%
confidence intervals and separate convergence/divergence rates for every
observed pair, triple, and larger venue combination.

## Input contract

Input is UTF-8 JSONL, one object per resolved contract:

```json
{"venue":"polymarket","contract_id":"0xabc","title":"Will X happen by 2027?","description":"...","rules":"Exact resolution rules...","close_time":"2027-01-01T00:00:00Z","resolved_time":"2027-01-02T12:00:00Z","resolution_source":"https://authority.example/data","resolution":"yes","source_url":"https://venue.example/market/0xabc","metadata":{"catalog_snapshot":"sha256:..."}}
```

Required fields are `venue`, `contract_id`, `title`, `rules`, and `resolution`.
Resolution is `yes`, `no`, `void`, or `unknown`. Preserve the venue payload,
retrieval time, and content hash outside this derived table; `metadata` is for
provenance pointers, not a substitute for raw evidence.

## Run a pilot

Install the optional approximate-nearest-neighbor dependencies for a large
run. The brute-force fallback is intentionally limited to 20,000 contracts.

```text
pip install -e .[dev,convergence]
rika-convergence --database data/convergence/study.sqlite3 init
rika-convergence --database data/convergence/study.sqlite3 ingest resolved-contracts.jsonl
rika-convergence --database data/convergence/study.sqlite3 embed \
  --model text-embedding-3-small --dimensions 512
rika-convergence --database data/convergence/study.sqlite3 candidates \
  --model text-embedding-3-small --dimensions 512 --top-k 40 \
  --minimum-similarity 0.72
```

The embedding command reads `OPENAI_API_KEY`, batches 128 texts per request,
and caches vectors by semantic-text hash. The defaults keep the title,
description, full rules, close time, and resolution source in the embedding.
Tune `top-k` and the similarity threshold against labeled retrieval recall;
they are starting values, not scientific constants.

For a DeepSeek-compatible verifier, keep the key in an environment variable:

```text
rika-convergence --database data/convergence/study.sqlite3 verify \
  --model deepseek-chat --base-url https://api.deepseek.com/v1 \
  --api-key-env DEEPSEEK_API_KEY --concurrency 16
```

The endpoint is configurable for another OpenAI-compatible provider. Requests
retry transient failures and commit each verdict, so rerunning resumes. If a
provider does not implement `response_format={"type":"json_object"}`, add
`--no-response-format`.

For offline review, another batch system, or a human gold set:

```text
rika-convergence --database data/convergence/study.sqlite3 \
  export-candidates data/convergence/blind-candidates.jsonl \
  --limit 10000 --diverse-left
rika-convergence --database data/convergence/study.sqlite3 \
  import-verdicts reviewed.jsonl --model human:reviewer-id
```

The export contains semantic fields and similarity but intentionally omits
resolutions. Imported verdict lines require `left_key`, `right_key`, `verdict`,
`confidence`, and `reason`. Valid verdicts are `equivalent`, `inverse`,
`not_equivalent`, and `ambiguous`.

`--diverse-left` prioritizes each source contract's best candidate before any
source receives a second candidate. Use it for a breadth-first pilot so dense
market families do not consume most of the verification budget.

Finally:

```text
rika-convergence --database data/convergence/study.sqlite3 report \
  --verifier-model deepseek-chat --minimum-confidence 0.80 \
  --output data/convergence/report.json
```

For historical comparisons, `convergence_backfill --align-window` first clips
both catalogs to the requested bounds and then uses the intersection of their
observed terminal-time ranges. The manifest records the requested bounds, each
venue's observed range, and the effective shared window; contracts outside the
true overlap are never ingested into the aligned study.

## Scale and validity gates

Start with a 10,000-equivalent-event pilot, but retrieve and review enough
negative candidates to estimate false negatives. At 10,000 observations, the
worst-case 95% half-width is about 0.98 percentage points; at a true 99%
convergence rate it is about 0.20 points. With zero observed divergences, the
Wilson upper bound on divergence is about 0.038% at 10,000 and 0.0038% at
100,000. Moving to 100,000 is valuable only after matching quality is shown to
be stable.

Before treating a rate as empirical evidence:

- Hand-label a stratified gold set across every venue pair, similarity band,
  contract category, contract age, same/inverse polarity, and model verdict.
- Measure candidate-retrieval recall separately from verifier precision and
  recall. High verifier agreement cannot recover equivalent pairs the
  embedding index never retrieved.
- Double-review every apparent divergence against preserved venue rules and
  authoritative resolution evidence. Report genuine venue disagreement,
  differently worded rules, data corrections, and parser errors separately.
- Pin embedding/verifier model identifiers, prompt version, source snapshots,
  thresholds, and code revision. Do not silently mix reruns using different
  adjudicators.
- Report coverage: resolved contracts ingested per venue, embedding failures,
  candidate count, accepted equivalences, exclusions, and event count for each
  venue combination. A high convergence rate with low overlap is not a strong
  platform-wide claim.
- Compute time/category-stratified rates before a pooled headline. Platform
  market mix and shared resolution sources can otherwise dominate the result.

For OpenAI-hosted offline work, the official Batch API supports embeddings and
model requests, offers a 50% cost discount, uses a separate rate-limit pool,
and currently accepts up to 50,000 requests per batch (also at most 50,000
embedding inputs). Batch output order is not stable, so retain pair IDs rather
than joining by row position. See the official [Batch API guide](https://developers.openai.com/api/docs/guides/batch)
and [Embeddings reference](https://developers.openai.com/api/reference/resources/embeddings/methods/create).
