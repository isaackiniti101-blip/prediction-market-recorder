# Parallel Azure collection

The distributed runtime partitions one globally selected market universe before
opening venue subscriptions. With `RIKA_MAX_MARKETS_PER_VENUE=200` and
`RIKA_SHARD_COUNT=4`, all workers in a regional replica collectively record 200
markets; they do not each record 200.

Shard assignment uses a versioned BLAKE2 digest of each venue's canonical market
ID. It is independent of Python process randomization, stable across replicas,
and keeps complete Polymarket binary token pairs on the same worker.

## Local or single-host parallel start

Copy `distributed.env.example` to `.env`, choose the region and replica labels,
and run:

```text
docker compose -f compose.parallel.yaml up --build -d
```

The four services start concurrently with fixed indices `0..3`. Each writes to
its own local volume. Durable events include collector, region, replica, shard
count, and shard index. Azure Blob objects use:

```text
raw/<region>/<collector>/shard-NNN/<venue>/YYYY/MM/DD/HH/<segment>
```

## North Europe and UK South in parallel

The subscription-scoped `infra/azure/multi-region.bicep` deployment launches
the `northeurope` and `uksouth` regional modules concurrently. Each module
creates an outbound-only Ubuntu collector VM with managed identity, temporary
local buffering, and the configured number of Docker shard workers. Closed
segments upload asynchronously to Azure Blob Storage.

Prepare an accessible container image, an RBAC-enabled Azure Key Vault, the
runtime dotenv secret, and an OpenSSH public key. Then run:

```text
pwsh scripts/deploy_parallel_azure.ps1 `
  -ContainerImage <registry/image:tag> `
  -KeyVaultResourceGroup <resource-group> `
  -KeyVaultName <vault> `
  -SshPublicKeyPath <public-key-path> `
  -ShardCount 4 `
  -MarketLimit 200
```

The Key Vault secret supplies storage and venue credentials. Region, replica,
collector, and shard values are supplied by the Azure deployment and must not
be duplicated in that secret. See `infra/azure/README.md` for prerequisites and
management guidance.

## Comparing Azure regions

After downloading each region's raw Blob prefix into separate roots:

```text
python scripts/compare_regions.py NORTH_EUROPE_ROOT UK_SOUTH_ROOT \
  --first-label northeurope --second-label uksouth
```

The comparison matches exact payload hashes plus venue timestamps and reports
regional wins and receive-time differences. Negative `first_minus_second`
values mean North Europe received the matching frame earlier.

Clock quality is part of the experiment. Confirm `chronyc tracking` on both
hosts and retain offset/dispersion telemetry. Never infer sub-10 ms regional
advantage from clocks whose uncertainty is larger than the measured difference.

## Current local evidence

A four-shard, 200-market Polymarket canary produced a disjoint distribution of
42, 56, 56, and 46 markets. All shards ran concurrently. Median venue-to-local
receipt measurements stayed between 42.3 and 43.2 ms, showing that sharding did
not remove the present host's baseline path/clock delay. Frame rates were uneven
(6.5 to 104.1 frames/s), so a later activity-weighted shard manifest may improve
load balance without changing regional replication.
