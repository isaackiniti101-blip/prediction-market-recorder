# Operations guide

This guide covers deployment of the recorder as an evidence service. It does
not authorize bypassing venue limits, redistribute venue data, or turn a
best-effort public feed into a completeness guarantee.

## Preflight

1. Copy .env.example to .env and restrict the file to the service account.
2. Start with RIKA_VENUES=polymarket and RIKA_CRYPTO_ONLY=true.
3. Leave Azure archival and local deletion disabled.
4. Validate configuration without making venue connections:

       rika-recorder --validate-config

   With Compose:

       docker compose run --rm recorder --validate-config

5. Confirm the data volume has enough free space for at least two expected
   upload/recovery windows.

Market selection is enforced before subscriptions and snapshots for all four
venues. Use RIKA_MARKET_ALLOWLIST_JSON for a small canary and keep
RIKA_MAX_MARKETS_PER_VENUE bounded. When an allowlist is present, an enabled
venue omitted from it selects zero markets; this is intentionally fail-closed.
Set RIKA_ALLOW_UNBOUNDED_MARKETS=true only after an explicit production review.

## Credentials

Opinion and Predict.fun require their API keys when enabled. The current
Limitless public-data adapter does not use LIMITLESS_API_KEY.

AZURE_STORAGE_CONNECTION_STRING contains an account key with broad storage
access. The current recorder requires a connection string and does not yet
support managed identity. Store all secrets in a deployment secret manager and
inject them as environment variables at runtime. Do not bake them into an
image, Compose file, shell history, support bundle, or Git.

Environment variables are visible to sufficiently privileged host and container
administrators. Treat Docker inspect access as secret access. Restrict .env
permissions, rotate leaked credentials, and use a dedicated storage account for
this recorder.

Opinion authenticates its WebSocket with an API key query parameter. The
adapter keeps the key out of its stored URL and log messages, but upstream
proxies and packet/debug tooling can still log request URLs. Disable URL-level
debug logging and redact apikey in infrastructure telemetry.

The Bicep template keeps shared-key authentication enabled because the recorder
uses a connection string. It disables anonymous blob access, but its default
network endpoint is public. Authentication and TLS do not make that endpoint a
private endpoint. For private networking, provision VNet integration, private
DNS, and a Storage private endpoint separately, then deploy with
publicNetworkAccess=Disabled.

## Clock discipline

The recorder stores time.time_ns and time.monotonic_ns at receipt. Nanosecond
fields provide representation resolution, not clock accuracy.

Containers inherit the host clock and cannot repair host drift. Before launch:

- synchronize the VM/host with a trusted NTP service;
- verify synchronization after boot and periodically thereafter;
- export clock offset, synchronization state, and last successful sync as
  external metrics; and
- alert on loss of synchronization or an offset that exceeds the latency
  claims made by the game.

On Linux, inspect timedatectl and the active chrony/systemd-timesyncd status. On
Windows, inspect W32Time status and offset. Use the mechanism supported by the
chosen Azure VM image.

Monotonic timestamps order events only within one process lifetime. They cannot
order different collectors or survive a restart. Cross-host comparisons must
carry measured clock uncertainty; never use receive timestamps alone to award a
sub-millisecond race.

## Azure deployment

Validate and deploy at resource-group scope:

    az deployment group validate       --resource-group RIKA_RESOURCE_GROUP       --template-file infra/main.bicep       --parameters storageAccountName=UNIQUELOWERCASE123

    az deployment group create       --resource-group RIKA_RESOURCE_GROUP       --template-file infra/main.bicep       --parameters storageAccountName=UNIQUELOWERCASE123

The template defaults to Standard_LRS, 14-day deletion, no Cool transition, and
an authenticated public network endpoint. LRS is not zone-redundant. Select ZRS
or GRS only after checking regional availability and cost.

After deployment, retrieve the connection string through an approved secret
workflow and place it in the runtime secret store. Do not paste command output
into tickets or logs.

Local Bicep validation for this revision used Azure CLI/Bicep 0.45.15. Docker
Compose validation was not available in the development environment.

## One-terabyte target and retention

Neither Azure Storage nor this template enforces a rolling 1 TB cap. The
management policy deletes by blob age, and Azure applies lifecycle policies
asynchronously. A named Docker volume also has no built-in size cap.

Measure compressed closed-segment bytes for at least 24 representative hours:

    daily_GiB = compressed_bytes_written / observation_days / 2^30
    estimated_days_at_1TiB = 1024 / daily_GiB

Set rawRetentionDays below the estimate with headroom for bursts, lifecycle lag,
and local upload backlog. Recalculate after enabling each venue. If a strict
byte ceiling is mandatory, add an external capacity controller; it is not
implemented here.

Storage capacity is only part of the bill. Check the current Azure pricing
calculator for the selected region and redundancy, including:

- GiB-month capacity by access tier;
- write, create, list, read, and lifecycle transactions;
- Cool-tier retrieval and data operations;
- network egress;
- replication; and
- minimum storage-duration or early-deletion charges.

Cool transition is opt-in because short rolling retention can cost more after
minimum-duration charges. If enabled, ensure deletion occurs after the current
Cool minimum residence period measured from the transition, not merely after
blob creation. Re-check Azure terms rather than relying on a fixed number in
this repository.

## Canary-to-production rollout

### Stage 0: offline validation

- Build the image and run --validate-config.
- Verify the container runs as UID 10001 with a read-only root filesystem and a
  writable /data volume.
- Confirm .env is ignored by Git and absent from the image.
- Record the exact image digest and configuration revision.

### Stage 1: local single-venue canary

- Run Polymarket crypto-only with Azure disabled for at least one hour.
- Verify new .ndjson.zst files can be replayed and no completed files retain the
  .partial suffix.
- Send SIGTERM and confirm a final closed segment appears before exit.
- Measure compressed GiB/day, CPU, memory, reconnect frequency, and disk write
  latency.

### Stage 2: Azure canary without deletion

- Enable AZURE_STORAGE_CONNECTION_STRING with
  RIKA_DELETE_LOCAL_AFTER_UPLOAD=false.
- Keep one venue.
- Verify blob path, size, SHA-256 metadata, record counts, and lifecycle prefix.
- Interrupt networking and confirm uploader failure stops the pipeline while
  the local segment remains.
- Restore service and reconcile stranded local files before continuing. The
  current process does not automatically enqueue closed files from a prior run.

### Stage 3: credentialed venues individually

- Obtain each key through the official process and confirm WebSocket connection
  and subscription limits with the venue.
- Enable Opinion alone, then Predict.fun alone, before combining venues.
- For Opinion, confirm that raw diffs are present but canonical depth uses only
  unverified REST snapshots.
- Hold each venue for a representative peak period and update the capacity
  estimate.

### Stage 4: combined production

- Add one venue at a time.
- Keep local deletion disabled until restart, Azure conflict, and restore
  procedures have been exercised.
- Confirm the host clock monitor, disk alerts, process restart policy, and Azure
  lifecycle alerts are active.
- Only then consider RIKA_DELETE_LOCAL_AFTER_UPLOAD=true. This removes a closed
  file after a successful or metadata-verified upload; it does not protect
  against later account deletion or lifecycle misconfiguration.

## Monitoring and alerts

At minimum monitor:

- process/container running state and restart count;
- age of the newest closed segment per venue;
- count and age of .partial files;
- local free bytes and inode/file count;
- segment creation rate and compressed bytes/day;
- Azure upload failures and age of the newest blob;
- recorder queue pressure if metrics are added;
- venue reconnect/control epochs and message silence; and
- host clock sync state and offset.

A running process is not sufficient. Alert when a venue stops producing data,
when Azure stops advancing while local files grow, or when the newest segment
age exceeds the expected quiet-market interval.

## Shutdown, crash, and recovery

Compose sends SIGTERM and allows two minutes for collectors to stop, the
recorder to drain its queue, segments to close, and Azure uploads to finish.
Large backlogs can exceed that window; size it from measured shutdown time.

A clean shutdown leaves closed .ndjson.zst files. A hard crash may leave a
.partial file. Never upload, compact, or delete a partial automatically. Copy it
for forensic inspection and test Zstandard decompression before deciding
whether any complete frames are recoverable.

On upload failure the supervisor stops and preserves the local closed segment.
Before restart, inventory local closed files versus Azure blobs. Because startup
does not rescan old segments for upload, use an explicit, audited recovery
procedure and verify byte hashes before deleting local copies.

Test restoration by downloading a sample blob, verifying its SHA-256 against
blob metadata, replaying it, and comparing record count and payload bytes with
the retained local source.
