# Azure-only regional collectors

The subscription-scoped `multi-region.bicep` deployment creates two collector
resource groups and launches their regional modules concurrently:

- `northeurope` — Azure North Europe (Ireland)
- `uksouth` — Azure UK South (London)

Each region receives one `Standard_D2ds_v5` Ubuntu VM with a static public IP,
no inbound NSG rules, managed identity, local temporary-disk buffering, and four
concurrent Docker shard workers. Azure Blob uploads happen only after a segment
closes.

Prerequisites:

1. Build the recorder container and publish it to a registry accessible without
   interactive login from both VMs.
2. Create one existing Azure Key Vault with RBAC enabled.
3. Store a dotenv file in secret `rika-runtime-env`; include storage and venue
   credentials but omit region/shard values because Bicep supplies them.
4. Provide an OpenSSH public key. The NSGs expose no inbound port; use Azure Run
   Command for management unless you deliberately add private connectivity.

Run `scripts/deploy_parallel_azure.ps1`. Azure Resource Manager executes the
North Europe and UK South modules in parallel, so the benchmark is not split
across changing market conditions.

Validate host clocks with Run Command:

```text
chronyc tracking
cat /var/log/rika-chrony-tracking.txt
```

Download the two region-specific Blob prefixes and compare exact matching
frames with `scripts/compare_regions.py`.
