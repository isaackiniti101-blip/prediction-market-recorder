#!/usr/bin/env bash
set -euo pipefail

unit=rika-limitless.service
active="$(systemctl show "$unit" --property=ActiveState --value)"
restarts="$(systemctl show "$unit" --property=NRestarts --value)"
[[ "$active" == "active" ]]
[[ "$restarts" == "0" ]]

mapfile -d '' partials < <(find /mnt/rika-limitless -type f -name '*.partial' -print0)
[[ "${#partials[@]}" -eq 1 ]]
old_partial="$(find /mnt/rika-limitless -type f -name '*.partial' ! -newermt '3 minutes ago' -print -quit)"
[[ -z "$old_partial" ]]

/opt/rika/venv/bin/python - <<'PY'
from __future__ import annotations

import hashlib
import json
import pathlib
from collections import Counter

from azure.storage.blob import BlobServiceClient

from rika_pipeline.replay import iter_segment


def runtime_value(name: str, default: str | None = None) -> str:
    for line in pathlib.Path("/etc/rika/runtime.env").read_text(encoding="utf-8").splitlines():
        key, separator, value = line.partition("=")
        if separator and key == name:
            return value
    if default is not None:
        return default
    raise RuntimeError(f"missing {name}")


service = BlobServiceClient.from_connection_string(
    runtime_value("AZURE_STORAGE_CONNECTION_STRING")
)
container = service.get_container_client(
    runtime_value("RIKA_AZURE_CONTAINER", "market-events")
)
prefix = "raw/westeurope/rika-westeurope-limitless/shard-000/limitless/"
blobs = list(container.list_blobs(name_starts_with=prefix, include=["metadata"]))
assert blobs, f"no blobs under {prefix}"
selected = max(blobs, key=lambda blob: (blob.last_modified, blob.name))
data = container.get_blob_client(selected.name).download_blob().readall()
metadata = {str(k).lower(): str(v) for k, v in (selected.metadata or {}).items()}
digest = hashlib.sha256(data).hexdigest()
assert digest == metadata["sha256"]

sample = pathlib.Path("/tmp/rika-limitless-live-v1.ndjson.zst")
sample.write_bytes(data)
records = list(iter_segment(sample))
assert len(records) == int(metadata["records"])
assert records
sources = Counter(str(record.get("metadata", {}).get("source")) for record in records)
markets = {record.get("market_id") for record in records if record.get("market_id")}
print(
    json.dumps(
        {
            "service": "active",
            "restarts": 0,
            "blobs": len(blobs),
            "blob": selected.name,
            "size": len(data),
            "sha256": digest,
            "records": len(records),
            "unique_markets": len(markets),
            "sources": dict(sources),
        },
        sort_keys=True,
    )
)
PY
