#!/usr/bin/env bash
set -euo pipefail

unit=rika-myriad.service
active="$(systemctl show "$unit" --property=ActiveState --value)"
restarts="$(systemctl show "$unit" --property=NRestarts --value)"
[[ "$active" == "active" ]]
[[ "$restarts" == "0" ]]

mapfile -d '' partials < <(find /mnt/rika-myriad -type f -name '*.partial' -print0)
[[ "${#partials[@]}" -eq 1 ]]
old_partial="$(find /mnt/rika-myriad -type f -name '*.partial' ! -newermt '3 minutes ago' -print -quit)"
[[ -z "$old_partial" ]]

/opt/rika/venv/bin/python - <<'PY'
from __future__ import annotations

import hashlib
import json
import pathlib
from collections import Counter

from azure.storage.blob import BlobServiceClient

from rika_pipeline.normalizers import normalize_record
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
container = service.get_container_client(runtime_value("RIKA_AZURE_CONTAINER", "market-events"))
prefix = "raw/westeurope/rika-westeurope-myriad/shard-000/myriad/"
blobs = sorted(
    container.list_blobs(name_starts_with=prefix, include=["metadata"]),
    key=lambda blob: (blob.last_modified, blob.name),
)
assert blobs, f"no blobs under {prefix}"

sources: Counter[str] = Counter()
channels: Counter[str] = Counter()
markets: set[str] = set()
normalized_books = 0
records_total = 0
latest = blobs[-1]
latest_digest = ""
latest_size = 0

for index, blob in enumerate(blobs[-10:]):
    data = container.get_blob_client(blob.name).download_blob().readall()
    metadata = {str(k).lower(): str(v) for k, v in (blob.metadata or {}).items()}
    digest = hashlib.sha256(data).hexdigest()
    assert digest == metadata["sha256"]
    sample = pathlib.Path(f"/tmp/rika-myriad-live-v2-{index}.ndjson.zst")
    sample.write_bytes(data)
    records = list(iter_segment(sample))
    assert len(records) == int(metadata["records"])
    records_total += len(records)
    for record in records:
        source = str(record.get("metadata", {}).get("source"))
        sources[source] += 1
        channel = record.get("metadata", {}).get("channel")
        if channel:
            channels[str(channel).split(":", 1)[0]] += 1
        if record.get("market_id"):
            markets.add(str(record["market_id"]))
        normalized_books += len(normalize_record(record))
    if blob.name == latest.name:
        latest_digest = digest
        latest_size = len(data)

assert sources["rest_snapshot"] > 0
assert sources["websocket"] > 0
assert normalized_books > 0
print(
    json.dumps(
        {
            "service": "active",
            "restarts": 0,
            "blobs": len(blobs),
            "recent_records": records_total,
            "unique_markets": len(markets),
            "sources": dict(sources),
            "channels": dict(channels),
            "normalized_books": normalized_books,
            "latest_blob": latest.name,
            "latest_size": latest_size,
            "latest_sha256": latest_digest,
        },
        sort_keys=True,
    )
)
PY
