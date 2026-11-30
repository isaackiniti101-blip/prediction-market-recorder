#!/usr/bin/env bash
set -euo pipefail

sample_path="/tmp/rika-live-sample-v1.ndjson.zst"

for i in 0 1 2 3; do
    unit="rika-recorder@${i}.service"
    active="$(systemctl show "$unit" --property=ActiveState --value)"
    restarts="$(systemctl show "$unit" --property=NRestarts --value)"
    [[ "$active" == "active" ]] || {
        printf 'service is not active: %s state=%s\n' "$unit" "$active" >&2
        exit 1
    }
    [[ "$restarts" =~ ^[0-9]+$ ]] || {
        printf 'service has invalid NRestarts: %s value=%s\n' "$unit" "$restarts" >&2
        exit 1
    }
    printf 'service=%s active=%s NRestarts=%s\n' "$unit" "$active" "$restarts"
done

partial_total=0
for i in 0 1 2 3; do
    root="/mnt/rika/shard-${i}"
    [[ -d "$root" ]] || {
        printf 'missing shard data root: %s\n' "$root" >&2
        exit 1
    }
    mapfile -d '' partials < <(find "$root" -type f -name '*.partial' -print0)
    [[ "${#partials[@]}" -eq 1 ]] || {
        printf 'expected one current partial in %s, found %s\n' \
            "$root" "${#partials[@]}" >&2
        exit 1
    }
    old_partial="$(
        find "$root" -type f -name '*.partial' \
            ! -newermt '3 minutes ago' -print -quit
    )"
    [[ -z "$old_partial" ]] || {
        printf 'partial is older than three minutes: %s\n' "$old_partial" >&2
        exit 1
    }
    partial_total=$((partial_total + ${#partials[@]}))
done
[[ "$partial_total" -eq 4 ]] || {
    printf 'expected exactly four current partials, found %s\n' "$partial_total" >&2
    exit 1
}
printf 'current_partials=%s oldest_allowed=3m\n' "$partial_total"

/opt/rika/venv/bin/python - "$sample_path" <<'PY'
from __future__ import annotations

import hashlib
import json
import pathlib
import sys

from azure.storage.blob import BlobServiceClient

from rika_pipeline.replay import iter_segment


def runtime_value(name: str, default: str | None = None) -> str:
    lines = pathlib.Path("/etc/rika/runtime.env").read_text(encoding="utf-8").splitlines()
    for line in lines:
        key, separator, value = line.partition("=")
        if separator and key == name:
            return value
    if default is not None:
        return default
    raise RuntimeError(f"missing {name} in /etc/rika/runtime.env")


connection_string = runtime_value("AZURE_STORAGE_CONNECTION_STRING")
container_name = runtime_value("RIKA_AZURE_CONTAINER", "market-events")
service = BlobServiceClient.from_connection_string(connection_string)
container = service.get_container_client(container_name)

prefixes = [
    f"raw/westeurope/rika-westeurope-s{index}/shard-{index:03d}"
    for index in range(4)
]
per_shard_blobs = []
all_blobs = []
for prefix in prefixes:
    blobs = list(container.list_blobs(name_starts_with=prefix, include=["metadata"]))
    assert blobs, f"no archived blobs under {prefix}"
    per_shard_blobs.append(len(blobs))
    all_blobs.extend(blobs)

selected = max(all_blobs, key=lambda blob: (blob.last_modified, blob.name))
blob_client = container.get_blob_client(selected.name)
data = blob_client.download_blob().readall()
sample_path = pathlib.Path(sys.argv[1])
sample_path.write_bytes(data)

metadata = {str(key).lower(): str(value) for key, value in (selected.metadata or {}).items()}
expected_sha256 = metadata.get("sha256")
assert expected_sha256, "selected blob has no sha256 metadata"
actual_sha256 = hashlib.sha256(data).hexdigest()
assert actual_sha256 == expected_sha256, "downloaded blob SHA-256 does not match metadata"

expected_records_text = metadata.get("records")
assert expected_records_text is not None, "selected blob has no records metadata"
expected_records = int(expected_records_text)
record_count = 0
first_record = None
for record in iter_segment(sample_path):
    if first_record is None:
        first_record = record
    record_count += 1
assert record_count == expected_records, "replayed record count does not match metadata"
assert first_record is not None, "selected blob contains no records"

print(
    json.dumps(
        {
            "per_shard_counts": per_shard_blobs,
            "blob": selected.name,
            "size": len(data),
            "sha256": actual_sha256,
            "records": record_count,
            "first_venue": first_record.get("venue"),
            "first_kind": first_record.get("kind"),
        },
        sort_keys=True,
    )
)
PY
