#!/usr/bin/env bash
set -euo pipefail

release="/opt/rika/releases/20260720T1925-static-v1"
archive="/tmp/rika-pipeline-static-manifest-v1.tgz"
expected_release_sha="f6b8296f5b422df8b96829550deb8273510fcaf37dba0bf9cd5d51e96b612d69"
expected_manifest_sha="38b1d078030a2db442a6ba35bdd34274d5c449d4e1edc2b3e04305a2c2240535"

/opt/rika/venv/bin/python - <<'PY'
from pathlib import Path

from azure.storage.blob import BlobServiceClient


def runtime_value(name: str) -> str:
    for line in Path("/etc/rika/runtime.env").read_text(encoding="utf-8").splitlines():
        key, separator, value = line.partition("=")
        if separator and key == name:
            return value
    raise RuntimeError(f"missing {name} in /etc/rika/runtime.env")


service = BlobServiceClient.from_connection_string(
    runtime_value("AZURE_STORAGE_CONNECTION_STRING")
)
data = service.get_blob_client(
    "bootstrap", "releases/rika-pipeline-static-manifest-v1.tgz"
).download_blob().readall()
with open("/tmp/rika-pipeline-static-manifest-v1.tgz", "wb") as handle:
    handle.write(data)
PY

printf '%s  %s\n' "$expected_release_sha" "$archive" | sha256sum -c -
test ! -e "$release"
install -d -m 0755 "$release"
tar -xzf "$archive" -C "$release"

/opt/rika/venv/bin/pip install --no-deps --force-reinstall "$release"

test ! -e /opt/rika/app.pre-static-v1
mv /opt/rika/app /opt/rika/app.pre-static-v1
ln -s "$release" /opt/rika/app

install -d -o root -g rika -m 0750 /etc/rika
install -o root -g rika -m 0640 \
    "$release/deploy/polymarket-markets.json" \
    /etc/rika/polymarket-markets.json
printf '%s  %s\n' "$expected_manifest_sha" /etc/rika/polymarket-markets.json | sha256sum -c -

sed -i '/^RIKA_POLYMARKET_MANIFEST_PATH=/d' /etc/rika/runtime.env
printf '%s\n' \
    'RIKA_POLYMARKET_MANIFEST_PATH=/etc/rika/polymarket-markets.json' \
    >> /etc/rika/runtime.env
chmod 0600 /etc/rika/runtime.env

export RIKA_VENUES=polymarket
export RIKA_CRYPTO_ONLY=true
export RIKA_MAX_MARKETS_PER_VENUE=200
export RIKA_ALLOW_UNBOUNDED_MARKETS=false
export RIKA_SHARD_COUNT=4
export RIKA_POLYMARKET_MANIFEST_PATH=/etc/rika/polymarket-markets.json
unset AZURE_STORAGE_CONNECTION_STRING

RIKA_SHARD_INDEX=0 /opt/rika/venv/bin/rika-recorder --validate-config

/opt/rika/venv/bin/python - <<'PY'
import asyncio
import json
import os

from rika_pipeline.cli import build_adapters
from rika_pipeline.config import Settings

shards = []
for index in range(4):
    os.environ["RIKA_SHARD_INDEX"] = str(index)
    adapter = build_adapters(Settings.from_env())[0]
    discovered = asyncio.run(adapter.discover())
    shards.append({market.market_id for market in discovered})

assert sum(map(len, shards)) == 200
assert len(set().union(*shards)) == 200
assert all(
    shards[left].isdisjoint(shards[right])
    for left in range(4)
    for right in range(left)
)
print(
    json.dumps(
        {
            "counts": [len(shard) for shard in shards],
            "total": sum(map(len, shards)),
            "unique": len(set().union(*shards)),
        },
        sort_keys=True,
    )
)
PY
