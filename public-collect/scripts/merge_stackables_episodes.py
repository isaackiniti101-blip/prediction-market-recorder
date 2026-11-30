#!/usr/bin/env python3
"""Merge fleet stackables shard outputs."""
from __future__ import annotations

import argparse
import importlib.util
import json
import re
import sys
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path


def load_stack():
    path = Path(__file__).resolve().parent / "stackables_study.py"
    spec = importlib.util.spec_from_file_location("stackables_study", path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    assert spec.loader
    spec.loader.exec_module(mod)
    return mod


def list_episode_blobs(base: str, prefix: str, sas: str) -> list[str]:
    sas = sas.lstrip("?")
    prefix = prefix.strip("/")
    marker = ""
    names: list[str] = []
    while True:
        url = (
            f"{base}?restype=container&comp=list"
            f"&prefix={urllib.parse.quote(prefix + '/')}&maxresults=5000&{sas}"
        )
        if marker:
            url += f"&marker={urllib.parse.quote(marker)}"
        xml = urllib.request.urlopen(url, timeout=120).read().decode()
        names += re.findall(r"<Name>([^<]+)</Name>", xml)
        m = re.search(r"<NextMarker>([^<]*)</NextMarker>", xml)
        marker = m.group(1) if m and m.group(1) else ""
        if not marker:
            break
    return [n for n in names if n.endswith("-episodes.jsonl")]


def fetch(url: str, attempts: int = 8) -> bytes:
    last = None
    for i in range(1, attempts + 1):
        try:
            return urllib.request.urlopen(url, timeout=300).read()
        except Exception as exc:  # noqa: BLE001
            last = exc
            print(f"fetch_retry {i}/{attempts}: {exc}", flush=True)
            time.sleep(min(60, 2**i))
    raise RuntimeError(f"fetch failed: {last}")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument(
        "--blob-base",
        default="https://STORAGE_ACCOUNT.blob.core.windows.net/CONTAINER",
    )
    ap.add_argument("--prefix", default="results/stackables")
    ap.add_argument("--sas-file", type=Path, default=Path("data/stackables-offload-sas.txt"))
    ap.add_argument("--output-dir", type=Path, required=True)
    ap.add_argument(
        "--max-shard-index",
        type=int,
        default=1077,
        help="Keep only shard-XXX with XXX <= this (drop stray fleet leftovers).",
    )
    args = ap.parse_args()

    smod = load_stack()
    tmod = smod._load_temporal()
    sas = args.sas_file.read_text().strip().lstrip("?")
    names = sorted(list_episode_blobs(args.blob_base, args.prefix, sas))
    if args.max_shard_index is not None and args.max_shard_index >= 0:
        kept = []
        for name in names:
            m = re.search(r"shard-(\d+)", name)
            if m and int(m.group(1)) <= args.max_shard_index:
                kept.append(name)
        print(
            f"episode_shards_raw={len(names)} kept_le_{args.max_shard_index}={len(kept)}",
            flush=True,
        )
        names = kept
    else:
        print(f"episode_shards={len(names)}", flush=True)
    args.output_dir.mkdir(parents=True, exist_ok=True)
    out_ep = args.output_dir / "episodes.jsonl"
    with out_ep.open("w", encoding="utf-8") as fh:
        for i, name in enumerate(names, 1):
            data = fetch(f"{args.blob_base.rstrip('/')}/{name}?{sas}").decode()
            for line in data.splitlines():
                if line.strip():
                    fh.write(line + "\n")
            if i % 50 == 0 or i == len(names):
                print(f"merged {i}/{len(names)}", flush=True)

    episodes = []
    with out_ep.open(encoding="utf-8") as fh:
        for line in fh:
            if line.strip():
                episodes.append(smod.StackEpisode(**json.loads(line)))

    asof = int(time.time())
    if episodes:
        asof = max(
            [e.end_ts for e in episodes if e.end_ts]
            + [e.form_ts for e in episodes]
            + [asof]
        )
    summary = {
        "study": "stackables_floor_cover_v1",
        "episode_shards_merged": len(names),
        "asof_date": datetime.fromtimestamp(asof, tz=timezone.utc).isoformat(),
        **smod.summarize(episodes, asof=asof, mod=tmod),
    }
    (args.output_dir / "summary.json").write_text(
        json.dumps(summary, indent=2) + "\n", encoding="utf-8"
    )
    print(json.dumps(summary, indent=2), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
