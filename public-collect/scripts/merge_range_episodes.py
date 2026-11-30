#!/usr/bin/env python3
"""Merge fleet shard range-episode outputs and rebuild summary slices."""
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


def load_range():
    path = Path(__file__).resolve().parent / "negrisk_range_study.py"
    spec = importlib.util.spec_from_file_location("negrisk_range_study", path)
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
    ap.add_argument("--prefix", default="results/negrisk-range")
    ap.add_argument(
        "--sas-file", type=Path, default=Path("data/negrisk-range-offload-sas.txt")
    )
    ap.add_argument("--output-dir", type=Path, required=True)
    args = ap.parse_args()

    rmod = load_range()
    tmod = rmod._load_temporal()
    sas = args.sas_file.read_text().strip().lstrip("?")
    names = sorted(list_episode_blobs(args.blob_base, args.prefix, sas))
    print(f"episode_shards={len(names)}", flush=True)
    args.output_dir.mkdir(parents=True, exist_ok=True)
    done_path = args.output_dir / "merged_parts.txt"
    out_ep = args.output_dir / "episodes.jsonl"
    done: set[str] = set()
    if done_path.exists() and out_ep.exists():
        done = {ln.strip() for ln in done_path.read_text().splitlines() if ln.strip()}
        print(f"resume skipped={len(done)}", flush=True)
        ep_mode = "a"
    else:
        ep_mode = "w"
        done_path.write_text("", encoding="utf-8")

    with out_ep.open(ep_mode, encoding="utf-8") as fh, done_path.open(
        "a", encoding="utf-8"
    ) as done_fh:
        for i, name in enumerate(names, 1):
            if name in done:
                continue
            data = fetch(f"{args.blob_base.rstrip('/')}/{name}?{sas}").decode()
            for line in data.splitlines():
                if line.strip():
                    fh.write(line + "\n")
            done_fh.write(name + "\n")
            done_fh.flush()
            fh.flush()
            if i % 50 == 0 or i == len(names):
                print(f"merged {i}/{len(names)}", flush=True)

    episodes = []
    with out_ep.open(encoding="utf-8") as fh:
        for line in fh:
            if line.strip():
                episodes.append(rmod.RangeEpisode(**json.loads(line)))

    asof = int(time.time())
    if episodes:
        asof = max(
            [e.end_ts for e in episodes if e.end_ts]
            + [e.form_ts for e in episodes]
            + [asof]
        )

    ordered_partial = [
        e
        for e in episodes
        if (not e.is_full_bag) and e.axis_kind in {"threshold", "count", "month"}
    ]
    all_partial = [e for e in episodes if not e.is_full_bag]
    full = [e for e in episodes if e.is_full_bag]
    summary = {
        "study": "negrisk_range_strips",
        "episode_shards_merged": len(names),
        "episodes_all": len(episodes),
        "asof_ts": asof,
        "asof_date": datetime.fromtimestamp(asof, tz=timezone.utc).isoformat(),
        "primary_ordered_partial": rmod._slice_summary(
            ordered_partial, asof=asof, mod=tmod
        ),
        "all_partial_catalog_order": rmod._slice_summary(
            all_partial, asof=asof, mod=tmod
        ),
        "full_bag_subset": rmod._slice_summary(full, asof=asof, mod=tmod),
        "notes": [
            "Primary: ordered-axis partial contiguous YES strips (threshold/count/month).",
            "form_q preferred for inventory; peak_q is high-water while strip open.",
        ],
    }
    (args.output_dir / "summary.json").write_text(
        json.dumps(summary, indent=2) + "\n", encoding="utf-8"
    )
    print(json.dumps(summary, indent=2), flush=True)
    print(f"wrote {args.output_dir}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
