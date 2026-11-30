#!/usr/bin/env python3
"""Compute PMF-relevant metrics from NegRisk bag shard JSONL."""

from __future__ import annotations

import argparse
import json
from collections import Counter
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any


def _dec(value: Any) -> Decimal:
    try:
        return Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        return Decimal(0)


def summarize(input_dir: Path) -> dict[str, Any]:
    records: list[dict[str, Any]] = []
    metas: list[dict[str, Any]] = []
    for path in sorted(input_dir.glob("shard-*.jsonl")):
        for line in path.read_text(encoding="utf-8").splitlines():
            if line.strip():
                records.append(json.loads(line))
    # also accept nested download-batch layout
    for path in sorted(input_dir.glob("**/shard-*.jsonl")):
        if path.parent == input_dir:
            continue
        for line in path.read_text(encoding="utf-8").splitlines():
            if line.strip():
                records.append(json.loads(line))
    for path in sorted(input_dir.rglob("shard-*.meta.json")):
        metas.append(json.loads(path.read_text(encoding="utf-8")))

    # de-dupe by item_id keeping last
    by_id: dict[str, dict[str, Any]] = {}
    for row in records:
        key = str(row.get("item_id") or row.get("wallet") or id(row))
        by_id[key] = row
    records = list(by_id.values())

    bag_rows: list[dict[str, Any]] = []
    exit_counts: Counter[str] = Counter()
    event_slugs: Counter[str] = Counter()
    errors = 0
    http_429 = 0
    forbid = 0
    for row in records:
        err = str(row.get("error") or "")
        if err:
            errors += 1
            low = err.lower()
            if "429" in low or "rate" in low:
                http_429 += 1
            if "403" in low or "forbid" in low or "cloudflare" in low or "captcha" in low:
                forbid += 1
            continue
        for bag in row.get("bags") or []:
            if not isinstance(bag, dict):
                continue
            bag_rows.append(bag)
            exit_counts[str(bag.get("exit_class") or "unknown")] += 1
            slug = str(bag.get("event_slug") or bag.get("slug") or "")
            if slug:
                event_slugs[slug] += 1

    matched_qs = [_dec(b.get("matched_q")) for b in bag_rows]
    edges = [_dec(b.get("edge")) for b in bag_rows]
    marks = [_dec(b.get("mark_value")) for b in bag_rows]
    # PMF lens: inventory that looks like locked floor capacity
    positive_edge = [e for e in edges if e > 0]
    q_ge_10 = [q for q in matched_qs if q >= 10]
    q_ge_100 = [q for q in matched_qs if q >= 100]

    return {
        "wallets_scanned": len(records),
        "errors": errors,
        "http_429_errors": http_429,
        "forbid_or_challenge_errors": forbid,
        "kill_signal": http_429 > 0 or forbid > 0,
        "wallets_with_bags": sum(1 for r in records if int(r.get("bag_count") or 0) > 0),
        "bag_count": len(bag_rows),
        "exit_class_counts": dict(exit_counts),
        "top_events_by_bags": event_slugs.most_common(15),
        # Capital / floor proxies for PMF thesis
        "matched_q_sum": str(sum(matched_qs)),
        "matched_q_p50": str(sorted(matched_qs)[len(matched_qs) // 2] if matched_qs else 0),
        "bags_q_ge_10": len(q_ge_10),
        "bags_q_ge_100": len(q_ge_100),
        "edge_sum": str(sum(edges)),
        "positive_edge_bags": len(positive_edge),
        "positive_edge_sum": str(sum(positive_edge)),
        "mark_value_sum": str(sum(marks)),
        "shard_count": len(metas),
        "elapsed_s_max": max((m.get("elapsed_s") or 0) for m in metas) if metas else 0,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-dir", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--run-id", default="")
    parser.add_argument("--wave", default="")
    args = parser.parse_args()
    summary = summarize(Path(args.input_dir))
    summary["run_id"] = args.run_id
    summary["wave"] = args.wave
    out = Path(args.output)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(summary, indent=2, default=str) + "\n", encoding="utf-8")
    print(json.dumps(summary, indent=2, default=str))
    return 0 if not summary.get("kill_signal") else 3


if __name__ == "__main__":
    raise SystemExit(main())
