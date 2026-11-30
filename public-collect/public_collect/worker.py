"""Shard worker: discover or load manifest, filter, run, write JSONL."""

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any

from .shard import belongs_to_shard
from .tasks import get_task
from .tasks.base import TaskContext, WorkItem


def _load_manifest(path: Path) -> list[WorkItem]:
    items: list[WorkItem] = []
    with path.open(encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            row = json.loads(line)
            items.append(
                WorkItem(item_id=str(row["item_id"]), payload=dict(row.get("payload") or {}))
            )
    return items


def _wallets_already_written(output_dir: Path, shard_index: int) -> set[str]:
    """Resume helper: wallets already present in prior part/jsonl outputs."""
    done: set[str] = set()
    patterns = (
        f"shard-{shard_index:03d}.jsonl",
        f"shard-{shard_index:03d}.jsonl.ready",
        f"shard-{shard_index:03d}-part-*.jsonl",
        f"shard-{shard_index:03d}-part-*.jsonl.ready",
        f"shard-{shard_index:03d}-part-*.jsonl.gz",
    )
    paths: list[Path] = []
    for pat in patterns:
        paths.extend(output_dir.glob(pat))
    for path in paths:
        try:
            if path.name.endswith(".jsonl.gz"):
                import gzip

                fh_ctx = gzip.open(path, "rt", encoding="utf-8")
            else:
                fh_ctx = path.open("rt", encoding="utf-8")
            with fh_ctx as fh:
                for line in fh:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        row = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    wallet = str(row.get("wallet") or row.get("item_id") or "")
                    if wallet:
                        done.add(wallet.lower())
        except OSError:
            continue
    return done


def _next_part_index(output_dir: Path, shard_index: int) -> int:
    existing = list(output_dir.glob(f"shard-{shard_index:03d}-part-*.jsonl*"))
    max_idx = -1
    for path in existing:
        name = path.name
        try:
            mid = name.split("-part-", 1)[1]
            num = int(mid.split(".", 1)[0])
            max_idx = max(max_idx, num)
        except (IndexError, ValueError):
            continue
    return max_idx + 1


def write_manifest(
    task_name: str,
    config: dict[str, Any],
    output: Path,
    *,
    bake_config_path: Path | None = None,
) -> tuple[int, dict[str, Any]]:
    """Write work universe JSONL. Optionally bake task config (e.g. event_specs)."""
    task = get_task(task_name)
    working = dict(config)
    ctx = TaskContext(shard_index=0, shard_count=1, config=working)
    items = task.discover(ctx)  # type: ignore[attr-defined]
    bake = getattr(task, "bake_config", None)
    if callable(bake):
        working.update(bake(ctx))
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", encoding="utf-8") as fh:
        for item in items:
            fh.write(
                json.dumps({"item_id": item.item_id, "payload": item.payload}, default=str)
                + "\n"
            )
    if bake_config_path is not None:
        bake_config_path.parent.mkdir(parents=True, exist_ok=True)
        bake_config_path.write_text(
            json.dumps(working, indent=2, default=str) + "\n", encoding="utf-8"
        )
    return len(items), working


def run_shard(
    *,
    task_name: str,
    shard_index: int,
    shard_count: int,
    output_dir: Path,
    config: dict[str, Any] | None = None,
    manifest_path: Path | None = None,
    http_min_interval_s: float = 0.05,
) -> dict[str, Any]:
    config = dict(config or {})
    task = get_task(task_name)
    ctx = TaskContext(
        shard_index=shard_index,
        shard_count=shard_count,
        config=config,
        http_min_interval_s=http_min_interval_s,
    )
    if manifest_path is not None:
        universe = _load_manifest(manifest_path)
    else:
        universe = task.discover(ctx)  # type: ignore[attr-defined]

    mine = [
        item
        for item in universe
        if belongs_to_shard(item.item_id, shard_index=shard_index, shard_count=shard_count)
    ]

    output_dir.mkdir(parents=True, exist_ok=True)
    # Promote any leftover monolithic shard jsonl into a ready part for offload.
    legacy = output_dir / f"shard-{shard_index:03d}.jsonl"
    if legacy.exists() and legacy.stat().st_size > 0:
        part0 = output_dir / f"shard-{shard_index:03d}-part-00000.jsonl.ready"
        if not part0.exists():
            legacy.rename(part0)

    already = _wallets_already_written(output_dir, shard_index)
    if already:
        before = len(mine)
        mine = [item for item in mine if item.item_id.lower() not in already]
        print(
            f"resume skip_already_written={before - len(mine)} remaining={len(mine)}",
            flush=True,
        )

    rotate_bytes = int(
        config.get("rotate_bytes")
        or os.environ.get("PC_ROTATE_BYTES")
        or (64 * 1024 * 1024)
    )
    part_idx = _next_part_index(output_dir, shard_index)
    started = time.time()
    written = 0
    errors = 0
    parts_closed = 0
    meta_path = output_dir / f"shard-{shard_index:03d}.meta.json"

    def _open_part(idx: int):
        path = output_dir / f"shard-{shard_index:03d}-part-{idx:05d}.jsonl"
        return path, path.open("w", encoding="utf-8")

    out_path, fh = _open_part(part_idx)
    bytes_in_part = 0
    try:
        for item in mine:
            try:
                record = task.run_item(item, ctx)  # type: ignore[attr-defined]
                record["_shard_index"] = shard_index
            except Exception as exc:  # noqa: BLE001 — isolate item failures
                errors += 1
                record = {
                    "task": task_name,
                    "item_id": item.item_id,
                    "error": f"{type(exc).__name__}: {exc}",
                    "_shard_index": shard_index,
                }
            line = json.dumps(record, default=str) + "\n"
            fh.write(line)
            fh.flush()
            written += 1
            bytes_in_part += len(line.encode("utf-8"))

            if bytes_in_part >= rotate_bytes:
                fh.close()
                ready = Path(str(out_path) + ".ready")
                out_path.rename(ready)
                parts_closed += 1
                part_idx += 1
                out_path, fh = _open_part(part_idx)
                bytes_in_part = 0
    finally:
        fh.close()
        # Finalize trailing part even if small so offload can pick it up at end.
        if out_path.exists() and out_path.stat().st_size > 0:
            ready = Path(str(out_path) + ".ready")
            if not ready.exists():
                out_path.rename(ready)
                parts_closed += 1

    meta = {
        "task": task_name,
        "shard_index": shard_index,
        "shard_count": shard_count,
        "universe_size": len(universe),
        "assigned": len(mine) + len(already),
        "skipped_already_written": len(already),
        "written": written,
        "parts_closed": parts_closed,
        "rotate_bytes": rotate_bytes,
        "errors": errors,
        "elapsed_s": round(time.time() - started, 3),
        "config": {
            k: config[k]
            for k in (
                "activity_mode",
                "activity_limit",
                "activity_persist",
                "positions_persist",
                "event_slug_count",
            )
            if k in config
        },
        "manifest": str(manifest_path) if manifest_path else None,
        "output_dir": str(output_dir),
    }
    meta_path.write_text(json.dumps(meta, indent=2) + "\n", encoding="utf-8")
    return meta
