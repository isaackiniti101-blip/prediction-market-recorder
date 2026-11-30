"""Merge shard JSONL outputs and optional task reduce."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from .tasks import get_task
from .tasks.base import TaskContext


def load_shard_records(input_dir: Path) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    for path in sorted(input_dir.glob("shard-*.jsonl")):
        with path.open(encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                row = json.loads(line)
                if isinstance(row, dict):
                    records.append(row)
    return records


def merge_dir(
    input_dir: Path,
    *,
    task_name: str | None = None,
    config: dict[str, Any] | None = None,
) -> dict[str, Any]:
    records = load_shard_records(input_dir)
    metas = []
    for path in sorted(input_dir.glob("shard-*.meta.json")):
        metas.append(json.loads(path.read_text(encoding="utf-8")))

    inferred_task = task_name
    if inferred_task is None:
        for meta in metas:
            if meta.get("task"):
                inferred_task = str(meta["task"])
                break
        if inferred_task is None and records:
            inferred_task = str(records[0].get("task") or "")

    summary: dict[str, Any] = {
        "records": len(records),
        "shards": len(metas),
        "errors": sum(1 for r in records if r.get("error")),
        "meta": metas,
    }
    if inferred_task:
        task = get_task(inferred_task)
        ctx = TaskContext(shard_index=0, shard_count=1, config=dict(config or {}))
        summary["task"] = inferred_task
        summary["reduce"] = task.reduce(records, ctx)  # type: ignore[attr-defined]
    summary["items"] = records
    return summary
