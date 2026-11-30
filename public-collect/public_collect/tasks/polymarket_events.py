"""Shard probe: list open Polymarket Gamma events (public, no auth)."""

from __future__ import annotations

from typing import Any

from ..http import get_json
from .base import TaskContext, WorkItem

GAMMA = "https://gamma-api.polymarket.com"


class PolymarketEventsTask:
    name = "polymarket_events"

    def discover(self, ctx: TaskContext) -> list[WorkItem]:
        max_events = int(ctx.config.get("max_events", 200))
        page_size = min(50, max_events)
        offset = 0
        items: list[WorkItem] = []
        while len(items) < max_events:
            batch = get_json(
                f"{GAMMA}/events",
                {
                    "active": "true",
                    "closed": "false",
                    "limit": page_size,
                    "offset": offset,
                },
                min_interval_s=ctx.http_min_interval_s,
            )
            if not isinstance(batch, list) or not batch:
                break
            for row in batch:
                if not isinstance(row, dict):
                    continue
                slug = str(row.get("slug") or row.get("id") or "")
                if not slug:
                    continue
                items.append(
                    WorkItem(
                        item_id=slug,
                        payload={
                            "id": row.get("id"),
                            "slug": slug,
                            "title": row.get("title"),
                            "negrisk": bool(row.get("negRisk") or row.get("enableNegRisk")),
                            "endDate": row.get("endDate"),
                        },
                    )
                )
                if len(items) >= max_events:
                    break
            if len(batch) < page_size:
                break
            offset += page_size
        return items

    def run_item(self, item: WorkItem, ctx: TaskContext) -> dict[str, Any]:
        return {
            "task": self.name,
            "item_id": item.item_id,
            **item.payload,
        }

    def reduce(self, records: list[dict[str, Any]], ctx: TaskContext) -> dict[str, Any]:
        negrisk = sum(1 for r in records if r.get("negrisk"))
        return {
            "task": self.name,
            "events": len(records),
            "negrisk_events": negrisk,
        }
