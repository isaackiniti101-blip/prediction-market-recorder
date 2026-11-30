"""Task plugin protocol for public venue collection."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Protocol


@dataclass(frozen=True)
class WorkItem:
    """One unit of work; ``item_id`` is the shard key."""

    item_id: str
    payload: dict[str, Any] = field(default_factory=dict)


@dataclass
class TaskContext:
    shard_index: int
    shard_count: int
    config: dict[str, Any]
    http_min_interval_s: float = 0.05


class Task(Protocol):
    name: str

    def discover(self, ctx: TaskContext) -> list[WorkItem]:
        """Return the full work universe (workers filter by shard)."""

    def run_item(self, item: WorkItem, ctx: TaskContext) -> dict[str, Any]:
        """Execute one item; return a JSON-serializable record."""

    def reduce(self, records: list[dict[str, Any]], ctx: TaskContext) -> dict[str, Any]:
        """Optional rollup over merged records."""
