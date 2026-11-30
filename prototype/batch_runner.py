"""Budgeted, retrying, resumable model batch execution."""

from __future__ import annotations

import asyncio
import json
import random
import sqlite3
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Awaitable, Callable, Protocol


@dataclass(frozen=True)
class Usage:
    input_tokens: int = 0
    output_tokens: int = 0
    cost_usd: float = 0.0

    @property
    def total_tokens(self) -> int:
        return self.input_tokens + self.output_tokens

    def __add__(self, other: "Usage") -> "Usage":
        return Usage(self.input_tokens + other.input_tokens,
                     self.output_tokens + other.output_tokens,
                     self.cost_usd + other.cost_usd)


@dataclass(frozen=True)
class ModelResult:
    text: str
    usage: Usage


@dataclass(frozen=True)
class BatchJob:
    id: str
    prompt: str
    max_tokens: int
    max_cost_usd: float

    def __post_init__(self) -> None:
        if not self.id or not self.prompt:
            raise ValueError("job id and prompt are required")
        if self.max_tokens < 0 or self.max_cost_usd < 0:
            raise ValueError("job reservations cannot be negative")


@dataclass(frozen=True)
class BudgetLimits:
    max_tokens: int
    max_cost_usd: float


@dataclass(frozen=True)
class RetryPolicy:
    max_attempts: int = 4
    initial_delay_seconds: float = 1.0
    multiplier: float = 2.0
    max_delay_seconds: float = 30.0
    jitter_ratio: float = 0.2


@dataclass(frozen=True)
class Checkpoint:
    job_id: str
    status: str
    result_text: str | None
    usage: Usage
    attempts: int
    error: str | None
    updated_at: str

    def to_dict(self) -> dict:
        value = asdict(self)
        value["usage"] = asdict(self.usage)
        return value

    @classmethod
    def from_dict(cls, value: dict) -> "Checkpoint":
        return cls(usage=Usage(**value["usage"]), **{k: v for k, v in value.items() if k != "usage"})


class CheckpointStore(Protocol):
    def load(self) -> dict[str, Checkpoint]: ...
    def save(self, checkpoint: Checkpoint) -> None: ...


class JsonlCheckpointStore:
    """Append-only checkpoints; the last valid record for a job wins."""

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def load(self) -> dict[str, Checkpoint]:
        records: dict[str, Checkpoint] = {}
        if not self.path.exists():
            return records
        with self.path.open("r", encoding="utf-8") as handle:
            for number, line in enumerate(handle, 1):
                if not line.strip():
                    continue
                try:
                    item = Checkpoint.from_dict(json.loads(line))
                except (json.JSONDecodeError, KeyError, TypeError, ValueError) as exc:
                    raise ValueError(f"invalid JSONL checkpoint at line {number}") from exc
                records[item.job_id] = item
        return records

    def save(self, checkpoint: Checkpoint) -> None:
        with self.path.open("a", encoding="utf-8", newline="\n") as handle:
            handle.write(json.dumps(checkpoint.to_dict(), ensure_ascii=False, separators=(",", ":")) + "\n")
            handle.flush()


class SqliteCheckpointStore:
    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as db:
            db.execute("""CREATE TABLE IF NOT EXISTS checkpoints (
                job_id TEXT PRIMARY KEY, payload TEXT NOT NULL, updated_at TEXT NOT NULL
            )""")

    def _connect(self) -> sqlite3.Connection:
        return sqlite3.connect(self.path)

    def load(self) -> dict[str, Checkpoint]:
        with self._connect() as db:
            rows = db.execute("SELECT payload FROM checkpoints").fetchall()
        return {item.job_id: item for item in
                (Checkpoint.from_dict(json.loads(row[0])) for row in rows)}

    def save(self, checkpoint: Checkpoint) -> None:
        payload = json.dumps(checkpoint.to_dict(), ensure_ascii=False, separators=(",", ":"))
        with self._connect() as db:
            db.execute("""INSERT INTO checkpoints(job_id, payload, updated_at)
                VALUES(?, ?, ?) ON CONFLICT(job_id) DO UPDATE SET
                payload=excluded.payload, updated_at=excluded.updated_at""",
                (checkpoint.job_id, payload, checkpoint.updated_at))


class BudgetExceeded(RuntimeError):
    pass


class ReservationExceeded(RuntimeError):
    pass


class ModelCallError(RuntimeError):
    def __init__(self, message: str, *, retryable: bool, usage: Usage = Usage()) -> None:
        super().__init__(message)
        self.retryable = retryable
        self.usage = usage


class BudgetAccount:
    def __init__(self, limits: BudgetLimits, spent: Usage = Usage()) -> None:
        if limits.max_tokens < 0 or limits.max_cost_usd < 0:
            raise ValueError("budget limits cannot be negative")
        self.limits = limits
        self.spent = spent
        self._reserved_tokens = 0
        self._reserved_cost = 0.0
        self._lock = asyncio.Lock()

    async def reserve(self, job: BatchJob) -> None:
        async with self._lock:
            tokens = self.spent.total_tokens + self._reserved_tokens + job.max_tokens
            cost = self.spent.cost_usd + self._reserved_cost + job.max_cost_usd
            if tokens > self.limits.max_tokens or cost > self.limits.max_cost_usd + 1e-12:
                raise BudgetExceeded(f"job {job.id!r} would exceed the hard run budget")
            self._reserved_tokens += job.max_tokens
            self._reserved_cost += job.max_cost_usd

    async def settle(self, job: BatchJob, usage: Usage) -> None:
        async with self._lock:
            self._reserved_tokens -= job.max_tokens
            self._reserved_cost -= job.max_cost_usd
            if usage.total_tokens > job.max_tokens or usage.cost_usd > job.max_cost_usd + 1e-12:
                self.spent = self.spent + usage
                raise ReservationExceeded(f"job {job.id!r} exceeded its declared reservation")
            self.spent = self.spent + usage

    async def release(self, job: BatchJob) -> None:
        async with self._lock:
            self._reserved_tokens -= job.max_tokens
            self._reserved_cost -= job.max_cost_usd


class BatchRunner:
    def __init__(self, call: Callable[[str], Awaitable[ModelResult]], *,
                 store: CheckpointStore, limits: BudgetLimits,
                 retry: RetryPolicy = RetryPolicy(), concurrency: int = 8,
                 sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
                 random_value: Callable[[], float] = random.random) -> None:
        if concurrency < 1 or retry.max_attempts < 1:
            raise ValueError("concurrency and max_attempts must be at least 1")
        self.call, self.store, self.retry = call, store, retry
        self.concurrency, self.sleep, self.random_value = concurrency, sleep, random_value
        prior = store.load()
        completed_usage = Usage()
        for checkpoint in prior.values():
            if checkpoint.status == "completed":
                completed_usage = completed_usage + checkpoint.usage
        self.checkpoints = prior
        self.account = BudgetAccount(limits, completed_usage)

    def _save(self, job: BatchJob, status: str, result: str | None,
              usage: Usage, attempts: int, error: str | None) -> Checkpoint:
        checkpoint = Checkpoint(job.id, status, result, usage, attempts, error,
                                datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"))
        self.store.save(checkpoint)
        self.checkpoints[job.id] = checkpoint
        return checkpoint

    async def _run_one(self, job: BatchJob) -> Checkpoint:
        existing = self.checkpoints.get(job.id)
        if existing and existing.status == "completed":
            return existing
        await self.account.reserve(job)
        total = Usage()
        attempts = 0
        try:
            while attempts < self.retry.max_attempts:
                attempts += 1
                try:
                    result = await self.call(job.prompt)
                    total = total + result.usage
                    await self.account.settle(job, total)
                    return self._save(job, "completed", result.text, total, attempts, None)
                except ModelCallError as exc:
                    total = total + exc.usage
                    if not exc.retryable or attempts >= self.retry.max_attempts:
                        await self.account.settle(job, total)
                        return self._save(job, "failed", None, total, attempts, str(exc))
                    delay = min(self.retry.max_delay_seconds,
                                self.retry.initial_delay_seconds * self.retry.multiplier ** (attempts - 1))
                    jitter = 1 + self.retry.jitter_ratio * (2 * self.random_value() - 1)
                    await self.sleep(max(0.0, delay * jitter))
            raise AssertionError("unreachable")
        except BaseException:
            # settle() releases the reservation before it can raise.
            if self.account._reserved_tokens >= job.max_tokens:
                await self.account.release(job)
            raise

    async def run(self, jobs: list[BatchJob]) -> list[Checkpoint]:
        if len({job.id for job in jobs}) != len(jobs):
            raise ValueError("job IDs must be unique")
        queue: asyncio.Queue[tuple[int, BatchJob] | None] = asyncio.Queue()
        results: list[Checkpoint | None] = [None] * len(jobs)
        for item in enumerate(jobs):
            queue.put_nowait(item)

        async def worker() -> None:
            while True:
                item = await queue.get()
                try:
                    if item is None:
                        return
                    index, job = item
                    results[index] = await self._run_one(job)
                finally:
                    queue.task_done()

        workers = [asyncio.create_task(worker()) for _ in range(min(self.concurrency, len(jobs)))]
        await queue.join()
        for _ in workers:
            queue.put_nowait(None)
        outcomes = await asyncio.gather(*workers, return_exceptions=True)
        errors = [outcome for outcome in outcomes if isinstance(outcome, BaseException)]
        if errors:
            raise errors[0]
        return [result for result in results if result is not None]
