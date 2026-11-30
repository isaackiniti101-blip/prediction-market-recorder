import asyncio
import tempfile
import unittest
from pathlib import Path

from batch_runner import (
    BatchJob, BatchRunner, BudgetExceeded, BudgetLimits, JsonlCheckpointStore,
    ModelCallError, ModelResult, RetryPolicy, SqliteCheckpointStore, Usage,
)


class BatchRunnerTests(unittest.IsolatedAsyncioTestCase):
    async def test_retry_accounting_and_jsonl_resume(self):
        with tempfile.TemporaryDirectory() as directory:
            store = JsonlCheckpointStore(Path(directory) / "run.jsonl")
            calls = 0
            delays = []

            async def call(prompt):
                nonlocal calls
                calls += 1
                if calls == 1:
                    raise ModelCallError("rate limited", retryable=True,
                                         usage=Usage(2, 0, 0.01))
                return ModelResult("done", Usage(3, 4, 0.04))

            async def no_sleep(delay):
                delays.append(delay)

            job = BatchJob("job-1", "prompt", 20, 0.10)
            runner = BatchRunner(call, store=store, limits=BudgetLimits(100, 1),
                                 retry=RetryPolicy(jitter_ratio=0), sleep=no_sleep)
            result = (await runner.run([job]))[0]
            self.assertEqual(result.usage, Usage(5, 4, 0.05))
            self.assertEqual(delays, [1.0])

            async def must_not_run(prompt):
                raise AssertionError("completed checkpoint was not resumed")

            resumed = BatchRunner(must_not_run, store=store,
                                  limits=BudgetLimits(100, 1))
            self.assertEqual((await resumed.run([job]))[0].result_text, "done")
            self.assertEqual(resumed.account.spent, Usage(5, 4, 0.05))

    async def test_hard_budget_reservation_blocks_parallel_overspend(self):
        with tempfile.TemporaryDirectory() as directory:
            store = JsonlCheckpointStore(Path(directory) / "run.jsonl")
            async def call(prompt):
                await asyncio.sleep(0)
                return ModelResult("done", Usage(1, 1, 0.01))
            runner = BatchRunner(call, store=store, limits=BudgetLimits(15, 1), concurrency=2)
            jobs = [BatchJob("a", "a", 10, 0.2), BatchJob("b", "b", 10, 0.2)]
            with self.assertRaises(BudgetExceeded):
                await runner.run(jobs)

    async def test_sqlite_persists_latest_checkpoint(self):
        with tempfile.TemporaryDirectory() as directory:
            store = SqliteCheckpointStore(Path(directory) / "run.sqlite3")
            async def call(prompt):
                return ModelResult(prompt.upper(), Usage(2, 1, 0.02))
            runner = BatchRunner(call, store=store, limits=BudgetLimits(20, 1))
            await runner.run([BatchJob("x", "hello", 5, 0.1)])
            loaded = store.load()
            self.assertEqual(loaded["x"].result_text, "HELLO")
            self.assertEqual(loaded["x"].status, "completed")


if __name__ == "__main__":
    unittest.main()
