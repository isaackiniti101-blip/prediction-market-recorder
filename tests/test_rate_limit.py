import asyncio

import pytest

from rika_pipeline.rate_limit import TokenBucket


@pytest.mark.asyncio
async def test_token_bucket_waits_after_capacity_is_spent() -> None:
    bucket = TokenBucket(rate=20, capacity=1)
    await bucket.acquire()
    loop = asyncio.get_running_loop()
    started = loop.time()
    await bucket.acquire()
    assert loop.time() - started >= 0.04


def test_token_bucket_rejects_impossible_request() -> None:
    bucket = TokenBucket(rate=1, capacity=2)
    with pytest.raises(ValueError):
        asyncio.run(bucket.acquire(3))
