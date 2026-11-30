import pathlib
import time

import pytest

from rika_pipeline.cli import build_adapters
from rika_pipeline.config import Settings
from rika_pipeline.models import EventKind, RawMarketEvent
from rika_pipeline.provenance import ProvenanceRecorder, safe_blob_component
from rika_pipeline.replay import iter_segments
from rika_pipeline.selection import MarketSelectionError, market_shard, select_markets


def test_parallel_shards_are_disjoint_complete_and_globally_capped() -> None:
    candidates = [f"market-{index:04d}" for index in range(600)]
    partitions = [
        select_markets(
            "polymarket",
            candidates,
            identifier=lambda value: value,
            max_markets=200,
            shard_count=4,
            shard_index=index,
        )
        for index in range(4)
    ]

    combined = [market for partition in partitions for market in partition]
    assert len(combined) == 200
    assert len(set(combined)) == 200
    assert set(combined) == set(candidates[:200])
    assert all(
        market_shard(market, 4) == index for index, part in enumerate(partitions) for market in part
    )


@pytest.mark.parametrize(
    "count,index,message",
    [(0, 0, "positive"), (2, -1, "between zero"), (2, 2, "between zero")],
)
def test_invalid_shard_topology_fails_closed(count: int, index: int, message: str) -> None:
    with pytest.raises(MarketSelectionError, match=message):
        select_markets(
            "polymarket",
            ["market"],
            identifier=lambda value: value,
            shard_count=count,
            shard_index=index,
        )


def test_settings_load_region_replica_and_shard(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("RIKA_VENUES", "polymarket")
    monkeypatch.setenv("RIKA_COLLECTOR_ID", "ireland-collector")
    monkeypatch.setenv("RIKA_REGION", "northeurope")
    monkeypatch.setenv("RIKA_REPLICA_ID", "ireland")
    monkeypatch.setenv("RIKA_SHARD_COUNT", "4")
    monkeypatch.setenv("RIKA_SHARD_INDEX", "2")

    settings = Settings.from_env()
    adapters = build_adapters(settings)

    assert settings.collector_region == "northeurope"
    assert settings.replica_id == "ireland"
    assert adapters[0].shard_count == 4
    assert adapters[0].shard_index == 2


def test_settings_reject_out_of_range_shard(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("RIKA_SHARD_COUNT", "4")
    monkeypatch.setenv("RIKA_SHARD_INDEX", "4")
    with pytest.raises(ValueError, match="between zero"):
        Settings.from_env()


@pytest.mark.asyncio
async def test_provenance_is_durable_on_every_event(tmp_path: pathlib.Path) -> None:
    recorder = ProvenanceRecorder(
        tmp_path,
        segment_bytes=1,
        event_metadata={
            "collector_id": "collector",
            "collector_region": "northeurope",
            "replica_id": "ireland",
            "shard_count": 4,
            "shard_index": 2,
        },
    )
    task = __import__("asyncio").create_task(recorder.run())
    await recorder.emit(
        RawMarketEvent(
            venue="polymarket",
            kind=EventKind.BOOK_SNAPSHOT,
            received_wall_ns=time.time_ns(),
            received_mono_ns=time.monotonic_ns(),
            connection_id="connection",
            payload=b"{}",
            metadata={"adapter": "kept"},
        )
    )
    await recorder.stop()
    await task

    record = next(iter_segments(tmp_path, "polymarket"))
    assert record["metadata"] == {
        "adapter": "kept",
        "collector_id": "collector",
        "collector_region": "northeurope",
        "replica_id": "ireland",
        "shard_count": 4,
        "shard_index": 2,
    }


def test_blob_components_are_sanitized() -> None:
    assert safe_blob_component(" northeurope ") == "northeurope"
    assert safe_blob_component("collector/a b") == "collector-a-b"
    with pytest.raises(ValueError, match="empty"):
        safe_blob_component("///")
