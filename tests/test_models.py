import pytest

from rika_pipeline.models import EventKind, RawMarketEvent


def test_raw_event_record_round_trip_preserves_all_bytes_and_schema() -> None:
    event = RawMarketEvent(
        venue="venue",
        kind=EventKind.UNKNOWN,
        received_wall_ns=1,
        received_mono_ns=2,
        connection_id="connection",
        payload=bytes(range(256)),
        market_id="market",
        asset_id="asset",
        venue_ts_ns=3,
        sequence=4,
        schema_version=7,
        metadata={"nested": {"value": True}},
    )

    restored = RawMarketEvent.from_record(event.to_record())

    assert restored == event


def test_raw_event_record_rejects_corrupt_base64() -> None:
    event = RawMarketEvent(
        venue="venue",
        kind=EventKind.UNKNOWN,
        received_wall_ns=1,
        received_mono_ns=2,
        connection_id="connection",
        payload=b"payload",
    )
    record = event.to_record()
    record["payload_b64"] = "not base64!"
    with pytest.raises(ValueError):
        RawMarketEvent.from_record(record)
