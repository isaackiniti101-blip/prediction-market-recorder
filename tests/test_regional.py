import base64

from rika_pipeline.regional import compare_regions, frame_key


def record(payload: bytes, received_ns: int, region: str) -> dict:
    return {
        "venue": "polymarket",
        "kind": "book_delta",
        "market_id": "market",
        "asset_id": None,
        "venue_ts_ns": 100,
        "received_wall_ns": received_ns,
        "payload_b64": base64.b64encode(payload).decode(),
        "metadata": {"collector_region": region},
    }


def test_frame_key_uses_exact_payload_not_only_remote_timestamp() -> None:
    assert frame_key(record(b"one", 1, "a")) != frame_key(record(b"two", 1, "a"))


def test_compare_regions_matches_duplicates_in_arrival_order() -> None:
    first = [
        record(b"same", 10_000_000, "northeurope"),
        record(b"same", 30_000_000, "northeurope"),
        record(b"first-only", 40_000_000, "northeurope"),
    ]
    second = [
        record(b"same", 12_000_000, "uksouth"),
        record(b"same", 28_000_000, "uksouth"),
        record(b"second-only", 50_000_000, "uksouth"),
    ]

    compared = compare_regions(first, second)

    assert compared.common_frames == 2
    assert compared.first_only == 1
    assert compared.second_only == 1
    assert compared.first_wins == 1
    assert compared.second_wins == 1
    assert compared.first_minus_second_ms_median == 0
