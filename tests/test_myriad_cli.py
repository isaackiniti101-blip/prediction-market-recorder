from pathlib import Path

from rika_pipeline.cli import build_adapters
from rika_pipeline.config import Settings


def test_builds_public_myriad_adapter_without_api_key(tmp_path: Path) -> None:
    configured = Settings(
        data_dir=tmp_path,
        venues=("myriad",),
        segment_seconds=60,
        segment_mib=1,
        queue_size=100,
        azure_connection_string=None,
        azure_container="events",
        delete_local_after_upload=False,
        opinion_api_key=None,
        limitless_api_key=None,
        predictfun_api_key=None,
        crypto_only=False,
        market_allowlist={"myriad": ("42",)},
        max_markets_per_venue=17,
        allow_unbounded_markets=False,
    )

    adapter = build_adapters(configured)[0]

    assert adapter.name == "myriad"
    assert adapter.market_allowlist == {"myriad": ("42",)}
    assert adapter.max_markets_per_venue == 17
