from pathlib import Path

from rika_pipeline.cli import build_adapters
from rika_pipeline.config import Settings


def settings(data_dir: Path) -> Settings:
    return Settings(
        data_dir=data_dir,
        venues=("polymarket", "opinion", "limitless", "predictfun"),
        segment_seconds=60,
        segment_mib=1,
        queue_size=100,
        azure_connection_string=None,
        azure_container="events",
        delete_local_after_upload=False,
        opinion_api_key="opinion-key",
        limitless_api_key=None,
        predictfun_api_key="predict-key",
        crypto_only=False,
        market_allowlist={
            "polymarket": ("condition",),
            "opinion": ("42",),
            "limitless": ("slug",),
            "predictfun": ("7",),
        },
        max_markets_per_venue=17,
        allow_unbounded_markets=True,
        polymarket_manifest_path=data_dir / "polymarket-manifest.json",
    )


def test_build_adapters_passes_the_shared_selection_policy(tmp_path: Path) -> None:
    configured = settings(tmp_path)

    adapters = build_adapters(configured)

    assert {adapter.name for adapter in adapters} == {
        "polymarket",
        "opinion",
        "limitless",
        "predictfun",
    }
    for adapter in adapters:
        assert adapter.market_allowlist == configured.market_allowlist
        assert adapter.max_markets_per_venue == 17
        assert adapter.allow_unbounded_markets is True


def test_build_adapters_passes_polymarket_manifest_path_only_to_polymarket(
    tmp_path: Path,
) -> None:
    configured = settings(tmp_path)

    adapters = build_adapters(configured)
    polymarket = next(adapter for adapter in adapters if adapter.name == "polymarket")

    assert polymarket.manifest_path == (tmp_path / "polymarket-manifest.json").resolve()
    assert all(
        not hasattr(adapter, "manifest_path")
        for adapter in adapters
        if adapter.name != "polymarket"
    )
