from __future__ import annotations

import argparse
import asyncio
import logging
import signal
from collections.abc import Sequence

from .adapters.base import VenueAdapter
from .config import Settings
from .provenance import ProvenanceRecorder, safe_blob_component
from .storage import AzureSegmentUploader
from .supervisor import PipelineSupervisor


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Record prediction-market order books")
    parser.add_argument(
        "--log-level",
        default="INFO",
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
    )
    parser.add_argument(
        "--validate-config",
        action="store_true",
        help="validate environment configuration without connecting",
    )
    return parser


def build_adapters(settings: Settings) -> list[VenueAdapter]:
    adapters: list[VenueAdapter] = []
    selection = {
        "market_allowlist": settings.market_allowlist,
        "max_markets_per_venue": settings.max_markets_per_venue,
        "allow_unbounded_markets": settings.allow_unbounded_markets,
        "shard_count": settings.shard_count,
        "shard_index": settings.shard_index,
    }
    for venue in settings.venues:
        if venue == "polymarket":
            from .adapters.polymarket import PolymarketAdapter

            adapters.append(
                PolymarketAdapter(
                    crypto_only=settings.crypto_only,
                    manifest_path=settings.polymarket_manifest_path,
                    **selection,
                )
            )
        elif venue == "opinion":
            from .adapters.opinion import OpinionAdapter

            if not settings.opinion_api_key:
                raise ValueError("OPINION_API_KEY is required when Opinion is enabled")
            adapters.append(OpinionAdapter(settings.opinion_api_key, **selection))
        elif venue == "limitless":
            from .adapters.limitless import LimitlessAdapter

            adapters.append(LimitlessAdapter(**selection))
        elif venue == "predictfun":
            from .adapters.predictfun import PredictFunAdapter

            if not settings.predictfun_api_key:
                raise ValueError("PREDICTFUN_API_KEY is required when Predict.fun is enabled")
            adapters.append(PredictFunAdapter(settings.predictfun_api_key, **selection))
        elif venue == "myriad":
            from .adapters.myriad import MyriadAdapter

            adapters.append(MyriadAdapter(**selection))
        else:
            raise ValueError(f"unsupported venue: {venue}")
    if not adapters:
        raise ValueError("RIKA_VENUES selected no adapters")
    return adapters


async def _run(settings: Settings) -> None:
    recorder = ProvenanceRecorder(
        settings.data_dir,
        queue_size=settings.queue_size,
        segment_seconds=settings.segment_seconds,
        segment_bytes=settings.segment_mib * 1024 * 1024,
        event_metadata={
            "collector_id": settings.collector_id,
            "collector_region": settings.collector_region,
            "replica_id": settings.replica_id,
            "shard_count": settings.shard_count,
            "shard_index": settings.shard_index,
        },
    )
    uploader = None
    if settings.azure_connection_string:
        region = safe_blob_component(settings.collector_region)
        collector = safe_blob_component(settings.collector_id)
        uploader = AzureSegmentUploader(
            settings.azure_connection_string,
            settings.azure_container,
            delete_after_upload=settings.delete_local_after_upload,
            prefix=f"raw/{region}/{collector}/shard-{settings.shard_index:03d}",
        )
    supervisor = PipelineSupervisor(recorder, build_adapters(settings), uploader)
    loop = asyncio.get_running_loop()
    for signame in ("SIGINT", "SIGTERM"):
        sig = getattr(signal, signame, None)
        if sig is not None:
            try:
                loop.add_signal_handler(sig, lambda: asyncio.create_task(supervisor.stop()))
            except NotImplementedError:
                pass
    await supervisor.run()


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    settings = Settings.from_env()
    if args.validate_config:
        build_adapters(settings)
        print(
            f"configuration valid: venues={','.join(settings.venues)} "
            f"data_dir={settings.data_dir} azure={bool(settings.azure_connection_string)} "
            f"region={settings.collector_region} "
            f"shard={settings.shard_index}/{settings.shard_count}"
        )
        return 0
    try:
        asyncio.run(_run(settings))
    except KeyboardInterrupt:
        return 130
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
