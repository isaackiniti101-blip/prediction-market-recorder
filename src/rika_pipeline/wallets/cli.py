from __future__ import annotations

import argparse
import asyncio
import json
import os
from collections.abc import Sequence
from dataclasses import asdict
from decimal import Decimal
from pathlib import Path

from .db import WalletDatabase
from .factory import FACTORIES, FactoryWalletEnumerator
from .matcher import match_all
from .polymarket import PolymarketWalletEnricher
from .rpc import CTF_ADDRESS, PolygonHolderEnumerator
from .semantic import SemanticGraph, SemanticMarketIngestor

DEFAULT_DB = "data/wallet-index/polymarket.sqlite3"
PUBLIC_POLYGON_RPC = "https://polygon.drpc.org"
PUBLIC_FACTORY_RPC = "https://polygon.gateway.tenderly.co"


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Enumerate Polymarket holders and find certified "
            "payout-floor baskets"
        )
    )
    parser.add_argument("--database", default=DEFAULT_DB)
    subparsers = parser.add_subparsers(dest="command", required=True)

    subparsers.add_parser("init", help="create or verify the SQLite schema")

    enumerate_parser = subparsers.add_parser(
        "enumerate",
        help="enumerate actual ERC-1155 holders from Polygon logs",
    )
    enumerate_parser.add_argument(
        "--rpc-url",
        default=os.getenv("POLYGON_RPC_URL", PUBLIC_POLYGON_RPC),
    )
    enumerate_parser.add_argument("--contract", default=CTF_ADDRESS)
    enumerate_parser.add_argument("--from-block", type=int)
    enumerate_parser.add_argument("--to-block", type=int)
    enumerate_parser.add_argument("--confirmations", type=int, default=128)
    enumerate_parser.add_argument("--chunk-size", type=int, default=25_000)
    enumerate_parser.add_argument("--max-chunks", type=int)
    enumerate_parser.add_argument(
        "--requests-per-second", type=float, default=4.0
    )

    factory_parser = subparsers.add_parser(
        "enumerate-factories",
        help="enumerate Polymarket proxy wallets from deployment events",
    )
    factory_parser.add_argument(
        "--rpc-url",
        default=os.getenv("POLYGON_FACTORY_RPC_URL", PUBLIC_FACTORY_RPC),
    )
    factory_parser.add_argument(
        "--factory", choices=("all", *FACTORIES), default="all"
    )
    factory_parser.add_argument("--from-block", type=int)
    factory_parser.add_argument("--to-block", type=int)
    factory_parser.add_argument("--confirmations", type=int, default=128)
    factory_parser.add_argument("--chunk-size", type=int, default=500_000)
    factory_parser.add_argument("--max-chunks", type=int)
    factory_parser.add_argument(
        "--requests-per-second", type=float, default=4.0
    )

    import_parser = subparsers.add_parser(
        "import-wallets", help="import newline/comma-separated wallet seeds"
    )
    import_parser.add_argument("path")
    import_parser.add_argument("--source", default="import")

    screen_parser = subparsers.add_parser(
        "screen", help="fetch total open-position value"
    )
    screen_parser.add_argument("--limit", type=int)
    screen_parser.add_argument(
        "--requests-per-second", type=float, default=80.0
    )
    screen_parser.add_argument("--concurrency", type=int, default=40)

    position_parser = subparsers.add_parser(
        "positions",
        help="fetch positions for wallets above the screening threshold",
    )
    position_parser.add_argument("--threshold", type=float, default=10_000)
    position_parser.add_argument("--limit", type=int)
    position_parser.add_argument(
        "--refresh",
        action="store_true",
        help="refetch wallets whose positions were fetched previously",
    )
    position_parser.add_argument(
        "--requests-per-second", type=float, default=12.0
    )
    position_parser.add_argument("--concurrency", type=int, default=20)

    relation_parser = subparsers.add_parser(
        "import-relations",
        help="import reviewed semantic relationships from JSON",
    )
    relation_parser.add_argument("path")

    match_parser = subparsers.add_parser(
        "match", help="match holdings to usable relationships"
    )
    match_parser.add_argument(
        "--minimum-floor", type=Decimal, default=Decimal(0)
    )
    match_parser.add_argument(
        "--include-same-contract",
        action="store_true",
        help="include platform complete sets; default is cross-market only",
    )

    subparsers.add_parser("stats", help="print database row counts")
    subparsers.add_parser("checkpoints", help="print resumable scan checkpoints")
    report_parser = subparsers.add_parser(
        "report", help="report unique wallets and classified basket matches"
    )
    report_parser.add_argument("--minimum-floor", type=float, default=10_000)
    report_parser.add_argument("--limit", type=int, default=25)

    run_parser = subparsers.add_parser(
        "run-pipeline",
        help="drain pending screening and position queues, then match",
    )
    run_parser.add_argument("--threshold", type=float, default=10_000)
    run_parser.add_argument("--screen-batch", type=int, default=10_000)
    run_parser.add_argument("--position-batch", type=int, default=100)
    run_parser.add_argument("--max-screened", type=int)
    run_parser.add_argument("--max-attempts", type=int, default=3)
    run_parser.add_argument(
        "--value-requests-per-second", type=float, default=80.0
    )
    run_parser.add_argument(
        "--position-requests-per-second", type=float, default=12.0
    )
    run_parser.add_argument("--concurrency", type=int, default=40)
    run_parser.add_argument(
        "--include-same-contract",
        action="store_true",
        help="include platform complete sets; default is cross-market only",
    )

    graph_ingest = subparsers.add_parser(
        "graph-ingest",
        help="snapshot semantic metadata for markets held by qualifying wallets",
    )
    graph_ingest.add_argument("--threshold", type=float, default=10_000)
    graph_ingest.add_argument("--limit", type=int)
    graph_ingest.add_argument("--refresh", action="store_true")
    graph_ingest.add_argument(
        "--gamma-url", default="https://gamma-api.polymarket.com"
    )
    graph_ingest.add_argument("--requests-per-second", type=float, default=10.0)
    graph_ingest.add_argument("--concurrency", type=int, default=20)

    graph_candidates = subparsers.add_parser(
        "graph-candidates",
        help="generate similarity and structured subset candidates",
    )
    graph_candidates.add_argument(
        "--minimum-similarity", type=float, default=0.30
    )
    graph_candidates.add_argument("--top-k", type=int, default=12)
    graph_candidates.add_argument("--max-posting", type=int, default=64)

    graph_review = subparsers.add_parser(
        "graph-review",
        help="apply explicit reviewed verdicts to graph candidates",
    )
    graph_review.add_argument("path")
    graph_export = subparsers.add_parser(
        "graph-export-candidates",
        help="write active candidate source packets for external review",
    )
    graph_export.add_argument("path")
    graph_export.add_argument(
        "--kind", choices=("subset", "related", "all"), default="subset"
    )
    graph_export.add_argument("--limit", type=int)
    graph_hits = subparsers.add_parser(
        "graph-hits",
        help="show wallets matching unreviewed subset candidates",
    )
    graph_hits.add_argument(
        "--minimum-floor", type=Decimal, default=Decimal("10000")
    )
    graph_hits.add_argument("--limit", type=int, default=100)
    subparsers.add_parser(
        "graph-sync-certified",
        help="publish active certified subset claims to the wallet matcher",
    )
    graph_report = subparsers.add_parser(
        "graph-report", help="print semantic graph counts"
    )
    graph_report.add_argument("--limit", type=int, default=20)
    graph_report.add_argument("--summary-only", action="store_true")
    return parser


async def _enumerate(
    args: argparse.Namespace, database: WalletDatabase
) -> None:
    async with PolygonHolderEnumerator(
        args.rpc_url,
        contract=args.contract,
        requests_per_second=args.requests_per_second,
    ) as enumerator:
        latest = await enumerator.latest_block()
        to_block = (
            args.to_block
            if args.to_block is not None
            else latest - args.confirmations
        )
        checkpoint = database.checkpoint("ctf_next_block")
        if args.from_block is not None:
            from_block = args.from_block
        elif checkpoint is not None:
            from_block = int(checkpoint)
        else:
            raise ValueError(
                "--from-block is required when no checkpoint exists"
            )
        if from_block > to_block:
            print(
                json.dumps(
                    {
                        "status": "caught_up",
                        "from_block": from_block,
                        "to_block": to_block,
                    }
                )
            )
            return
        result = await enumerator.enumerate(
            database,
            from_block=from_block,
            to_block=to_block,
            chunk_size=args.chunk_size,
            max_chunks=args.max_chunks,
        )
        print(json.dumps(asdict(result), sort_keys=True))


async def _screen(
    args: argparse.Namespace, database: WalletDatabase
) -> None:
    addresses = database.pending_screenings(args.limit)
    enricher = PolymarketWalletEnricher(
        value_requests_per_second=args.requests_per_second,
        concurrency=args.concurrency,
    )
    try:
        successes, failures = await enricher.screen_values(
            database, addresses
        )
    finally:
        await enricher.close()
    print(
        json.dumps(
            {
                "attempted": len(addresses),
                "ok": successes,
                "failed": failures,
            }
        )
    )


async def _enumerate_factories(
    args: argparse.Namespace, database: WalletDatabase
) -> None:
    selected = (
        list(FACTORIES.values())
        if args.factory == "all"
        else [FACTORIES[args.factory]]
    )
    results: list[dict[str, object]] = []
    async with FactoryWalletEnumerator(
        args.rpc_url, requests_per_second=args.requests_per_second
    ) as enumerator:
        latest = await enumerator.latest_block()
        to_block = (
            args.to_block
            if args.to_block is not None
            else latest - args.confirmations
        )
        for spec in selected:
            checkpoint = database.checkpoint(
                f"factory:{spec.name}:next_block"
            )
            if args.from_block is not None:
                from_block = args.from_block
            elif checkpoint is not None:
                from_block = int(checkpoint)
            else:
                from_block = await enumerator.deployment_block(
                    spec.address, latest_block=to_block
                )
            if from_block > to_block:
                results.append(
                    {
                        "factory": spec.name,
                        "status": "caught_up",
                        "from_block": from_block,
                        "to_block": to_block,
                    }
                )
                continue
            result = await enumerator.enumerate_factory(
                database,
                spec,
                from_block=from_block,
                to_block=to_block,
                chunk_size=args.chunk_size,
                max_chunks=args.max_chunks,
            )
            results.append(
                {"factory": spec.name, "status": "ok", **asdict(result)}
            )
    print(json.dumps({"results": results}, sort_keys=True))


async def _positions(
    args: argparse.Namespace, database: WalletDatabase
) -> None:
    addresses = (
        database.screened_wallets(args.threshold, args.limit)
        if args.refresh
        else database.pending_positions(args.threshold, args.limit)
    )
    enricher = PolymarketWalletEnricher(
        position_requests_per_second=args.requests_per_second,
        concurrency=args.concurrency,
    )
    try:
        successes, failures = await enricher.fetch_positions(
            database, addresses
        )
    finally:
        await enricher.close()
    print(
        json.dumps(
            {
                "attempted": len(addresses),
                "ok": successes,
                "failed": failures,
            }
        )
    )


async def _run_pipeline(
    args: argparse.Namespace, database: WalletDatabase
) -> None:
    enricher = PolymarketWalletEnricher(
        value_requests_per_second=args.value_requests_per_second,
        position_requests_per_second=args.position_requests_per_second,
        concurrency=args.concurrency,
    )
    screened = 0
    screen_failures = 0
    positioned = 0
    position_failures = 0
    try:
        while True:
            remaining = (
                None
                if args.max_screened is None
                else args.max_screened - screened
            )
            if remaining is not None and remaining <= 0:
                break
            limit = args.screen_batch
            if remaining is not None:
                limit = min(limit, remaining)
            addresses = database.pending_screenings(
                limit, max_attempts=args.max_attempts
            )
            if not addresses:
                break
            ok, failed = await enricher.screen_values(database, addresses)
            screened += ok + failed
            screen_failures += failed
            print(
                json.dumps(
                    {
                        "stage": "screen",
                        "batch": len(addresses),
                        "screened": screened,
                        "failures": screen_failures,
                    },
                    sort_keys=True,
                ),
                flush=True,
            )

        while True:
            addresses = database.pending_positions(
                args.threshold,
                args.position_batch,
                max_attempts=args.max_attempts,
            )
            if not addresses:
                break
            ok, failed = await enricher.fetch_positions(database, addresses)
            positioned += ok + failed
            position_failures += failed
            print(
                json.dumps(
                    {
                        "stage": "positions",
                        "batch": len(addresses),
                        "positioned": positioned,
                        "failures": position_failures,
                    },
                    sort_keys=True,
                ),
                flush=True,
            )
    finally:
        await enricher.close()
    matches = match_all(
        database,
        minimum_floor=Decimal(str(args.threshold)),
        include_same_contract=args.include_same_contract,
    )
    print(
        json.dumps(
            {
                "stage": "complete",
                "screened": screened,
                "screen_failures": screen_failures,
                "positioned": positioned,
                "position_failures": position_failures,
                "matches": matches,
                "screening": database.screening_summary(args.threshold),
                "match_summary": database.match_summary(args.threshold),
            },
            sort_keys=True,
        ),
        flush=True,
    )


async def _graph_ingest(
    args: argparse.Namespace, database: WalletDatabase
) -> None:
    graph = SemanticGraph(database)
    condition_ids = graph.held_condition_ids(
        threshold=args.threshold, limit=args.limit
    )
    if not args.refresh:
        condition_ids = graph.missing_or_changed_unknown(condition_ids)
    ingestor = SemanticMarketIngestor(
        gamma_url=args.gamma_url,
        requests_per_second=args.requests_per_second,
        concurrency=args.concurrency,
    )
    try:
        result = await ingestor.ingest(graph, condition_ids)
    finally:
        await ingestor.close()
    print(
        json.dumps(
            {**asdict(result), "graph": graph.report()}, sort_keys=True
        )
    )


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    with WalletDatabase(args.database) as database:
        if args.command == "init":
            print(json.dumps(database.stats(), sort_keys=True))
        elif args.command == "enumerate":
            asyncio.run(_enumerate(args, database))
        elif args.command == "enumerate-factories":
            asyncio.run(_enumerate_factories(args, database))
        elif args.command == "import-wallets":
            text = Path(args.path).read_text(encoding="utf-8")
            wallets = [
                part.strip()
                for line in text.splitlines()
                for part in line.split(",")
            ]
            changed = database.add_wallets(
                (wallet for wallet in wallets if wallet),
                source=args.source,
            )
            print(
                json.dumps(
                    {"changed_rows": changed, **database.stats()},
                    sort_keys=True,
                )
            )
        elif args.command == "screen":
            asyncio.run(_screen(args, database))
        elif args.command == "positions":
            asyncio.run(_positions(args, database))
        elif args.command == "import-relations":
            records = json.loads(
                Path(args.path).read_text(encoding="utf-8")
            )
            if not isinstance(records, list):
                raise ValueError(
                    "relationship file must contain a JSON list"
                )
            changed = database.import_relationships(
                records, source=str(Path(args.path).resolve())
            )
            print(
                json.dumps(
                    {"changed_rows": changed, **database.stats()},
                    sort_keys=True,
                )
            )
        elif args.command == "match":
            matches = match_all(
                database,
                minimum_floor=args.minimum_floor,
                include_same_contract=args.include_same_contract,
            )
            print(
                json.dumps(
                    {"matches": matches, **database.stats()},
                    sort_keys=True,
                )
            )
        elif args.command == "stats":
            print(json.dumps(database.stats(), sort_keys=True))
        elif args.command == "checkpoints":
            print(json.dumps(database.checkpoints(), sort_keys=True))
        elif args.command == "report":
            print(
                json.dumps(
                    {
                        "minimum_floor": args.minimum_floor,
                        "rows": database.stats(),
                        "screening": database.screening_summary(
                            args.minimum_floor
                        ),
                        "matches": database.match_summary(
                            args.minimum_floor
                        ),
                        "top_matches": database.top_matches(
                            minimum_floor=args.minimum_floor,
                            limit=args.limit,
                        ),
                    },
                    indent=2,
                    sort_keys=True,
                )
            )
        elif args.command == "run-pipeline":
            asyncio.run(_run_pipeline(args, database))
        elif args.command == "graph-ingest":
            asyncio.run(_graph_ingest(args, database))
        elif args.command == "graph-candidates":
            graph = SemanticGraph(database)
            result = graph.generate_candidates(
                minimum_similarity=args.minimum_similarity,
                top_k=args.top_k,
                max_posting=args.max_posting,
            )
            print(
                json.dumps(
                    {**asdict(result), "graph": graph.report()},
                    sort_keys=True,
                )
            )
        elif args.command == "graph-review":
            records = json.loads(
                Path(args.path).read_text(encoding="utf-8")
            )
            if not isinstance(records, list):
                raise ValueError("graph review file must contain a JSON list")
            graph = SemanticGraph(database)
            changed = graph.apply_reviews(
                records, source=str(Path(args.path).resolve())
            )
            print(
                json.dumps(
                    {"changed_rows": changed, "graph": graph.report()},
                    sort_keys=True,
                )
            )
        elif args.command == "graph-export-candidates":
            graph = SemanticGraph(database)
            records = graph.review_packet(
                kind=None if args.kind == "all" else args.kind,
                limit=args.limit,
            )
            destination = Path(args.path)
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_text(
                json.dumps(records, indent=2, sort_keys=True) + "\n",
                encoding="utf-8",
            )
            print(
                json.dumps(
                    {
                        "exported": len(records),
                        "path": str(destination.resolve()),
                    },
                    sort_keys=True,
                )
            )
        elif args.command == "graph-hits":
            graph = SemanticGraph(database)
            all_hits = graph.candidate_wallet_hits(
                minimum_floor=args.minimum_floor, limit=None
            )
            hits = all_hits[: args.limit]
            print(
                json.dumps(
                    {
                        "minimum_floor": str(args.minimum_floor),
                        "candidate_wallet_hits": len(all_hits),
                        "unique_wallets": len(
                            {hit["address"] for hit in all_hits}
                        ),
                        "positive_cost_estimates": sum(
                            1
                            for hit in all_hits
                            if hit["estimated_gross_profit"] is not None
                            and Decimal(hit["estimated_gross_profit"]) > 0
                        ),
                        "displayed": len(hits),
                        "warning": (
                            "candidate hits are not certified guarantees"
                        ),
                        "hits": hits,
                    },
                    indent=2,
                    sort_keys=True,
                )
            )
        elif args.command == "graph-sync-certified":
            graph = SemanticGraph(database)
            changed = graph.sync_certified_relationships()
            print(
                json.dumps(
                    {
                        "changed_rows": changed,
                        "graph": graph.report(),
                        "database": database.stats(),
                    },
                    sort_keys=True,
                )
            )
        elif args.command == "graph-report":
            graph = SemanticGraph(database)
            report: dict[str, object] = {
                "graph": graph.report(),
                "candidate_generators": graph.candidate_generator_summary(),
                "ingest_error_summary": graph.ingest_error_summary(),
            }
            if not args.summary_only:
                report["top_candidates"] = graph.top_candidates(args.limit)
            print(json.dumps(report, sort_keys=True))
        else:
            raise AssertionError("unreachable")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
