from __future__ import annotations

import argparse
import json
from collections.abc import Sequence
from pathlib import Path

from .convergence import (
    ConvergenceDatabase,
    calculate_metrics,
    embed_missing,
    generate_candidates,
    metrics_document,
    verify_candidates,
)
from .convergence_lexical import generate_exact_candidates, generate_lexical_candidates


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Measure resolution convergence across equivalent prediction-market contracts"
    )
    parser.add_argument("--database", type=Path, required=True)
    commands = parser.add_subparsers(dest="command", required=True)

    commands.add_parser("init", help="initialize the resumable SQLite study database")

    ingest = commands.add_parser("ingest", help="ingest normalized resolved-contract JSONL")
    ingest.add_argument("input", type=Path)
    ingest.add_argument("--skip-lines", type=int, default=0)

    embed = commands.add_parser("embed", help="embed semantic contract text with OpenAI")
    embed.add_argument("--model", default="text-embedding-3-small")
    embed.add_argument("--dimensions", type=int, default=512)
    embed.add_argument("--batch-size", type=int, default=128)
    embed.add_argument("--api-key-env", default="OPENAI_API_KEY")
    embed.add_argument("--base-url", default="https://api.openai.com/v1")

    candidates = commands.add_parser(
        "candidates", help="retrieve cross-venue semantic nearest neighbors"
    )
    candidates.add_argument("--model", default="text-embedding-3-small")
    candidates.add_argument("--dimensions", type=int, default=512)
    candidates.add_argument("--top-k", type=int, default=40)
    candidates.add_argument("--minimum-similarity", type=float, default=0.72)
    candidates.add_argument("--ef-search", type=int, default=200)
    candidates.add_argument("--allow-bruteforce", action="store_true")

    lexical = commands.add_parser(
        "candidates-lexical",
        help="retrieve date-blocked sparse lexical candidates without an embedding API",
    )
    lexical.add_argument("--source-venue", default="kalshi")
    lexical.add_argument("--target-venue", default="polymarket")
    lexical.add_argument("--top-k", type=int, default=5)
    lexical.add_argument("--date-window-days", type=int, default=2)
    lexical.add_argument("--minimum-shared-features", type=int, default=2)
    lexical.add_argument("--minimum-similarity", type=float, default=0.12)
    lexical.add_argument("--maximum-bucket-size", type=int, default=500)

    exact = commands.add_parser(
        "candidates-exact", help="retrieve exact ordered/sorted title fingerprints by date"
    )
    exact.add_argument("--source-venue", default="kalshi")
    exact.add_argument("--target-venue", default="polymarket")
    exact.add_argument("--date-window-days", type=int, default=2)

    export = commands.add_parser(
        "export-candidates",
        help="export candidate semantics without resolutions for offline/model review",
    )
    export.add_argument("output", type=Path)
    export.add_argument("--limit", type=int)
    export.add_argument(
        "--diverse-left",
        action="store_true",
        help="rank each left/source contract's best candidate before second choices",
    )

    import_verdicts = commands.add_parser(
        "import-verdicts", help="import JSONL equivalence decisions from a model or human audit"
    )
    import_verdicts.add_argument("input", type=Path)
    import_verdicts.add_argument("--model", required=True)

    verify = commands.add_parser(
        "verify", help="blindly adjudicate candidate equivalence with an OpenAI-compatible model"
    )
    verify.add_argument("--model", required=True)
    verify.add_argument("--base-url", required=True)
    verify.add_argument("--api-key-env", required=True)
    verify.add_argument("--limit", type=int)
    verify.add_argument("--concurrency", type=int, default=16)
    verify.add_argument("--no-response-format", action="store_true")
    verify.add_argument(
        "--diverse-left",
        action="store_true",
        help="verify each left/source contract's best candidate before second choices",
    )

    report = commands.add_parser("report", help="calculate all observed venue-combination rates")
    report.add_argument("--verifier-model", required=True)
    report.add_argument("--minimum-confidence", type=float, default=0.8)
    report.add_argument("--maximum-combination-size", type=int)
    report.add_argument("--output", type=Path)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    with ConvergenceDatabase(args.database) as database:
        database.init()
        if args.command == "init":
            print(f"initialized {args.database}")
        elif args.command == "ingest":
            inserted, unchanged = database.ingest_jsonl(args.input, skip_lines=args.skip_lines)
            print(f"ingested={inserted} unchanged={unchanged}")
        elif args.command == "embed":
            completed = embed_missing(
                database,
                model=args.model,
                dimensions=args.dimensions,
                batch_size=args.batch_size,
                api_key_env=args.api_key_env,
                base_url=args.base_url,
            )
            print(f"embedded_unique_texts={completed}")
        elif args.command == "candidates":
            completed = generate_candidates(
                database,
                model=args.model,
                dimensions=args.dimensions,
                top_k=args.top_k,
                minimum_similarity=args.minimum_similarity,
                ef_search=args.ef_search,
                allow_bruteforce=args.allow_bruteforce,
            )
            print(f"candidate_pairs={completed}")
        elif args.command == "candidates-lexical":
            result = generate_lexical_candidates(
                database,
                source_venue=args.source_venue,
                target_venue=args.target_venue,
                top_k=args.top_k,
                date_window_days=args.date_window_days,
                minimum_shared_features=args.minimum_shared_features,
                minimum_similarity=args.minimum_similarity,
                maximum_bucket_size=args.maximum_bucket_size,
            )
            print(json.dumps(result, sort_keys=True))
        elif args.command == "candidates-exact":
            result = generate_exact_candidates(
                database,
                source_venue=args.source_venue,
                target_venue=args.target_venue,
                date_window_days=args.date_window_days,
            )
            print(json.dumps(result, sort_keys=True))
        elif args.command == "export-candidates":
            completed = database.export_blind_candidates(
                args.output, limit=args.limit, diverse_left=args.diverse_left
            )
            print(f"exported_candidate_pairs={completed}")
        elif args.command == "import-verdicts":
            completed = database.import_verdicts_jsonl(args.input, model=args.model)
            print(f"imported_verdicts={completed}")
        elif args.command == "verify":
            counts = verify_candidates(
                database,
                model=args.model,
                api_key_env=args.api_key_env,
                base_url=args.base_url,
                limit=args.limit,
                concurrency=args.concurrency,
                response_format=not args.no_response_format,
                diverse_left=args.diverse_left,
            )
            print(json.dumps(counts, sort_keys=True))
        elif args.command == "report":
            metrics, diagnostics = calculate_metrics(
                database,
                verifier_model=args.verifier_model,
                minimum_confidence=args.minimum_confidence,
                maximum_combination_size=args.maximum_combination_size,
            )
            document = metrics_document(metrics, diagnostics)
            rendered = json.dumps(document, indent=2, sort_keys=True) + "\n"
            if args.output:
                args.output.parent.mkdir(parents=True, exist_ok=True)
                args.output.write_text(rendered, encoding="utf-8")
                print(f"wrote {args.output}")
            else:
                print(rendered, end="")
        else:  # pragma: no cover - argparse enforces the choices
            raise AssertionError(args.command)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
