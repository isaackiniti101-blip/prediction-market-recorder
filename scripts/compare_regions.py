from __future__ import annotations

import argparse
import dataclasses
import json
import pathlib

from rika_pipeline.regional import compare_regions
from rika_pipeline.replay import iter_segments


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Compare identical raw frames received by two regional collectors"
    )
    parser.add_argument("first", type=pathlib.Path)
    parser.add_argument("second", type=pathlib.Path)
    parser.add_argument("--venue", default="polymarket")
    parser.add_argument("--first-label", default="first")
    parser.add_argument("--second-label", default="second")
    args = parser.parse_args()

    comparison = compare_regions(
        iter_segments(args.first, args.venue),
        iter_segments(args.second, args.venue),
    )
    output = {
        "first": args.first_label,
        "second": args.second_label,
        "interpretation": (
            "negative first_minus_second values mean the first region received "
            "the matching frame earlier"
        ),
        **dataclasses.asdict(comparison),
    }
    print(json.dumps(output, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
