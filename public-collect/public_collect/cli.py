"""CLI for public-collect workers and local multi-shard runs."""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path

from .merge import merge_dir
from .tasks import REGISTRY
from .worker import run_shard, write_manifest


def _config_from_args(
    raw: str | None,
    env_key: str = "PC_CONFIG_JSON",
    *,
    config_file: str | None = None,
) -> dict:
    """Load config from --config-file, --config JSON, or env.

    Prefer --config-file for fleet jobs: baked event_specs exceed ARG_MAX
    when passed inline on the worker argv.
    """
    if config_file:
        path = Path(config_file)
        data = json.loads(path.read_text(encoding="utf-8"))
        # Accept either raw config object or packaged job.json {task, config}.
        if isinstance(data, dict) and isinstance(data.get("config"), dict):
            data = data["config"]
    elif raw is not None:
        data = json.loads(raw or "{}")
    else:
        data = json.loads(os.environ.get(env_key, "{}") or "{}")
    if not isinstance(data, dict):
        raise SystemExit("config must be a JSON object")
    return data


def cmd_worker(args: argparse.Namespace) -> int:
    shard_index = args.shard_index
    if shard_index is None:
        shard_index = int(os.environ["PC_SHARD_INDEX"])
    shard_count = args.shard_count
    if shard_count is None:
        shard_count = int(os.environ["PC_SHARD_COUNT"])
    task = args.task or os.environ["PC_TASK"]
    output_dir = Path(args.output_dir or os.environ.get("PC_OUTPUT_DIR", "data/out"))
    config = _config_from_args(args.config, config_file=args.config_file)
    manifest = args.manifest or os.environ.get("PC_MANIFEST")
    meta = run_shard(
        task_name=task,
        shard_index=shard_index,
        shard_count=shard_count,
        output_dir=output_dir,
        config=config,
        manifest_path=Path(manifest) if manifest else None,
        http_min_interval_s=args.min_interval,
    )
    print(json.dumps(meta, indent=2))
    return 0 if meta.get("errors", 0) == 0 else 2


def cmd_manifest(args: argparse.Namespace) -> int:
    config = _config_from_args(args.config)
    bake_path = Path(args.bake_config) if args.bake_config else None
    n, baked = write_manifest(
        args.task, config, Path(args.output), bake_config_path=bake_path
    )
    print(
        json.dumps(
            {
                "task": args.task,
                "items": n,
                "output": args.output,
                "bake_config": str(bake_path) if bake_path else None,
                "event_slug_count": baked.get("event_slug_count"),
            },
            default=str,
        )
    )
    return 0


def cmd_merge(args: argparse.Namespace) -> int:
    config = _config_from_args(args.config)
    report = merge_dir(Path(args.input_dir), task_name=args.task, config=config)
    out = Path(args.output)
    out.parent.mkdir(parents=True, exist_ok=True)
    # Keep full items optional for huge runs
    if args.summary_only:
        report = {k: v for k, v in report.items() if k != "items"}
    out.write_text(json.dumps(report, indent=2, default=str) + "\n", encoding="utf-8")
    print(json.dumps({k: report[k] for k in report if k != "items"}, indent=2, default=str))
    return 0


def cmd_run_local(args: argparse.Namespace) -> int:
    config = _config_from_args(args.config)
    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    manifest_path = output_dir / "manifest.jsonl"
    n, config = write_manifest(args.task, config, manifest_path)
    print(f"manifest items={n} path={manifest_path}", file=sys.stderr)

    procs: list[subprocess.Popen[bytes]] = []
    if args.parallel:
        for index in range(args.shards):
            cmd = [
                sys.executable,
                "-m",
                "public_collect",
                "worker",
                "--task",
                args.task,
                "--shard-index",
                str(index),
                "--shard-count",
                str(args.shards),
                "--output-dir",
                str(output_dir),
                "--manifest",
                str(manifest_path),
                "--config",
                json.dumps(config),
                "--min-interval",
                str(args.min_interval),
            ]
            procs.append(subprocess.Popen(cmd, cwd=str(Path(__file__).resolve().parents[1]))
            )
        codes = [p.wait() for p in procs]
        if any(c not in (0, 2) for c in codes):
            return 1
    else:
        for index in range(args.shards):
            meta = run_shard(
                task_name=args.task,
                shard_index=index,
                shard_count=args.shards,
                output_dir=output_dir,
                config=config,
                manifest_path=manifest_path,
                http_min_interval_s=args.min_interval,
            )
            print(json.dumps(meta), file=sys.stderr)

    report = merge_dir(output_dir, task_name=args.task, config=config)
    merged = output_dir / "merged.json"
    merged.write_text(json.dumps(report, indent=2, default=str) + "\n", encoding="utf-8")
    print(json.dumps({k: report[k] for k in report if k != "items"}, indent=2, default=str))
    return 0


def cmd_list_tasks(_: argparse.Namespace) -> int:
    print("\n".join(sorted(REGISTRY)))
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="public_collect")
    sub = parser.add_subparsers(dest="command", required=True)

    p_list = sub.add_parser("list-tasks", help="List registered tasks")
    p_list.set_defaults(func=cmd_list_tasks)

    p_man = sub.add_parser("manifest", help="Write a JSONL work manifest once")
    p_man.add_argument("--task", required=True)
    p_man.add_argument("--output", required=True)
    p_man.add_argument("--config", default=None)
    p_man.add_argument(
        "--bake-config",
        default=None,
        help="Write config overlay after discover (embeds event_specs for bag jobs)",
    )
    p_man.set_defaults(func=cmd_manifest)

    p_w = sub.add_parser("worker", help="Run one shard worker")
    p_w.add_argument("--task", default=None)
    p_w.add_argument("--shard-index", type=int, default=None)
    p_w.add_argument("--shard-count", type=int, default=None)
    p_w.add_argument("--output-dir", default=None)
    p_w.add_argument("--manifest", default=None)
    p_w.add_argument("--config", default=None)
    p_w.add_argument(
        "--config-file",
        default=None,
        help="JSON file: raw config object or job.json with a config key",
    )
    p_w.add_argument("--min-interval", type=float, default=0.05)
    p_w.set_defaults(func=cmd_worker)

    p_m = sub.add_parser("merge", help="Merge shard outputs")
    p_m.add_argument("--input-dir", required=True)
    p_m.add_argument("--output", required=True)
    p_m.add_argument("--task", default=None)
    p_m.add_argument("--config", default=None)
    p_m.add_argument("--summary-only", action="store_true")
    p_m.set_defaults(func=cmd_merge)

    p_r = sub.add_parser("run-local", help="Manifest + N local shards + merge")
    p_r.add_argument("--task", required=True)
    p_r.add_argument("--shards", type=int, default=4)
    p_r.add_argument("--output-dir", required=True)
    p_r.add_argument("--config", default=None)
    p_r.add_argument("--min-interval", type=float, default=0.05)
    p_r.add_argument(
        "--parallel",
        action="store_true",
        help="Run shard subprocesses concurrently (still one host / one IP)",
    )
    p_r.set_defaults(func=cmd_run_local)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))
