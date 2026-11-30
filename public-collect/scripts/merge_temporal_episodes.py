#!/usr/bin/env python3
"""Merge fleet shard episode outputs and rebuild dual-clock summary."""
from __future__ import annotations
import argparse, importlib.util, json, re, urllib.parse, urllib.request
from pathlib import Path

def load_study():
    path = Path(__file__).resolve().parent / "negrisk_temporal_study.py"
    spec = importlib.util.spec_from_file_location("negrisk_temporal_study", path)
    mod = importlib.util.module_from_spec(spec)
    import sys
    sys.modules[spec.name] = mod
    assert spec.loader
    spec.loader.exec_module(mod)
    return mod

def list_episode_blobs(base, prefix, sas):
    sas=sas.lstrip('?'); prefix=prefix.strip('/')
    marker=''; names=[]
    while True:
        url=f"{base}?restype=container&comp=list&prefix={urllib.parse.quote(prefix+'/')}&maxresults=5000&{sas}"
        if marker: url+=f"&marker={urllib.parse.quote(marker)}"
        xml=urllib.request.urlopen(url,timeout=120).read().decode()
        names += re.findall(r'<Name>([^<]+)</Name>', xml)
        m=re.search(r'<NextMarker>([^<]*)</NextMarker>', xml)
        marker=m.group(1) if m and m.group(1) else ''
        if not marker: break
    return [n for n in names if n.endswith('-episodes.jsonl')]

def fetch(url: str, attempts: int = 8) -> bytes:
    import time
    last = None
    for i in range(1, attempts + 1):
        try:
            return urllib.request.urlopen(url, timeout=300).read()
        except Exception as exc:  # noqa: BLE001
            last = exc
            print(f"fetch_retry {i}/{attempts}: {exc}", flush=True)
            time.sleep(min(60, 2**i))
    raise RuntimeError(f"fetch failed: {last}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--blob-base", default="https://STORAGE_ACCOUNT.blob.core.windows.net/CONTAINER")
    ap.add_argument("--prefix", default="results/negrisk-temporal")
    ap.add_argument("--sas-file", type=Path, default=Path("data/negrisk-temporal-offload-sas.txt"))
    ap.add_argument("--output-dir", type=Path, required=True)
    args = ap.parse_args()
    mod = load_study()
    sas = args.sas_file.read_text().strip().lstrip("?")
    names = sorted(list_episode_blobs(args.blob_base, args.prefix, sas))
    print(f"episode_shards={len(names)}", flush=True)
    args.output_dir.mkdir(parents=True, exist_ok=True)
    done_path = args.output_dir / "merged_parts.txt"
    out_ep = args.output_dir / "episodes.jsonl"
    done = set()
    if done_path.exists() and out_ep.exists():
        done = {ln.strip() for ln in done_path.read_text().splitlines() if ln.strip()}
        print(f"resume skipped={len(done)}", flush=True)
        ep_mode = "a"
    else:
        ep_mode = "w"
        done_path.write_text("", encoding="utf-8")

    with out_ep.open(ep_mode, encoding="utf-8") as fh, done_path.open("a", encoding="utf-8") as done_fh:
        for i, name in enumerate(names, 1):
            if name in done:
                continue
            data = fetch(f"{args.blob_base.rstrip('/')}/{name}?{sas}").decode()
            for line in data.splitlines():
                if line.strip():
                    fh.write(line + "\n")
            done_fh.write(name + "\n")
            done_fh.flush()
            fh.flush()
            if i % 50 == 0 or i == len(names):
                print(f"merged {i}/{len(names)}", flush=True)

    episodes = []
    with out_ep.open(encoding="utf-8") as fh:
        for line in fh:
            if line.strip():
                episodes.append(mod.BagEpisode(**json.loads(line)))
    import time
    from datetime import datetime, timezone

    asof = int(time.time())
    if episodes:
        asof = max(
            [e.end_ts for e in episodes if e.end_ts]
            + [e.form_ts for e in episodes]
            + [asof]
        )
    horizons = [0, 0.25, 1, 3, 7, 14, 30, 60, 90, 180]
    frac_horizons = [0.0, 0.1, 0.25, 0.5, 0.75, 0.9, 1.0]
    surv = mod.survival_curves(episodes, horizons_days=horizons, asof_ts=asof)
    surv_exp = mod.survival_vs_expiry_fraction(
        episodes, fractions=frac_horizons, asof_ts=asof
    )
    cal = mod.calendar_capital_held_weekly(episodes, asof_ts=asof)
    cohorts = mod.cohort_by_formation_year(episodes, asof_ts=asof)
    demos = mod.demo_shortlist(episodes, asof_ts=asof, min_q=100, min_days=7)
    big = [e for e in episodes if e.peak_q_f >= 100]
    y2026 = [
        e
        for e in episodes
        if datetime.fromtimestamp(e.form_ts, tz=timezone.utc).year == 2026
    ]
    summary = {
        "study": "negrisk_capital_held_vs_time",
        "method": "activity_reconstruction_fleet_sharded",
        "episode_shard_files": len(names),
        "episodes": len(episodes),
        "wallets_with_bag_episodes": len({e.wallet for e in episodes}),
        "peak_q_sum": sum(e.peak_q_f for e in episodes),
        "form_q_sum": sum(e.form_q_f for e in episodes),
        "asof_date": datetime.fromtimestamp(asof, tz=timezone.utc).isoformat(),
        "survival": surv,
        "survival_vs_expiry_fraction": surv_exp,
        "survival_q_ge_100": mod.survival_curves(big, horizons_days=horizons, asof_ts=asof),
        "survival_vs_expiry_fraction_q_ge_100": mod.survival_vs_expiry_fraction(
            big, fractions=frac_horizons, asof_ts=asof
        ),
        "survival_vs_expiry_fraction_2026": mod.survival_vs_expiry_fraction(
            y2026, fractions=frac_horizons, asof_ts=asof
        ),
        "calendar_weekly": cal,
        "cohorts_by_formation_year": cohorts,
        "demo_shortlist_q100_d7": demos,
    }
    (args.output_dir / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    with (args.output_dir / "survival_vs_expiry_fraction.csv").open(
        "w", encoding="utf-8"
    ) as fh:
        fh.write("frac_expiry_elapsed,S,C_rel_peak_q,C_rel_form_q,n_alive\n")
        for row in surv_exp.get("horizons") or []:
            fh.write(
                f"{row['frac_expiry_elapsed']},{row['S']},{row['C_rel_peak_q']},"
                f"{row['C_rel_form_q']},{row['n_alive']}\n"
            )
    print(
        json.dumps(
            {
                k: summary[k]
                for k in (
                    "episodes",
                    "peak_q_sum",
                    "form_q_sum",
                    "wallets_with_bag_episodes",
                    "episode_shard_files",
                    "survival_vs_expiry_fraction",
                )
            },
            indent=2,
        ),
        flush=True,
    )


if __name__ == "__main__":
    raise SystemExit(main())
