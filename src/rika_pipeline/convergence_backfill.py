from __future__ import annotations

import argparse
import hashlib
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any


KALSHI_URL = "https://external-api.kalshi.com/trade-api/v2/historical/markets"
POLYMARKET_URL = "https://gamma-api.polymarket.com/events/keyset"
POLYMARKET_EVENTS_URL = "https://gamma-api.polymarket.com/events"


def normalize_kalshi_market(market: Mapping[str, Any]) -> tuple[dict[str, Any] | None, str]:
    if str(market.get("market_type") or "binary").lower() != "binary":
        return None, "non_binary"
    ticker = _text(market.get("ticker"))
    title = _text(market.get("title"))
    primary = _text(market.get("rules_primary"))
    secondary = _text(market.get("rules_secondary"))
    if not ticker or not title or not primary:
        return None, "missing_identity_or_rules"
    result = str(market.get("result") or "").lower()
    if result not in {"yes", "no"}:
        settlement = _number(market.get("settlement_value_dollars"))
        if settlement is not None and settlement >= 0.99:
            result = "yes"
        elif settlement is not None and settlement <= 0.01:
            result = "no"
        elif settlement is not None:
            result = "void"
        else:
            result = "unknown"
    rules = primary if not secondary else f"{primary}\n\nSecondary rules: {secondary}"
    record = {
        "venue": "kalshi",
        "contract_id": ticker,
        "title": title,
        "description": _text(market.get("subtitle")) or "",
        "rules": rules,
        "close_time": _text(market.get("close_time")),
        "resolved_time": _text(market.get("settlement_ts")),
        "resolution_source": "Kalshi exchange determination under the quoted market rules",
        "resolution": result,
        "source_url": f"https://kalshi.com/markets/{ticker.lower()}",
        "metadata": {
            "event_ticker": _text(market.get("event_ticker")),
            "status": _text(market.get("status")),
            "settlement_value_dollars": _text(market.get("settlement_value_dollars")),
            "expiration_value": _text(market.get("expiration_value")),
            "is_provisional": market.get("is_provisional"),
        },
    }
    return record, "accepted"


def normalize_polymarket_market(
    market: Mapping[str, Any], event: Mapping[str, Any]
) -> tuple[dict[str, Any] | None, str]:
    if market.get("closed") is not True:
        return None, "not_closed"
    outcomes = _json_list(market.get("outcomes"))
    prices = _json_list(market.get("outcomePrices"))
    if (
        len(outcomes) != 2
        or any(not item.strip() for item in outcomes)
        or outcomes[0].strip().lower() == outcomes[1].strip().lower()
    ):
        return None, "non_binary_or_invalid_outcomes"
    if len(prices) != 2:
        return None, "missing_outcome_prices"
    condition_id = _text(market.get("conditionId") or market.get("id"))
    original_title = _text(market.get("question"))
    original_rules = _text(market.get("description"))
    if not condition_id or not original_title or not original_rules:
        return None, "missing_identity_or_rules"
    labels_are_yes_no = {item.strip().lower() for item in outcomes} == {"yes", "no"}
    if labels_are_yes_no:
        yes_index = next(index for index, label in enumerate(outcomes) if label.lower() == "yes")
        no_index = 1 - yes_index
        title = original_title
        rules = original_rules
        canonical_yes_label = outcomes[yes_index]
        canonical_no_label = outcomes[no_index]
    else:
        yes_index = 0
        no_index = 1
        canonical_yes_label = outcomes[0]
        canonical_no_label = outcomes[1]
        title = f"{original_title} [Canonical YES: {canonical_yes_label}]"
        rules = (
            f"Canonical YES means the original outcome {canonical_yes_label!r}; "
            f"canonical NO means {canonical_no_label!r}.\n\nOriginal rules: {original_rules}"
        )
    numeric = [_number(value) for value in prices]
    if any(value is None for value in numeric):
        resolution = "unknown"
    else:
        yes_price = float(numeric[yes_index])  # type: ignore[arg-type]
        no_price = float(numeric[no_index])  # type: ignore[arg-type]
        if yes_price >= 0.99 and no_price <= 0.01:
            resolution = "yes"
        elif no_price >= 0.99 and yes_price <= 0.01:
            resolution = "no"
        elif 0.45 <= yes_price <= 0.55 and 0.45 <= no_price <= 0.55:
            resolution = "void"
        else:
            resolution = "unknown"
    event_slug = _text(event.get("slug"))
    market_slug = _text(market.get("slug"))
    source_url = (
        f"https://polymarket.com/event/{event_slug}/{market_slug}"
        if event_slug and market_slug
        else None
    )
    record = {
        "venue": "polymarket",
        "contract_id": condition_id,
        "title": title,
        "description": _text(event.get("description")) or "",
        "rules": rules,
        "close_time": _text(market.get("endDate") or event.get("endDate")),
        "resolved_time": _text(market.get("closedTime") or event.get("closedTime")),
        "resolution_source": _text(
            market.get("resolutionSource") or event.get("resolutionSource")
        ),
        "resolution": resolution,
        "source_url": source_url,
        "metadata": {
            "event_id": _text(event.get("id")),
            "event_slug": event_slug,
            "market_id": _text(market.get("id")),
            "market_slug": market_slug,
            "outcomes": outcomes,
            "canonical_yes_label": canonical_yes_label,
            "canonical_no_label": canonical_no_label,
            "original_title": original_title,
            "outcome_prices": prices,
            "resolved_by": _text(market.get("resolvedBy")),
            "uma_resolution_statuses": market.get("umaResolutionStatuses"),
            "neg_risk": market.get("negRisk"),
        },
    }
    return record, "accepted"


def rebuild_from_raw(venue: str, output_dir: str | Path) -> dict[str, Any]:
    if venue not in {"kalshi", "polymarket"}:
        raise ValueError("venue must be kalshi or polymarket")
    root = Path(output_dir)
    raw_path = root / f"{venue}-raw-pages.jsonl"
    if not raw_path.exists():
        raise FileNotFoundError(raw_path)
    contracts_path = root / f"{venue}-contracts-v2.jsonl"
    temporary = contracts_path.with_suffix(contracts_path.suffix + ".partial")
    counts: Counter[str] = Counter()
    seen: set[str] = set()
    pages = 0
    with raw_path.open("r", encoding="utf-8") as raw_file, temporary.open(
        "w", encoding="utf-8", newline="\n"
    ) as contracts_file:
        for line_number, line in enumerate(raw_file, 1):
            if not line.strip():
                continue
            try:
                raw_record = json.loads(line)
                payload = raw_record["payload"]
                raw_hash = str(raw_record["sha256"])
            except (KeyError, TypeError, json.JSONDecodeError) as exc:
                raise ValueError(f"{raw_path}:{line_number}: invalid raw page") from exc
            pages += 1
            if venue == "kalshi":
                items = payload.get("markets")
                if not isinstance(items, list):
                    raise ValueError(f"{raw_path}:{line_number}: missing markets")
                normalized = (
                    normalize_kalshi_market(item) for item in items if isinstance(item, dict)
                )
            else:
                events = payload.get("events")
                if not isinstance(events, list):
                    raise ValueError(f"{raw_path}:{line_number}: missing events")
                normalized = (
                    normalize_polymarket_market(market, event)
                    for event in events
                    if isinstance(event, dict)
                    for market in event.get("markets", [])
                    if isinstance(market, dict)
                )
            for record, status in normalized:
                counts[status] += 1
                if record is None:
                    continue
                key = f"{record['venue']}:{record['contract_id']}"
                if key in seen:
                    counts["duplicate"] += 1
                    continue
                record["metadata"]["raw_page_sha256"] = raw_hash
                contracts_file.write(
                    json.dumps(record, sort_keys=True, separators=(",", ":")) + "\n"
                )
                seen.add(key)
        contracts_file.flush()
        os.fsync(contracts_file.fileno())
    os.replace(temporary, contracts_path)
    manifest = {
        "schema_version": 2,
        "venue": venue,
        "rebuilt_at": _utc_now(),
        "pages": pages,
        "contracts": len(seen),
        "counts": dict(counts),
        "raw_pages_path": str(raw_path.resolve()),
        "raw_pages_sha256": _file_hash(raw_path),
        "contracts_path": str(contracts_path.resolve()),
        "contracts_sha256": _file_hash(contracts_path),
    }
    _atomic_json(root / f"{venue}-normalization-v2.json", manifest)
    return manifest


def backfill_polymarket_recent(
    output_dir: str | Path,
    *,
    start_time: str,
    end_time: str,
    max_pages: int | None = None,
    client: JsonClient | None = None,
) -> dict[str, Any]:
    start = _parse_time(start_time)
    end = _parse_time(end_time)
    if start >= end:
        raise ValueError("start_time must be earlier than end_time")
    root = Path(output_dir)
    root.mkdir(parents=True, exist_ok=True)
    contracts_path = root / "polymarket-overlap-contracts.jsonl"
    raw_path = root / "polymarket-overlap-raw-pages.jsonl"
    checkpoint_path = root / "polymarket-overlap-checkpoint.json"
    manifest_path = root / "polymarket-overlap-manifest.json"
    checkpoint = _load_recent_checkpoint(checkpoint_path, start_time, end_time)
    if checkpoint.get("complete") and manifest_path.exists():
        value = json.loads(manifest_path.read_text(encoding="utf-8"))
        if not isinstance(value, dict):
            raise ValueError(f"invalid manifest {manifest_path}")
        return value
    seen = _load_keys(contracts_path)
    counts = Counter(checkpoint.get("counts") or {})
    cursor = _text(checkpoint.get("cursor"))
    pages = int(checkpoint.get("pages") or 0)
    seen_cursor_hashes = set(checkpoint.get("seen_cursor_hashes") or [])
    if cursor:
        seen_cursor_hashes.add(hashlib.sha256(cursor.encode("utf-8")).hexdigest())
    http = client or JsonClient()
    complete = False
    with contracts_path.open("a", encoding="utf-8", newline="\n") as contracts_file, raw_path.open(
        "a", encoding="utf-8", newline="\n"
    ) as raw_file:
        while (max_pages is None or pages < max_pages) and not complete:
            params: dict[str, Any] = {
                "closed": "true",
                "limit": 500,
                "order": "closedTime",
                "ascending": "false",
            }
            if cursor:
                params["after_cursor"] = cursor
            raw_payload = http.get(POLYMARKET_URL, params)
            payload_list = raw_payload.get("events")
            if not isinstance(payload_list, list):
                raise RuntimeError("Polymarket reverse keyset response lacks events")
            next_cursor = _text(raw_payload.get("next_cursor"))
            raw_hash = _canonical_hash(raw_payload)
            raw_file.write(
                json.dumps(
                    {
                        "fetched_at": _utc_now(),
                        "url": POLYMARKET_URL,
                        "params": params,
                        "sha256": raw_hash,
                        "payload": raw_payload,
                    },
                    sort_keys=True,
                    separators=(",", ":"),
                )
                + "\n"
            )
            for event in payload_list:
                if not isinstance(event, dict):
                    continue
                event_closed = _parse_optional_time(event.get("closedTime"))
                if event_closed is not None and event_closed < start:
                    complete = True
                    continue
                if event_closed is not None and event_closed > end:
                    counts["outside_window"] += 1
                    continue
                for market in event.get("markets", []):
                    if not isinstance(market, dict):
                        continue
                    record, status = normalize_polymarket_market(market, event)
                    counts[status] += 1
                    if record is None:
                        continue
                    resolved = _parse_optional_time(record.get("resolved_time"))
                    if resolved is not None and not start <= resolved <= end:
                        counts["outside_window"] += 1
                        continue
                    key = f"{record['venue']}:{record['contract_id']}"
                    if key in seen:
                        counts["duplicate"] += 1
                        continue
                    record["metadata"]["raw_page_sha256"] = raw_hash
                    contracts_file.write(
                        json.dumps(record, sort_keys=True, separators=(",", ":")) + "\n"
                    )
                    seen.add(key)
            raw_file.flush()
            contracts_file.flush()
            os.fsync(raw_file.fileno())
            os.fsync(contracts_file.fileno())
            pages += 1
            if next_cursor and next_cursor == cursor:
                raise RuntimeError("Polymarket reverse keyset repeated its cursor")
            if next_cursor:
                cursor_hash = hashlib.sha256(next_cursor.encode("utf-8")).hexdigest()
                if cursor_hash in seen_cursor_hashes:
                    raise RuntimeError("Polymarket reverse keyset cycled to an earlier cursor")
                seen_cursor_hashes.add(cursor_hash)
            cursor = next_cursor
            if not payload_list or not cursor:
                complete = True
            checkpoint = {
                "schema_version": 1,
                "venue": "polymarket-overlap",
                "start_time": start_time,
                "end_time": end_time,
                "updated_at": _utc_now(),
                "pages": pages,
                "cursor": cursor,
                "seen_cursor_hashes": sorted(seen_cursor_hashes),
                "contracts": len(seen),
                "counts": dict(counts),
                "complete": complete,
            }
            _atomic_json(checkpoint_path, checkpoint)
    manifest = {
        **checkpoint,
        "finished_at": _utc_now(),
        "contracts_path": str(contracts_path.resolve()),
        "contracts_sha256": _file_hash(contracts_path),
        "raw_pages_path": str(raw_path.resolve()),
        "raw_pages_sha256": _file_hash(raw_path),
    }
    _atomic_json(manifest_path, manifest)
    return manifest


def build_aligned_window(
    output_dir: str | Path,
    *,
    start_time: str,
    end_time: str,
) -> dict[str, Any]:
    start = _parse_time(start_time)
    end = _parse_time(end_time)
    if start >= end:
        raise ValueError("start_time must be earlier than end_time")
    root = Path(output_dir)
    sources = {
        "kalshi": root / "kalshi-contracts.jsonl",
        "polymarket": root / "polymarket-overlap-contracts.jsonl",
    }
    observed: dict[str, tuple[datetime, datetime]] = {}
    for venue, source in sources.items():
        if not source.exists():
            raise FileNotFoundError(source)
        minimum: datetime | None = None
        maximum: datetime | None = None
        with source.open("r", encoding="utf-8") as input_file:
            for line_number, line in enumerate(input_file, 1):
                if not line.strip():
                    continue
                try:
                    record = json.loads(line)
                except json.JSONDecodeError as exc:
                    raise ValueError(f"{source}:{line_number}: invalid JSON") from exc
                terminal = _parse_optional_time(
                    record.get("resolved_time") or record.get("close_time")
                )
                if terminal is None or not start <= terminal <= end:
                    continue
                minimum = terminal if minimum is None or terminal < minimum else minimum
                maximum = terminal if maximum is None or terminal > maximum else maximum
        if minimum is None or maximum is None:
            raise ValueError(
                f"{venue} has no contracts in requested window "
                f"{start.isoformat()} to {end.isoformat()}"
            )
        observed[venue] = (minimum, maximum)

    overlap_start = max(bounds[0] for bounds in observed.values())
    overlap_end = min(bounds[1] for bounds in observed.values())
    if overlap_start > overlap_end:
        raise ValueError(
            "venues have no overlapping observed terminal-time range within the "
            "requested window"
        )

    outputs: dict[str, dict[str, Any]] = {}
    for venue, source in sources.items():
        destination = root / f"aligned-{venue}-contracts.jsonl"
        temporary = destination.with_suffix(destination.suffix + ".partial")
        counts: Counter[str] = Counter()
        minimum: datetime | None = None
        maximum: datetime | None = None
        with source.open("r", encoding="utf-8") as input_file, temporary.open(
            "w", encoding="utf-8", newline="\n"
        ) as output_file:
            for line_number, line in enumerate(input_file, 1):
                if not line.strip():
                    continue
                try:
                    record = json.loads(line)
                except json.JSONDecodeError as exc:
                    raise ValueError(f"{source}:{line_number}: invalid JSON") from exc
                terminal = _parse_optional_time(
                    record.get("resolved_time") or record.get("close_time")
                )
                if terminal is None:
                    counts["missing_terminal_time"] += 1
                    continue
                if not start <= terminal <= end:
                    counts["outside_window"] += 1
                    continue
                if not overlap_start <= terminal <= overlap_end:
                    counts["outside_window"] += 1
                    counts["outside_overlap"] += 1
                    continue
                output_file.write(
                    json.dumps(record, sort_keys=True, separators=(",", ":")) + "\n"
                )
                counts["included"] += 1
                minimum = terminal if minimum is None or terminal < minimum else minimum
                maximum = terminal if maximum is None or terminal > maximum else maximum
            output_file.flush()
            os.fsync(output_file.fileno())
        os.replace(temporary, destination)
        outputs[venue] = {
            "source": str(source.resolve()),
            "path": str(destination.resolve()),
            "sha256": _file_hash(destination),
            "counts": dict(counts),
            "minimum_terminal_time": minimum.isoformat() if minimum else None,
            "maximum_terminal_time": maximum.isoformat() if maximum else None,
        }
    manifest = {
        "schema_version": 2,
        "created_at": _utc_now(),
        "requested_window": {"start": start.isoformat(), "end": end.isoformat()},
        "window": {
            "start": overlap_start.isoformat(),
            "end": overlap_end.isoformat(),
        },
        "observed_ranges_within_requested_window": {
            venue: {"start": bounds[0].isoformat(), "end": bounds[1].isoformat()}
            for venue, bounds in observed.items()
        },
        "venues": outputs,
    }
    _atomic_json(root / "aligned-window-manifest.json", manifest)
    return manifest


class JsonClient:
    def __init__(
        self, *, timeout: float = 60.0, attempts: int = 6, minimum_interval: float = 0.25
    ) -> None:
        self.timeout = timeout
        self.attempts = attempts
        self.minimum_interval = minimum_interval
        self._last_start = 0.0

    def get(self, url: str, params: Mapping[str, Any]) -> dict[str, Any]:
        payload = self._get_json(url, params)
        if not isinstance(payload, dict):
            raise RuntimeError(f"{url} returned non-object JSON")
        return payload

    def get_list(self, url: str, params: Mapping[str, Any]) -> list[Any]:
        payload = self._get_json(url, params)
        if not isinstance(payload, list):
            raise RuntimeError(f"{url} returned non-array JSON")
        return payload

    def _get_json(self, url: str, params: Mapping[str, Any]) -> Any:
        target = f"{url}?{urllib.parse.urlencode(params)}"
        for attempt in range(self.attempts):
            delay_until_allowed = self.minimum_interval - (time.monotonic() - self._last_start)
            if delay_until_allowed > 0:
                time.sleep(delay_until_allowed)
            self._last_start = time.monotonic()
            request = urllib.request.Request(
                target,
                headers={"Accept": "application/json", "User-Agent": "RikaResearch/0.1"},
            )
            try:
                with urllib.request.urlopen(request, timeout=self.timeout) as response:
                    payload = json.loads(response.read())
                return payload
            except urllib.error.HTTPError as exc:
                if exc.code not in {408, 409, 429, 500, 502, 503, 504} or attempt + 1 == self.attempts:
                    detail = exc.read().decode("utf-8", errors="replace")[:1000]
                    raise RuntimeError(f"GET {url} failed with HTTP {exc.code}: {detail}") from exc
                retry_after = exc.headers.get("Retry-After")
                delay = float(retry_after) if retry_after and retry_after.isdigit() else 2**attempt
            except urllib.error.URLError as exc:
                if attempt + 1 == self.attempts:
                    raise RuntimeError(f"GET {url} failed: {exc.reason}") from exc
                delay = 2**attempt
            time.sleep(min(delay, 30.0))
        raise AssertionError("unreachable")


def backfill(
    venue: str,
    output_dir: str | Path,
    *,
    max_contracts: int | None = None,
    max_pages: int | None = None,
    client: JsonClient | None = None,
) -> dict[str, Any]:
    if venue not in {"kalshi", "polymarket"}:
        raise ValueError("venue must be kalshi or polymarket")
    root = Path(output_dir)
    root.mkdir(parents=True, exist_ok=True)
    contracts_path = root / f"{venue}-contracts.jsonl"
    raw_path = root / f"{venue}-raw-pages.jsonl"
    checkpoint_path = root / f"{venue}-checkpoint.json"
    manifest_path = root / f"{venue}-manifest.json"
    checkpoint = _load_checkpoint(checkpoint_path, venue)
    if checkpoint.get("complete") and manifest_path.exists():
        existing_manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        if not isinstance(existing_manifest, dict):
            raise ValueError(f"invalid manifest {manifest_path}")
        return existing_manifest
    seen = _load_keys(contracts_path)
    counts = Counter(checkpoint.get("counts") or {})
    cursor = checkpoint.get("cursor")
    pages = int(checkpoint.get("pages") or 0)
    http = client or JsonClient()
    started_at = checkpoint.get("started_at") or _utc_now()

    with contracts_path.open("a", encoding="utf-8", newline="\n") as contracts_file, raw_path.open(
        "a", encoding="utf-8", newline="\n"
    ) as raw_file:
        while True:
            if max_pages is not None and pages >= max_pages:
                break
            if max_contracts is not None and len(seen) >= max_contracts:
                break
            if venue == "kalshi":
                params: dict[str, Any] = {"limit": 1000, "mve_filter": "exclude"}
                if cursor:
                    params["cursor"] = cursor
                payload = http.get(KALSHI_URL, params)
                items = payload.get("markets")
                if not isinstance(items, list):
                    raise RuntimeError("Kalshi historical response lacks markets")
                normalized = (normalize_kalshi_market(item) for item in items if isinstance(item, dict))
                next_cursor = _text(payload.get("cursor"))
                url = KALSHI_URL
            else:
                params = {"closed": "true", "limit": 500}
                if cursor:
                    params["after_cursor"] = cursor
                payload = http.get(POLYMARKET_URL, params)
                events = payload.get("events")
                if not isinstance(events, list):
                    raise RuntimeError("Polymarket historical response lacks events")
                normalized = (
                    normalize_polymarket_market(market, event)
                    for event in events
                    if isinstance(event, dict)
                    for market in event.get("markets", [])
                    if isinstance(market, dict)
                )
                next_cursor = _text(payload.get("next_cursor"))
                url = POLYMARKET_URL

            raw_record = {
                "fetched_at": _utc_now(),
                "url": url,
                "params": params,
                "sha256": _canonical_hash(payload),
                "payload": payload,
            }
            raw_file.write(json.dumps(raw_record, sort_keys=True, separators=(",", ":")) + "\n")
            raw_file.flush()
            os.fsync(raw_file.fileno())
            for record, status in normalized:
                counts[status] += 1
                if record is None:
                    continue
                key = f"{record['venue']}:{record['contract_id']}"
                if key in seen:
                    counts["duplicate"] += 1
                    continue
                record["metadata"]["raw_page_sha256"] = raw_record["sha256"]
                contracts_file.write(
                    json.dumps(record, sort_keys=True, separators=(",", ":")) + "\n"
                )
                seen.add(key)
            contracts_file.flush()
            os.fsync(contracts_file.fileno())
            pages += 1
            if next_cursor and next_cursor == cursor:
                raise RuntimeError(f"{venue} repeated pagination cursor")
            cursor = next_cursor
            checkpoint = {
                "schema_version": 1,
                "venue": venue,
                "started_at": started_at,
                "updated_at": _utc_now(),
                "pages": pages,
                "cursor": cursor,
                "contracts": len(seen),
                "counts": dict(counts),
                "complete": not bool(cursor),
            }
            _atomic_json(checkpoint_path, checkpoint)
            if not cursor:
                break

    complete = not bool(cursor)
    manifest = {
        **checkpoint,
        "finished_at": _utc_now(),
        "complete": complete,
        "contracts_path": str(contracts_path.resolve()),
        "contracts_sha256": _file_hash(contracts_path),
        "raw_pages_path": str(raw_path.resolve()),
        "raw_pages_sha256": _file_hash(raw_path),
    }
    _atomic_json(manifest_path, manifest)
    return manifest


def _load_checkpoint(path: Path, venue: str) -> dict[str, Any]:
    if not path.exists():
        return {}
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict) or value.get("venue") != venue:
        raise ValueError(f"invalid checkpoint {path}")
    if value.get("complete"):
        return value
    return value


def _load_recent_checkpoint(path: Path, start_time: str, end_time: str) -> dict[str, Any]:
    if not path.exists():
        return {}
    value = json.loads(path.read_text(encoding="utf-8"))
    if (
        not isinstance(value, dict)
        or value.get("venue") != "polymarket-overlap"
        or value.get("start_time") != start_time
        or value.get("end_time") != end_time
    ):
        raise ValueError(f"invalid or mismatched checkpoint {path}")
    return value


def _load_keys(path: Path) -> set[str]:
    if not path.exists():
        return set()
    result: set[str] = set()
    with path.open("r", encoding="utf-8") as handle:
        for line_number, line in enumerate(handle, 1):
            if not line.strip():
                continue
            try:
                row = json.loads(line)
                result.add(f"{row['venue']}:{row['contract_id']}")
            except (KeyError, TypeError, json.JSONDecodeError) as exc:
                raise ValueError(f"{path}:{line_number}: invalid existing contract") from exc
    return result


def _atomic_json(path: Path, value: Mapping[str, Any]) -> None:
    temporary = path.with_suffix(path.suffix + ".partial")
    temporary.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(temporary, path)


def _canonical_hash(value: Any) -> str:
    encoded = json.dumps(value, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _file_hash(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _json_list(value: Any) -> list[str]:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except json.JSONDecodeError:
            return []
    if not isinstance(value, list):
        return []
    return [str(item) for item in value]


def _text(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _number(value: Any) -> float | None:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _utc_now() -> str:
    return datetime.now(UTC).isoformat()


def _parse_time(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _parse_optional_time(value: Any) -> datetime | None:
    text = _text(value)
    if text is None:
        return None
    try:
        return _parse_time(text)
    except ValueError:
        return None


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Backfill historical resolved contracts")
    parser.add_argument("venue", choices=("kalshi", "polymarket"))
    parser.add_argument("output_dir", type=Path)
    parser.add_argument("--max-contracts", type=int)
    parser.add_argument("--max-pages", type=int)
    parser.add_argument("--rebuild-from-raw", action="store_true")
    parser.add_argument("--recent-start")
    parser.add_argument("--recent-end")
    parser.add_argument("--align-window", action="store_true")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    if args.align_window:
        if not args.recent_start or not args.recent_end:
            raise SystemExit("--align-window requires --recent-start and --recent-end")
        manifest = build_aligned_window(
            args.output_dir, start_time=args.recent_start, end_time=args.recent_end
        )
    elif args.recent_start or args.recent_end:
        if args.venue != "polymarket" or not args.recent_start or not args.recent_end:
            raise SystemExit("--recent-start and --recent-end require venue=polymarket")
        manifest = backfill_polymarket_recent(
            args.output_dir,
            start_time=args.recent_start,
            end_time=args.recent_end,
            max_pages=args.max_pages,
        )
    elif args.rebuild_from_raw:
        manifest = rebuild_from_raw(args.venue, args.output_dir)
    else:
        manifest = backfill(
            args.venue,
            args.output_dir,
            max_contracts=args.max_contracts,
            max_pages=args.max_pages,
        )
    print(json.dumps(manifest, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
