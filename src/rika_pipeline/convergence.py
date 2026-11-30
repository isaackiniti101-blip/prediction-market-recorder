from __future__ import annotations

import hashlib
import json
import math
import os
import sqlite3
import struct
import time
import urllib.error
import urllib.request
from collections import defaultdict, deque
from collections.abc import Iterable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from itertools import combinations, product
from pathlib import Path
from typing import Any


SCHEMA_VERSION = 1
PROMPT_VERSION = "resolution-equivalence-v1"
RESOLUTIONS = frozenset({"yes", "no", "void", "unknown"})
VERDICTS = frozenset({"equivalent", "inverse", "not_equivalent", "ambiguous"})


@dataclass(frozen=True, slots=True)
class Contract:
    venue: str
    contract_id: str
    title: str
    rules: str
    resolution: str
    description: str = ""
    close_time: str | None = None
    resolved_time: str | None = None
    resolution_source: str | None = None
    source_url: str | None = None
    metadata: dict[str, Any] | None = None

    @property
    def key(self) -> str:
        return f"{self.venue}:{self.contract_id}"

    @property
    def semantic_text(self) -> str:
        fields = [
            f"Title: {self.title.strip()}",
            f"Description: {self.description.strip()}",
            f"Rules: {self.rules.strip()}",
            f"Close time: {self.close_time or 'unspecified'}",
            f"Resolution source: {self.resolution_source or 'unspecified'}",
        ]
        return "\n".join(fields)

    @property
    def text_hash(self) -> str:
        return hashlib.sha256(self.semantic_text.encode("utf-8")).hexdigest()

    @classmethod
    def from_mapping(cls, value: dict[str, Any]) -> Contract:
        required = ("venue", "contract_id", "title", "rules", "resolution")
        missing = [name for name in required if not str(value.get(name) or "").strip()]
        if missing:
            raise ValueError(f"missing required fields: {', '.join(missing)}")
        resolution = str(value["resolution"]).strip().lower()
        if resolution not in RESOLUTIONS:
            raise ValueError(
                f"resolution must be one of {sorted(RESOLUTIONS)}, got {resolution!r}"
            )
        metadata = value.get("metadata")
        if metadata is not None and not isinstance(metadata, dict):
            raise ValueError("metadata must be an object")
        return cls(
            venue=str(value["venue"]).strip().lower(),
            contract_id=str(value["contract_id"]).strip(),
            title=str(value["title"]).strip(),
            rules=str(value["rules"]).strip(),
            resolution=resolution,
            description=str(value.get("description") or "").strip(),
            close_time=_optional_text(value.get("close_time")),
            resolved_time=_optional_text(value.get("resolved_time")),
            resolution_source=_optional_text(value.get("resolution_source")),
            source_url=_optional_text(value.get("source_url")),
            metadata=metadata,
        )


@dataclass(frozen=True, slots=True)
class CombinationMetric:
    venues: tuple[str, ...]
    comparable: int
    converged: int
    diverged: int
    excluded: int
    duplicate_groups: int
    convergence_rate: float | None
    ci_low: float | None
    ci_high: float | None


class ConvergenceDatabase:
    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.connection = sqlite3.connect(self.path)
        self.connection.row_factory = sqlite3.Row
        self.connection.execute("PRAGMA foreign_keys = ON")
        self.connection.execute("PRAGMA journal_mode = WAL")
        self.connection.execute("PRAGMA synchronous = NORMAL")
        self.connection.execute("PRAGMA wal_autocheckpoint = 100000")
        self.connection.execute("PRAGMA temp_store = MEMORY")

    def __enter__(self) -> ConvergenceDatabase:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def close(self) -> None:
        self.connection.close()

    def init(self) -> None:
        self.connection.executescript(
            """
            CREATE TABLE IF NOT EXISTS convergence_meta (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS convergence_contracts (
                contract_key TEXT PRIMARY KEY,
                venue TEXT NOT NULL,
                contract_id TEXT NOT NULL,
                title TEXT NOT NULL,
                description TEXT NOT NULL,
                rules TEXT NOT NULL,
                close_time TEXT,
                resolved_time TEXT,
                resolution_source TEXT,
                resolution TEXT NOT NULL,
                source_url TEXT,
                metadata_json TEXT NOT NULL,
                semantic_text TEXT NOT NULL,
                text_hash TEXT NOT NULL,
                UNIQUE(venue, contract_id)
            );
            CREATE INDEX IF NOT EXISTS convergence_contracts_venue
                ON convergence_contracts(venue);
            CREATE INDEX IF NOT EXISTS convergence_contracts_hash
                ON convergence_contracts(text_hash);
            CREATE TABLE IF NOT EXISTS convergence_embedding_cache (
                text_hash TEXT NOT NULL,
                model TEXT NOT NULL,
                dimensions INTEGER NOT NULL,
                vector BLOB NOT NULL,
                PRIMARY KEY(text_hash, model, dimensions)
            );
            CREATE TABLE IF NOT EXISTS convergence_candidates (
                left_key TEXT NOT NULL,
                right_key TEXT NOT NULL,
                embedding_model TEXT NOT NULL,
                dimensions INTEGER NOT NULL,
                similarity REAL NOT NULL,
                PRIMARY KEY(left_key, right_key),
                FOREIGN KEY(left_key) REFERENCES convergence_contracts(contract_key),
                FOREIGN KEY(right_key) REFERENCES convergence_contracts(contract_key)
            );
            CREATE TABLE IF NOT EXISTS convergence_verdicts (
                left_key TEXT NOT NULL,
                right_key TEXT NOT NULL,
                verdict TEXT NOT NULL,
                confidence REAL NOT NULL,
                reason TEXT NOT NULL,
                model TEXT NOT NULL,
                prompt_version TEXT NOT NULL,
                raw_json TEXT NOT NULL,
                created_at INTEGER NOT NULL,
                PRIMARY KEY(left_key, right_key, model, prompt_version),
                FOREIGN KEY(left_key) REFERENCES convergence_contracts(contract_key),
                FOREIGN KEY(right_key) REFERENCES convergence_contracts(contract_key)
            );
            """
        )
        found = self.connection.execute(
            "SELECT value FROM convergence_meta WHERE key = 'schema_version'"
        ).fetchone()
        if found is not None and int(found["value"]) != SCHEMA_VERSION:
            raise RuntimeError(
                f"unsupported convergence schema {found['value']}; expected {SCHEMA_VERSION}"
            )
        self.connection.execute(
            "INSERT OR IGNORE INTO convergence_meta(key, value) VALUES ('schema_version', ?)",
            (str(SCHEMA_VERSION),),
        )
        self.connection.commit()

    def ingest_jsonl(self, path: str | Path, *, skip_lines: int = 0) -> tuple[int, int]:
        if skip_lines < 0:
            raise ValueError("skip_lines must be non-negative")
        inserted = 0
        unchanged = 0
        batch: dict[str, dict[str, Any]] = {}

        def flush() -> None:
            nonlocal inserted, unchanged
            if not batch:
                return
            existing: dict[str, sqlite3.Row] = {}
            keys = list(batch)
            for offset in range(0, len(keys), 500):
                group = keys[offset : offset + 500]
                placeholders = ",".join("?" for _ in group)
                rows = self.connection.execute(
                    f"SELECT * FROM convergence_contracts "
                    f"WHERE contract_key IN ({placeholders})",
                    group,
                )
                existing.update((row["contract_key"], row) for row in rows)
            pending: list[tuple[Any, ...]] = []
            columns = list(next(iter(batch.values())))
            for key, values in batch.items():
                found = existing.get(key)
                if found is not None:
                    if not all(found[name] == value for name, value in values.items()):
                        raise ValueError(f"conflicting duplicate {key!r}")
                    unchanged += 1
                else:
                    pending.append(tuple(values.values()))
            if pending:
                column_sql = ", ".join(columns)
                placeholders = ", ".join("?" for _ in columns)
                self.connection.executemany(
                    f"INSERT INTO convergence_contracts({column_sql}) VALUES ({placeholders})",
                    pending,
                )
                inserted += len(pending)
            self.connection.commit()
            batch.clear()

        with Path(path).open("r", encoding="utf-8") as handle:
            for line_number, line in enumerate(handle, 1):
                if line_number <= skip_lines:
                    continue
                if not line.strip():
                    continue
                try:
                    raw = json.loads(line)
                    if not isinstance(raw, dict):
                        raise ValueError("line must contain a JSON object")
                    contract = Contract.from_mapping(raw)
                except (ValueError, json.JSONDecodeError) as exc:
                    raise ValueError(f"{path}:{line_number}: {exc}") from exc
                values = _contract_values(contract)
                staged = batch.get(contract.key)
                if staged is not None:
                    if staged != values:
                        raise ValueError(f"{path}:{line_number}: conflicting duplicate {contract.key!r}")
                    unchanged += 1
                    continue
                batch[contract.key] = values
                if len(batch) >= 5000:
                    try:
                        flush()
                    except ValueError as exc:
                        raise ValueError(f"{path}:{line_number}: {exc}") from exc
        flush()
        return inserted, unchanged

    def contracts(self) -> list[sqlite3.Row]:
        return list(
            self.connection.execute(
                "SELECT * FROM convergence_contracts ORDER BY venue, contract_id"
            )
        )

    def missing_embedding_texts(
        self, model: str, dimensions: int
    ) -> list[sqlite3.Row]:
        return list(
            self.connection.execute(
                """
                SELECT MIN(contract_key) AS contract_key, text_hash, semantic_text
                FROM convergence_contracts c
                WHERE NOT EXISTS (
                    SELECT 1 FROM convergence_embedding_cache e
                    WHERE e.text_hash = c.text_hash AND e.model = ? AND e.dimensions = ?
                )
                GROUP BY text_hash, semantic_text
                ORDER BY contract_key
                """,
                (model, dimensions),
            )
        )

    def store_embedding(
        self, text_hash: str, model: str, dimensions: int, vector: Sequence[float]
    ) -> None:
        if len(vector) != dimensions:
            raise ValueError(f"embedding has {len(vector)} dimensions; expected {dimensions}")
        packed = struct.pack(f"<{dimensions}f", *vector)
        self.connection.execute(
            """
            INSERT OR REPLACE INTO convergence_embedding_cache(
                text_hash, model, dimensions, vector
            ) VALUES (?, ?, ?, ?)
            """,
            (text_hash, model, dimensions, packed),
        )

    def embedded_contracts(
        self, model: str, dimensions: int
    ) -> list[tuple[str, str, tuple[float, ...]]]:
        rows = self.connection.execute(
            """
            SELECT c.contract_key, c.venue, e.vector
            FROM convergence_contracts c
            JOIN convergence_embedding_cache e ON e.text_hash = c.text_hash
            WHERE e.model = ? AND e.dimensions = ?
            ORDER BY c.contract_key
            """,
            (model, dimensions),
        )
        return [
            (
                row["contract_key"],
                row["venue"],
                struct.unpack(f"<{dimensions}f", row["vector"]),
            )
            for row in rows
        ]

    def replace_candidates(
        self,
        rows: Iterable[tuple[str, str, str, int, float]],
    ) -> int:
        self.connection.execute("DELETE FROM convergence_candidates")
        count = 0
        for row in rows:
            self.connection.execute(
                """
                INSERT INTO convergence_candidates(
                    left_key, right_key, embedding_model, dimensions, similarity
                ) VALUES (?, ?, ?, ?, ?)
                """,
                row,
            )
            count += 1
        self.connection.commit()
        return count

    def unverified_candidates(
        self,
        model: str,
        prompt_version: str = PROMPT_VERSION,
        *,
        limit: int | None = None,
        diverse_left: bool = False,
    ) -> list[sqlite3.Row]:
        order = (
            "candidate_rank, p.similarity DESC, p.left_key, p.right_key"
            if diverse_left
            else "p.similarity DESC, p.left_key, p.right_key"
        )
        ranked = (
            """WITH ranked_candidates AS (
                   SELECT p.*,
                          ROW_NUMBER() OVER (
                              PARTITION BY p.left_key
                              ORDER BY p.similarity DESC, p.right_key
                          ) AS candidate_rank
                   FROM convergence_candidates p
               )"""
            if diverse_left
            else ""
        )
        candidate_table = "ranked_candidates" if diverse_left else "convergence_candidates"
        limit_sql = " LIMIT ?" if limit is not None else ""
        parameters: tuple[Any, ...] = (model, prompt_version)
        if limit is not None:
            parameters += (limit,)
        return list(
            self.connection.execute(
                f"""
                {ranked}
                SELECT p.*,
                       l.venue AS left_venue, l.title AS left_title,
                       l.description AS left_description, l.rules AS left_rules,
                       l.close_time AS left_close_time,
                       l.resolution_source AS left_resolution_source,
                       r.venue AS right_venue, r.title AS right_title,
                       r.description AS right_description, r.rules AS right_rules,
                       r.close_time AS right_close_time,
                       r.resolution_source AS right_resolution_source
                FROM {candidate_table} p
                JOIN convergence_contracts l ON l.contract_key = p.left_key
                JOIN convergence_contracts r ON r.contract_key = p.right_key
                WHERE NOT EXISTS (
                    SELECT 1 FROM convergence_verdicts v
                    WHERE v.left_key = p.left_key AND v.right_key = p.right_key
                      AND v.model = ? AND v.prompt_version = ?
                )
                ORDER BY {order}{limit_sql}
                """,
                parameters,
            )
        )

    def store_verdict(
        self,
        left_key: str,
        right_key: str,
        verdict: str,
        confidence: float,
        reason: str,
        model: str,
        raw: dict[str, Any],
        prompt_version: str = PROMPT_VERSION,
    ) -> None:
        if verdict not in VERDICTS:
            raise ValueError(f"invalid verifier verdict {verdict!r}")
        if not 0.0 <= confidence <= 1.0:
            raise ValueError("verifier confidence must be in [0, 1]")
        self.connection.execute(
            """
            INSERT OR REPLACE INTO convergence_verdicts(
                left_key, right_key, verdict, confidence, reason, model,
                prompt_version, raw_json, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                left_key,
                right_key,
                verdict,
                confidence,
                reason[:2000],
                model,
                prompt_version,
                json.dumps(raw, sort_keys=True, separators=(",", ":")),
                int(time.time()),
            ),
        )
        self.connection.commit()

    def export_blind_candidates(
        self,
        path: str | Path,
        *,
        limit: int | None = None,
        diverse_left: bool = False,
    ) -> int:
        ranked = (
            """WITH ranked_candidates AS (
                   SELECT p.*,
                          ROW_NUMBER() OVER (
                              PARTITION BY p.left_key
                              ORDER BY p.similarity DESC, p.right_key
                          ) AS candidate_rank
                   FROM convergence_candidates p
               )"""
            if diverse_left
            else ""
        )
        candidate_table = "ranked_candidates" if diverse_left else "convergence_candidates"
        order = (
            "candidate_rank, p.similarity DESC, p.left_key, p.right_key"
            if diverse_left
            else "p.similarity DESC, p.left_key, p.right_key"
        )
        query = f"""
            {ranked}
            SELECT p.left_key, p.right_key, p.similarity,
                   l.venue AS left_venue, l.title AS left_title,
                   l.description AS left_description, l.rules AS left_rules,
                   l.close_time AS left_close_time,
                   l.resolution_source AS left_resolution_source,
                   r.venue AS right_venue, r.title AS right_title,
                   r.description AS right_description, r.rules AS right_rules,
                   r.close_time AS right_close_time,
                   r.resolution_source AS right_resolution_source
            FROM {candidate_table} p
            JOIN convergence_contracts l ON l.contract_key = p.left_key
            JOIN convergence_contracts r ON r.contract_key = p.right_key
            ORDER BY {order}
        """
        rows = self.connection.execute(query)
        count = 0
        with Path(path).open("w", encoding="utf-8", newline="\n") as handle:
            for row in rows:
                if limit is not None and count >= limit:
                    break
                record = {name: row[name] for name in row.keys()}
                record["prompt_version"] = PROMPT_VERSION
                handle.write(json.dumps(record, sort_keys=True, separators=(",", ":")) + "\n")
                count += 1
        return count

    def import_verdicts_jsonl(
        self,
        path: str | Path,
        *,
        model: str,
        prompt_version: str = PROMPT_VERSION,
    ) -> int:
        known_pairs = {
            (row["left_key"], row["right_key"])
            for row in self.connection.execute(
                "SELECT left_key, right_key FROM convergence_candidates"
            )
        }
        count = 0
        with Path(path).open("r", encoding="utf-8") as handle:
            for line_number, line in enumerate(handle, 1):
                if not line.strip():
                    continue
                try:
                    raw = json.loads(line)
                    if not isinstance(raw, dict):
                        raise ValueError("line must be a JSON object")
                    left = str(raw["left_key"])
                    right = str(raw["right_key"])
                    pair = tuple(sorted((left, right)))
                    if pair not in known_pairs:
                        raise ValueError(f"unknown candidate pair {pair!r}")
                    self.store_verdict(
                        pair[0],
                        pair[1],
                        str(raw["verdict"]).strip().lower(),
                        float(raw["confidence"]),
                        str(raw["reason"]).strip(),
                        model,
                        raw,
                        prompt_version,
                    )
                except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
                    raise ValueError(f"{path}:{line_number}: {exc}") from exc
                count += 1
        return count


def embed_missing(
    database: ConvergenceDatabase,
    *,
    model: str = "text-embedding-3-small",
    dimensions: int = 512,
    batch_size: int = 128,
    api_key_env: str = "OPENAI_API_KEY",
    base_url: str = "https://api.openai.com/v1",
    timeout: float = 120.0,
) -> int:
    api_key = os.environ.get(api_key_env)
    if not api_key:
        raise RuntimeError(f"{api_key_env} is required")
    missing = database.missing_embedding_texts(model, dimensions)
    completed = 0
    for offset in range(0, len(missing), batch_size):
        batch = missing[offset : offset + batch_size]
        payload = {"model": model, "input": [row["semantic_text"] for row in batch]}
        if model.startswith("text-embedding-3"):
            payload["dimensions"] = dimensions
        response = _post_json(
            f"{base_url.rstrip('/')}/embeddings", payload, api_key, timeout=timeout
        )
        data = response.get("data")
        if not isinstance(data, list) or len(data) != len(batch):
            raise RuntimeError("embedding API returned the wrong number of vectors")
        indexed = sorted(data, key=lambda item: int(item.get("index", -1)))
        for row, item in zip(batch, indexed):
            vector = item.get("embedding")
            if not isinstance(vector, list):
                raise RuntimeError("embedding response lacks a numeric vector")
            database.store_embedding(row["text_hash"], model, dimensions, vector)
            completed += 1
        database.connection.commit()
    return completed


def generate_candidates(
    database: ConvergenceDatabase,
    *,
    model: str = "text-embedding-3-small",
    dimensions: int = 512,
    top_k: int = 40,
    minimum_similarity: float = 0.72,
    ef_search: int = 200,
    allow_bruteforce: bool = False,
) -> int:
    embedded = database.embedded_contracts(model, dimensions)
    if len(embedded) != len(database.contracts()):
        raise RuntimeError("not every contract has an embedding for the selected model/dimensions")
    if len(embedded) < 2:
        return database.replace_candidates([])
    venue_count = len({venue for _, venue, _ in embedded})
    retrieval_k = min(len(embedded) - 1, top_k * max(2, venue_count))
    try:
        neighbors = _hnsw_neighbors(embedded, dimensions, retrieval_k, ef_search)
    except ImportError:
        if len(embedded) > 20_000 or not allow_bruteforce:
            raise RuntimeError(
                "hnswlib and numpy are required for scalable retrieval; install .[convergence] "
                "or use --allow-bruteforce for a bounded experiment"
            ) from None
        neighbors = _bruteforce_neighbors(embedded, retrieval_k)
    candidates: dict[tuple[str, str], float] = {}
    venue_by_key = {key: venue for key, venue, _ in embedded}
    for key, matches in neighbors.items():
        for other, similarity in matches:
            if venue_by_key[key] == venue_by_key[other] or similarity < minimum_similarity:
                continue
            pair = tuple(sorted((key, other)))
            candidates[pair] = max(candidates.get(pair, -1.0), similarity)
    rows = (
        (left, right, model, dimensions, similarity)
        for (left, right), similarity in sorted(candidates.items())
    )
    return database.replace_candidates(rows)


def verify_candidates(
    database: ConvergenceDatabase,
    *,
    model: str,
    api_key_env: str,
    base_url: str,
    limit: int | None = None,
    timeout: float = 120.0,
    response_format: bool = True,
    concurrency: int = 16,
    diverse_left: bool = False,
) -> dict[str, int]:
    api_key = os.environ.get(api_key_env)
    if not api_key:
        raise RuntimeError(f"{api_key_env} is required")
    candidates = database.unverified_candidates(
        model, limit=limit, diverse_left=diverse_left
    )
    if concurrency < 1:
        raise ValueError("concurrency must be positive")

    def request_verdict(row: sqlite3.Row) -> tuple[sqlite3.Row, str, float, str, dict[str, Any]]:
        body: dict[str, Any] = {
            "model": model,
            "temperature": 0,
            "messages": [
                {"role": "system", "content": _verifier_system_prompt()},
                {"role": "user", "content": _verifier_pair_prompt(row)},
            ],
        }
        if response_format:
            body["response_format"] = {"type": "json_object"}
        response = _post_json(
            f"{base_url.rstrip('/')}/chat/completions", body, api_key, timeout=timeout
        )
        try:
            content = response["choices"][0]["message"]["content"]
            parsed = json.loads(_strip_json_fence(content))
            verdict = str(parsed["verdict"]).strip().lower()
            confidence = float(parsed["confidence"])
            reason = str(parsed["reason"]).strip()
        except (KeyError, IndexError, TypeError, ValueError, json.JSONDecodeError) as exc:
            raise RuntimeError(
                f"invalid verifier response for {row['left_key']} / {row['right_key']}"
            ) from exc
        return row, verdict, confidence, reason, response

    counts: dict[str, int] = defaultdict(int)
    with ThreadPoolExecutor(max_workers=concurrency) as executor:
        results = executor.map(request_verdict, candidates)
        for row, verdict, confidence, reason, response in results:
            database.store_verdict(
            row["left_key"], row["right_key"], verdict, confidence, reason, model, response
            )
            counts[verdict] += 1
    return dict(counts)


def calculate_metrics(
    database: ConvergenceDatabase,
    *,
    verifier_model: str,
    minimum_confidence: float = 0.8,
    maximum_combination_size: int | None = None,
) -> tuple[list[CombinationMetric], dict[str, int]]:
    contracts = {row["contract_key"]: row for row in database.contracts()}
    verdict_rows = list(
        database.connection.execute(
            """
            SELECT * FROM convergence_verdicts
            WHERE model = ? AND prompt_version = ?
              AND confidence >= ? AND verdict IN ('equivalent', 'inverse')
            ORDER BY left_key, right_key
            """,
            (verifier_model, PROMPT_VERSION, minimum_confidence),
        )
    )
    edge: dict[tuple[str, str], sqlite3.Row] = {}
    adjacency: dict[str, set[str]] = defaultdict(set)
    for row in verdict_rows:
        pair = tuple(sorted((row["left_key"], row["right_key"])))
        edge[pair] = row
        adjacency[pair[0]].add(pair[1])
        adjacency[pair[1]].add(pair[0])
    components = _components(adjacency)
    accumulator: dict[tuple[str, ...], dict[str, int]] = defaultdict(
        lambda: defaultdict(int)
    )
    diagnostics: dict[str, int] = defaultdict(int)
    all_venues = sorted({row["venue"] for row in contracts.values()})
    global_max_size = min(
        maximum_combination_size or len(all_venues), len(all_venues)
    )
    for size in range(2, global_max_size + 1):
        for venue_set in combinations(all_venues, size):
            accumulator[venue_set]  # Materialize zero-coverage combinations.
    for component in components:
        by_venue: dict[str, list[str]] = defaultdict(list)
        for key in component:
            by_venue[contracts[key]["venue"]].append(key)
        venues = sorted(by_venue)
        max_size = min(maximum_combination_size or len(venues), len(venues))
        for size in range(2, max_size + 1):
            for venue_set in combinations(venues, size):
                valid: list[tuple[float, tuple[str, ...]]] = []
                for selection in product(*(by_venue[venue] for venue in venue_set)):
                    selection_edges = [
                        edge.get(tuple(sorted(pair))) for pair in combinations(selection, 2)
                    ]
                    if any(item is None for item in selection_edges):
                        continue
                    confidence = sum(float(item["confidence"]) for item in selection_edges if item)
                    valid.append((confidence, selection))
                if not valid:
                    continue
                valid.sort(key=lambda item: (-item[0], item[1]))
                if len(valid) > 1:
                    accumulator[venue_set]["duplicate_groups"] += 1
                selection = valid[0][1]
                normalized = _normalized_resolutions(selection, contracts, edge)
                if normalized is None:
                    accumulator[venue_set]["excluded"] += 1
                    diagnostics["excluded_void_unknown_or_polarity_conflict"] += 1
                    continue
                accumulator[venue_set]["comparable"] += 1
                if len(set(normalized)) == 1:
                    accumulator[venue_set]["converged"] += 1
                else:
                    accumulator[venue_set]["diverged"] += 1
    metrics: list[CombinationMetric] = []
    for venues, counts in sorted(accumulator.items(), key=lambda item: (len(item[0]), item[0])):
        comparable = counts["comparable"]
        converged = counts["converged"]
        low, high = wilson_interval(converged, comparable) if comparable else (None, None)
        metrics.append(
            CombinationMetric(
                venues=venues,
                comparable=comparable,
                converged=converged,
                diverged=counts["diverged"],
                excluded=counts["excluded"],
                duplicate_groups=counts["duplicate_groups"],
                convergence_rate=converged / comparable if comparable else None,
                ci_low=low,
                ci_high=high,
            )
        )
    diagnostics["verified_edges"] = len(verdict_rows)
    diagnostics["event_components"] = len(components)
    return metrics, dict(diagnostics)


def wilson_interval(successes: int, total: int, z: float = 1.959963984540054) -> tuple[float, float]:
    if total <= 0 or not 0 <= successes <= total:
        raise ValueError("Wilson interval requires 0 <= successes <= total and total > 0")
    p = successes / total
    denominator = 1 + z * z / total
    center = (p + z * z / (2 * total)) / denominator
    spread = z * math.sqrt((p * (1 - p) + z * z / (4 * total)) / total) / denominator
    return max(0.0, center - spread), min(1.0, center + spread)


def metrics_document(
    metrics: Sequence[CombinationMetric], diagnostics: dict[str, int]
) -> dict[str, Any]:
    return {
        "schema_version": 1,
        "unit": "verified equivalent event group per venue combination",
        "diagnostics": diagnostics,
        "metrics": [
            {
                "venues": list(metric.venues),
                "combination_size": len(metric.venues),
                "comparable": metric.comparable,
                "converged": metric.converged,
                "diverged": metric.diverged,
                "excluded": metric.excluded,
                "duplicate_groups": metric.duplicate_groups,
                "convergence_rate": metric.convergence_rate,
                "divergence_rate": (
                    metric.diverged / metric.comparable if metric.comparable else None
                ),
                "convergence_wilson_95": [metric.ci_low, metric.ci_high],
            }
            for metric in metrics
        ],
    }


def _contract_values(contract: Contract) -> dict[str, Any]:
    return {
        "contract_key": contract.key,
        "venue": contract.venue,
        "contract_id": contract.contract_id,
        "title": contract.title,
        "description": contract.description,
        "rules": contract.rules,
        "close_time": contract.close_time,
        "resolved_time": contract.resolved_time,
        "resolution_source": contract.resolution_source,
        "resolution": contract.resolution,
        "source_url": contract.source_url,
        "metadata_json": json.dumps(contract.metadata or {}, sort_keys=True, separators=(",", ":")),
        "semantic_text": contract.semantic_text,
        "text_hash": contract.text_hash,
    }


def _optional_text(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _post_json(
    url: str,
    payload: dict[str, Any],
    api_key: str,
    *,
    timeout: float,
    maximum_attempts: int = 5,
) -> dict[str, Any]:
    encoded = json.dumps(payload).encode("utf-8")
    for attempt in range(maximum_attempts):
        request = urllib.request.Request(
            url,
            data=encoded,
            headers={
                "Authorization": f"Bearer {api_key}",
                "Content-Type": "application/json",
            },
            method="POST",
        )
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                body = response.read()
            break
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", errors="replace")[:2000]
            if exc.code not in {408, 409, 429, 500, 502, 503, 504} or attempt + 1 == maximum_attempts:
                raise RuntimeError(f"API request failed with HTTP {exc.code}: {detail}") from exc
            retry_after = exc.headers.get("Retry-After")
            delay = float(retry_after) if retry_after and retry_after.isdigit() else 2**attempt
            time.sleep(min(delay, 30.0))
        except urllib.error.URLError as exc:
            if attempt + 1 == maximum_attempts:
                raise RuntimeError(f"API request failed: {exc.reason}") from exc
            time.sleep(min(2**attempt, 30.0))
    else:  # pragma: no cover - the loop either breaks or raises
        raise AssertionError("unreachable retry loop")
    decoded = json.loads(body)
    if not isinstance(decoded, dict):
        raise RuntimeError("API returned a non-object JSON response")
    return decoded


def _hnsw_neighbors(
    embedded: Sequence[tuple[str, str, tuple[float, ...]]],
    dimensions: int,
    top_k: int,
    ef_search: int,
) -> dict[str, list[tuple[str, float]]]:
    import hnswlib  # type: ignore[import-not-found]
    import numpy as np  # type: ignore[import-not-found]

    vectors = np.asarray([item[2] for item in embedded], dtype=np.float32)
    index = hnswlib.Index(space="cosine", dim=dimensions)
    index.init_index(max_elements=len(embedded), ef_construction=max(200, ef_search), M=32)
    index.add_items(vectors, np.arange(len(embedded)))
    index.set_ef(max(ef_search, top_k + 1))
    k = min(len(embedded), top_k + 1)
    labels, distances = index.knn_query(vectors, k=k)
    output: dict[str, list[tuple[str, float]]] = {}
    for index_number, (neighbor_ids, neighbor_distances) in enumerate(zip(labels, distances)):
        key = embedded[index_number][0]
        output[key] = [
            (embedded[int(neighbor_id)][0], 1.0 - float(distance))
            for neighbor_id, distance in zip(neighbor_ids, neighbor_distances)
            if int(neighbor_id) != index_number
        ][:top_k]
    return output


def _bruteforce_neighbors(
    embedded: Sequence[tuple[str, str, tuple[float, ...]]], top_k: int
) -> dict[str, list[tuple[str, float]]]:
    normalized = [(key, _unit(vector)) for key, _, vector in embedded]
    result: dict[str, list[tuple[str, float]]] = {}
    for index, (key, vector) in enumerate(normalized):
        scores = [
            (other_key, sum(a * b for a, b in zip(vector, other_vector)))
            for other_index, (other_key, other_vector) in enumerate(normalized)
            if index != other_index
        ]
        scores.sort(key=lambda item: (-item[1], item[0]))
        result[key] = scores[:top_k]
    return result


def _unit(vector: Sequence[float]) -> tuple[float, ...]:
    norm = math.sqrt(sum(value * value for value in vector))
    if norm == 0:
        raise ValueError("zero-length embedding")
    return tuple(value / norm for value in vector)


def _verifier_system_prompt() -> str:
    return """You adjudicate whether two binary prediction-market contracts measure the same real-world event. You are deliberately not given their eventual outcomes. Compare the exact subject, predicate, threshold, time window, timezone, data source, cancellation/void rules, and resolution authority. Similar topics are not enough.

Return JSON only with keys verdict, confidence, reason.
- equivalent: A YES and B YES describe the same state of the world.
- inverse: A YES describes the same state of the world as B NO.
- not_equivalent: any material semantic or resolution-rule difference exists.
- ambiguous: the supplied text is insufficient to decide.
confidence must be a number from 0 through 1. Prefer not_equivalent or ambiguous over a false match. Keep reason under 300 characters."""


def _verifier_pair_prompt(row: sqlite3.Row) -> str:
    def side(prefix: str) -> str:
        return "\n".join(
            [
                f"Venue: {row[prefix + '_venue']}",
                f"Title: {row[prefix + '_title']}",
                f"Description: {row[prefix + '_description']}",
                f"Rules: {row[prefix + '_rules']}",
                f"Close time: {row[prefix + '_close_time'] or 'unspecified'}",
                f"Resolution source: {row[prefix + '_resolution_source'] or 'unspecified'}",
            ]
        )

    return f"Contract A\n{side('left')}\n\nContract B\n{side('right')}"


def _strip_json_fence(value: str) -> str:
    text = value.strip()
    if text.startswith("```"):
        lines = text.splitlines()
        if lines and lines[0].startswith("```"):
            lines = lines[1:]
        if lines and lines[-1].strip() == "```":
            lines = lines[:-1]
        text = "\n".join(lines)
    return text


def _components(adjacency: dict[str, set[str]]) -> list[set[str]]:
    unseen = set(adjacency)
    result: list[set[str]] = []
    while unseen:
        start = min(unseen)
        component: set[str] = set()
        queue = deque([start])
        while queue:
            key = queue.popleft()
            if key in component:
                continue
            component.add(key)
            unseen.discard(key)
            queue.extend(sorted(adjacency.get(key, ())))
        result.append(component)
    return result


def _normalized_resolutions(
    selection: Sequence[str],
    contracts: dict[str, sqlite3.Row],
    edges: dict[tuple[str, str], sqlite3.Row],
) -> tuple[str, ...] | None:
    raw = [contracts[key]["resolution"] for key in selection]
    if any(value not in {"yes", "no"} for value in raw):
        return None
    anchor = selection[0]
    flips: dict[str, bool] = {anchor: False}
    for key in selection[1:]:
        row = edges[tuple(sorted((anchor, key)))]
        flips[key] = row["verdict"] == "inverse"
    for left, right in combinations(selection, 2):
        row = edges[tuple(sorted((left, right)))]
        expected_inverse = flips[left] != flips[right]
        if (row["verdict"] == "inverse") != expected_inverse:
            return None
    return tuple(_flip(value) if flips[key] else value for key, value in zip(selection, raw))


def _flip(value: str) -> str:
    return "no" if value == "yes" else "yes"
