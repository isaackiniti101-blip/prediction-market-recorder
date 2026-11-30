from __future__ import annotations

import asyncio
import hashlib
import json
import math
import re
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from ..http import RateLimitedHttpClient
from .db import WalletDatabase

GAMMA_API = "https://gamma-api.polymarket.com"
SNAPSHOT_DOMAIN = b"RIKA_POLYMARKET_SEMANTIC_SNAPSHOT_V1\0"
NODE_DOMAIN = b"RIKA_SEMANTIC_EVENT_NODE_DRAFT_V1\0"
CANDIDATE_DOMAIN = b"RIKA_SEMANTIC_CANDIDATE_V1\0"
TOKEN_RE = re.compile(r"[a-z0-9]+(?:\.[0-9]+)?")
NUMBER_RE = re.compile(r"[-+]?\$?([0-9][0-9,]*(?:\.[0-9]+)?)[kKmMbB]?")
STOPWORDS = {
    "a",
    "an",
    "and",
    "are",
    "at",
    "be",
    "by",
    "for",
    "from",
    "has",
    "in",
    "is",
    "it",
    "of",
    "on",
    "or",
    "that",
    "the",
    "this",
    "to",
    "will",
    "with",
}


@dataclass(frozen=True, slots=True)
class IngestionResult:
    requested: int
    ingested: int
    failed: int


@dataclass(frozen=True, slots=True)
class CandidateResult:
    markets: int
    related_candidates: int
    subset_candidates: int


class SemanticGraph:
    """Holdings-prioritized, versioned semantic candidate graph."""

    def __init__(self, database: WalletDatabase) -> None:
        self.database = database
        self.connection = database.connection
        self._create_schema()

    def _create_schema(self) -> None:
        self.connection.executescript(
            """
            CREATE TABLE IF NOT EXISTS semantic_market_versions (
                version_id TEXT PRIMARY KEY,
                condition_id TEXT NOT NULL,
                source_hash TEXT NOT NULL,
                question TEXT NOT NULL,
                description TEXT NOT NULL,
                slug TEXT,
                event_id TEXT,
                event_title TEXT,
                event_slug TEXT,
                end_date TEXT,
                yes_token_id TEXT NOT NULL,
                no_token_id TEXT NOT NULL,
                neg_risk INTEGER,
                group_item_title TEXT,
                group_item_threshold TEXT,
                semantic_json TEXT NOT NULL,
                raw_json TEXT NOT NULL,
                observed_at TEXT NOT NULL,
                UNIQUE(condition_id, source_hash)
            );
            CREATE INDEX IF NOT EXISTS semantic_versions_condition_idx
                ON semantic_market_versions(condition_id);

            CREATE TABLE IF NOT EXISTS semantic_markets (
                condition_id TEXT PRIMARY KEY,
                active_version_id TEXT NOT NULL
                    REFERENCES semantic_market_versions(version_id),
                updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            );

            CREATE TABLE IF NOT EXISTS semantic_event_nodes (
                node_id TEXT PRIMARY KEY,
                version_id TEXT NOT NULL
                    REFERENCES semantic_market_versions(version_id),
                side TEXT NOT NULL CHECK(side IN ('YES', 'NO')),
                token_id TEXT NOT NULL,
                opposite_token_id TEXT NOT NULL,
                UNIQUE(version_id, side)
            );
            CREATE INDEX IF NOT EXISTS semantic_nodes_token_idx
                ON semantic_event_nodes(token_id);

            CREATE TABLE IF NOT EXISTS semantic_candidates (
                candidate_id TEXT PRIMARY KEY,
                kind TEXT NOT NULL CHECK(kind IN ('related', 'subset')),
                antecedent_node_id TEXT NOT NULL
                    REFERENCES semantic_event_nodes(node_id),
                consequent_node_id TEXT NOT NULL
                    REFERENCES semantic_event_nodes(node_id),
                score REAL NOT NULL,
                generator TEXT NOT NULL,
                evidence_json TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'candidate'
                    CHECK(status IN ('candidate', 'certified', 'rejected')),
                reviewed_by TEXT,
                review_attestation TEXT,
                created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(kind, antecedent_node_id, consequent_node_id, generator)
            );
            CREATE INDEX IF NOT EXISTS semantic_candidates_status_idx
                ON semantic_candidates(status, kind, score DESC);

            CREATE TABLE IF NOT EXISTS semantic_ingest_errors (
                condition_id TEXT PRIMARY KEY,
                error TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 1,
                updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            );
            """
        )
        self.connection.commit()

    def held_condition_ids(
        self, *, threshold: float = 10_000, limit: int | None = None
    ) -> list[str]:
        sql = """
            SELECT p.condition_id
            FROM positions p
            JOIN screenings s ON s.address = p.address
            WHERE s.status = 'ok'
              AND CAST(s.position_value AS REAL) >= ?
              AND p.condition_id IS NOT NULL
              AND p.condition_id != ''
              AND CAST(p.size AS REAL) > 0
              AND COALESCE(p.redeemable, 0) = 0
              AND COALESCE(p.negative_risk, 0) = 0
            GROUP BY p.condition_id
            ORDER BY COUNT(DISTINCT p.address) DESC,
                     SUM(COALESCE(CAST(p.current_value AS REAL), 0)) DESC,
                     p.condition_id
        """
        params: list[Any] = [threshold]
        if limit is not None:
            sql += " LIMIT ?"
            params.append(limit)
        return [str(row[0]) for row in self.connection.execute(sql, params)]

    def missing_or_changed_unknown(
        self, condition_ids: Sequence[str]
    ) -> list[str]:
        if not condition_ids:
            return []
        known = {
            str(row[0])
            for row in self.connection.execute(
                "SELECT condition_id FROM semantic_markets"
            )
        }
        return [condition for condition in condition_ids if condition not in known]

    def ingest_market(self, payload: Mapping[str, Any]) -> str:
        semantic = _semantic_material(payload)
        condition_id = str(semantic["condition_id"])
        raw_json = _canonical_json(payload)
        semantic_json = _canonical_json(semantic)
        source_hash = hashlib.sha256(semantic_json.encode()).hexdigest()
        version_id = hashlib.sha256(
            SNAPSHOT_DOMAIN + condition_id.encode() + b"\0" + bytes.fromhex(source_hash)
        ).hexdigest()
        observed_at = datetime.now(UTC).isoformat()
        self.connection.execute(
            """
            INSERT OR IGNORE INTO semantic_market_versions(
                version_id, condition_id, source_hash, question, description,
                slug, event_id, event_title, event_slug, end_date,
                yes_token_id, no_token_id, neg_risk, group_item_title,
                group_item_threshold, semantic_json, raw_json, observed_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                version_id,
                condition_id,
                source_hash,
                semantic["question"],
                semantic["description"],
                semantic.get("slug"),
                semantic.get("event_id"),
                semantic.get("event_title"),
                semantic.get("event_slug"),
                semantic.get("end_date"),
                semantic["yes_token_id"],
                semantic["no_token_id"],
                _bool_int(semantic.get("neg_risk")),
                semantic.get("group_item_title"),
                semantic.get("group_item_threshold"),
                semantic_json,
                raw_json,
                observed_at,
            ),
        )
        self.connection.execute(
            """
            INSERT INTO semantic_markets(condition_id, active_version_id)
            VALUES (?, ?)
            ON CONFLICT(condition_id) DO UPDATE SET
                active_version_id=excluded.active_version_id,
                updated_at=CURRENT_TIMESTAMP
            """,
            (condition_id, version_id),
        )
        yes_node = _node_id(version_id, "YES")
        no_node = _node_id(version_id, "NO")
        self.connection.executemany(
            """
            INSERT OR IGNORE INTO semantic_event_nodes(
                node_id, version_id, side, token_id, opposite_token_id
            ) VALUES (?, ?, ?, ?, ?)
            """,
            (
                (
                    yes_node,
                    version_id,
                    "YES",
                    semantic["yes_token_id"],
                    semantic["no_token_id"],
                ),
                (
                    no_node,
                    version_id,
                    "NO",
                    semantic["no_token_id"],
                    semantic["yes_token_id"],
                ),
            ),
        )
        self.connection.execute(
            "DELETE FROM semantic_ingest_errors WHERE condition_id = ?",
            (condition_id,),
        )
        return version_id

    def record_ingest_error(self, condition_id: str, error: str) -> None:
        self.connection.execute(
            """
            INSERT INTO semantic_ingest_errors(condition_id, error)
            VALUES (?, ?)
            ON CONFLICT(condition_id) DO UPDATE SET
                error=excluded.error,
                attempts=semantic_ingest_errors.attempts + 1,
                updated_at=CURRENT_TIMESTAMP
            """,
            (condition_id, error[:1000]),
        )

    def active_markets(self) -> list[dict[str, Any]]:
        rows = self.connection.execute(
            """
            SELECT v.*,
                   yes_node.node_id AS yes_node_id,
                   no_node.node_id AS no_node_id
            FROM semantic_markets m
            JOIN semantic_market_versions v
              ON v.version_id = m.active_version_id
            JOIN semantic_event_nodes yes_node
              ON yes_node.version_id = v.version_id AND yes_node.side = 'YES'
            JOIN semantic_event_nodes no_node
              ON no_node.version_id = v.version_id AND no_node.side = 'NO'
            ORDER BY v.condition_id
            """
        )
        return [dict(row) for row in rows]

    def generate_candidates(
        self,
        *,
        minimum_similarity: float = 0.30,
        top_k: int = 12,
        max_posting: int = 64,
        max_features_per_market: int = 80,
    ) -> CandidateResult:
        markets = [
            market
            for market in self.active_markets()
            if market.get("neg_risk") != 1
        ]
        relevant_conditions = set(self.held_condition_ids())
        if relevant_conditions:
            markets = [
                market
                for market in markets
                if market["condition_id"] in relevant_conditions
            ]
        if len(markets) < 2:
            return CandidateResult(len(markets), 0, 0)
        self.connection.execute(
            """
            DELETE FROM semantic_candidates
            WHERE status = 'candidate' AND generator IN (
                'sparse_tfidf_v1',
                'same_event_monotone_threshold_v1',
                'same_event_negative_risk_exclusion_v1'
            )
            """
        )
        documents = [_features(market) for market in markets]
        vectors = _tfidf_vectors(documents)
        postings: dict[str, list[int]] = defaultdict(list)
        for index, vector in enumerate(vectors):
            selected_features = sorted(
                vector, key=vector.__getitem__, reverse=True
            )[:max_features_per_market]
            for feature in selected_features:
                postings[feature].append(index)
        pair_pool: set[tuple[int, int]] = set()
        for indexes in postings.values():
            if 1 < len(indexes) <= max_posting:
                for offset, left in enumerate(indexes):
                    for right in indexes[offset + 1 :]:
                        pair_pool.add((left, right))
        events: dict[str, list[int]] = defaultdict(list)
        for index, market in enumerate(markets):
            event_id = str(market.get("event_id") or "")
            if event_id:
                events[event_id].append(index)
        for indexes in events.values():
            if len(indexes) <= max_posting:
                for offset, left in enumerate(indexes):
                    for right in indexes[offset + 1 :]:
                        pair_pool.add((left, right))

        ranked: dict[int, list[tuple[float, int]]] = defaultdict(list)
        pair_scores: dict[tuple[int, int], float] = {}
        for left, right in pair_pool:
            score = _cosine(vectors[left], vectors[right])
            if score < minimum_similarity:
                continue
            pair_scores[(left, right)] = score
            ranked[left].append((score, right))
            ranked[right].append((score, left))
        allowed: set[tuple[int, int]] = set()
        for left, neighbors in ranked.items():
            for _, right in sorted(neighbors, reverse=True)[:top_k]:
                allowed.add(tuple(sorted((left, right))))

        related = 0
        subsets = 0
        structured_seen: set[tuple[str, str, str]] = set()
        for indexes in events.values():
            for offset, left in enumerate(indexes):
                for right in indexes[offset + 1 :]:
                    first = markets[left]
                    second = markets[right]
                    score = _cosine(vectors[left], vectors[right])
                    proposals = []
                    threshold = _monotone_threshold_subset(first, second)
                    if threshold is not None:
                        proposals.append(
                            (
                                threshold[0],
                                "yes_node_id",
                                threshold[1],
                                "yes_node_id",
                                "same_event_monotone_threshold_v1",
                                threshold[2],
                            )
                        )
                    for (
                        antecedent,
                        antecedent_key,
                        consequent,
                        consequent_key,
                        generator,
                        evidence,
                    ) in proposals:
                        key = (
                            str(antecedent[antecedent_key]),
                            str(consequent[consequent_key]),
                            generator,
                        )
                        if key in structured_seen:
                            continue
                        structured_seen.add(key)
                        self._upsert_candidate(
                            kind="subset",
                            antecedent_node_id=key[0],
                            consequent_node_id=key[1],
                            score=max(score, 0.95),
                            generator=generator,
                            evidence=evidence,
                        )
                        subsets += 1

        for left, right in sorted(allowed):
            first = markets[left]
            second = markets[right]
            score = pair_scores[(left, right)]
            self._upsert_candidate(
                kind="related",
                antecedent_node_id=str(first["yes_node_id"]),
                consequent_node_id=str(second["yes_node_id"]),
                score=score,
                generator="sparse_tfidf_v1",
                evidence={
                    "first_condition_id": first["condition_id"],
                    "second_condition_id": second["condition_id"],
                    "similarity": score,
                    "shared_features": sorted(
                        set(documents[left]) & set(documents[right])
                    )[:30],
                },
            )
            related += 1
        self.connection.commit()
        return CandidateResult(len(markets), related, subsets)

    def _upsert_candidate(
        self,
        *,
        kind: str,
        antecedent_node_id: str,
        consequent_node_id: str,
        score: float,
        generator: str,
        evidence: Mapping[str, Any],
    ) -> None:
        preimage = "\0".join(
            (kind, antecedent_node_id, consequent_node_id, generator)
        ).encode()
        candidate_id = hashlib.sha256(CANDIDATE_DOMAIN + preimage).hexdigest()
        self.connection.execute(
            """
            INSERT INTO semantic_candidates(
                candidate_id, kind, antecedent_node_id, consequent_node_id,
                score, generator, evidence_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(candidate_id) DO UPDATE SET
                score=excluded.score,
                evidence_json=excluded.evidence_json,
                updated_at=CURRENT_TIMESTAMP
            """,
            (
                candidate_id,
                kind,
                antecedent_node_id,
                consequent_node_id,
                score,
                generator,
                _canonical_json(evidence),
            ),
        )

    def apply_reviews(
        self, records: Sequence[Mapping[str, Any]], *, source: str
    ) -> int:
        changed = 0
        for record in records:
            candidate_id = str(record["candidate_id"])
            verdict = str(record["verdict"])
            if verdict not in {"certified", "rejected"}:
                raise ValueError("review verdict must be certified or rejected")
            reviewer = str(record["reviewed_by"]).strip()
            attestation = str(record["attestation"]).strip()
            if not reviewer or not attestation:
                raise ValueError("reviewer and attestation are required")
            row = self.connection.execute(
                "SELECT kind FROM semantic_candidates WHERE candidate_id = ?",
                (candidate_id,),
            ).fetchone()
            if row is None:
                raise ValueError(f"unknown candidate: {candidate_id}")
            if verdict == "certified" and row["kind"] != "subset":
                raise ValueError("only an atomic subset candidate can be certified")
            cursor = self.connection.execute(
                """
                UPDATE semantic_candidates
                SET status=?, reviewed_by=?, review_attestation=?,
                    updated_at=CURRENT_TIMESTAMP
                WHERE candidate_id=?
                """,
                (verdict, f"{source}:{reviewer}", attestation, candidate_id),
            )
            changed += cursor.rowcount
        self.connection.commit()
        return changed

    def sync_certified_relationships(self) -> int:
        edge_rows = self.connection.execute(
            """
            SELECT c.candidate_id, c.antecedent_node_id,
                   c.consequent_node_id
            FROM semantic_candidates c
            JOIN semantic_event_nodes a ON a.node_id = c.antecedent_node_id
            JOIN semantic_event_nodes b ON b.node_id = c.consequent_node_id
            JOIN semantic_markets am ON am.active_version_id = a.version_id
            JOIN semantic_markets bm ON bm.active_version_id = b.version_id
            WHERE c.status = 'certified' AND c.kind = 'subset'
            ORDER BY c.candidate_id
            """
        )
        node_rows = self.connection.execute(
            """
            SELECT n.*
            FROM semantic_event_nodes n
            JOIN semantic_markets m ON m.active_version_id = n.version_id
            """
        )
        nodes = {str(row["node_id"]): dict(row) for row in node_rows}
        opposite_by_node: dict[str, str] = {}
        by_version_side = {
            (str(row["version_id"]), str(row["side"])): node_id
            for node_id, row in nodes.items()
        }
        for node_id, row in nodes.items():
            opposite_side = "NO" if row["side"] == "YES" else "YES"
            opposite_by_node[node_id] = by_version_side[
                (str(row["version_id"]), opposite_side)
            ]

        adjacency: dict[str, list[tuple[str, str]]] = defaultdict(list)
        for row in edge_rows:
            antecedent = str(row["antecedent_node_id"])
            consequent = str(row["consequent_node_id"])
            claim_id = str(row["candidate_id"])
            adjacency[antecedent].append((consequent, claim_id))
            adjacency[opposite_by_node[consequent]].append(
                (opposite_by_node[antecedent], claim_id)
            )

        best_by_basket: dict[
            tuple[str, str], tuple[int, str, str, tuple[str, ...]]
        ] = {}
        for source in sorted(nodes):
            queue: list[tuple[str, tuple[str, ...]]] = [(source, ())]
            visited = {source}
            cursor = 0
            while cursor < len(queue):
                current, proof = queue[cursor]
                cursor += 1
                for target, claim_id in sorted(adjacency.get(current, [])):
                    if target in visited or claim_id in proof:
                        continue
                    visited.add(target)
                    target_proof = (*proof, claim_id)
                    queue.append((target, target_proof))
                    required_assets = tuple(
                        sorted(
                            (
                                str(nodes[source]["opposite_token_id"]),
                                str(nodes[target]["token_id"]),
                            )
                        )
                    )
                    if required_assets[0] == required_assets[1]:
                        continue
                    candidate = (
                        len(target_proof),
                        source,
                        target,
                        target_proof,
                    )
                    previous = best_by_basket.get(required_assets)
                    if previous is None or candidate < previous:
                        best_by_basket[required_assets] = candidate

        records = []
        for _, source, target, proof in sorted(best_by_basket.values()):
            relation_digest = hashlib.sha256(
                (source + "\0" + target + "\0" + "\0".join(proof)).encode()
            ).hexdigest()
            records.append(
                {
                    "relation_id": f"semantic-derived:{relation_digest}",
                    "kind": "subset",
                    "status": "certified",
                    "payload": {
                        "antecedent": {
                            "event_token_id": nodes[source]["token_id"],
                            "opposite_token_id": nodes[source][
                                "opposite_token_id"
                            ],
                        },
                        "consequent": {
                            "event_token_id": nodes[target]["token_id"],
                            "opposite_token_id": nodes[target][
                                "opposite_token_id"
                            ],
                        },
                        "proof_candidate_ids": list(proof),
                        "derived": len(proof) > 1,
                    },
                }
            )
        self.connection.execute(
            "DELETE FROM relationships WHERE source = 'semantic_graph'"
        )
        return self.database.import_relationships(
            records, source="semantic_graph"
        )

    def report(self) -> dict[str, int]:
        counts: dict[str, int] = {
            "qualifying_held_conditions": len(self.held_condition_ids())
        }
        for key, sql in (
            ("markets", "SELECT COUNT(*) FROM semantic_markets"),
            (
                "market_versions",
                "SELECT COUNT(*) FROM semantic_market_versions",
            ),
            ("event_nodes", "SELECT COUNT(*) FROM semantic_event_nodes"),
            (
                "candidates",
                "SELECT COUNT(*) FROM semantic_candidates WHERE status='candidate'",
            ),
            (
                "certified",
                "SELECT COUNT(*) FROM semantic_candidates WHERE status='certified'",
            ),
            (
                "rejected",
                "SELECT COUNT(*) FROM semantic_candidates WHERE status='rejected'",
            ),
            (
                "subset_candidates",
                """SELECT COUNT(*) FROM semantic_candidates
                   WHERE status='candidate' AND kind='subset'""",
            ),
            (
                "ingest_errors",
                "SELECT COUNT(*) FROM semantic_ingest_errors",
            ),
        ):
            counts[key] = int(self.connection.execute(sql).fetchone()[0])
        return counts

    def top_candidates(self, limit: int = 20) -> list[dict[str, Any]]:
        rows = self.connection.execute(
            """
            SELECT c.candidate_id, c.kind, c.score, c.generator, c.status,
                   c.evidence_json,
                   av.condition_id AS antecedent_condition_id,
                   av.question AS antecedent_question,
                   an.side AS antecedent_side,
                   bv.condition_id AS consequent_condition_id,
                   bv.question AS consequent_question,
                   bn.side AS consequent_side
            FROM semantic_candidates c
            JOIN semantic_event_nodes an
              ON an.node_id = c.antecedent_node_id
            JOIN semantic_market_versions av ON av.version_id = an.version_id
            JOIN semantic_event_nodes bn
              ON bn.node_id = c.consequent_node_id
            JOIN semantic_market_versions bv ON bv.version_id = bn.version_id
            ORDER BY CASE c.kind WHEN 'subset' THEN 0 ELSE 1 END,
                     c.score DESC, c.candidate_id
            LIMIT ?
            """,
            (limit,),
        )
        return [
            {
                **{
                    key: row[key]
                    for key in row.keys()
                    if key != "evidence_json"
                },
                "evidence": json.loads(str(row["evidence_json"])),
            }
            for row in rows
        ]

    def review_packet(
        self, *, kind: str | None = "subset", limit: int | None = None
    ) -> list[dict[str, Any]]:
        if kind not in {None, "related", "subset"}:
            raise ValueError("review packet kind must be related, subset, or None")
        sql = """
            SELECT c.candidate_id, c.kind, c.score, c.generator,
                   c.evidence_json,
                   av.version_id AS antecedent_version_id,
                   av.source_hash AS antecedent_source_hash,
                   av.semantic_json AS antecedent_contract,
                   an.side AS antecedent_side,
                   bv.version_id AS consequent_version_id,
                   bv.source_hash AS consequent_source_hash,
                   bv.semantic_json AS consequent_contract,
                   bn.side AS consequent_side
            FROM semantic_candidates c
            JOIN semantic_event_nodes an
              ON an.node_id = c.antecedent_node_id
            JOIN semantic_market_versions av ON av.version_id = an.version_id
            JOIN semantic_markets am
              ON am.condition_id = av.condition_id
             AND am.active_version_id = av.version_id
            JOIN semantic_event_nodes bn
              ON bn.node_id = c.consequent_node_id
            JOIN semantic_market_versions bv ON bv.version_id = bn.version_id
            JOIN semantic_markets bm
              ON bm.condition_id = bv.condition_id
             AND bm.active_version_id = bv.version_id
            WHERE c.status = 'candidate'
        """
        params: list[Any] = []
        if kind is not None:
            sql += " AND c.kind = ?"
            params.append(kind)
        sql += " ORDER BY c.score DESC, c.candidate_id"
        if limit is not None:
            sql += " LIMIT ?"
            params.append(limit)
        rows = self.connection.execute(sql, params)
        return [
            {
                "candidate_id": row["candidate_id"],
                "kind": row["kind"],
                "score": row["score"],
                "generator": row["generator"],
                "evidence": json.loads(str(row["evidence_json"])),
                "antecedent": {
                    "version_id": row["antecedent_version_id"],
                    "source_hash": row["antecedent_source_hash"],
                    "side": row["antecedent_side"],
                    "contract": json.loads(str(row["antecedent_contract"])),
                },
                "consequent": {
                    "version_id": row["consequent_version_id"],
                    "source_hash": row["consequent_source_hash"],
                    "side": row["consequent_side"],
                    "contract": json.loads(str(row["consequent_contract"])),
                },
            }
            for row in rows
        ]

    def candidate_wallet_hits(
        self,
        *,
        minimum_floor: Decimal = Decimal(0),
        limit: int | None = 100,
    ) -> list[dict[str, Any]]:
        rows = self.connection.execute(
            """
            SELECT c.candidate_id, c.generator, c.score,
                   pa.address,
                   pa.asset_id AS antecedent_opposite_asset_id,
                   pa.size AS antecedent_opposite_size,
                   pa.avg_price AS antecedent_opposite_avg_price,
                   pb.asset_id AS consequent_asset_id,
                   pb.size AS consequent_size,
                   pb.avg_price AS consequent_avg_price,
                   av.question AS antecedent_question,
                   an.side AS antecedent_side,
                   bv.question AS consequent_question,
                   bn.side AS consequent_side
            FROM semantic_candidates c
            JOIN semantic_event_nodes an
              ON an.node_id = c.antecedent_node_id
            JOIN semantic_market_versions av ON av.version_id = an.version_id
            JOIN semantic_markets am
              ON am.condition_id = av.condition_id
             AND am.active_version_id = av.version_id
            JOIN semantic_event_nodes bn
              ON bn.node_id = c.consequent_node_id
            JOIN semantic_market_versions bv ON bv.version_id = bn.version_id
            JOIN semantic_markets bm
              ON bm.condition_id = bv.condition_id
             AND bm.active_version_id = bv.version_id
            JOIN positions pa ON pa.asset_id = an.opposite_token_id
            JOIN positions pb
              ON pb.address = pa.address AND pb.asset_id = bn.token_id
            WHERE c.status = 'candidate' AND c.kind = 'subset'
              AND CAST(pa.size AS REAL) > 0
              AND CAST(pb.size AS REAL) > 0
            """
        )
        hits: list[dict[str, Any]] = []
        for row in rows:
            quantity = min(
                Decimal(str(row["antecedent_opposite_size"])),
                Decimal(str(row["consequent_size"])),
            )
            if quantity < minimum_floor:
                continue
            prices = (
                row["antecedent_opposite_avg_price"],
                row["consequent_avg_price"],
            )
            estimated_cost = None
            estimated_profit = None
            if all(price is not None for price in prices):
                estimated_cost = quantity * sum(
                    (Decimal(str(price)) for price in prices), Decimal(0)
                )
                estimated_profit = quantity - estimated_cost
            hits.append(
                {
                    "candidate_id": row["candidate_id"],
                    "generator": row["generator"],
                    "score": row["score"],
                    "address": row["address"],
                    "floor_value": format(quantity, "f"),
                    "estimated_cost": (
                        None
                        if estimated_cost is None
                        else format(estimated_cost, "f")
                    ),
                    "estimated_gross_profit": (
                        None
                        if estimated_profit is None
                        else format(estimated_profit, "f")
                    ),
                    "antecedent": {
                        "question": row["antecedent_question"],
                        "side": row["antecedent_side"],
                        "held_opposite_asset_id": row[
                            "antecedent_opposite_asset_id"
                        ],
                    },
                    "consequent": {
                        "question": row["consequent_question"],
                        "side": row["consequent_side"],
                        "held_asset_id": row["consequent_asset_id"],
                    },
                    "status": "candidate_not_guaranteed",
                }
            )
        hits.sort(
            key=lambda hit: Decimal(str(hit["floor_value"])), reverse=True
        )
        return hits if limit is None else hits[:limit]

    def ingest_error_summary(self, limit: int = 20) -> list[dict[str, Any]]:
        rows = self.connection.execute(
            """
            SELECT error, COUNT(*) AS conditions,
                   MIN(condition_id) AS example_condition_id
            FROM semantic_ingest_errors
            GROUP BY error
            ORDER BY conditions DESC, error
            LIMIT ?
            """,
            (limit,),
        )
        return [dict(row) for row in rows]

    def candidate_generator_summary(self) -> list[dict[str, Any]]:
        rows = self.connection.execute(
            """
            SELECT generator, kind, COUNT(*) AS candidates
            FROM semantic_candidates
            WHERE status = 'candidate'
            GROUP BY generator, kind
            ORDER BY generator, kind
            """
        )
        return [dict(row) for row in rows]


class SemanticMarketIngestor:
    def __init__(
        self,
        *,
        gamma_url: str = GAMMA_API,
        requests_per_second: float = 10.0,
        concurrency: int = 20,
    ) -> None:
        self.gamma_url = gamma_url.rstrip("/")
        self.client = RateLimitedHttpClient(
            requests_per_second=requests_per_second,
            timeout_seconds=30,
            headers={"User-Agent": "rika-semantic-graph/0.1"},
        )
        self.concurrency = concurrency

    async def close(self) -> None:
        await self.client.close()

    async def ingest(
        self, graph: SemanticGraph, condition_ids: Sequence[str]
    ) -> IngestionResult:
        semaphore = asyncio.Semaphore(self.concurrency)

        async def fetch(
            condition_id: str,
        ) -> tuple[str, Mapping[str, Any] | None, str | None]:
            async with semaphore:
                try:
                    for params in (
                        {"condition_ids": condition_id},
                        {"condition_ids": condition_id, "closed": "true"},
                    ):
                        payload = await self.client.get_json(
                            f"{self.gamma_url}/markets", params=params
                        )
                        if not isinstance(payload, list):
                            raise ValueError(
                                "Gamma markets response is not a list"
                            )
                        for item in payload:
                            if (
                                isinstance(item, Mapping)
                                and str(item.get("conditionId"))
                                == condition_id
                            ):
                                return condition_id, item, None
                    raise ValueError("Gamma did not return the requested condition")
                except Exception as exc:
                    return (
                        condition_id,
                        None,
                        f"{type(exc).__name__}: {exc}"[:1000],
                    )

        ingested = 0
        failed = 0
        for start in range(0, len(condition_ids), 100):
            batch = condition_ids[start : start + 100]
            results = await asyncio.gather(
                *(fetch(condition_id) for condition_id in batch)
            )
            for condition_id, payload, error in results:
                if payload is not None and error is None:
                    try:
                        graph.ingest_market(payload)
                        ingested += 1
                    except (TypeError, ValueError) as exc:
                        graph.record_ingest_error(
                            condition_id, f"{type(exc).__name__}: {exc}"
                        )
                        failed += 1
                else:
                    graph.record_ingest_error(
                        condition_id, error or "unknown ingestion error"
                    )
                    failed += 1
            graph.connection.commit()
        return IngestionResult(len(condition_ids), ingested, failed)


def _semantic_material(payload: Mapping[str, Any]) -> dict[str, Any]:
    condition_id = str(payload.get("conditionId") or "").strip()
    question = str(payload.get("question") or "").strip()
    description = str(payload.get("description") or "").strip()
    outcomes = _json_list(payload.get("outcomes"))
    tokens = _json_list(payload.get("clobTokenIds"))
    if not condition_id or not question or not description:
        raise ValueError("market lacks condition, question, or resolution description")
    if len(outcomes) != 2 or len(tokens) != 2:
        raise ValueError("semantic graph supports binary markets only")
    mapped = {
        outcome.strip().lower(): token
        for outcome, token in zip(outcomes, tokens)
    }
    if set(mapped) == {"yes", "no"}:
        yes_token = mapped["yes"]
        no_token = mapped["no"]
        yes_label = next(item for item in outcomes if item.lower() == "yes")
        no_label = next(item for item in outcomes if item.lower() == "no")
    else:
        # Polymarket also exposes binary complements such as Up/Down. The
        # adapter maps outcome index 0 to the protocol YES-side event and
        # outcome index 1 to its issued opposite while retaining both labels.
        yes_token, no_token = tokens
        yes_label, no_label = outcomes
    events = payload.get("events")
    event = (
        events[0]
        if isinstance(events, list) and events and isinstance(events[0], Mapping)
        else {}
    )
    return {
        "platform": "polymarket",
        "condition_id": condition_id,
        "question_id": _optional_text(payload.get("questionID")),
        "question": question,
        "description": description,
        "slug": _optional_text(payload.get("slug")),
        "end_date": _optional_text(payload.get("endDate")),
        "resolution_source": {
            "declared": _optional_text(payload.get("resolutionSource")),
            "urls_in_description": _resolution_urls(description),
            "resolved_by": _optional_text(payload.get("resolvedBy")),
        },
        "outcomes": outcomes,
        "yes_label": yes_label,
        "no_label": no_label,
        "yes_token_id": yes_token,
        "no_token_id": no_token,
        "neg_risk": payload.get("negRisk"),
        "group_item_title": _optional_text(payload.get("groupItemTitle")),
        "group_item_threshold": _optional_text(
            payload.get("groupItemThreshold")
        ),
        "event_id": _optional_text(event.get("id")),
        "event_title": _optional_text(event.get("title")),
        "event_description": _optional_text(event.get("description")),
        "event_slug": _optional_text(event.get("slug")),
    }


def _features(market: Mapping[str, Any]) -> Counter[str]:
    parts = [
        str(market.get("question") or ""),
        str(market.get("event_title") or ""),
        str(market.get("description") or ""),
    ]
    tokens = [
        token
        for token in TOKEN_RE.findall(" ".join(parts).lower())
        if token not in STOPWORDS and len(token) > 1
    ]
    features = Counter(tokens)
    features.update(
        f"{left}_{right}" for left, right in zip(tokens, tokens[1:])
    )
    return features


def _tfidf_vectors(documents: Sequence[Counter[str]]) -> list[dict[str, float]]:
    document_frequency: Counter[str] = Counter()
    for document in documents:
        document_frequency.update(document)
    total = len(documents)
    vectors: list[dict[str, float]] = []
    for document in documents:
        vector: dict[str, float] = {}
        for feature, count in document.items():
            inverse = math.log((1 + total) / (1 + document_frequency[feature])) + 1
            vector[feature] = (1 + math.log(count)) * inverse
        vectors.append(vector)
    return vectors


def _cosine(left: Mapping[str, float], right: Mapping[str, float]) -> float:
    shared = set(left) & set(right)
    numerator = sum(left[key] * right[key] for key in shared)
    left_norm = math.sqrt(sum(value * value for value in left.values()))
    right_norm = math.sqrt(sum(value * value for value in right.values()))
    if not left_norm or not right_norm:
        return 0.0
    return numerator / (left_norm * right_norm)


def _monotone_threshold_subset(
    first: Mapping[str, Any], second: Mapping[str, Any]
) -> tuple[Mapping[str, Any], Mapping[str, Any], dict[str, Any]] | None:
    if not first.get("event_id") or first.get("event_id") != second.get("event_id"):
        return None
    first_threshold = _threshold(first)
    second_threshold = _threshold(second)
    if first_threshold is None or second_threshold is None:
        return None
    first_direction, first_value = first_threshold
    second_direction, second_value = second_threshold
    if first_direction != second_direction or first_value == second_value:
        return None
    if first_direction == "up":
        antecedent, consequent = (
            (first, second) if first_value > second_value else (second, first)
        )
    else:
        antecedent, consequent = (
            (first, second) if first_value < second_value else (second, first)
        )
    return antecedent, consequent, {
        "rule": "same_event_monotone_threshold",
        "event_id": first["event_id"],
        "direction": first_direction,
        "antecedent_condition_id": antecedent["condition_id"],
        "consequent_condition_id": consequent["condition_id"],
        "antecedent_threshold": _threshold(antecedent)[1],  # type: ignore[index]
        "consequent_threshold": _threshold(consequent)[1],  # type: ignore[index]
        "warning": "candidate only; resolution windows and source rules require review",
    }


def _threshold(market: Mapping[str, Any]) -> tuple[str, float] | None:
    title = str(market.get("group_item_title") or "").strip()
    question = str(market.get("question") or "").lower()
    direction: str | None = None
    if title.startswith("↑") or any(word in question for word in ("reach", "above", "over")):
        direction = "up"
    elif title.startswith("↓") or any(word in question for word in ("dip", "below", "under")):
        direction = "down"
    if direction is None:
        return None
    match = NUMBER_RE.search(title) or NUMBER_RE.search(question)
    if match is None:
        return None
    raw = match.group(0).lower().replace("$", "").replace(",", "")
    multiplier = 1.0
    if raw.endswith("k"):
        multiplier = 1_000.0
        raw = raw[:-1]
    elif raw.endswith("m"):
        multiplier = 1_000_000.0
        raw = raw[:-1]
    elif raw.endswith("b"):
        multiplier = 1_000_000_000.0
        raw = raw[:-1]
    try:
        return direction, float(raw) * multiplier
    except ValueError:
        return None


def _node_id(version_id: str, side: str) -> str:
    return hashlib.sha256(
        NODE_DOMAIN + bytes.fromhex(version_id) + b"\0" + side.encode()
    ).hexdigest()


def _resolution_urls(description: str) -> list[str]:
    return sorted(
        set(re.findall(r"https?://[^\s)\]>,]+", description))
    )


def _json_list(value: Any) -> list[str]:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except json.JSONDecodeError:
            return []
    if not isinstance(value, list):
        return []
    return [str(item) for item in value]


def _canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def _optional_text(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _bool_int(value: Any) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool):
        return int(value)
    if str(value).lower() in {"true", "1"}:
        return 1
    if str(value).lower() in {"false", "0"}:
        return 0
    raise ValueError(f"invalid boolean: {value!r}")
