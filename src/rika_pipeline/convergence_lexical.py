from __future__ import annotations

import math
import re
import sys
from collections import Counter, defaultdict
from datetime import date, datetime
from typing import Any

from .convergence import ConvergenceDatabase


TOKEN_RE = re.compile(r"[a-z0-9]+")
STOPWORDS = frozenset(
    {
        "a",
        "an",
        "and",
        "are",
        "as",
        "at",
        "be",
        "before",
        "by",
        "contract",
        "does",
        "for",
        "from",
        "happen",
        "if",
        "in",
        "is",
        "it",
        "market",
        "no",
        "not",
        "of",
        "on",
        "or",
        "original",
        "resolve",
        "resolves",
        "rules",
        "than",
        "that",
        "the",
        "this",
        "to",
        "under",
        "will",
        "with",
        "yes",
    }
)


def generate_lexical_candidates(
    database: ConvergenceDatabase,
    *,
    source_venue: str = "kalshi",
    target_venue: str = "polymarket",
    top_k: int = 5,
    date_window_days: int = 2,
    minimum_shared_features: int = 2,
    minimum_similarity: float = 0.12,
    maximum_bucket_size: int = 500,
) -> dict[str, int]:
    if top_k < 1 or date_window_days < 0 or minimum_shared_features < 1:
        raise ValueError("invalid lexical retrieval configuration")
    targets = database.connection.execute(
        """
        SELECT contract_key, title, rules, close_time
        FROM convergence_contracts WHERE venue = ? ORDER BY contract_key
        """,
        (target_venue,),
    )
    source_count = int(
        database.connection.execute(
            "SELECT COUNT(*) FROM convergence_contracts WHERE venue = ?", (source_venue,)
        ).fetchone()[0]
    )
    target_features: list[frozenset[str]] = []
    target_keys: list[str] = []
    postings: dict[tuple[int, str], list[int]] = defaultdict(list)
    undated_postings: dict[str, list[int]] = defaultdict(list)
    for index, row in enumerate(targets):
        features = _features(row)
        target_features.append(features)
        target_keys.append(row["contract_key"])
        day = _day(row["close_time"])
        if day is None:
            for feature in features:
                undated_postings[feature].append(index)
        else:
            ordinal = day.toordinal()
            for feature in features:
                postings[(ordinal, feature)].append(index)

    output: dict[tuple[str, str], float] = {}
    sources_with_candidates = 0
    sources = database.connection.execute(
        """
        SELECT contract_key, title, rules, close_time
        FROM convergence_contracts WHERE venue = ? ORDER BY contract_key
        """,
        (source_venue,),
    )
    for row in sources:
        features = _features(row)
        day = _day(row["close_time"])
        votes: Counter[int] = Counter()
        weighted: defaultdict[int, float] = defaultdict(float)
        for feature in features:
            buckets: list[list[int]] = []
            if day is not None:
                ordinal = day.toordinal()
                buckets.extend(
                    postings.get((ordinal + offset, feature), [])
                    for offset in range(-date_window_days, date_window_days + 1)
                )
            buckets.append(undated_postings.get(feature, []))
            for bucket in buckets:
                if not bucket or len(bucket) > maximum_bucket_size:
                    continue
                weight = 1.0 / math.log2(len(bucket) + 2)
                for index in bucket:
                    votes[index] += 1
                    weighted[index] += weight
        shortlist = [
            index for index, shared in votes.items() if shared >= minimum_shared_features
        ]
        shortlist.sort(key=lambda index: (-weighted[index], target_keys[index]))
        ranked: list[tuple[float, str]] = []
        for index in shortlist[: max(top_k * 20, 100)]:
            target = target_features[index]
            similarity = len(features.intersection(target)) / math.sqrt(
                max(1, len(features) * len(target))
            )
            if similarity >= minimum_similarity:
                ranked.append((similarity, target_keys[index]))
        ranked.sort(key=lambda item: (-item[0], item[1]))
        if ranked:
            sources_with_candidates += 1
        for similarity, target_key in ranked[:top_k]:
            pair = tuple(sorted((row["contract_key"], target_key)))
            output[pair] = max(output.get(pair, -1.0), similarity)
    count = database.replace_candidates(
        (left, right, "local-lexical-v1", 0, similarity)
        for (left, right), similarity in sorted(output.items())
    )
    return {
        "source_contracts": source_count,
        "target_contracts": len(target_keys),
        "sources_with_candidates": sources_with_candidates,
        "candidate_pairs": count,
    }


def generate_exact_candidates(
    database: ConvergenceDatabase,
    *,
    source_venue: str = "kalshi",
    target_venue: str = "polymarket",
    date_window_days: int = 2,
    maximum_signature_size: int = 20,
) -> dict[str, int]:
    signatures: dict[tuple[int, str, tuple[str, ...]], list[str]] = defaultdict(list)
    target_count = 0
    for row in database.connection.execute(
        """
        SELECT contract_key, title, close_time FROM convergence_contracts
        WHERE venue = ? ORDER BY contract_key
        """,
        (target_venue,),
    ):
        target_count += 1
        day = _day(row["close_time"])
        if day is None:
            continue
        ordered, sorted_tokens = _title_signatures(str(row["title"]))
        for kind, signature in (("ordered", ordered), ("sorted", sorted_tokens)):
            if len(signature) < 2:
                continue
            bucket = signatures[(day.toordinal(), kind, signature)]
            if len(bucket) < maximum_signature_size:
                bucket.append(row["contract_key"])
    pairs: dict[tuple[str, str], float] = {}
    source_count = 0
    sources_with_candidates: set[str] = set()
    for row in database.connection.execute(
        """
        SELECT contract_key, title, close_time FROM convergence_contracts
        WHERE venue = ? ORDER BY contract_key
        """,
        (source_venue,),
    ):
        source_count += 1
        day = _day(row["close_time"])
        if day is None:
            continue
        ordered, sorted_tokens = _title_signatures(str(row["title"]))
        for kind, signature, score in (
            ("ordered", ordered, 1.0),
            ("sorted", sorted_tokens, 0.95),
        ):
            if len(signature) < 2:
                continue
            for offset in range(-date_window_days, date_window_days + 1):
                for target_key in signatures.get(
                    (day.toordinal() + offset, kind, signature), ()
                ):
                    pair = tuple(sorted((row["contract_key"], target_key)))
                    pairs[pair] = max(pairs.get(pair, -1.0), score)
                    sources_with_candidates.add(row["contract_key"])
    count = database.replace_candidates(
        (left, right, "local-exact-title-v1", 0, similarity)
        for (left, right), similarity in sorted(pairs.items())
    )
    return {
        "source_contracts": source_count,
        "target_contracts": target_count,
        "sources_with_candidates": len(sources_with_candidates),
        "candidate_pairs": count,
    }


def _features(row: Any) -> frozenset[str]:
    title_tokens = _tokens(str(row["title"]))[:40]
    rules_tokens = _tokens(str(row["rules"]))[:100]
    features: list[str] = []
    features.extend(f"u:{token}" for token in title_tokens)
    features.extend(
        f"b:{left}_{right}" for left, right in zip(title_tokens, title_tokens[1:])
    )
    title_set = set(title_tokens)
    features.extend(
        f"u:{token}" for token in rules_tokens if token not in title_set
    )
    numbers = [token for token in title_tokens + rules_tokens if token.isdigit()]
    features.extend(f"n:{token}" for token in numbers)
    # Preserve title evidence first, then cap rules noise deterministically.
    return frozenset(sys.intern(feature) for feature in dict.fromkeys(features[:60]))


def _tokens(value: str) -> list[str]:
    return [
        token
        for token in TOKEN_RE.findall(value.lower())
        if token not in STOPWORDS and (len(token) >= 2 or token.isdigit())
    ]


def _title_signatures(value: str) -> tuple[tuple[str, ...], tuple[str, ...]]:
    # The canonical-side annotation is useful to the verifier but should not
    # prevent title fingerprints from matching the original market question.
    value = value.split("[Canonical YES:", 1)[0]
    tokens = _tokens(value)
    ordered = tuple(tokens)
    sorted_tokens = tuple(sorted(set(tokens)))
    return ordered, sorted_tokens


def _day(value: Any) -> date | None:
    if value is None:
        return None
    text = str(value).strip().replace("Z", "+00:00")
    try:
        return datetime.fromisoformat(text).date()
    except ValueError:
        return None
