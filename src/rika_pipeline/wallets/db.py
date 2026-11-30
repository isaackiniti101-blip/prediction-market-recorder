from __future__ import annotations

import json
import re
import sqlite3
from collections.abc import Iterable, Iterator, Mapping, Sequence
from pathlib import Path
from typing import Any

ADDRESS_RE = re.compile(r"^0x[0-9a-fA-F]{40}$")


def normalize_address(value: str) -> str:
    value = value.strip()
    if not ADDRESS_RE.fullmatch(value):
        raise ValueError(f"invalid EVM address: {value!r}")
    return value.lower()


class WalletDatabase:
    """Resumable SQLite research index; use one writer per database file."""

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.connection = sqlite3.connect(self.path)
        self.connection.row_factory = sqlite3.Row
        self.connection.execute("PRAGMA journal_mode=WAL")
        self.connection.execute("PRAGMA synchronous=NORMAL")
        self.connection.execute("PRAGMA foreign_keys=ON")
        self._create_schema()

    def _create_schema(self) -> None:
        self.connection.executescript(
            """
            CREATE TABLE IF NOT EXISTS wallets (
                address TEXT PRIMARY KEY,
                first_seen_block INTEGER,
                last_seen_block INTEGER,
                sources TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            );
            CREATE TABLE IF NOT EXISTS checkpoints (
                name TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            );
            CREATE TABLE IF NOT EXISTS screenings (
                address TEXT PRIMARY KEY REFERENCES wallets(address) ON DELETE CASCADE,
                position_value TEXT,
                status TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                error TEXT,
                checked_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            );
            CREATE INDEX IF NOT EXISTS screenings_value_idx
                ON screenings(status, CAST(position_value AS REAL));
            CREATE TABLE IF NOT EXISTS positions (
                address TEXT NOT NULL REFERENCES wallets(address) ON DELETE CASCADE,
                asset_id TEXT NOT NULL,
                condition_id TEXT,
                size TEXT NOT NULL,
                avg_price TEXT,
                initial_value TEXT,
                current_value TEXT,
                current_price TEXT,
                outcome TEXT,
                outcome_index INTEGER,
                title TEXT,
                mergeable INTEGER,
                redeemable INTEGER,
                negative_risk INTEGER,
                end_date TEXT,
                raw_json TEXT NOT NULL,
                fetched_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY(address, asset_id)
            );
            CREATE INDEX IF NOT EXISTS positions_asset_idx ON positions(asset_id, address);
            CREATE INDEX IF NOT EXISTS positions_condition_idx
                ON positions(condition_id, address);
            CREATE TABLE IF NOT EXISTS position_fetches (
                address TEXT PRIMARY KEY REFERENCES wallets(address) ON DELETE CASCADE,
                status TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                position_count INTEGER,
                error TEXT,
                fetched_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            );
            CREATE TABLE IF NOT EXISTS relationships (
                relation_id TEXT PRIMARY KEY,
                kind TEXT NOT NULL,
                status TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                source TEXT,
                imported_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            );
            CREATE TABLE IF NOT EXISTS basket_matches (
                address TEXT NOT NULL REFERENCES wallets(address) ON DELETE CASCADE,
                match_id TEXT NOT NULL,
                relation_id TEXT NOT NULL,
                relation_status TEXT NOT NULL,
                kind TEXT NOT NULL,
                quantity TEXT NOT NULL,
                floor_value TEXT NOT NULL,
                estimated_cost TEXT,
                estimated_gross_profit TEXT,
                operational_status TEXT NOT NULL DEFAULT 'held_only',
                legs_json TEXT NOT NULL,
                computed_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY(address, match_id)
            );
            CREATE INDEX IF NOT EXISTS basket_matches_floor_idx
                ON basket_matches(CAST(floor_value AS REAL) DESC);
            """
        )
        for name, definition in (
            ("current_price", "TEXT"),
            ("mergeable", "INTEGER"),
            ("redeemable", "INTEGER"),
            ("negative_risk", "INTEGER"),
            ("end_date", "TEXT"),
        ):
            self._ensure_column("positions", name, definition)
        self._ensure_column(
            "basket_matches",
            "operational_status",
            "TEXT NOT NULL DEFAULT 'held_only'",
        )
        self.connection.commit()

    def _ensure_column(
        self, table: str, name: str, definition: str
    ) -> None:
        columns = {
            str(row[1])
            for row in self.connection.execute(f"PRAGMA table_info({table})")
        }
        if name not in columns:
            self.connection.execute(
                f"ALTER TABLE {table} ADD COLUMN {name} {definition}"
            )


    def close(self) -> None:
        self.connection.close()

    def __enter__(self) -> WalletDatabase:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def add_wallets(
        self,
        wallets: Iterable[str],
        *,
        source: str,
        block_number: int | None = None,
        commit: bool = True,
    ) -> int:
        normalized = {normalize_address(wallet) for wallet in wallets}
        if not normalized:
            return 0
        before = self.connection.total_changes
        for address in normalized:
            self.connection.execute(
                """
                INSERT INTO wallets(address, first_seen_block, last_seen_block, sources)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(address) DO UPDATE SET
                    first_seen_block = CASE
                        WHEN excluded.first_seen_block IS NULL THEN wallets.first_seen_block
                        WHEN wallets.first_seen_block IS NULL THEN excluded.first_seen_block
                        ELSE MIN(wallets.first_seen_block, excluded.first_seen_block)
                    END,
                    last_seen_block = CASE
                        WHEN excluded.last_seen_block IS NULL THEN wallets.last_seen_block
                        WHEN wallets.last_seen_block IS NULL THEN excluded.last_seen_block
                        ELSE MAX(wallets.last_seen_block, excluded.last_seen_block)
                    END,
                    sources = CASE
                        WHEN instr(',' || wallets.sources || ',',
                                   ',' || excluded.sources || ',') > 0
                        THEN wallets.sources
                        WHEN wallets.sources = '' THEN excluded.sources
                        ELSE wallets.sources || ',' || excluded.sources
                    END,
                    updated_at = CURRENT_TIMESTAMP
                """,
                (address, block_number, block_number, source),
            )
        if commit:
            self.connection.commit()
        return self.connection.total_changes - before

    def set_checkpoint(self, name: str, value: str | int) -> None:
        self.connection.execute(
            """
            INSERT INTO checkpoints(name, value) VALUES (?, ?)
            ON CONFLICT(name) DO UPDATE SET
                value=excluded.value, updated_at=CURRENT_TIMESTAMP
            """,
            (name, str(value)),
        )
        self.connection.commit()

    def checkpoint(self, name: str) -> str | None:
        row = self.connection.execute(
            "SELECT value FROM checkpoints WHERE name = ?", (name,)
        ).fetchone()
        return None if row is None else str(row["value"])

    def checkpoints(self) -> dict[str, str]:
        return {
            str(row["name"]): str(row["value"])
            for row in self.connection.execute(
                "SELECT name, value FROM checkpoints ORDER BY name"
            )
        }

    def pending_screenings(
        self, limit: int | None = None, *, max_attempts: int | None = None
    ) -> list[str]:
        sql = """
            SELECT w.address
            FROM wallets w
            LEFT JOIN screenings s ON s.address = w.address
            WHERE s.address IS NULL OR (
                s.status = 'error'
                AND (? IS NULL OR s.attempts < ?)
            )
            ORDER BY w.address
        """
        params: list[Any] = [max_attempts, max_attempts]
        if limit is not None:
            sql += " LIMIT ?"
            params.append(limit)
        return [str(row[0]) for row in self.connection.execute(sql, params)]

    def save_screening(
        self,
        address: str,
        *,
        value: str | None,
        status: str,
        error: str | None = None,
    ) -> None:
        self.connection.execute(
            """
            INSERT INTO screenings(address, position_value, status, attempts, error)
            VALUES (?, ?, ?, 1, ?)
            ON CONFLICT(address) DO UPDATE SET
                position_value=excluded.position_value,
                status=excluded.status,
                attempts=screenings.attempts + 1,
                error=excluded.error,
                checked_at=CURRENT_TIMESTAMP
            """,
            (normalize_address(address), value, status, error),
        )

    def pending_positions(
        self,
        threshold: float,
        limit: int | None = None,
        *,
        max_attempts: int | None = None,
    ) -> list[str]:
        sql = """
            SELECT s.address
            FROM screenings s
            LEFT JOIN position_fetches f ON f.address = s.address
            WHERE s.status = 'ok'
              AND CAST(s.position_value AS REAL) >= ?
              AND (f.address IS NULL OR (
                  f.status = 'error'
                  AND (? IS NULL OR f.attempts < ?)
              ))
            ORDER BY CAST(s.position_value AS REAL) DESC
        """
        params: list[Any] = [threshold, max_attempts, max_attempts]
        if limit is not None:
            sql += " LIMIT ?"
            params.append(limit)
        return [str(row[0]) for row in self.connection.execute(sql, params)]

    def screened_wallets(
        self, threshold: float, limit: int | None = None
    ) -> list[str]:
        sql = """
            SELECT address
            FROM screenings
            WHERE status = 'ok' AND CAST(position_value AS REAL) >= ?
            ORDER BY CAST(position_value AS REAL) DESC
        """
        params: list[Any] = [threshold]
        if limit is not None:
            sql += " LIMIT ?"
            params.append(limit)
        return [str(row[0]) for row in self.connection.execute(sql, params)]

    def replace_positions(
        self, address: str, positions: Sequence[Mapping[str, Any]]
    ) -> None:
        address = normalize_address(address)
        self.connection.execute("DELETE FROM positions WHERE address = ?", (address,))
        for item in positions:
            asset_id = str(item.get("asset") or item.get("asset_id") or "")
            if not asset_id:
                raise ValueError("position has no asset token id")
            self.connection.execute(
                """
                INSERT INTO positions(
                    address, asset_id, condition_id, size, avg_price, initial_value,
                    current_value, current_price, outcome, outcome_index, title,
                    mergeable, redeemable, negative_risk, end_date, raw_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    address,
                    asset_id,
                    _text(item, "conditionId", "condition_id"),
                    _text(item, "size") or "0",
                    _text(item, "avgPrice", "avg_price"),
                    _text(item, "initialValue", "initial_value"),
                    _text(item, "currentValue", "current_value"),
                    _text(item, "curPrice", "current_price"),
                    _text(item, "outcome"),
                    _integer(item, "outcomeIndex", "outcome_index"),
                    _text(item, "title"),
                    _boolean(item, "mergeable"),
                    _boolean(item, "redeemable"),
                    _boolean(item, "negativeRisk", "negative_risk"),
                    _text(item, "endDate", "end_date"),
                    json.dumps(item, separators=(",", ":"), sort_keys=True),
                ),
            )
        self.connection.execute(
            """
            INSERT INTO position_fetches(address, status, attempts, position_count, error)
            VALUES (?, 'ok', 1, ?, NULL)
            ON CONFLICT(address) DO UPDATE SET
                status='ok', attempts=position_fetches.attempts + 1,
                position_count=excluded.position_count, error=NULL,
                fetched_at=CURRENT_TIMESTAMP
            """,
            (address, len(positions)),
        )

    def save_position_error(self, address: str, error: str) -> None:
        self.connection.execute(
            """
            INSERT INTO position_fetches(address, status, attempts, error)
            VALUES (?, 'error', 1, ?)
            ON CONFLICT(address) DO UPDATE SET
                status='error', attempts=position_fetches.attempts + 1,
                error=excluded.error, fetched_at=CURRENT_TIMESTAMP
            """,
            (normalize_address(address), error),
        )

    def import_relationships(
        self, records: Sequence[Mapping[str, Any]], source: str
    ) -> int:
        before = self.connection.total_changes
        for record in records:
            relation_id = str(record["relation_id"])
            kind = str(record["kind"])
            status = str(record.get("status", "candidate"))
            if kind not in {"subset", "exhaustive"}:
                raise ValueError(f"unsupported relationship kind: {kind}")
            self.connection.execute(
                """
                INSERT INTO relationships(relation_id, kind, status, payload_json, source)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(relation_id) DO UPDATE SET
                    kind=excluded.kind, status=excluded.status,
                    payload_json=excluded.payload_json, source=excluded.source,
                    imported_at=CURRENT_TIMESTAMP
                """,
                (
                    relation_id,
                    kind,
                    status,
                    json.dumps(record["payload"], separators=(",", ":"), sort_keys=True),
                    source,
                ),
            )
        self.connection.commit()
        return self.connection.total_changes - before

    def relationships(self, statuses: Sequence[str]) -> list[sqlite3.Row]:
        placeholders = ",".join("?" for _ in statuses)
        return list(
            self.connection.execute(
                f"SELECT * FROM relationships WHERE status IN ({placeholders})",
                tuple(statuses),
            )
        )

    def wallets_with_positions(self) -> Iterator[str]:
        for row in self.connection.execute(
            "SELECT DISTINCT address FROM positions ORDER BY address"
        ):
            yield str(row[0])

    def positions_for(self, address: str) -> list[sqlite3.Row]:
        return list(
            self.connection.execute(
                "SELECT * FROM positions WHERE address = ?",
                (normalize_address(address),),
            )
        )

    def replace_matches(
        self, address: str, matches: Sequence[Mapping[str, Any]]
    ) -> None:
        address = normalize_address(address)
        self.connection.execute("DELETE FROM basket_matches WHERE address = ?", (address,))
        for match in matches:
            self.connection.execute(
                """
                INSERT INTO basket_matches(
                    address, match_id, relation_id, relation_status, kind, quantity,
                    floor_value, estimated_cost, estimated_gross_profit,
                    operational_status, legs_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    address,
                    match["match_id"],
                    match["relation_id"],
                    match["relation_status"],
                    match["kind"],
                    match["quantity"],
                    match["floor_value"],
                    match.get("estimated_cost"),
                    match.get("estimated_gross_profit"),
                    match["operational_status"],
                    json.dumps(match["legs"], separators=(",", ":"), sort_keys=True),
                ),
            )

    def stats(self) -> dict[str, int]:
        tables = (
            "wallets",
            "screenings",
            "positions",
            "position_fetches",
            "relationships",
            "basket_matches",
        )
        return {
            table: int(
                self.connection.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            )
            for table in tables
        }

    def match_summary(self, minimum_floor: float = 0) -> dict[str, Any]:
        row = self.connection.execute(
            """
            SELECT
                COUNT(*) AS matches,
                COUNT(DISTINCT address) AS wallets,
                SUM(CASE
                    WHEN kind = 'same_contract_complete_set'
                    THEN 1 ELSE 0
                END) AS same_contract,
                SUM(CASE
                    WHEN kind != 'same_contract_complete_set'
                    THEN 1 ELSE 0
                END) AS cross_market,
                SUM(CASE
                    WHEN CAST(estimated_gross_profit AS REAL) > 0
                    THEN 1 ELSE 0
                END) AS positive_cost_estimates,
                SUM(CASE
                    WHEN operational_status = 'mergeable'
                    THEN 1 ELSE 0
                END) AS mergeable,
                SUM(CASE
                    WHEN operational_status = 'redeemable'
                    THEN 1 ELSE 0
                END) AS redeemable
            FROM basket_matches
            WHERE CAST(floor_value AS REAL) >= ?
            """,
            (minimum_floor,),
        ).fetchone()
        return {
            key: int(row[key] or 0)
            for key in (
                "matches",
                "wallets",
                "same_contract",
                "cross_market",
                "positive_cost_estimates",
                "mergeable",
                "redeemable",
            )
        }

    def screening_summary(
        self, minimum_position_value: float = 10_000
    ) -> dict[str, int]:
        row = self.connection.execute(
            """
            SELECT
                COUNT(*) AS attempted,
                SUM(CASE WHEN status = 'ok' THEN 1 ELSE 0 END) AS ok,
                SUM(CASE WHEN status = 'error' THEN 1 ELSE 0 END) AS errors,
                SUM(CASE
                    WHEN status = 'ok'
                     AND CAST(position_value AS REAL) >= ?
                    THEN 1 ELSE 0
                END) AS above_threshold
            FROM screenings
            """,
            (minimum_position_value,),
        ).fetchone()
        return {
            key: int(row[key] or 0)
            for key in ("attempted", "ok", "errors", "above_threshold")
        }

    def top_matches(
        self, *, minimum_floor: float = 0, limit: int = 25
    ) -> list[dict[str, Any]]:
        rows = self.connection.execute(
            """
            SELECT address, match_id, relation_id, relation_status, kind,
                   quantity, floor_value, estimated_cost,
                   estimated_gross_profit, operational_status, legs_json
            FROM basket_matches
            WHERE CAST(floor_value AS REAL) >= ?
            ORDER BY CAST(floor_value AS REAL) DESC,
                     CAST(estimated_gross_profit AS REAL) DESC,
                     address, match_id
            LIMIT ?
            """,
            (minimum_floor, limit),
        )
        return [
            {
                **{key: row[key] for key in row.keys() if key != "legs_json"},
                "legs": json.loads(str(row["legs_json"])),
            }
            for row in rows
        ]



def _text(item: Mapping[str, Any], *keys: str) -> str | None:
    for key in keys:
        value = item.get(key)
        if value is not None:
            return str(value)
    return None


def _integer(item: Mapping[str, Any], *keys: str) -> int | None:
    value = _text(item, *keys)
    return None if value is None else int(value)


def _boolean(item: Mapping[str, Any], *keys: str) -> int | None:
    for key in keys:
        value = item.get(key)
        if value is None:
            continue
        if isinstance(value, bool):
            return int(value)
        if str(value).lower() in {"true", "1"}:
            return 1
        if str(value).lower() in {"false", "0"}:
            return 0
        raise ValueError(f"invalid boolean for {key}: {value!r}")
    return None
