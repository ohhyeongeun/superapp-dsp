from __future__ import annotations

import sqlite3
import threading
from abc import ABC, abstractmethod
from typing import Any


class OlapStore(ABC):
    @abstractmethod
    def insert_events(self, rows: list[dict[str, Any]]) -> int:
        ...

    @abstractmethod
    def query_domain_rollup(self, domain: str | None = None) -> list[dict[str, Any]]:
        ...


class SqliteOlapStore(OlapStore):
    """Local analytical OLAP store mirroring ClickHouse MergeTree partitioning."""

    def __init__(self, db_path: str = ":memory:") -> None:
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock:
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS dsp_events_olap (
                    event_id TEXT PRIMARY KEY,
                    event_date TEXT NOT NULL,
                    event_time TEXT NOT NULL,
                    domain TEXT NOT NULL,
                    feature_group TEXT NOT NULL,
                    entity_pseudo TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    amount REAL NOT NULL
                )
                """
            )
            self._conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_olap_domain_date ON dsp_events_olap(domain, event_date)"
            )
            self._conn.commit()

    def insert_events(self, rows: list[dict[str, Any]]) -> int:
        if not rows:
            return 0
        with self._lock:
            self._conn.executemany(
                """
                INSERT OR IGNORE INTO dsp_events_olap
                (event_id, event_date, event_time, domain, feature_group, entity_pseudo, event_type, amount)
                VALUES (:event_id, :event_date, :event_time, :domain, :feature_group, :entity_pseudo, :event_type, :amount)
                """,
                rows,
            )
            self._conn.commit()
        return len(rows)

    def query_domain_rollup(self, domain: str | None = None) -> list[dict[str, Any]]:
        sql = """
            SELECT domain, feature_group, event_date,
                   COUNT(*) AS event_count,
                   COUNT(DISTINCT entity_pseudo) AS unique_users,
                   ROUND(SUM(amount), 2) AS total_amount
            FROM dsp_events_olap
        """
        params: tuple[Any, ...] = ()
        if domain:
            sql += " WHERE domain = ?"
            params = (domain,)
        sql += " GROUP BY domain, feature_group, event_date ORDER BY event_date DESC, domain"
        with self._lock:
            cur = self._conn.execute(sql, params)
            return [dict(row) for row in cur.fetchall()]
