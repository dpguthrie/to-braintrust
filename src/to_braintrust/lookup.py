from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any


class JsonLookup:
    """Disk-backed source joins without materializing whole datasets in memory."""

    def __init__(self, path: Path, namespace: str) -> None:
        self.path = path
        self.namespace = namespace
        path.parent.mkdir(parents=True, exist_ok=True)
        self.connection = sqlite3.connect(path)
        with self.connection:
            self.connection.executescript(
                """
                PRAGMA journal_mode = WAL;
                PRAGMA synchronous = NORMAL;
                CREATE TABLE IF NOT EXISTS lookup_items (
                    namespace TEXT NOT NULL,
                    resource_id TEXT NOT NULL,
                    item_id TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    PRIMARY KEY (namespace, resource_id, item_id)
                );
                CREATE TABLE IF NOT EXISTS lookup_completed (
                    namespace TEXT NOT NULL,
                    resource_id TEXT NOT NULL,
                    PRIMARY KEY (namespace, resource_id)
                );
                """
            )

    def put(self, resource_id: str, items: list[dict[str, Any]]) -> None:
        with self.connection:
            self.connection.executemany(
                """
                INSERT OR REPLACE INTO lookup_items
                    (namespace, resource_id, item_id, payload)
                VALUES (?, ?, ?, ?)
                """,
                (
                    (
                        self.namespace,
                        resource_id,
                        str(item["id"]),
                        json.dumps(item),
                    )
                    for item in items
                ),
            )

    def get(
        self,
        resource_id: str,
        item_id: Any,
    ) -> dict[str, Any] | None:
        row = self.connection.execute(
            """
            SELECT payload FROM lookup_items
            WHERE namespace = ? AND resource_id = ? AND item_id = ?
            """,
            (self.namespace, resource_id, str(item_id)),
        ).fetchone()
        return json.loads(row[0]) if row else None

    def clear(self, resource_id: str) -> None:
        with self.connection:
            self.connection.execute(
                """
                DELETE FROM lookup_items
                WHERE namespace = ? AND resource_id = ?
                """,
                (self.namespace, resource_id),
            )
            self.connection.execute(
                """
                DELETE FROM lookup_completed
                WHERE namespace = ? AND resource_id = ?
                """,
                (self.namespace, resource_id),
            )

    def completed(self, resource_id: str) -> bool:
        return (
            self.connection.execute(
                """
                SELECT 1 FROM lookup_completed
                WHERE namespace = ? AND resource_id = ?
                """,
                (self.namespace, resource_id),
            ).fetchone()
            is not None
        )

    def mark_completed(self, resource_id: str) -> None:
        with self.connection:
            self.connection.execute(
                """
                INSERT OR REPLACE INTO lookup_completed
                    (namespace, resource_id)
                VALUES (?, ?)
                """,
                (self.namespace, resource_id),
            )

    def close(self) -> None:
        self.connection.close()
