import sqlite3
from collections.abc import Iterable, Mapping
from os import PathLike
from threading import Lock
from time import time
from typing import Any

from .xcom_backend import XcomBackend


class SQLiteBackend(XcomBackend):
    """Share a local SQLite file between workers. Open one instance per process."""

    def __init__(
        self, path: str | PathLike[str], *, ttl: int | None = None, codec=None
    ):
        super().__init__(ttl=ttl, codec=codec)
        self._lock = Lock()
        self._db = sqlite3.connect(path, check_same_thread=False)
        try:
            self._db.executescript(
                """
                CREATE TABLE IF NOT EXISTS dstask_cache (
                    key TEXT PRIMARY KEY NOT NULL,
                    value BLOB NOT NULL,
                    expires REAL
                );
                CREATE INDEX IF NOT EXISTS dstask_expiry
                    ON dstask_cache(expires) WHERE expires IS NOT NULL;
                """
            )
        except sqlite3.Error:
            self._db.close()
            raise

    def push(self, key: str, value: Any) -> None:
        self.push_many({key: value})

    def push_many(self, mapping: Mapping[str, Any]) -> None:
        if not mapping:
            return
        data = self._encode_many(mapping)
        with self._lock, self._db:
            now = time()
            expires = None if self.ttl is None else now + self.ttl
            self._db.execute("DELETE FROM dstask_cache WHERE expires <= ?", (now,))
            self._db.executemany(
                "INSERT OR REPLACE INTO dstask_cache (key, value, expires) VALUES (?, ?, ?)",
                ((key, value, expires) for key, value in data.items()),
            )

    def pull(self, key: str) -> Any:
        return self.pull_many([key])[key]

    def pull_many(self, keys: Iterable[str]) -> dict[str, Any]:
        names = list(dict.fromkeys(keys))
        found = {}
        with self._lock:
            now = time()
            # Older SQLite builds support at most 999 bound variables per query.
            for start in range(0, len(names), 998):
                chunk = names[start : start + 998]
                placeholders = ",".join("?" for _ in chunk)
                found.update(
                    self._db.execute(
                        "SELECT key, value FROM dstask_cache "
                        "WHERE (expires IS NULL OR expires > ?) "
                        f"AND key IN ({placeholders})",
                        (now, *chunk),
                    )
                )
        return {key: self.from_bytes(found[key]) for key in names}

    def delete(self, key: str) -> bool:
        with self._lock, self._db:
            cursor = self._db.execute(
                "DELETE FROM dstask_cache WHERE key = ? "
                "AND (expires IS NULL OR expires > ?)",
                (key, time()),
            )
            return cursor.rowcount > 0

    def teardown(self) -> None:
        with self._lock:
            self._db.close()
