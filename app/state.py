import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class State:
    def __init__(self, db_path: str):
        self.db_path = db_path
        self._lock = threading.Lock()
        self._init_db()

    @contextmanager
    def _conn(self):
        conn = sqlite3.connect(self.db_path)
        try:
            yield conn
            conn.commit()
        finally:
            conn.close()

    def _init_db(self) -> None:
        with self._conn() as c:
            c.execute(
                """CREATE TABLE IF NOT EXISTS known_skus (
                    sku TEXT PRIMARY KEY,
                    last_amount INTEGER,
                    updated_at TEXT
                )"""
            )
            c.execute(
                """CREATE TABLE IF NOT EXISTS runs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    started_at TEXT,
                    finished_at TEXT,
                    total_skus INTEGER,
                    updated_ok INTEGER,
                    failed INTEGER,
                    mode TEXT,
                    status TEXT
                )"""
            )
            c.execute(
                """CREATE TABLE IF NOT EXISTS errors (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    run_id INTEGER,
                    sku TEXT,
                    error TEXT,
                    raw_response TEXT,
                    created_at TEXT
                )"""
            )
            # Новая таблица: карта {баркод: chrtId}.
            # Заполняется из Content API, переживает рестарт контейнера.
            c.execute(
                """CREATE TABLE IF NOT EXISTS chrt_map (
                    barcode TEXT PRIMARY KEY,
                    chrt_id INTEGER NOT NULL,
                    updated_at TEXT
                )"""
            )
            c.execute(
                "CREATE INDEX IF NOT EXISTS idx_chrt_map_chrt_id "
                "ON chrt_map(chrt_id)"
            )

    # ---- known skus (баркоды, которые мы хотя бы раз видели в CSV) ----

    def save_known_skus(self, skus: List[Tuple[str, int]]) -> None:
        now = _now()
        with self._lock, self._conn() as c:
            c.execute("DELETE FROM known_skus")
            c.executemany(
                "INSERT INTO known_skus(sku, last_amount, updated_at) VALUES (?,?,?)",
                [(s, a, now) for s, a in skus],
            )

    def get_known_skus(self) -> List[Tuple[str, int]]:
        with self._conn() as c:
            cur = c.execute("SELECT sku, last_amount FROM known_skus")
            return [(r[0], r[1]) for r in cur.fetchall()]

    # ---- chrt map (баркод → chrtId) ----

    def save_chrt_map(self, mapping: Dict[str, int]) -> None:
        """
        Полностью заменяет карту. Для 3–5 тыс. SKU это дёшево и
        избавляет от сложной логики upsert/delete.
        """
        now = _now()
        with self._lock, self._conn() as c:
            c.execute("DELETE FROM chrt_map")
            c.executemany(
                "INSERT INTO chrt_map(barcode, chrt_id, updated_at) "
                "VALUES (?,?,?)",
                [(b, i, now) for b, i in mapping.items()],
            )

    def get_chrt_map(self) -> Dict[str, int]:
        with self._conn() as c:
            cur = c.execute("SELECT barcode, chrt_id FROM chrt_map")
            return {r[0]: r[1] for r in cur.fetchall()}

    def chrt_map_size(self) -> int:
        with self._conn() as c:
            cur = c.execute("SELECT COUNT(*) FROM chrt_map")
            return int(cur.fetchone()[0])

    # ---- runs ----

    def start_run(self, total_skus: int, mode: str) -> int:
        with self._lock, self._conn() as c:
            cur = c.execute(
                "INSERT INTO runs(started_at, total_skus, mode, status) "
                "VALUES (?,?,?,?)",
                (_now(), total_skus, mode, "running"),
            )
            return int(cur.lastrowid)

    def finish_run(
        self, run_id: int, updated_ok: int, failed: int, status: str
    ) -> None:
        with self._lock, self._conn() as c:
            c.execute(
                "UPDATE runs SET finished_at=?, updated_ok=?, failed=?, status=? "
                "WHERE id=?",
                (_now(), updated_ok, failed, status, run_id),
            )

    def last_run(self) -> Optional[dict]:
        with self._conn() as c:
            cur = c.execute("SELECT * FROM runs ORDER BY id DESC LIMIT 1")
            row = cur.fetchone()
            if not row:
                return None
            return dict(zip([d[0] for d in cur.description], row))

    def recent_runs(self, limit: int = 20) -> List[dict]:
        with self._conn() as c:
            cur = c.execute(
                "SELECT * FROM runs ORDER BY id DESC LIMIT ?", (limit,)
            )
            return [
                dict(zip([d[0] for d in cur.description], r))
                for r in cur.fetchall()
            ]

    # ---- errors ----
    # Примечание: колонка исторически называется "sku", но теперь
    # в неё пишется chrtId (как строка). Не переименовываем, чтобы
    # не ломать старые записи в БД и шаблон страницы.

    def add_error(
        self, run_id: int, sku: str, error: str, raw_response: str
    ) -> None:
        with self._lock, self._conn() as c:
            c.execute(
                "INSERT INTO errors(run_id, sku, error, raw_response, created_at) "
                "VALUES (?,?,?,?,?)",
                (run_id, sku, error, raw_response, _now()),
            )

    def errors_for_run(self, run_id: int) -> List[dict]:
        with self._conn() as c:
            cur = c.execute(
                "SELECT * FROM errors WHERE run_id=? ORDER BY id", (run_id,)
            )
            return [
                dict(zip([d[0] for d in cur.description], r))
                for r in cur.fetchall()
            ]