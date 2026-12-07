import asyncio
import logging
import time
from typing import Dict, List, Tuple

from .config import settings
from .csv_reader import read_stocks
from .state import State
from .wb_client import WBClient

logger = logging.getLogger(__name__)


class Syncer:
    """Один проход синхронизации. Защищён от наложения (lock)."""

    def __init__(self, state: State):
        self.state = state
        self._lock = asyncio.Lock()
        self._stop = asyncio.Event()

        # in-memory кэш карты {barcode: chrtId}
        self._chrt_map: Dict[str, int] = {}
        self._chrt_map_loaded_at: float = 0.0

    # ------------------------------------------------------------------ public

    async def run_once(self) -> None:
        """Один проход. Если предыдущий ещё идёт — тик пропускается."""
        if self._lock.locked():
            logger.warning("Проход уже идёт — пропускаем тик")
            return
        async with self._lock:
            await self._do_run()

    # --------------------------------------------------------------- internal

    async def _ensure_chrt_map(self, client: WBClient) -> None:
        # 1. Если в памяти пусто — сразу загружаем из SQLite
        if not self._chrt_map:
            cached = self.state.get_chrt_map()
            if cached:
                self._chrt_map = cached
                self._chrt_map_loaded_at = time.monotonic()
                logger.info("Карта загружена из SQLite: %d баркодов", len(cached))

        # 2. Если карта есть и не устарела — не трогаем
        now = time.monotonic()
        age = now - self._chrt_map_loaded_at
        if self._chrt_map and age < settings.chrt_map_refresh_seconds:
            return

        # 3. Пробуем обновить из Content API (не блокируем надолго)
        logger.info(
            "Обновляем chrtId-карту (age=%.0fs, size=%d)",
            age, len(self._chrt_map),
        )
        try:
            mapping = await client.fetch_chrt_mapping()
        except Exception as e:
            logger.warning("Content API упал: %r", e)
            mapping = None

        if mapping:
            self._chrt_map = mapping
            self._chrt_map_loaded_at = time.monotonic()
            self.state.save_chrt_map(mapping)
            logger.info("Карта обновлена из Content API: %d баркодов", len(mapping))
        else:
            # Content API недоступен — работаем с тем, что есть.
            # Обновляем время, чтобы не ретраить каждую минуту.
            self._chrt_map_loaded_at = time.monotonic()
            logger.warning(
                "Content API не ответил, используем кэш: %d", len(self._chrt_map),
            )

    async def _do_run(self) -> None:
        rows, status = read_stocks(settings.stocks_file_path)

        if status in ("missing", "empty", "ok_empty"):
            known = self.state.get_known_skus()
            if not known:
                logger.warning("Нет данных и нет известных SKU — пропуск")
                run_id = self.state.start_run(0, "zero_empty")
                self.state.finish_run(run_id, 0, 0, "ok")
                return
            # known: [(barcode, amount), ...] — обнуляем на основном складе
            stocks = [("__default__", bc, 0) for bc, _ in known]
            mode = "zero_out"
            logger.warning("Нет CSV — обнуляем %d известных SKU", len(stocks))
        elif status == "invalid":
            logger.error("CSV невалиден — пропуск (обнулять нельзя!)")
            run_id = self.state.start_run(0, "invalid_csv")
            self.state.finish_run(run_id, 0, 0, "error")
            return
        else:
            stocks = rows
            mode = "normal"
            seen: set[str] = set()
            unique_stocks: list[tuple[str, int]] = []
            for _, bc, amt in stocks:
                if bc not in seen:
                    seen.add(bc)
                    unique_stocks.append((bc, amt))
            self.state.save_known_skus(unique_stocks)

        client = WBClient(
            base_url=settings.wb_marketplace_url,
            content_url=settings.wb_content_url,
            token=settings.wb_token,
            warehouse_id=settings.wb_warehouse_id,
            batch_size=settings.batch_size,
            delay_between_requests=settings.request_delay_seconds,
            max_backoff=settings.retry_max_backoff_seconds,
            chrt_page_limit=settings.chrt_map_page_limit,
        )

        await self._ensure_chrt_map(client)

        # Группируем по складу
        from collections import defaultdict
        by_wh: dict[str, list[tuple[str, int]]] = defaultdict(list)
        for wh_name, barcode, amount in stocks:
            by_wh[wh_name].append((barcode, amount))

        total_ok = 0
        total_failed = 0
        total_missing = 0
        run_id = self.state.start_run(len(stocks), mode)

        for wh_name, items in by_wh.items():
            # определяем warehouse_id
            if wh_name == "__default__":
                wh_id = settings.wb_warehouse_id
            else:
                wh_id = settings.warehouse_map.get(wh_name)
                if wh_id is None:
                    logger.error(
                        "Склад %r не найден в WAREHOUSE_MAP — пропускаем %d строк",
                        wh_name, len(items),
                    )
                    total_failed += len(items)
                    for bc, _ in items:
                        self.state.add_error(run_id, bc, f"unknown warehouse {wh_name!r}", "")
                    continue

            converted: list[tuple[int, int]] = []
            missing: list[str] = []
            for barcode, amount in items:
                chrt_id = self._chrt_map.get(barcode)
                if chrt_id is None:
                    missing.append(barcode)
                else:
                    converted.append((chrt_id, amount))
            if missing:
                logger.warning(
                    "Склад %r: нет chrtId для %d баркодов: %s",
                    wh_name, len(missing), missing[:10],
                )
            total_missing += len(missing)

            if not converted:
                continue

            logger.info("Склад %r -> warehouseId=%s, отправляем %d SKU", wh_name, wh_id, len(converted))
            try:
                ok, errs = await client.update_stocks_for_warehouse(wh_id, converted, self._stop)
            except Exception:
                logger.exception("Ошибка на складе %r", wh_name)
                total_failed += len(converted)
                continue

            total_ok += ok
            for ids, err, raw in errs:
                total_failed += len(ids)
                for ident in ids:
                    self.state.add_error(run_id, ident, err, raw)

        final_status = "ok" if total_failed == 0 else "partial"
        self.state.finish_run(run_id, total_ok, total_failed, final_status)
        logger.info(
            "Проход #%d завершён: mode=%s ok=%d failed=%d missing_chrt=%d",
            run_id, mode, total_ok, total_failed, total_missing,
        )