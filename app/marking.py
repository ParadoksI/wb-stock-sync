import asyncio
import logging
from pathlib import Path
from typing import List

from .config import settings
from .wb_client import WBClient

logger = logging.getLogger(__name__)

# Артикулы, которые теперь маркированные (из сообщения бота)
MARKED_ARTICLES = {"TS-0121", "TS-0238"}


def read_codes(path: str) -> List[str]:
    """
    Читает файл кодов Честного знака.
    Одна строка = один SGTIN (полный, с GS-разделителем 0x1D).
    """
    p = Path(path)
    if not p.exists():
        logger.error("Файл кодов не найден: %s", path)
        return []

    codes: List[str] = []
    with p.open("r", encoding="utf-8-sig") as f:
        for i, line in enumerate(f, start=1):
            s = line.rstrip("\r\n").strip().strip('"').strip("'")
            if not s or s.startswith("#"):
                continue
            # нормализуем литеральные \u001D / \x1D → реальный байт 0x1D
            s = (
                s.replace("\\u001D", "\x1d")
                 .replace("\\u001d", "\x1d")
                 .replace("\\x1d", "\x1d")
                 .replace("\\x1D", "\x1d")
            )
            if len(s) < 20:
                logger.warning("Строка %d слишком короткая (%d) — пропуск", i, len(s))
                continue
            codes.append(s)
            logger.info(
                "Код #%d: len=%d has_gs=%s tail=%r",
                i, len(s), "\x1d" in s, s[-12:],
            )

    logger.info("Загружено кодов маркировки: %d", len(codes))
    return codes


async def process_marking(codes_path: str = "/data/codes.csv") -> dict:
    """
    Логика:
      1) читаем коды;
      2) получаем новые сборочные задания;
      3) отбираем заказы с артикулами TS-0121 / TS-0238;
      4) создаём поставку и добавляем в неё эти заказы — это переводит
         их в статус 'confirm' (отдельного метода подтверждения для
         FBS нет);
      5) теперь закрепляем sgtin за каждым заказом;
      6) возвращаем отчёт.
    """
    codes = read_codes(codes_path)
    if not codes:
        return {"ok": 0, "failed": 0, "supply_id": None,
                "message": "нет кодов"}

    client = WBClient(
        base_url=settings.wb_marketplace_url,
        content_url=settings.wb_content_url,
        token=settings.wb_token,
        warehouse_id=settings.wb_warehouse_id,
        batch_size=settings.batch_size,
        delay_between_requests=settings.orders_request_delay,
        max_backoff=settings.retry_max_backoff_seconds,
        chrt_page_limit=settings.chrt_map_page_limit,
    )

    orders = await client.fetch_new_orders()
    if not orders:
        return {"ok": 0, "failed": 0, "supply_id": None,
                "message": "новых заказов нет"}

    marked = [
        o for o in orders
        if str(o.get("article") or "").strip().upper() in MARKED_ARTICLES
    ]
    logger.info(
        "Новых заказов: %d, из них маркированных (TS-0121/TS-0238): %d",
        len(orders), len(marked),
    )

    if not marked:
        return {"ok": 0, "failed": 0, "supply_id": None,
                "message": "маркированных заказов нет"}

    # ---- 1) создаём поставку ----
    supply_id = await client.create_supply(f"WB-GI-marked-{len(marked)}")
    if not supply_id:
        return {"ok": 0, "failed": len(marked), "supply_id": None,
                "message": "не удалось создать поставку"}

    # ---- 2) добавляем в неё ВСЕ маркированные заказы ----
    # Именно это переводит их в статус confirm (для FBS).
    all_order_ids = [o.get("id") for o in marked if o.get("id")]
    logger.info(
        "Добавляем %d заказов в поставку %s (перевод в confirm)",
        len(all_order_ids), supply_id,
    )
    added = await client.add_orders_to_supply(supply_id, all_order_ids)
    if not added:
        logger.error(
            "Не удалось добавить все заказы в поставку %s — "
            "пробуем закрепить sgtin в любом случае", supply_id,
        )

    # ---- 3) пауза, чтобы WB обновил статусы ----
    await asyncio.sleep(2.0)

    # ---- 4) закрепляем sgtin ----
    ok_ids: List[int] = []
    failed = 0
    code_pool = list(codes)

    for o in marked:
        order_id = o.get("id")
        if not order_id:
            failed += 1
            continue
        if not code_pool:
            logger.error("Коды закончились: заказ %s без маркировки", order_id)
            failed += 1
            continue

        code = code_pool.pop(0)
        logger.info(
            "order=%s код: len=%d has_gs=%s repr=%r",
            order_id, len(code), "\x1d" in code, code[:60],
        )

        ok = await client.set_sgtin_for_order(order_id, code)
        if ok:
            ok_ids.append(order_id)
        else:
            failed += 1
        await asyncio.sleep(settings.orders_request_delay)

    return {
        "ok": len(ok_ids),
        "failed": failed,
        "supply_id": supply_id,
        "message": "готово" if ok_ids else "нечего собирать",
        "codes_left": len(code_pool),
    }