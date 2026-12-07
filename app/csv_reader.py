import csv
import logging
from pathlib import Path
from typing import Optional

logger = logging.getLogger(__name__)

BARCODE_COLS = {"barcode", "sku", "bar_code", "баркод"}
AMOUNT_COLS = {"amount", "stock", "qty", "quantity", "остаток"}


def _detect_delimiter(path: Path) -> str:
    with path.open("r", encoding="utf-8-sig", newline="") as f:
        first = f.readline()
    counts = {",": first.count(","), ";": first.count(";"),
              "\t": first.count("\t"), "|": first.count("|")}
    best = max(counts, key=counts.get)
    return best if counts[best] > 0 else ";"


def _parse_amount(raw) -> tuple[Optional[int], Optional[str]]:
    """(value, warning). value=None → строку пропускаем."""
    if raw is None:
        return None, "пусто"
    s = str(raw).strip()
    if not s:
        return None, "пусто"
    try:
        v = float(s.replace(",", "."))
    except ValueError:
        return 0, f"не число ({s!r}) → 0"          # н/д, мусор
    if v < 0:
        return None, f"отрицательный ({v}) → пропуск"
    if v != int(v):
        return 0, f"не целое ({v}) → 0"             # 12,5
    return int(v), None


def read_stocks(path: str) -> tuple[list[tuple[str, int]], str]:
    """Возвращает (rows, status).
    status: ok | ok_empty | missing | empty | invalid
    """
    p = Path(path)
    if not p.exists():
        logger.warning("Файл не найден: %s", path)
        return [], "missing"
    if p.stat().st_size == 0:
        logger.warning("Файл пуст (0 байт): %s", path)
        return [], "empty"

    delimiter = _detect_delimiter(p)
    logger.info("Разделитель CSV: %r", delimiter)

    by_sku: dict[str, int] = {}
    dup_log, clamped_log, skipped_log = [], [], []

    with p.open("r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f, delimiter=delimiter)
        fieldnames = reader.fieldnames or []
        normalized = {fn.strip().lower(): fn for fn in fieldnames}

        barcode_col = next((normalized[k] for k in normalized if k in BARCODE_COLS), None)
        amount_col = next((normalized[k] for k in normalized if k in AMOUNT_COLS), None)
        if not barcode_col or not amount_col:
            logger.error("Не найдены колонки баркод/остаток. Есть: %s", fieldnames)
            return [], "invalid"

        for line_no, row in enumerate(reader, start=2):
            barcode = str(row.get(barcode_col) or "").strip()
            if not barcode:
                skipped_log.append(f"стр.{line_no}: пустой баркод")
                continue
            amount, warn = _parse_amount(row.get(amount_col))
            if amount is None:
                skipped_log.append(f"стр.{line_no}: {barcode} — {warn}")
                continue
            if warn:
                clamped_log.append(f"стр.{line_no}: {barcode} — {warn}")
            if barcode in by_sku:
                dup_log.append(f"{barcode}: {by_sku[barcode]} → {amount} (последнее)")
            by_sku[barcode] = amount

    if clamped_log:
        logger.warning("Скорректировано (%d): %s", len(clamped_log), "; ".join(clamped_log[:10]))
    if dup_log:
        logger.warning("Дубликаты (%d): %s", len(dup_log), "; ".join(dup_log[:10]))
    if skipped_log:
        logger.warning("Пропущено (%d): %s", len(skipped_log), "; ".join(skipped_log[:10]))

    if not by_sku:
        logger.warning("CSV валиден, но без данных: %s", path)
        return [], "ok_empty"

    logger.info("Прочитано %d SKU (дубликатов %d, скорректировано %d, пропущено %d)",
                len(by_sku), len(dup_log), len(clamped_log), len(skipped_log))
    return list(by_sku.items()), "ok"