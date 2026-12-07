import asyncio
import json
import logging
import time
from typing import Dict, List, Optional, Tuple

import httpx

logger = logging.getLogger(__name__)

RETRYABLE_STATUS = {409, 429, 500, 501, 502, 503, 504}


def _parse_batch_error(
    resp_text: str, batch_ids: List[str]
) -> List[Tuple[List[str], str, str]]:
    """
    Разбирает ошибку батча. batch_ids — это то, что мы шлём в WB
    (теперь chrtId, приведённые к str для единообразия в БД ошибок).
    """
    try:
        data = json.loads(resp_text)
    except (json.JSONDecodeError, TypeError):
        return [(batch_ids, "batch error", resp_text)]

    additional = data.get("additionalErrors")
    if isinstance(additional, dict) and additional:
        result: List[Tuple[List[str], str, str]] = []
        covered = set()
        for key, reason in additional.items():
            result.append(([str(key)], str(reason), resp_text))
            covered.add(str(key))
        rest = [x for x in batch_ids if x not in covered]
        if rest:
            result.append(
                (rest, data.get("errorText") or "partial batch error", resp_text)
            )
        return result

    return [(batch_ids, data.get("errorText") or "batch error", resp_text)]


class WBClient:
    def __init__(
        self,
        base_url: str,
        content_url: str,
        token: str,
        warehouse_id: int,
        batch_size: int = 1000,
        delay_between_requests: float = 0.2,
        max_backoff: int = 60,
        chrt_page_limit: int = 100,
    ):
        self.base_url = base_url.rstrip("/")
        self.content_url = content_url.rstrip("/")
        self.token = token
        self.warehouse_id = warehouse_id
        self.batch_size = batch_size
        self.delay = delay_between_requests
        self.max_backoff = max_backoff
        self.chrt_page_limit = chrt_page_limit

        self._headers = {
            "Authorization": self.token,
            "Content-Type": "application/json",
        }

    # ---------------------------------------------------------------- chrt map

    async def fetch_chrt_mapping(self) -> Dict[str, int]:
        """
        Забирает все карточки из Content API и строит карту
        {баркод: chrtId}.

        Content API отдаёт карточки страницами по cursor:
          POST /content/v2/get/cards/list
          {"settings": {"sort": {"ascending": True},
                        "cursor": {"limit": 100},
                        "filter": {"withPhoto": -1}}}

        В ответе cards[] -> sizes[] -> chrtID (заглавная D) и skus[] (баркоды).
        Возвращаем именно chrtId (число), а не chrtID.
        """
        url = f"{self.content_url}/content/v2/get/cards/list"
        mapping: Dict[str, int] = {}
        cursor: Optional[dict] = None
        page = 0

        async with httpx.AsyncClient(timeout=60.0) as client:
            while True:
                page += 1
                body = {
                    "settings": {
                        "sort": {"ascending": True},
                        "cursor": {"limit": self.chrt_page_limit},
                        "filter": {"withPhoto": -1},
                    }
                }
                if cursor:
                    body["settings"]["cursor"].update(cursor)

                # Content API: 100 req/min, 600 ms между запросами.
                # Держим паузу 0.6 сек, чтобы не получить 429.
                if page > 1:
                    await asyncio.sleep(0.6)

                logger.info("Content API page #%d cursor=%s", page, cursor)
                resp = await self._request_with_retry(
                    client, "POST", url, body, context=f"cards page #{page}"
                )
                if resp is None:
                    break

                data = resp.json()
                cards = data.get("cards") or []
                for card in cards:
                    for size in card.get("sizes") or []:
                        chrt_id = size.get("chrtID")
                        if not isinstance(chrt_id, int):
                            continue
                        for sku in size.get("skus") or []:
                            mapping[str(sku).strip()] = chrt_id

                next_cursor = data.get("cursor") or {}
                total = next_cursor.get("total", 0)
                logger.info(
                    "Content API page #%d: cards=%d, total=%s, map_size=%d",
                    page, len(cards), total, len(mapping),
                )

                # Условие остановки: WB сам говорит «total < limit»,
                # но подстрахуемся и на пустую страницу.
                if not cards or total < self.chrt_page_limit:
                    break

                cursor = {
                    "updatedAt": next_cursor.get("updatedAt"),
                    "nmID": next_cursor.get("nmID"),
                }
                if not cursor["updatedAt"] or not cursor["nmID"]:
                    break

        logger.info("chrtId-карта собрана: %d баркодов", len(mapping))
        return mapping
    
    # --- НОВОЕ: мультисклад ---

    async def update_stocks_for_warehouse(
        self,
        warehouse_id: int,
        stocks: List[Tuple[int, int]],   # [(chrtId, amount), ...]
        stop_event: Optional[asyncio.Event] = None,
    ) -> Tuple[int, List[Tuple[List[str], str, str]]]:
        """
        То же, что update_all, но для конкретного warehouseId.
        Используется в мультискладе.
        """
        updated_ok = 0
        errors: List[Tuple[List[str], str, str]] = []
        url = f"{self.base_url}/api/v3/stocks/{warehouse_id}"

        async with httpx.AsyncClient(timeout=30.0) as client:
            for batch_idx, batch in enumerate(self._batches(stocks)):
                if stop_event and stop_event.is_set():
                    break
                body = {"stocks": [{"chrtId": c, "amount": a} for c, a in batch]}
                attempt = 0
                while True:
                    if stop_event and stop_event.is_set():
                        break
                    attempt += 1
                    try:
                        logger.info(
                            "WB PUT wh=%s batch #%d attempt=%d items=%d",
                            warehouse_id, batch_idx, attempt, len(batch),
                        )
                        resp = await client.put(url, json=body, headers=self._headers)
                        if resp.status_code in (200, 204):
                            updated_ok += len(batch)
                            break
                        if resp.status_code in RETRYABLE_STATUS:
                            wait_s = self._compute_wait(resp, attempt)
                            logger.warning(
                                "WB %d wh=%s batch #%d — retry через %.1fs",
                                resp.status_code, warehouse_id, batch_idx, wait_s,
                            )
                            await asyncio.sleep(wait_s)
                            continue
                        errors.extend(_parse_batch_error(
                            resp.text or "", [str(c) for c, _ in batch]
                        ))
                        break
                    except (httpx.TimeoutException, httpx.TransportError) as e:
                        wait_s = min(self.max_backoff, 2 ** attempt)
                        logger.warning(
                            "WB сеть wh=%s batch #%d attempt=%d: %r — retry %.1fs",
                            warehouse_id, batch_idx, attempt, e, wait_s,
                        )
                        await asyncio.sleep(wait_s)
                        continue
                await asyncio.sleep(self.delay)
        return updated_ok, errors
    
    # --- НОВОЕ: заказы и маркировка ---

    async def fetch_new_orders(self) -> List[dict]:
        """
        GET /api/v3/orders/new — список новых сборочных заданий.
        Возвращает список dict с полями id, article, skus, requiredMeta, optionalMeta и др.
        """
        url = f"{self.base_url}/api/v3/orders/new"
        async with httpx.AsyncClient(timeout=30.0) as client:
            resp = await self._request_with_retry(
                client, "GET", url, {}, context="orders/new", max_attempts=3
            )
        if resp is None or resp.status_code not in (200, 204):
            logger.error("Не удалось получить новые заказы: %s", resp.text[:500] if resp else "None")
            return []
        data = resp.json()
        orders = data.get("orders") or []
        logger.info("Новых сборочных заданий: %d", len(orders))
        return orders
    
    async def set_sgtin_for_order(self, order_id: int, sgtin_code: str) -> bool:
        """
        PUT /api/v3/orders/{orderId}/meta/sgtin — закрепить код Честного знака.
        По документации WB тело: {"sgtins": ["<код>"]}.
        GS-разделитель передаём реальным байтом 0x1D — httpx сериализует
        его как \u001d в JSON, чего WB и ждёт.
        """
        url = f"{self.base_url}/api/v3/orders/{order_id}/meta/sgtin"
        body = {"sgtins": [sgtin_code]}
        async with httpx.AsyncClient(timeout=30.0) as client:
            resp = await self._request_with_retry(
                client, "PUT", url, body,
                context=f"orders/{order_id}/meta/sgtin", max_attempts=3,
            )
        ok = resp is not None and resp.status_code in (200, 204)
        logger.info(
            "sgtin order=%s: %s status=%s body=%s",
            order_id, "OK" if ok else "FAIL",
            resp.status_code if resp else "None",
            (resp.text[:300] if resp else ""),
        )
        return ok

    # --- НОВОЕ: поставки ---

    async def create_supply(self, name: str) -> Optional[str]:
        """
        POST /api/v3/supplies — создать поставку. Возвращает supplyId (WB-GI-...).
        """
        url = f"{self.base_url}/api/v3/supplies"
        body = {"name": name}
        async with httpx.AsyncClient(timeout=30.0) as client:
            resp = await self._request_with_retry(
                client, "POST", url, body, context="supplies/create", max_attempts=3
            )
        if resp is None or resp.status_code not in (200, 201):
            logger.error("Не удалось создать поставку: %s", resp.text[:500] if resp else "None")
            return None
        data = resp.json()
        supply_id = data.get("id")
        logger.info("Создана поставка: %s", supply_id)
        return supply_id
    
    async def confirm_order(self, order_id: int) -> bool:
        """PATCH /api/v3/orders/{orderId}/status — перевести в confirm."""
        url = f"{self.base_url}/api/v3/orders/{order_id}/status"
        body = {"status": "confirm"}
        async with httpx.AsyncClient(timeout=30.0) as client:
            resp = await self._request_with_retry(
                client, "PATCH", url, body,
                context=f"orders/{order_id}/status", max_attempts=3,
            )
        ok = resp is not None and resp.status_code in (200, 204)
        logger.info("confirm order=%s: %s status=%s",
                    order_id, "OK" if ok else "FAIL",
                    resp.status_code if resp else "None")
        return ok


    async def add_orders_to_supply(self, supply_id: str, order_ids: List[int]) -> bool:
        """
        PATCH /api/marketplace/v3/supplies/{supplyId}/orders — добавить задания.
        До 100 orderId за запрос.
        """
        url = f"{self.base_url}/api/marketplace/v3/supplies/{supply_id}/orders"
        # батчи по 100
        for i in range(0, len(order_ids), 100):
            chunk = order_ids[i:i+100]
            body = {"orders": chunk}
            async with httpx.AsyncClient(timeout=30.0) as client:
                resp = await self._request_with_retry(
                    client, "PATCH", url, body,
                    context=f"supplies/{supply_id}/orders (chunk {i//100})",
                    max_attempts=3,
                )
            if resp is None or resp.status_code not in (200, 204):
                logger.error(
                    "Не удалось добавить задания в поставку %s: %s",
                    supply_id, resp.text[:500] if resp else "None",
                )
                return False
            logger.info("Добавлено %d заданий в поставку %s", len(chunk), supply_id)
            await asyncio.sleep(self.delay)
        return True
    # ---------------------------------------------------------------- stocks

    def _batches(self, items: List[Tuple[int, int]]):
        for i in range(0, len(items), self.batch_size):
            yield items[i:i + self.batch_size]

    async def update_all(
        self,
        stocks: List[Tuple[int, int]],
        stop_event: Optional[asyncio.Event] = None,
    ) -> Tuple[int, List[Tuple[List[str], str, str]]]:
        """
        stocks: [(chrtId, amount), ...]. Возвращает (updated_ok, errors).
        В errors идентификаторы — строки (chrtId как str), чтобы
        складывать в БД единообразно с прежними sku.
        """
        updated_ok = 0
        errors: List[Tuple[List[str], str, str]] = []

        url = f"{self.base_url}/api/v3/stocks/{self.warehouse_id}"

        async with httpx.AsyncClient(timeout=30.0) as client:
            for batch_idx, batch in enumerate(self._batches(stocks)):
                if stop_event and stop_event.is_set():
                    logger.warning("Остановка по stop_event до батча #%d", batch_idx)
                    break

                body = {
                    "stocks": [
                        {"chrtId": chrt_id, "amount": amount}
                        for chrt_id, amount in batch
                    ]
                }
                attempt = 0

                while True:
                    if stop_event and stop_event.is_set():
                        break
                    attempt += 1
                    t0 = time.monotonic()
                    try:
                        logger.info(
                            "WB PUT batch #%d attempt=%d items=%d body=%s",
                            batch_idx, attempt, len(batch),
                            json.dumps(body, ensure_ascii=False)[:4000],
                        )
                        resp = await client.put(url, json=body, headers=self._headers)
                        dur = time.monotonic() - t0
                        resp_text = resp.text or ""
                        logger.info(
                            "WB RESPONSE batch #%d attempt=%d status=%d dur=%.3fs body=%s",
                            batch_idx, attempt, resp.status_code, dur, resp_text[:4000],
                        )

                        if resp.status_code in (200, 204):
                            updated_ok += len(batch)
                            break

                        if resp.status_code in RETRYABLE_STATUS:
                            wait_s = self._compute_wait(resp, attempt)
                            logger.warning(
                                "WB %d на батче #%d — retry через %.1fs",
                                resp.status_code, batch_idx, wait_s,
                            )
                            await asyncio.sleep(wait_s)
                            continue

                        # 400/401/403/404 — не ретраим, привязываем к chrtId.
                        errors.extend(
                            _parse_batch_error(
                                resp_text,
                                [str(chrt_id) for chrt_id, _ in batch],
                            )
                        )
                        break

                    except (httpx.TimeoutException, httpx.TransportError) as e:
                        wait_s = min(self.max_backoff, 2 ** attempt)
                        logger.warning(
                            "WB сетевая ошибка на батче #%d attempt=%d: %s — retry через %.1fs",
                            batch_idx, attempt, e, wait_s,
                        )
                        await asyncio.sleep(wait_s)
                        continue

                await asyncio.sleep(self.delay)

        return updated_ok, errors

    # ---------------------------------------------------------------- helpers

    async def _request_with_retry(
        self,
        client: httpx.AsyncClient,
        method: str,
        url: str,
        body: dict,
        context: str,
        max_attempts: int = 3,
    ) -> Optional[httpx.Response]:
        """POST/PUT с ретраями. Возвращает None, если после max_attempts так и не прошло."""
        attempt = 0
        last_error = None
        while attempt < max_attempts:
            attempt += 1
            try:
                resp = await client.request(method, url, json=body, headers=self._headers)
                if resp.status_code in (200, 204):
                    return resp
                if resp.status_code in RETRYABLE_STATUS:
                    wait_s = self._compute_wait(resp, attempt)
                    logger.warning(
                        "%s: %d attempt=%d/%d — retry через %.1fs",
                        context, resp.status_code, attempt, max_attempts, wait_s,
                    )
                    if attempt < max_attempts:
                        await asyncio.sleep(wait_s)
                    continue
                logger.error(
                    "%s: неретраибельный %d: %s",
                    context, resp.status_code, resp.text[:500],
                )
                return resp
            except (httpx.TimeoutException, httpx.TransportError) as e:
                last_error = e
                logger.warning(
                    "%s: %s attempt=%d/%d: %r",
                    context, type(e).__name__, attempt, max_attempts, e,
                )
                if attempt < max_attempts:
                    wait_s = min(self.max_backoff, 2 ** attempt)
                    await asyncio.sleep(wait_s)
        logger.error(
            "%s: %d попыток исчерпано, последняя ошибка: %r",
            context, max_attempts, last_error,
        )
        return None

    def _compute_wait(self, resp: httpx.Response, attempt: int) -> float:
        hdr = resp.headers.get("X-Ratelimit-Retry-After") or resp.headers.get(
            "Retry-After"
        )
        if hdr:
            try:
                return float(hdr)
            except ValueError:
                pass
        return float(min(self.max_backoff, 2 ** attempt))