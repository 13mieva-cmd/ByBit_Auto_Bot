"""Асинхронный клиент Bybit V5 (USDT Linear Perpetual)."""
import asyncio
import hashlib
import hmac
import json
import logging
import time
import uuid
from decimal import ROUND_DOWN, ROUND_HALF_UP, Decimal
from typing import Any, Dict, List, Optional
from urllib.parse import urlencode

import aiohttp

import config

log = logging.getLogger("bybit")

# retCode, которые не считаем ошибкой при настройке плеча/маржи
_IGNORED_SETUP_CODES = {110043, 110026, 34036, 100028, 110027, 10032}


class BybitError(Exception):
    def __init__(self, code: int, msg: str, path: str = ""):
        super().__init__(f"Bybit {path} retCode={code}: {msg}")
        self.code = code
        self.msg = msg
        self.path = path


def _dstr(d: Decimal) -> str:
    """Decimal -> строка без экспоненты."""
    s = format(d.normalize(), "f")
    return s if s else "0"


class BybitClient:
    def __init__(self) -> None:
        self.recv_window = "5000"
        self.session: Optional[aiohttp.ClientSession] = None
        self.instruments: Dict[str, Dict[str, Any]] = {}
        self.time_offset_ms = 0
        self._margin_ready: set = set()
        self.live = not config.USE_DEMO
        self.set_mode(self.live)

    def set_mode(self, live: bool) -> None:
        """Переключает клиента между Demo и Mainnet (URL + ключи)."""
        self.live = live
        if live:
            self.base, self.ws_private_url = config.LIVE_REST_URL, config.LIVE_WS_PRIVATE_URL
            self.key, self.secret = config.LIVE_API_KEY, config.LIVE_API_SECRET
        else:
            self.base, self.ws_private_url = config.DEMO_REST_URL, config.DEMO_WS_PRIVATE_URL
            self.key, self.secret = config.DEMO_API_KEY, config.DEMO_API_SECRET
        self._margin_ready.clear()

    # ───────────── жизненный цикл ─────────────
    async def start(self) -> None:
        self.session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15))
        try:
            data = await self._request("GET", "/v5/market/time")
            server_ms = int(data.get("_top_time", time.time() * 1000))
            self.time_offset_ms = server_ms - int(time.time() * 1000)
            log.info("Сдвиг времени с сервером: %d мс", self.time_offset_ms)
        except Exception as e:  # не критично
            log.warning("Не удалось синхронизировать время: %s", e)

    async def close(self) -> None:
        if self.session and not self.session.closed:
            await self.session.close()

    def now_ms(self) -> int:
        return int(time.time() * 1000) + self.time_offset_ms

    @property
    def has_keys(self) -> bool:
        return bool(self.key and self.secret)

    # ───────────── низкоуровневый запрос ─────────────
    def _sign(self, ts: str, payload: str) -> str:
        raw = f"{ts}{self.key}{self.recv_window}{payload}"
        return hmac.new(self.secret.encode(), raw.encode(), hashlib.sha256).hexdigest()

    async def _request(
        self,
        method: str,
        path: str,
        params: Optional[Dict[str, Any]] = None,
        auth: bool = False,
        retries: int = 2,
    ) -> Dict[str, Any]:
        assert self.session is not None, "BybitClient.start() не вызван"
        params = {k: v for k, v in (params or {}).items() if v is not None}
        if auth and not self.has_keys:
            raise BybitError(-1, "BYBIT_API_KEY / BYBIT_API_SECRET не заданы", path)

        last_exc: Optional[Exception] = None
        for attempt in range(retries + 1):
            headers = {"Content-Type": "application/json"}
            url = self.base + path
            body: Optional[str] = None
            ts = str(self.now_ms())

            if method == "GET":
                qs = urlencode(params)
                if qs:
                    url += "?" + qs
                payload = qs
            else:
                body = json.dumps(params, separators=(",", ":"))
                payload = body

            if auth:
                headers.update(
                    {
                        "X-BAPI-API-KEY": self.key,
                        "X-BAPI-TIMESTAMP": ts,
                        "X-BAPI-SIGN": self._sign(ts, payload),
                        "X-BAPI-RECV-WINDOW": self.recv_window,
                    }
                )
            try:
                async with self.session.request(method, url, data=body, headers=headers) as resp:
                    text = await resp.text()
                    try:
                        data = json.loads(text)
                    except json.JSONDecodeError:
                        raise BybitError(resp.status, f"не JSON: {text[:200]}", path)
            except (aiohttp.ClientError, asyncio.TimeoutError) as e:
                last_exc = e
                await asyncio.sleep(0.5 * (attempt + 1))
                continue

            code = int(data.get("retCode", -1))
            if code == 10006 and attempt < retries:  # rate limit
                await asyncio.sleep(1.0 + attempt)
                continue
            if code != 0:
                raise BybitError(code, str(data.get("retMsg")), path)
            result = data.get("result") or {}
            if isinstance(result, dict):
                result["_top_time"] = data.get("time")
            return result
        raise BybitError(-2, f"сетевая ошибка: {last_exc}", path)

    # ───────────── округление ─────────────
    def _inst(self, symbol: str) -> Dict[str, Any]:
        inst = self.instruments.get(symbol)
        if not inst:
            raise BybitError(-3, f"нет instruments-info для {symbol}", "")
        return inst

    def round_price(self, symbol: str, price: float, mode=ROUND_HALF_UP) -> Decimal:
        tick = self._inst(symbol)["tick"]
        d = Decimal(str(price))
        return (d / tick).quantize(Decimal("1"), rounding=mode) * tick

    def round_qty(self, symbol: str, qty: float) -> Decimal:
        step = self._inst(symbol)["step"]
        d = Decimal(str(qty))
        return (d / step).quantize(Decimal("1"), rounding=ROUND_DOWN) * step

    def fmt_price(self, symbol: str, price: float) -> str:
        try:
            return _dstr(self.round_price(symbol, price))
        except BybitError:
            return f"{price:.6g}"

    # ───────────── публичные методы ─────────────
    async def load_instruments(self) -> Dict[str, Dict[str, Any]]:
        out: Dict[str, Dict[str, Any]] = {}
        cursor: Optional[str] = None
        while True:
            res = await self._request(
                "GET",
                "/v5/market/instruments-info",
                {"category": config.CATEGORY, "limit": 1000, "cursor": cursor},
            )
            for it in res.get("list", []):
                if it.get("status") != "Trading":
                    continue
                if it.get("quoteCoin") != "USDT" or it.get("contractType") != "LinearPerpetual":
                    continue
                pf = it.get("priceFilter", {})
                lf = it.get("lotSizeFilter", {})
                max_qty = Decimal(str(lf.get("maxOrderQty", "0") or "0"))
                max_mkt = Decimal(str(lf.get("maxMktOrderQty", "0") or "0"))
                out[it["symbol"]] = {
                    "symbol": it["symbol"],
                    "base": it.get("baseCoin", ""),
                    "tick": Decimal(str(pf.get("tickSize", "0.0001"))),
                    "step": Decimal(str(lf.get("qtyStep", "0.001"))),
                    "min_qty": Decimal(str(lf.get("minOrderQty", "0"))),
                    "max_qty": max_qty,
                    "max_mkt_qty": max_mkt,
                    "min_notional": Decimal(str(lf.get("minNotionalValue", "0") or "0")),
                }
            cursor = res.get("nextPageCursor") or None
            if not cursor:
                break
        self.instruments = out
        return out

    async def get_tickers(self) -> List[Dict[str, Any]]:
        res = await self._request("GET", "/v5/market/tickers", {"category": config.CATEGORY})
        return res.get("list", [])

    async def get_ticker(self, symbol: str) -> Dict[str, Any]:
        res = await self._request(
            "GET", "/v5/market/tickers", {"category": config.CATEGORY, "symbol": symbol}
        )
        lst = res.get("list", [])
        if not lst:
            raise BybitError(-4, f"нет тикера {symbol}", "/v5/market/tickers")
        return lst[0]

    async def get_klines(
        self, symbol: str, interval: str = "1", limit: int = 240,
        start: Optional[int] = None, end: Optional[int] = None,
    ) -> List[Dict[str, float]]:
        res = await self._request(
            "GET",
            "/v5/market/kline",
            {
                "category": config.CATEGORY, "symbol": symbol, "interval": interval, "limit": limit,
                "start": start, "end": end,
            },
        )
        rows = res.get("list", [])
        candles = [
            {
                "t": int(r[0]),
                "o": float(r[1]),
                "h": float(r[2]),
                "l": float(r[3]),
                "c": float(r[4]),
                "v": float(r[5]),
            }
            for r in rows
        ]
        candles.sort(key=lambda c: c["t"])  # Bybit отдаёт от новых к старым
        return candles

    async def get_orderbook(self, symbol: str, limit: int = 25) -> Dict[str, List[List[float]]]:
        res = await self._request(
            "GET",
            "/v5/market/orderbook",
            {"category": config.CATEGORY, "symbol": symbol, "limit": limit},
        )
        return {
            "b": [[float(p), float(s)] for p, s in res.get("b", [])],
            "a": [[float(p), float(s)] for p, s in res.get("a", [])],
        }

    # ───────────── приватные методы ─────────────
    async def setup_margin(self, symbol: str, leverage: int) -> None:
        """Изолированная маржа + плечо. Ошибки «не изменено» игнорируем."""
        lev = str(leverage)
        if symbol not in self._margin_ready:
            try:
                await self._request(
                    "POST",
                    "/v5/position/switch-isolated",
                    {
                        "category": config.CATEGORY,
                        "symbol": symbol,
                        "tradeMode": 1,
                        "buyLeverage": lev,
                        "sellLeverage": lev,
                    },
                    auth=True,
                )
            except BybitError as e:
                if e.code not in _IGNORED_SETUP_CODES:
                    log.warning("switch-isolated %s: %s", symbol, e)
                if e.code in (100028, 10032):
                    # Unified account / Demo (switch-isolated недоступен): режим маржи задаётся на уровне аккаунта
                    try:
                        await self._request(
                            "POST",
                            "/v5/account/set-margin-mode",
                            {"setMarginMode": "ISOLATED_MARGIN"},
                            auth=True,
                        )
                    except BybitError as e2:
                        if e2.code not in _IGNORED_SETUP_CODES:
                            log.warning("set-margin-mode: %s", e2)
            self._margin_ready.add(symbol)
        try:
            await self._request(
                "POST",
                "/v5/position/set-leverage",
                {
                    "category": config.CATEGORY,
                    "symbol": symbol,
                    "buyLeverage": lev,
                    "sellLeverage": lev,
                },
                auth=True,
            )
        except BybitError as e:
            if e.code not in _IGNORED_SETUP_CODES:
                raise

    async def get_positions(self, symbol: Optional[str] = None) -> List[Dict[str, Any]]:
        params: Dict[str, Any] = {"category": config.CATEGORY, "limit": 200}
        if symbol:
            params["symbol"] = symbol
        else:
            params["settleCoin"] = "USDT"
        res = await self._request("GET", "/v5/position/list", params, auth=True)
        return [p for p in res.get("list", []) if float(p.get("size") or 0) > 0]

    async def get_order(self, symbol: str, order_id: str) -> Optional[Dict[str, Any]]:
        for path in ("/v5/order/realtime", "/v5/order/history"):
            try:
                res = await self._request(
                    "GET",
                    path,
                    {"category": config.CATEGORY, "symbol": symbol, "orderId": order_id},
                    auth=True,
                )
            except BybitError:
                continue
            if res.get("list"):
                return res["list"][0]
        return None

    async def place_entry(
        self,
        symbol: str,
        side: str,
        ref_price: float,
        leverage: int,
        margin_usdt: float,
        slippage_pct: float,
        sl_pct: float,
        tp_pct: float,
    ) -> Dict[str, Any]:
        """Лимитный IOC с допуском проскальзывания + серверные SL/TP."""
        inst = self._inst(symbol)
        buy = side == "Buy"
        slip = Decimal(str(slippage_pct)) / 100
        ref = Decimal(str(ref_price))

        limit_price = self.round_price(symbol, ref * (1 + slip if buy else 1 - slip))
        sl_raw = ref * (1 - Decimal(str(sl_pct)) / 100 if buy else 1 + Decimal(str(sl_pct)) / 100)
        tp_raw = ref * (1 + Decimal(str(tp_pct)) / 100 if buy else 1 - Decimal(str(tp_pct)) / 100)
        sl_price = self.round_price(symbol, float(sl_raw))
        tp_price = self.round_price(symbol, float(tp_raw))

        notional = Decimal(str(margin_usdt)) * Decimal(leverage)
        qty = self.round_qty(symbol, float(notional / limit_price))
        if inst["max_qty"] > 0 and qty > inst["max_qty"]:
            qty = self.round_qty(symbol, float(inst["max_qty"]))
        if qty < inst["min_qty"] or qty <= 0:
            raise BybitError(-5, f"qty {qty} меньше minOrderQty {inst['min_qty']}", "place_entry")
        if inst["min_notional"] > 0 and qty * limit_price < inst["min_notional"]:
            raise BybitError(
                -6, f"номинал {qty * limit_price} меньше минимального {inst['min_notional']}", "place_entry"
            )

        params = {
            "category": config.CATEGORY,
            "symbol": symbol,
            "side": side,
            "orderType": "Limit",
            "qty": _dstr(qty),
            "price": _dstr(limit_price),
            "timeInForce": "IOC",
            "positionIdx": 0,
            "stopLoss": _dstr(sl_price),
            "takeProfit": _dstr(tp_price),
            "tpslMode": "Full",
            "slTriggerBy": "LastPrice",
            "tpTriggerBy": "LastPrice",
            "slOrderType": "Market",
            "tpOrderType": "Market",
            "orderLinkId": f"inflow_{uuid.uuid4().hex[:16]}",
        }
        res = await self._request("POST", "/v5/order/create", params, auth=True)
        order_id = res.get("orderId", "")

        # IOC без исполнения не даёт ошибку — проверяем итог ордера
        info: Optional[Dict[str, Any]] = None
        for delay in (0.3, 0.6, 1.0):
            await asyncio.sleep(delay)
            info = await self.get_order(symbol, order_id)
            if info and info.get("orderStatus") in (
                "Filled",
                "PartiallyFilledCanceled",
                "Cancelled",
                "Rejected",
                "Deactivated",
            ):
                break
        filled = float(info.get("cumExecQty") or 0) if info else 0.0
        avg = float(info.get("avgPrice") or 0) if info else 0.0
        return {
            "order_id": order_id,
            "status": info.get("orderStatus") if info else "Unknown",
            "filled_qty": filled,
            "avg_price": avg,
            "qty": float(qty),
            "limit_price": float(limit_price),
            "sl": float(sl_price),
            "tp": float(tp_price),
        }

    async def place_limit_entry(
        self, symbol: str, side: str, limit_price: float, leverage: int, margin_usdt: float,
        sl_pct: float, tp_pct: float,
    ) -> Dict[str, Any]:
        """Лимитный GTC-ордер на откате + серверные SL/TP (считаются от цены лимитки)."""
        inst = self._inst(symbol)
        buy = side == "Buy"
        px = self.round_price(symbol, limit_price)
        sl_f, tp_f = Decimal(str(sl_pct)) / 100, Decimal(str(tp_pct)) / 100
        sl_price = self.round_price(symbol, float(px * (1 - sl_f) if buy else px * (1 + sl_f)))
        tp_price = self.round_price(symbol, float(px * (1 + tp_f) if buy else px * (1 - tp_f)))
        qty = self.round_qty(symbol, float(Decimal(str(margin_usdt)) * Decimal(leverage) / px))
        if inst["max_qty"] > 0 and qty > inst["max_qty"]:
            qty = self.round_qty(symbol, float(inst["max_qty"]))
        if qty < inst["min_qty"] or qty <= 0:
            raise BybitError(-5, f"qty {qty} меньше minOrderQty {inst['min_qty']}", "place_limit_entry")
        if inst["min_notional"] > 0 and qty * px < inst["min_notional"]:
            raise BybitError(-6, f"номинал {qty * px} меньше минимального {inst['min_notional']}", "place_limit_entry")
        params = {
            "category": config.CATEGORY, "symbol": symbol, "side": side, "orderType": "Limit",
            "qty": _dstr(qty), "price": _dstr(px), "timeInForce": "GTC", "positionIdx": 0,
            "stopLoss": _dstr(sl_price), "takeProfit": _dstr(tp_price), "tpslMode": "Full",
            "slTriggerBy": "LastPrice", "tpTriggerBy": "LastPrice",
            "slOrderType": "Market", "tpOrderType": "Market",
            "orderLinkId": f"inflow_{uuid.uuid4().hex[:16]}",
        }
        res = await self._request("POST", "/v5/order/create", params, auth=True)
        return {
            "order_id": res.get("orderId", ""), "qty": float(qty), "limit_price": float(px),
            "sl": float(sl_price), "tp": float(tp_price),
        }

    async def cancel_order(self, symbol: str, order_id: str) -> None:
        await self._request(
            "POST", "/v5/order/cancel",
            {"category": config.CATEGORY, "symbol": symbol, "orderId": order_id}, auth=True,
        )

    async def set_trading_stop(
        self,
        symbol: str,
        stop_loss: Optional[float] = None,
        take_profit: Optional[float] = None,
    ) -> None:
        params: Dict[str, Any] = {
            "category": config.CATEGORY,
            "symbol": symbol,
            "tpslMode": "Full",
            "positionIdx": 0,
        }
        if stop_loss is not None:
            params["stopLoss"] = _dstr(self.round_price(symbol, stop_loss))
            params["slTriggerBy"] = "LastPrice"
        if take_profit is not None:
            params["takeProfit"] = _dstr(self.round_price(symbol, take_profit))
            params["tpTriggerBy"] = "LastPrice"
        await self._request("POST", "/v5/position/trading-stop", params, auth=True)

    async def close_position_market(self, symbol: str) -> Dict[str, Any]:
        """Закрытие позиции по рынку (reduceOnly)."""
        positions = await self.get_positions(symbol)
        if not positions:
            raise BybitError(-7, f"нет открытой позиции по {symbol}", "close")
        pos = positions[0]
        close_side = "Sell" if pos["side"] == "Buy" else "Buy"
        params = {
            "category": config.CATEGORY,
            "symbol": symbol,
            "side": close_side,
            "orderType": "Market",
            "qty": str(pos["size"]),
            "reduceOnly": True,
            "positionIdx": int(pos.get("positionIdx") or 0),
            "orderLinkId": f"close_{uuid.uuid4().hex[:16]}",
        }
        return await self._request("POST", "/v5/order/create", params, auth=True)

    async def get_closed_pnl(self, symbol: str, limit: int = 3) -> List[Dict[str, Any]]:
        res = await self._request(
            "GET",
            "/v5/position/closed-pnl",
            {"category": config.CATEGORY, "symbol": symbol, "limit": limit},
            auth=True,
        )
        return res.get("list", [])
