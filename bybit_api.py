"""Асинхронный клиент Bybit V5 (REST). Подпись HMAC-SHA256, округление по tickSize / qtyStep."""
import asyncio
import hashlib
import hmac
import json
import logging
import time
from decimal import Decimal, ROUND_DOWN, ROUND_HALF_UP
from urllib.parse import urlencode

import aiohttp
from yarl import URL

import config

log = logging.getLogger("bybit")


class BybitError(Exception):
    def __init__(self, code, msg, path=""):
        super().__init__(f"{path}: [{code}] {msg}")
        self.code = code
        self.msg = msg


def _fmt(d: Decimal) -> str:
    return format(d.normalize(), "f")


class BybitClient:
    RECV = "5000"

    def __init__(self, mode: str):
        self.session = None
        self.sem = asyncio.Semaphore(8)
        self.instruments = {}
        self.set_mode(mode)

    def set_mode(self, mode: str):
        self.mode = mode
        self.base = config.ENDPOINTS[mode]["rest"]
        self.key, self.secret = config.creds_for(mode)

    async def start(self):
        self.session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15))

    async def close(self):
        if self.session:
            await self.session.close()

    # ---------- низкий уровень ----------
    def _sign(self, ts: str, payload: str) -> str:
        raw = f"{ts}{self.key}{self.RECV}{payload}"
        return hmac.new(self.secret.encode(), raw.encode(), hashlib.sha256).hexdigest()

    async def request(self, method, path, params=None, auth=False):
        params = {k: v for k, v in (params or {}).items() if v is not None}
        for attempt in range(2):
            headers = {}
            url = self.base + path
            data = None
            if method == "GET":
                qs = urlencode(params)
                if qs:
                    url += "?" + qs
                payload = qs
            else:
                payload = json.dumps(params, separators=(",", ":"))
                data = payload
                headers["Content-Type"] = "application/json"
            if auth:
                if not self.key or not self.secret:
                    raise BybitError(-1, "API-ключи не заданы для режима " + self.mode, path)
                ts = str(int(time.time() * 1000))
                headers.update({
                    "X-BAPI-API-KEY": self.key,
                    "X-BAPI-TIMESTAMP": ts,
                    "X-BAPI-RECV-WINDOW": self.RECV,
                    "X-BAPI-SIGN": self._sign(ts, payload),
                })
            async with self.sem:
                async with self.session.request(method, URL(url, encoded=True), data=data, headers=headers) as r:
                    txt = await r.text()
                    status = r.status
            try:
                js = json.loads(txt)
            except ValueError:
                raise BybitError(-2, f"HTTP {status}: {txt[:200]}", path)
            code = js.get("retCode")
            if code == 10006 and attempt == 0:  # rate limit
                await asyncio.sleep(1.0)
                continue
            if code != 0:
                raise BybitError(code, js.get("retMsg"), path)
            return js.get("result", {})

    # ---------- рынок ----------
    async def load_instruments(self):
        cursor = None
        count = 0
        while True:
            res = await self.request("GET", "/v5/market/instruments-info",
                                     {"category": "linear", "limit": 1000, "cursor": cursor})
            for it in res.get("list", []):
                if it.get("status") != "Trading" or it.get("contractType") != "LinearPerpetual":
                    continue
                lf, pf = it["lotSizeFilter"], it["priceFilter"]
                self.instruments[it["symbol"]] = {
                    "tick": Decimal(pf["tickSize"]),
                    "step": Decimal(lf["qtyStep"]),
                    "min_qty": Decimal(lf["minOrderQty"]),
                    "min_notional": Decimal(lf.get("minNotionalValue") or "5"),
                    "quote": it.get("quoteCoin"),
                    "base": it.get("baseCoin"),
                }
                count += 1
            cursor = res.get("nextPageCursor")
            if not cursor:
                break
        log.info("Инструментов загружено: %d", count)

    async def tickers(self):
        return await self.request("GET", "/v5/market/tickers", {"category": "linear"})

    async def klines(self, symbol, interval="1", limit=240, end=None):
        res = await self.request("GET", "/v5/market/kline", {
            "category": "linear", "symbol": symbol, "interval": interval, "limit": limit, "end": end})
        rows = res.get("list", [])[::-1]  # Bybit отдаёт от новых к старым
        return [{"t": int(r[0]), "o": float(r[1]), "h": float(r[2]), "l": float(r[3]),
                 "c": float(r[4]), "v": float(r[5]), "turn": float(r[6])} for r in rows]

    async def orderbook(self, symbol, limit=25):
        res = await self.request("GET", "/v5/market/orderbook",
                                 {"category": "linear", "symbol": symbol, "limit": limit})
        return {"b": [(float(p), float(s)) for p, s in res.get("b", [])],
                "a": [(float(p), float(s)) for p, s in res.get("a", [])]}

    # ---------- округление ----------
    def round_price(self, symbol, price, rounding=ROUND_HALF_UP) -> str:
        tick = self.instruments[symbol]["tick"]
        d = (Decimal(str(price)) / tick).to_integral_value(rounding=rounding) * tick
        return _fmt(d)

    def round_qty(self, symbol, qty) -> Decimal:
        step = self.instruments[symbol]["step"]
        return (Decimal(str(qty)) / step).to_integral_value(rounding=ROUND_DOWN) * step

    @staticmethod
    def qty_str(q: Decimal) -> str:
        return _fmt(q)

    # ---------- приватные ----------
    @staticmethod
    def _f(x):
        try:
            return float(x)
        except (TypeError, ValueError):   # Bybit отдаёт "" вместо числа, если поле неприменимо
            return 0.0

    async def balance(self):
        """Баланс USDT и счёта целиком. В режиме изолированной маржи Bybit отдаёт пустой totalAvailableBalance,
        поэтому «доступно» считаем по монете USDT: кошелёк − маржа позиций − маржа ордеров."""
        res = await self.request("GET", "/v5/account/wallet-balance", {"accountType": "UNIFIED"}, True)
        lst = res.get("list") or []
        if not lst:
            raise BybitError(-3, "пустой ответ wallet-balance", "/v5/account/wallet-balance")
        acc, f = lst[0], self._f
        usdt = next((c for c in acc.get("coin", []) if c.get("coin") == "USDT"), {})
        wallet = f(usdt.get("walletBalance"))
        upnl = f(usdt.get("unrealisedPnl"))
        im = f(usdt.get("totalPositionIM")) + f(usdt.get("totalOrderIM"))
        avail = f(acc.get("totalAvailableBalance"))
        calc = False
        if avail <= 0:
            avail = f(usdt.get("availableToWithdraw"))
        if avail <= 0:
            avail, calc = max(0.0, wallet - im), True
        return {"equity_all": f(acc.get("totalEquity")), "wallet": wallet, "upnl": upnl, "avail": avail,
                "margin_used": im, "calc": calc}

    async def equity(self):
        b = await self.balance()
        return b["equity_all"], b["avail"]

    async def ensure_margin_mode(self):
        """Для Unified-аккаунта изолированная маржа включается на уровне аккаунта."""
        if not self.key:
            return
        try:
            await self.request("POST", "/v5/account/set-margin-mode", {"setMarginMode": "ISOLATED_MARGIN"}, True)
        except BybitError as e:
            log.warning("set-margin-mode: %s", e)

    async def setup_symbol(self, symbol, leverage):
        try:
            await self.request("POST", "/v5/position/switch-isolated", {
                "category": "linear", "symbol": symbol, "tradeMode": 1,
                "buyLeverage": str(leverage), "sellLeverage": str(leverage)}, True)
        except BybitError as e:
            log.debug("switch-isolated %s: %s", symbol, e)  # у UTA метод может быть недоступен — не критично
        try:
            await self.request("POST", "/v5/position/set-leverage", {
                "category": "linear", "symbol": symbol,
                "buyLeverage": str(leverage), "sellLeverage": str(leverage)}, True)
        except BybitError as e:
            if e.code != 110043:  # leverage not modified
                raise

    async def place_limit(self, symbol, side, qty: Decimal, price, sl, tp, link_id):
        p = {
            "category": "linear", "symbol": symbol,
            "side": "Buy" if side == "LONG" else "Sell",
            "orderType": "Limit", "qty": self.qty_str(qty),
            "price": self.round_price(symbol, price),
            "timeInForce": "GTC", "positionIdx": 0,
            "stopLoss": self.round_price(symbol, sl), "takeProfit": self.round_price(symbol, tp),
            "tpslMode": "Full", "slTriggerBy": "LastPrice", "tpTriggerBy": "LastPrice",
            "orderLinkId": link_id,
        }
        return await self.request("POST", "/v5/order/create", p, True)

    async def place_market(self, symbol, side, qty: Decimal, sl, tp, link_id):
        """Рыночный вход со встроенными SL/TP (кнопка «Войти», когда цена уже в зоне отката)."""
        p = {
            "category": "linear", "symbol": symbol,
            "side": "Buy" if side == "LONG" else "Sell",
            "orderType": "Market", "qty": self.qty_str(qty),
            "timeInForce": "IOC", "positionIdx": 0,
            "stopLoss": self.round_price(symbol, sl), "takeProfit": self.round_price(symbol, tp),
            "tpslMode": "Full", "slTriggerBy": "LastPrice", "tpTriggerBy": "LastPrice",
            "orderLinkId": link_id,
        }
        return await self.request("POST", "/v5/order/create", p, True)

    async def cancel_order(self, symbol, order_id):
        return await self.request("POST", "/v5/order/cancel",
                                  {"category": "linear", "symbol": symbol, "orderId": order_id}, True)

    async def get_order(self, symbol, order_id):
        for path in ("/v5/order/realtime", "/v5/order/history"):
            res = await self.request("GET", path,
                                     {"category": "linear", "symbol": symbol, "orderId": order_id}, True)
            if res.get("list"):
                return res["list"][0]
        return None

    async def positions(self, symbol=None):
        res = await self.request("GET", "/v5/position/list", {
            "category": "linear", "symbol": symbol,
            "settleCoin": None if symbol else "USDT", "limit": 200}, True)
        return [p for p in res.get("list", []) if float(p.get("size") or 0) > 0]

    async def set_stop_loss(self, symbol, sl_price):
        try:
            return await self.request("POST", "/v5/position/trading-stop", {
                "category": "linear", "symbol": symbol, "positionIdx": 0, "tpslMode": "Full",
                "stopLoss": self.round_price(symbol, sl_price), "slTriggerBy": "LastPrice"}, True)
        except BybitError as e:
            if e.code == 34040:  # not modified
                return {}
            raise

    async def close_market(self, symbol, pos_side, size):
        """Рыночное закрытие reduceOnly. pos_side — 'Buy'/'Sell' (сторона позиции)."""
        return await self.request("POST", "/v5/order/create", {
            "category": "linear", "symbol": symbol,
            "side": "Sell" if pos_side == "Buy" else "Buy",
            "orderType": "Market", "qty": str(size), "reduceOnly": True, "positionIdx": 0,
            "timeInForce": "IOC"}, True)

    async def closed_pnl(self, symbol, limit=5):
        res = await self.request("GET", "/v5/position/closed-pnl",
                                 {"category": "linear", "symbol": symbol, "limit": limit}, True)
        return res.get("list", [])
