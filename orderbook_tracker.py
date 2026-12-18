"""Локальный стакан (Bybit orderbook.50) в памяти + детектор «разъедания» плотностей.

Лёгкость: на каждую дельту — только обновление двух словарей (O(число изменённых уровней)).
Тяжёлый анализ (топ-20, поиск плотностей) — не чаще OB_SCAN_SEC на монету. Хранится максимум ~OB_DEPTH уровней.
"""
import heapq
import time
from collections import deque

import config


def exec_check(book, notional):
    """Проверка спреда и реальной ликвидности перед входом.
    book = {"b": [(price, size), ...] от лучшей, "a": [...]}. Возвращает (ok, причина, спред_%, ликвидность_USD)."""
    bids, asks = book.get("b") or [], book.get("a") or []
    if not bids or not asks:
        return False, "пустой стакан", 0.0, 0.0
    spread = (asks[0][0] - bids[0][0]) / bids[0][0] * 100
    liq = min(sum(p * s for p, s in bids[:5]), sum(p * s for p, s in asks[:5]))
    if spread > config.MAX_SPREAD_PCT:
        return False, f"спред {spread:.3f}% > {config.MAX_SPREAD_PCT:g}%", spread, liq
    need = notional * config.LIQ_MULT
    if liq < need:
        return False, f"ликвидность 5 уровней ${liq:,.0f} < x{config.LIQ_MULT:g} позиции (${need:,.0f})", spread, liq
    return True, "", spread, liq


class Wall:
    __slots__ = ("hist", "seen")

    def __init__(self):
        self.hist = deque()   # (t, размер) за последние WALL_TRACK_SEC
        self.seen = 0.0       # когда последний раз проходила критерии плотности


class OrderBook:
    def __init__(self, symbol):
        self.symbol = symbol
        self.trades = deque()   # (t, price, size, is_buy) за ~6 секунд — для сверки с лентой
        self.events = deque(maxlen=30)
        self.reset()

    def reset(self):
        self.bids, self.asks = {}, {}
        self.walls = {}
        self.ready, self.upd, self.last_scan = False, 0.0, 0.0

    # ---------- поток ----------
    def apply(self, snapshot, b, a, now):
        if snapshot:
            self.bids.clear()
            self.asks.clear()
            self.walls.clear()
        for book, rows in ((self.bids, b), (self.asks, a)):
            for p, s in rows:
                sz = float(s)
                if sz == 0.0:
                    book.pop(float(p), None)
                else:
                    book[float(p)] = sz
        keep = config.OB_DEPTH
        if len(self.bids) > keep + 15:
            self.bids = dict(heapq.nlargest(keep, self.bids.items()))
        if len(self.asks) > keep + 15:
            self.asks = dict(heapq.nsmallest(keep, self.asks.items()))
        self.ready, self.upd = True, now

    def on_trade(self, now, price, size, is_buy):
        tr = self.trades
        tr.append((now, price, size, is_buy))
        lim = now - config.WALL_TRACK_SEC - 1
        while tr and tr[0][0] < lim:
            tr.popleft()

    def fresh(self, now, ttl=3.0):
        return self.ready and bool(self.bids) and bool(self.asks) and now - self.upd <= ttl

    def lists(self, n=25):
        """Стакан в формате REST-клиента: списки (цена, объём) от лучшей цены."""
        return {"b": heapq.nlargest(n, self.bids.items()), "a": heapq.nsmallest(n, self.asks.items())}

    # ---------- детектор плотностей ----------
    def _executed(self, side, price, since):
        """Объём (в монетах) рыночных сделок по цене плотности: покупки съедают ask-плотность, продажи — bid."""
        tol = price * 0.0002
        tot = 0.0
        for t, p, s, buy in self.trades:
            if t < since:
                continue
            if side == "a" and buy and p >= price - tol:
                tot += s
            elif side == "b" and not buy and p <= price + tol:
                tot += s
        return tot

    def scan(self, now):
        if not self.ready or now - self.last_scan < config.OB_SCAN_SEC or not self.bids or not self.asks:
            return
        self.last_scan = now
        mid = (max(self.bids) + min(self.asks)) / 2
        lo, hi = mid * (1 - config.WALL_RANGE_PCT / 100), mid * (1 + config.WALL_RANGE_PCT / 100)
        for side, lvls in (("b", heapq.nlargest(20, self.bids.items())), ("a", heapq.nsmallest(20, self.asks.items()))):
            if len(lvls) < 5:
                continue
            thr = config.WALL_ORDER_X * sum(s for _, s in lvls) / len(lvls)
            for p, s in lvls:
                if s >= thr and lo <= p <= hi:
                    w = self.walls.get((side, p))
                    if w is None:
                        w = self.walls[(side, p)] = Wall()
                    w.hist.append((now, s))
                    w.seen = now
        keep_ratio = 1 - config.WALL_DROP_PCT / 100
        for key, w in list(self.walls.items()):
            side, p = key
            cur = (self.bids if side == "b" else self.asks).get(p, 0.0)
            if w.seen != now:
                w.hist.append((now, cur))
            while w.hist and now - w.hist[0][0] > config.WALL_TRACK_SEC:
                w.hist.popleft()
            peak = max(s for _, s in w.hist) if w.hist else 0.0
            if peak > 0 and cur <= keep_ratio * peak:      # плотность сократилась > 60%
                gone = peak - cur
                done = self._executed(side, p, now - config.WALL_TRACK_SEC)
                kind = "WALL_EROSION" if done >= config.EROSION_TRADE_RATIO * gone else "SPOOFING"
                self.events.append({"t": now, "kind": kind, "side": side, "price": p,
                                    "usd": gone * p, "exec_usd": done * p})
                del self.walls[key]
            elif now - w.seen > config.WALL_TRACK_SEC:   # перестала быть плотностью, но не пропала — забываем
                del self.walls[key]

    def recent_event(self, kind, wall_side, now, ttl=None):
        ttl = config.EROSION_EVENT_TTL if ttl is None else ttl
        for ev in reversed(self.events):
            if now - ev["t"] > ttl:
                break
            if ev["kind"] == kind and ev["side"] == wall_side:
                return ev
        return None
