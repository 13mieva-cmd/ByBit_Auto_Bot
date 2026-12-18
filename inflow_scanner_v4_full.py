"""Главный оркестратор: WS-потоки, детектор аномалий, ордера, позиции, Kill-Switch, Telegram."""
import asyncio
import hashlib
import hmac
import json
import logging
import os
import sys
import time
from collections import deque
from datetime import datetime, timezone
from decimal import Decimal

import websockets

import backtest
import config
from bybit_api import BybitClient, BybitError
from chart_builder import build_chart
from context_analyzer import analyze, fp
from telegram_api import MAIN_KEYBOARD, Telegram

log = logging.getLogger("scanner")

STABLES = {"USDC", "USDE", "FDUSD", "TUSD", "DAI", "USDD", "USDP", "PYUSD", "BUSD", "USD1", "USDG", "RLUSD"}
DEAD = ("Cancelled", "Rejected", "Deactivated", "PartiallyFilledCanceled")


def utc_day():
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def money(x):
    return f"{x:+.2f}"


def usd(x):
    return f"{x/1e6:.1f}M" if abs(x) >= 1e6 else f"{x/1e3:.0f}k" if abs(x) >= 1e3 else f"{x:.0f}"


def funding_quiet(ts):
    s = ts % 86400
    return any(abs(s - h * 3600) <= config.FUNDING_QUIET_SEC for h in (0, 8, 16, 24))


class Flow:
    """Потоки сделок по монете: 5-минутный буфер (по секундам) и 4-секундное окно."""
    __slots__ = ("d300", "d4", "sum300", "buy4", "sell4", "last", "since")

    def __init__(self):
        self.reset()

    def reset(self):
        self.d300, self.d4 = deque(), deque()
        self.sum300 = self.buy4 = self.sell4 = 0.0
        self.last = 0.0
        self.since = time.time()

    def add(self, t, price, notional, is_buy):
        sec = int(t)
        if self.d300 and self.d300[-1][0] == sec:
            self.d300[-1][1] += notional
        else:
            self.d300.append([sec, notional])
        self.sum300 += notional
        self.d4.append((t, price, notional, is_buy))
        if is_buy:
            self.buy4 += notional
        else:
            self.sell4 += notional
        self.last = price

    def trim(self, now):
        d = self.d300
        lim = int(now) - config.BASE_WINDOW_SEC
        while d and d[0][0] < lim:
            self.sum300 -= d.popleft()[1]
        d4 = self.d4
        while d4 and d4[0][0] < now - config.WINDOW_SEC:
            _, _, n, b = d4.popleft()
            if b:
                self.buy4 -= n
            else:
                self.sell4 -= n
        if not d4:
            self.buy4 = self.sell4 = 0.0
        if not d:
            self.sum300 = 0.0


class Pending:
    def __init__(self, res, order_id, qty, auto, sig_price):
        self.res, self.symbol, self.side = res, res["symbol"], res["side"]
        self.order_id, self.qty, self.auto, self.sig_price = order_id, qty, auto, sig_price
        self.status, self.cum_qty, self.avg_price = "New", 0.0, 0.0
        self.cancel_requested, self.cancel_reason = False, ""
        self.created = time.time()
        self.task = None


class Bot:
    def __init__(self):
        self.mode = "DEMO" if config.USE_DEMO else "MAINNET"
        self.api = BybitClient(self.mode)
        self.tg = Telegram(config.TG_TOKEN, config.TG_CHAT_ID)
        self.state = self.load_state()
        self.flows, self.tickers, self.symbols = {}, {}, []
        self.btc_hist = deque()
        self.btc_local = 0.0
        self.block_until, self.inflight = {}, set()
        self.pending, self.signals = {}, {}
        self.private_task = None
        self.private_ok = False
        self.public_up = 0
        self.shards = 0
        self.bt_running = False
        self._bg = set()

    # ---------- состояние ----------
    @property
    def positions(self):
        return self.state["positions"].setdefault(self.mode, {})

    def load_state(self):
        try:
            with open(config.STATE_FILE, "r", encoding="utf-8") as f:
                st = json.load(f)
        except Exception:  # noqa: BLE001
            st = {}
        st.setdefault("auto", config.AUTO_TRADE_DEFAULT)
        st.setdefault("trades", [])
        st.setdefault("acct", {})
        st.setdefault("positions", {})
        return st

    def save_state(self):
        try:
            path = config.STATE_FILE
            os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
            tmp = path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(self.state, f, ensure_ascii=False)
            os.replace(tmp, path)
        except Exception as e:  # noqa: BLE001
            log.warning("Не удалось сохранить состояние: %s", e)

    def acct(self):
        a = self.state["acct"].setdefault(self.mode, {"day": utc_day(), "pnl": 0.0, "stops": 0, "kill": False, "reason": ""})
        if a["day"] != utc_day():  # новый день UTC — дневные счётчики и Kill-Switch сбрасываются
            a.update({"day": utc_day(), "pnl": 0.0, "stops": 0, "kill": False, "reason": ""})
        return a

    def spawn(self, coro):
        t = asyncio.create_task(coro)
        self._bg.add(t)
        t.add_done_callback(self._bg.discard)
        return t

    # ---------- запуск ----------
    async def run(self):
        await self.api.start()
        await self.tg.start()
        try:
            await self.api.load_instruments()
            await self.refresh_tickers()
            self.select_symbols()
            await self.api.ensure_margin_mode()
            await self.tg.set_commands()
            self.private_task = self.spawn(self.private_ws())
            chunks = [self.symbols[i:i + config.WS_SHARD_SIZE] for i in range(0, len(self.symbols), config.WS_SHARD_SIZE)] or [[]]
            self.shards = len(chunks)
            for idx, ch in enumerate(chunks):
                self.spawn(self.public_ws(idx, ch + (["BTCUSDT"] if idx == 0 else [])))
            for coro in (self.ticker_loop(), self.position_loop(), self.reconcile_loop(), self.tg_loop()):
                self.spawn(coro)
            restored = len(self.positions)
            await self.tg.send(
                f"🚀 <b>Бот запущен</b> | режим <b>{self.mode_label()}</b>\n"
                f"Монет в мониторинге: {len(self.symbols)} (оборот ≥ ${usd(config.MIN_TURNOVER)})\n"
                f"Авто-торговля: <b>{'ВКЛ' if self.state['auto'] else 'ВЫКЛ'}</b>"
                + (f"\n♻️ Восстановлено позиций: {restored}" if restored else ""), MAIN_KEYBOARD)
            await asyncio.Event().wait()
        finally:
            await self.api.close()
            await self.tg.close()

    def mode_label(self):
        return "DEMO" if self.mode == "DEMO" else "MAINNET (LIVE)"

    async def refresh_tickers(self):
        res = await self.api.tickers()
        for t in res.get("list", []):
            try:
                self.tickers[t["symbol"]] = {
                    "turn": float(t.get("turnover24h") or 0),
                    "funding": float(t.get("fundingRate") or 0),
                    "pct24": float(t.get("price24hPcnt") or 0) * 100,
                    "last": float(t.get("lastPrice") or 0),
                }
            except (ValueError, KeyError):
                continue

    def select_symbols(self):
        cand = [s for s, i in self.api.instruments.items()
                if s.endswith("USDT") and i["quote"] == "USDT" and i["base"] not in STABLES and s != "BTCUSDT"
                and self.tickers.get(s, {}).get("turn", 0) >= config.MIN_TURNOVER]
        cand.sort(key=lambda s: -self.tickers[s]["turn"])
        self.symbols = cand
        for s in cand:
            self.flows.setdefault(s, Flow())
        log.info("Отобрано монет: %d", len(cand))

    async def ticker_loop(self):
        while True:
            await asyncio.sleep(config.TICKER_REFRESH_SEC)
            try:
                await self.refresh_tickers()
            except Exception as e:  # noqa: BLE001
                log.warning("refresh_tickers: %s", e)

    # ---------- WebSocket ----------
    async def _pinger(self, ws):
        while True:
            await asyncio.sleep(20)
            await ws.send(json.dumps({"op": "ping"}))

    async def public_ws(self, idx, symbols):
        topics = [f"publicTrade.{s}" for s in symbols]
        url = config.ENDPOINTS[self.mode]["public_ws"]
        while True:
            pinger = None
            try:
                async with websockets.connect(url, ping_interval=None, max_size=2 ** 23) as ws:
                    for i in range(0, len(topics), 10):
                        await ws.send(json.dumps({"op": "subscribe", "args": topics[i:i + 10]}))
                    for s in symbols:
                        if s in self.flows:
                            self.flows[s].reset()  # после разрыва буфер недостоверен
                    self.public_up += 1
                    pinger = asyncio.create_task(self._pinger(ws))
                    log.info("Public WS #%d подключён (%d тем)", idx, len(topics))
                    async for raw in ws:
                        self.on_public(raw)
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001
                log.warning("Public WS #%d: %s", idx, e)
            finally:
                if pinger:
                    pinger.cancel()
                self.public_up = max(0, self.public_up - 1)
            await asyncio.sleep(3)

    def on_public(self, raw):
        try:
            msg = json.loads(raw)
            topic = msg.get("topic") or ""
            if not topic.startswith("publicTrade."):
                return
            sym, data = topic[12:], msg["data"]
            if sym == "BTCUSDT":
                for tr in data:
                    sec = int(tr["T"] / 1000)
                    p = float(tr["p"])
                    if self.btc_hist and self.btc_hist[-1][0] == sec:
                        self.btc_hist[-1][1] = p
                    else:
                        self.btc_hist.append([sec, p])
                while self.btc_hist and self.btc_hist[0][0] < sec - 200:
                    self.btc_hist.popleft()
                self.btc_local = time.time()
                return
            fl = self.flows.get(sym)
            if fl is None:
                return
            now = 0.0
            for tr in data:
                t = tr["T"] / 1000
                p = float(tr["p"])
                fl.add(t, p, p * float(tr["v"]), tr["S"] == "Buy")
                now = t
            fl.trim(now)
            self.check_signal(sym, fl)
        except Exception:  # noqa: BLE001
            log.exception("on_public")

    def btc_change(self, window):
        if not self.btc_hist:
            return 0.0
        last_t, last_p = self.btc_hist[-1]
        target = last_t - window
        base = self.btc_hist[0][1]
        for t, p in reversed(self.btc_hist):
            if t <= target:
                base = p
                break
        return (last_p / base - 1) * 100

    def btc_against(self, side):
        ch = self.btc_change(config.BTC_GUARD_WINDOW)
        return (side == "LONG" and ch < -config.BTC_GUARD_PCT) or (side == "SHORT" and ch > config.BTC_GUARD_PCT)

    # ---------- Уровень 1: детектор ----------
    def check_signal(self, sym, fl):
        vol4 = fl.buy4 + fl.sell4
        if vol4 < config.MIN_VOL_USD:
            return
        nowl = time.time()
        if nowl < self.block_until.get(sym, 0) or sym in self.inflight:
            return
        if nowl - fl.since < config.WARMUP_SEC or funding_quiet(nowl):
            return
        avg4 = max((fl.sum300 - vol4) / (config.BASE_WINDOW_SEC / config.WINDOW_SEC - 1), 1.0)
        ratio = vol4 / avg4
        if ratio < config.VOL_SPIKE_X:
            return
        share = fl.buy4 / vol4
        if share >= config.DELTA_MIN:
            side, delta = "LONG", share
        elif 1 - share >= config.DELTA_MIN:
            side, delta = "SHORT", 1 - share
        else:
            return
        prices = [x[1] for x in fl.d4]
        if len(prices) < 3:
            return
        if side == "LONG":
            i = min(range(len(prices)), key=prices.__getitem__)
            start, peak = prices[i], max(prices[i:])
            move = (peak - start) / start * 100
        else:
            i = max(range(len(prices)), key=prices.__getitem__)
            start, peak = prices[i], min(prices[i:])
            move = (start - peak) / start * 100
        if not (config.MOVE_MIN <= move <= config.MOVE_MAX):
            return

        # дальше — кандидат; при отказе блокируем монету на 10 с, чтобы не спамить проверками
        def reject(why):
            self.block_until[sym] = nowl + 10
            log.info("L1 отказ %s %s: %s", sym, side, why)

        if sym in self.positions or sym in self.pending:
            return
        if nowl - self.btc_local > 10 or not self.btc_hist:
            return reject("нет свежих данных BTC")
        ch2 = self.btc_change(config.BTC_GUARD_WINDOW)
        if (side == "LONG" and ch2 < -config.BTC_GUARD_PCT) or (side == "SHORT" and ch2 > config.BTC_GUARD_PCT):
            return reject(f"BTC Guard ({ch2:+.2f}% за 2м)")
        d = 1 if side == "LONG" else -1
        alpha = move - self.btc_change(config.WINDOW_SEC) * d
        if alpha < config.BTC_ALPHA_MIN:
            return reject(f"альфа к BTC {alpha:.2f}% < {config.BTC_ALPHA_MIN}%")
        tk = self.tickers.get(sym, {})
        pct24, funding = tk.get("pct24", 0.0), tk.get("funding", 0.0)
        if side == "SHORT" and pct24 > config.MAX_24H_PUMP_FOR_SHORT:
            return reject(f"SHORT против 24ч-роста {pct24:+.1f}%")
        if side == "LONG" and pct24 < config.MAX_24H_DUMP_FOR_LONG:
            return reject(f"LONG против 24ч-падения {pct24:+.1f}%")
        if (side == "LONG" and funding > config.FUNDING_MAX) or (side == "SHORT" and funding < -config.FUNDING_MAX):
            return reject(f"перегретый фандинг {funding*100:+.3f}%")

        self.block_until[sym] = nowl + config.COOLDOWN_SEC
        self.inflight.add(sym)
        sig = {"symbol": sym, "side": side, "start": start, "peak": peak, "price": fl.last, "ratio": ratio,
               "vol4": vol4, "delta": delta, "move": move, "alpha": alpha, "ch24": pct24, "funding": funding}
        log.info("L1 кандидат %s %s x%.1f Δ%.0f%% +%.2f%% α%.2f", sym, side, ratio, delta * 100, move, alpha)
        self.spawn(self.process_signal(sig))

    # ---------- Уровень 2 + карточка ----------
    async def process_signal(self, sig):
        sym = sig["symbol"]
        try:
            candles, book = await asyncio.gather(
                self.api.klines(sym, "1", config.KLINES_LIMIT), self.api.orderbook(sym, 25))
            sig["cur_price"] = self.flows[sym].last
            res, why = analyze(sig, candles, book, self.tickers.get(sym))
            if not res:
                log.info("L2 отказ %s %s: %s", sym, sig["side"], why)
                return
            res["ts"] = time.time()
            sid = str(int(res["ts"] * 1000) % 10 ** 9)
            res["sid"] = sid
            self.signals[sid] = res
            for k in [k for k, v in self.signals.items() if time.time() - v["ts"] > 900]:
                self.signals.pop(k, None)
            a = self.acct()
            auto = (self.state["auto"] and res["score"] >= config.MIN_AUTO_SCORE and not a["kill"])
            if auto:
                note, markup = "🤖 АВТО-вход (скоринг ≥ порога)", self.close_markup(sym)
            else:
                why_not = ("Kill-Switch" if a["kill"] else "авто выкл" if not self.state["auto"]
                           else f"скоринг ниже {config.MIN_AUTO_SCORE}")
                note = f"👆 Ручной режим ({why_not})"
                markup = {"inline_keyboard": [[{"text": "✅ ВОЙТИ (Лимит на откат)", "callback_data": f"enter:{sid}"}],
                                              [{"text": "🛑 ЗАКРЫТЬ СДЕЛКУ", "callback_data": f"x:{sym}"}]]}
            png = await build_chart(candles, res)
            await self.tg.send_photo(png, self.format_card(res, note), markup)
            if auto:
                ok, msg = await self.place_entry(res, auto=True)
                if not ok:
                    await self.tg.send(f"🤖 АВТО: ⚠️ {sym}: вход не выставлен — {msg}")
        except Exception:  # noqa: BLE001
            log.exception("process_signal %s", sym)
        finally:
            self.inflight.discard(sym)

    @staticmethod
    def close_markup(sym):
        return {"inline_keyboard": [[{"text": "🛑 СНЯТЬ / ЗАКРЫТЬ", "callback_data": f"x:{sym}"}]]}

    def format_card(self, r, note):
        up = r["side"] == "LONG"
        p = r["parts"]
        lvl = "4H High" if up else "4H Low"
        reserve = "пробит ✅" if r["reserve_broken"] else f"{r['reserve_dist']:.2f}% {'✅' if r['reserve_dist'] >= 1.5 else '⚠️'}"
        book = "стакан чист" if r["wall_ratio"] < 4 else "плита в стакане ⚠️"
        return "\n".join([
            f"{'🟢' if up else '🔴'} <b>{r['side']} {r['symbol']}</b> · 🏆 Скоринг: <b>{r['score']}/100</b>",
            f"📈 Тренд EMA {'▲ UP' if up else '▼ DOWN'}: EMA50 {fp(r['ema50'])} · EMA200 {fp(r['ema200'])} | 15м {r['ch15']:+.1f}% | 24ч {r['ch24']:+.1f}%",
            f"⚡ Импульс {r['move']:+.2f}% за 4с | объём x{r['ratio']:.1f} (${usd(r['vol4'])}) | дельта {r['delta']*100:.0f}% | альфа {r['alpha']:+.2f}%",
            f"📏 до {lvl}: {reserve} | откат {r['retrace_pct']:.0f}% | {book} (макс x{r['wall_ratio']:.1f})",
            f"<i>объём {p['vol']}/25 · дельта {p['delta']}/25 · альфа {p['alpha']}/20 · запас {p['reserve']}/15 · стакан {p['clean']}/15</i>",
            f"🔺 Пик импульса: <b>{fp(r['peak'])}</b>",
            f"🎯 Лимитка на откат (-{int(config.PULLBACK_RETRACE_PCT*100)}%): <b>{fp(r['limit'])}</b> (ждём {config.ORDER_TTL}с)",
            f"TP {fp(r['tp_price'])} (+{r['tp_pct']:.2f}%) | SL {fp(r['sl_price'])} (-{r['sl_pct']:.2f}%)",
            note,
        ])

    # ---------- Уровень 3: лимитный вход ----------
    async def place_entry(self, res, auto):
        sym, side = res["symbol"], res["side"]
        a = self.acct()
        if a["kill"]:
            return False, "Kill-Switch активен (/unlock или Сброс)"
        if sym in self.positions or sym in self.pending:
            return False, "по монете уже есть сделка или ордер"
        if len(self.positions) + len(self.pending) >= config.MAX_OPEN_TRADES:
            return False, f"лимит одновременных сделок ({config.MAX_OPEN_TRADES})"
        inst = self.api.instruments.get(sym)
        if not inst:
            return False, "нет данных инструмента"
        qty = self.api.round_qty(sym, Decimal(str(config.MARGIN_USDT * config.LEVERAGE)) / Decimal(str(res["limit"])))
        if qty < inst["min_qty"] or qty * Decimal(str(res["limit"])) < inst["min_notional"]:
            return False, f"объём {qty} меньше минимума биржи"
        try:
            await self.api.setup_symbol(sym, config.LEVERAGE)
            r = await self.api.place_limit(sym, side, qty, res["limit"], res["sl_price"], res["tp_price"],
                                           f"eve{int(time.time()*1000)}")
        except BybitError as e:
            return False, f"Bybit: {e.msg} ({e.code})"
        p = Pending(res, r["orderId"], float(qty), auto, res["price"])
        self.pending[sym] = p
        p.task = self.spawn(self.monitor_pending(p))
        now = self.flows[sym].last if sym in self.flows else res["price_now"]
        await self.tg.send(
            f"{'🤖 АВТО: ' if auto else ''}⏳ <b>{side} {sym}</b>: лимитка на откате @ {fp(res['limit'])} "
            f"(-{int(config.PULLBACK_RETRACE_PCT*100)}% от пика импульса)\n"
            f"Сейчас {fp(now)} | ждём {config.ORDER_TTL}с, затем отмена\n"
            f"SL {fp(res['sl_price'])} (-{res['sl_pct']:.2f}%) | TP {fp(res['tp_price'])} (+{res['tp_pct']:.2f}%)",
            self.close_markup(sym))
        return True, ""

    async def refresh_order(self, p):
        o = await self.api.get_order(p.symbol, p.order_id)
        if o:
            p.status = o.get("orderStatus", p.status)
            p.cum_qty = float(o.get("cumExecQty") or 0)
            p.avg_price = float(o.get("avgPrice") or 0) or p.avg_price

    async def monitor_pending(self, p):
        sym, reason = p.symbol, ""
        try:
            deadline, tick = time.time() + config.ORDER_TTL, 0
            while time.time() < deadline:
                await asyncio.sleep(1)
                tick += 1
                if p.cancel_requested:
                    reason = p.cancel_reason or "отмена вручную"
                    break
                if self.btc_against(p.side):
                    reason = "BTC развернулся против ордера"
                    break
                if p.status == "Filled":
                    break
                if p.status in DEAD:
                    reason = "ордер снят биржей"
                    break
                if tick % 2 == 0:
                    try:
                        await self.refresh_order(p)
                    except Exception as e:  # noqa: BLE001
                        log.warning("refresh_order: %s", e)
                    if p.status == "Filled":
                        break
            else:
                reason = f"таймаут {config.ORDER_TTL}с"
            if p.status != "Filled":
                try:
                    await self.api.cancel_order(sym, p.order_id)
                except BybitError as e:
                    log.info("cancel %s: %s", sym, e)
                await asyncio.sleep(0.4)
                try:
                    await self.refresh_order(p)
                except Exception:  # noqa: BLE001
                    pass
            if p.cum_qty > 0:
                await self.on_entry_filled(p, partial=(p.status != "Filled"))
            else:
                await self.tg.send(f"{'🤖 АВТО: ' if p.auto else ''}❌ <b>{sym}</b>: лимитка снята — {reason or 'не исполнена'}")
        except Exception:  # noqa: BLE001
            log.exception("monitor_pending %s", sym)
        finally:
            self.pending.pop(sym, None)

    async def on_entry_filled(self, p, partial):
        r = p.res
        entry = p.avg_price or r["limit"]
        self.positions[p.symbol] = {
            "symbol": p.symbol, "side": p.side, "entry": entry, "qty": p.cum_qty,
            "sl_pct": r["sl_pct"], "tp_pct": r["tp_pct"], "sl_price": r["sl_price"], "tp_price": r["tp_price"],
            "be_done": False, "be_tries": 0, "opened": time.time(), "auto": p.auto, "manual_close": False,
        }
        self.save_state()
        sgn = 1 if p.side == "LONG" else -1
        better = (p.sig_price - entry) / p.sig_price * 100 * sgn
        await self.tg.send(
            f"{'🤖 АВТО: ' if p.auto else ''}✅ <b>{p.symbol}</b>: вход на откате исполнен"
            f"{' (частично, остаток отменён)' if partial else ''}\n"
            f"Qty {p.cum_qty:g} @ {fp(entry)} — на {better:.2f}% {'выгоднее' if better >= 0 else 'хуже'} цены сигнала\n"
            f"SL {fp(r['sl_price'])} | TP {fp(r['tp_price'])} | безубыток при +{r['sl_pct']*config.BE_TRIGGER_X:.2f}%",
            self.close_markup(p.symbol))

    # ---------- сопровождение позиций ----------
    async def position_loop(self):
        while True:
            await asyncio.sleep(1)
            try:
                for sym, pos in list(self.positions.items()):
                    if pos.get("be_done"):
                        continue
                    fl = self.flows.get(sym)
                    if not fl or not fl.last:
                        continue
                    d = 1 if pos["side"] == "LONG" else -1
                    pnl = (fl.last - pos["entry"]) / pos["entry"] * 100 * d
                    if pnl >= pos["sl_pct"] * config.BE_TRIGGER_X:
                        await self.move_breakeven(sym, pos)
            except Exception:  # noqa: BLE001
                log.exception("position_loop")

    async def move_breakeven(self, sym, pos):
        k = 1 + config.BE_OFFSET_PCT / 100 if pos["side"] == "LONG" else 1 - config.BE_OFFSET_PCT / 100
        new_sl = pos["entry"] * k
        try:
            await self.api.set_stop_loss(sym, new_sl)
        except BybitError as e:
            pos["be_tries"] += 1
            log.warning("BE %s: %s", sym, e)
            if pos["be_tries"] >= 5:
                pos["be_done"] = True
                await self.tg.send(f"⚠️ <b>{sym}</b>: не удалось перенести SL в безубыток ({e.msg}). Проверьте позицию вручную.")
            return
        pos["be_done"], pos["sl_price"] = True, new_sl
        self.save_state()
        await self.tg.send(f"🔒 <b>{sym}</b>: профит ≥ +{pos['sl_pct']*config.BE_TRIGGER_X:.2f}% — SL перенесён на "
                           f"{fp(new_sl)} (+{config.BE_OFFSET_PCT:.2f}% от входа).")

    async def reconcile_loop(self):
        while True:
            await asyncio.sleep(15)
            for sym, pos in list(self.positions.items()):
                if time.time() - pos["opened"] < 5:
                    continue
                try:
                    if not await self.api.positions(sym):
                        await self.handle_close(sym)
                except Exception as e:  # noqa: BLE001
                    log.warning("reconcile %s: %s", sym, e)

    async def handle_close(self, sym):
        pos = self.positions.pop(sym, None)
        if not pos:
            return
        self.save_state()
        await asyncio.sleep(1.5)
        pnl, exit_p = None, None
        for _ in range(4):
            try:
                rows = [r for r in await self.api.closed_pnl(sym, 5)
                        if int(r.get("updatedTime", 0)) / 1000 >= pos["opened"] - 5]
            except Exception as e:  # noqa: BLE001
                log.warning("closed_pnl %s: %s", sym, e)
                rows = []
            if rows:
                pnl = sum(float(r["closedPnl"]) for r in rows)
                exit_p = float(rows[0].get("avgExitPrice") or 0)
                break
            await asyncio.sleep(1.5)
        estimated = pnl is None
        if estimated:
            fl = self.flows.get(sym)
            last = fl.last if fl else pos["entry"]
            d = 1 if pos["side"] == "LONG" else -1
            pnl = (last - pos["entry"]) / pos["entry"] * d * pos["qty"] * pos["entry"]
            exit_p = last
        tol = pos["entry"] * 0.0015
        if pos.get("manual_close"):
            reason = "закрыта вручную"
        elif exit_p and abs(exit_p - pos["tp_price"]) <= tol:
            reason = "Take-Profit"
        elif pos["be_done"] and exit_p and abs(exit_p - pos["sl_price"]) <= tol:
            reason = "Stop-Loss (безубыток)"
        elif pnl < 0 or (exit_p and abs(exit_p - pos["sl_price"]) <= tol):
            reason = "Stop-Loss"
        else:
            reason = "закрыта"
        a = self.acct()
        a["pnl"] += pnl
        if pnl > 0:
            a["stops"] = 0
        elif reason == "Stop-Loss" and pnl < 0:
            a["stops"] += 1
        self.state["trades"].append({"ts": int(time.time()), "symbol": sym, "side": pos["side"], "pnl": pnl,
                                     "reason": reason, "mode": self.mode, "entry": pos["entry"], "exit": exit_p,
                                     "auto": pos.get("auto", False)})
        self.state["trades"] = self.state["trades"][-500:]
        self.save_state()
        await self.tg.send(f"{'💰' if pnl >= 0 else '🔻'} <b>{sym}</b> закрыта: {reason}"
                           f"{' 🤖' if pos.get('auto') else ''}\n"
                           f"PnL сделки: {money(pnl)} USDT{' (оценка)' if estimated else ''} | за день: {money(a['pnl'])} USDT | "
                           f"стопов подряд: {a['stops']}")
        await self.check_kill()

    async def check_kill(self):
        a = self.acct()
        if a["kill"]:
            return
        why = ""
        if a["pnl"] <= -config.DAILY_LOSS_LIMIT:
            why = f"дневной убыток {money(a['pnl'])} USDT ≥ {config.DAILY_LOSS_LIMIT:g}"
        elif a["stops"] >= config.MAX_CONSECUTIVE_STOPS:
            why = f"{a['stops']} стоп-лосса подряд"
        if not why:
            return
        a["kill"], a["reason"] = True, why
        for p in self.pending.values():
            p.cancel_requested, p.cancel_reason = True, "Kill-Switch"
        self.save_state()
        await self.tg.send(f"🚨 <b>KILL-SWITCH</b>: {why}.\nНовые входы заблокированы, ожидающие лимитки снимаются. "
                           f"Открытые позиции остаются под серверными SL/TP. Снять: кнопка «Сброс» или /unlock.")

    # ---------- Private WS ----------
    async def private_ws(self):
        while True:
            pinger = None
            try:
                key, secret = self.api.key, self.api.secret
                if not key:
                    log.warning("Нет API-ключей для %s — приватный поток не запущен", self.mode)
                    await asyncio.sleep(30)
                    continue
                async with websockets.connect(config.ENDPOINTS[self.mode]["private_ws"], ping_interval=None,
                                              max_size=2 ** 22) as ws:
                    exp = int((time.time() + 10) * 1000)
                    sign = hmac.new(secret.encode(), f"GET/realtime{exp}".encode(), hashlib.sha256).hexdigest()
                    await ws.send(json.dumps({"op": "auth", "args": [key, exp, sign]}))
                    await ws.send(json.dumps({"op": "subscribe", "args": ["position", "execution", "order"]}))
                    pinger = asyncio.create_task(self._pinger(ws))
                    async for raw in ws:
                        self.on_private(json.loads(raw))
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001
                log.warning("Private WS: %s", e)
            finally:
                self.private_ok = False
                if pinger:
                    pinger.cancel()
            await asyncio.sleep(5)

    def on_private(self, msg):
        try:
            if msg.get("op") == "auth":
                self.private_ok = bool(msg.get("success"))
                log.info("Private WS auth: %s", self.private_ok)
                return
            topic, data = msg.get("topic"), msg.get("data") or []
            if topic == "position":
                for d in data:
                    if float(d.get("size") or 0) == 0 and d.get("symbol") in self.positions:
                        self.spawn(self.handle_close(d["symbol"]))
            elif topic == "order":
                for d in data:
                    p = self.pending.get(d.get("symbol"))
                    if p and d.get("orderId") == p.order_id:
                        p.status = d.get("orderStatus", p.status)
                        p.cum_qty = float(d.get("cumExecQty") or 0)
                        p.avg_price = float(d.get("avgPrice") or 0) or p.avg_price
        except Exception:  # noqa: BLE001
            log.exception("on_private")

    # ---------- Telegram ----------
    async def tg_loop(self):
        offset = None
        while True:
            ups = await self.tg.updates(offset)
            if ups is None:
                await asyncio.sleep(3)
                continue
            for u in ups:
                offset = u["update_id"] + 1
                self.spawn(self.handle_update(u))

    ROUTES = {
        "/start": "start", "/status": "status", "статус": "status",
        "/stats": "stats", "статистика": "stats", "/trades": "trades", "мои сделки": "trades",
        "/backtest": "backtest", "бэктест": "backtest",
        "/auto_on": "auto_on", "подключить авто-торговлю": "auto_on",
        "/auto_off": "auto_off", "отключить авто-торговлю": "auto_off",
        "/live_on": "live_on", "включить live trading": "live_on",
        "/live_off": "live_off", "выключить live trading": "live_off",
        "/exited": "exited", "я вышел": "exited",
        "/reset": "reset", "сброс": "reset", "/unlock": "unlock",
    }

    async def handle_update(self, u):
        try:
            if "callback_query" in u:
                await self.on_callback(u["callback_query"])
                return
            m = u.get("message")
            if not m or "text" not in m:
                return
            chat = str(m["chat"]["id"])
            if not config.TG_CHAT_ID:
                await self.tg.send(f"Ваш chat_id: <code>{chat}</code>\nУкажите его в TELEGRAM_CHAT_ID и перезапустите бота.", chat_id=chat)
                return
            if chat != config.TG_CHAT_ID:
                return
            text = m["text"].strip()
            key = text.split()[0].split("@")[0].lower() if text.startswith("/") else text.lower()
            name = self.ROUTES.get(key)
            if not name:
                return
            out = await getattr(self, "cmd_" + name)()
            if isinstance(out, tuple):
                await self.tg.send(out[0], out[1])
            elif out:
                await self.tg.send(out, MAIN_KEYBOARD if name == "start" else None)
        except Exception:  # noqa: BLE001
            log.exception("handle_update")

    async def on_callback(self, cb):
        msg = cb.get("message") or {}
        chat = str(msg.get("chat", {}).get("id", ""))
        if chat != config.TG_CHAT_ID:
            return
        data = cb.get("data", "")
        await self.tg.answer_cb(cb["id"])
        if data.startswith("enter:"):
            res = self.signals.get(data[6:])
            if not res:
                await self.tg.send("⚠️ Сигнал не найден или устарел.")
            elif time.time() - res["ts"] > config.SIGNAL_MAX_AGE_SEC:
                await self.tg.send(f"⚠️ {res['symbol']}: сигнал устарел (> {config.SIGNAL_MAX_AGE_SEC}с), вход отменён.")
            else:
                ok, why = await self.place_entry(res, auto=False)
                if ok:
                    await self.tg.edit_markup(chat, msg.get("message_id"), self.close_markup(res["symbol"]))
                else:
                    await self.tg.send(f"⚠️ {res['symbol']}: вход не выставлен — {why}")
        elif data.startswith("x:"):
            await self.tg.send(await self.close_or_cancel(data[2:]))
        elif data == "live_yes":
            await self.tg.send(await self.switch_mode("MAINNET"))
        elif data == "live_no":
            await self.tg.send("Отменено, остаёмся в текущем режиме.")

    async def close_or_cancel(self, sym):
        if sym in self.pending:
            p = self.pending[sym]
            p.cancel_requested, p.cancel_reason = True, "отмена вручную"
            return f"⏳ {sym}: снимаю лимитный ордер…"
        if sym in self.positions:
            try:
                ps = await self.api.positions(sym)
                if not ps:
                    await self.handle_close(sym)
                    return f"{sym}: позиция уже закрыта."
                self.positions[sym]["manual_close"] = True
                await self.api.close_market(sym, ps[0]["side"], ps[0]["size"])
                return f"🛑 {sym}: закрываю по рынку (reduceOnly)…"
            except BybitError as e:
                return f"⚠️ {sym}: не удалось закрыть — {e.msg} ({e.code})"
        return f"По {sym} нет активной сделки или ордера."

    # ---------- команды ----------
    async def cmd_start(self):
        return "👋 Бот запущен. Меню — кнопки внизу. /status — текущее состояние."

    async def cmd_status(self):
        a = self.acct()
        lines = ["📊 <b>Статус</b>",
                 f"Режим: <b>{self.mode_label()}</b>",
                 f"Авто-торговля: <b>{'ВКЛ' if self.state['auto'] else 'ВЫКЛ'}</b> (скоринг ≥ {config.MIN_AUTO_SCORE}, маржа {config.MARGIN_USDT:g} USDT, плечо x{config.LEVERAGE})",
                 f"Kill-Switch: <b>{'🚨 АКТИВЕН — ' + a['reason'] if a['kill'] else 'выкл'}</b>",
                 f"Дневной PnL: <b>{money(a['pnl'])} USDT</b> (лимит -{config.DAILY_LOSS_LIMIT:g}) | стопов подряд: {a['stops']}/{config.MAX_CONSECUTIVE_STOPS}"]
        try:
            eq, av = await self.api.equity()
            lines.append(f"Баланс: equity {eq:.2f} USDT, доступно {av:.2f}")
        except Exception as e:  # noqa: BLE001
            lines.append(f"Баланс: недоступен ({str(e)[:60]})")
        lines.append(self.positions_text())
        lines.append(f"Ожидающих лимиток: {len(self.pending)}")
        lines.append(f"Мониторинг: {len(self.symbols)} монет | public WS {self.public_up}/{self.shards} | private WS {'✅' if self.private_ok else '❌'}")
        if funding_quiet(time.time()):
            lines.append("⏸ Сейчас окно тишины на клиринг фандинга")
        return "\n".join(lines)

    def positions_text(self):
        if not self.positions:
            return "Открытых позиций: 0"
        out = [f"Открытые позиции: {len(self.positions)}"]
        for sym, pos in self.positions.items():
            fl = self.flows.get(sym)
            last = fl.last if fl and fl.last else pos["entry"]
            d = 1 if pos["side"] == "LONG" else -1
            pct = (last - pos["entry"]) / pos["entry"] * 100 * d
            out.append(f"• {pos['side']} {sym} {pos['qty']:g} @ {fp(pos['entry'])} | {pct:+.2f}% (≈ {money(pct/100*pos['qty']*pos['entry'])} USDT)"
                       f"{' 🔒BE' if pos['be_done'] else ''}")
        return "\n".join(out)

    async def cmd_stats(self):
        tr = [t for t in self.state["trades"] if t.get("mode") == self.mode]
        if not tr:
            return f"📈 Пока нет закрытых сделок в режиме {self.mode_label()}."
        wins = [t["pnl"] for t in tr if t["pnl"] > 0]
        losses = [t["pnl"] for t in tr if t["pnl"] <= 0]
        total = sum(t["pnl"] for t in tr)
        pf = sum(wins) / abs(sum(losses)) if losses and sum(losses) != 0 else float("inf")
        week = sum(t["pnl"] for t in tr if time.time() - t["ts"] < 7 * 86400)
        by = {}
        for t in tr:
            by[t["reason"]] = by.get(t["reason"], 0) + 1
        best, worst = max(tr, key=lambda t: t["pnl"]), min(tr, key=lambda t: t["pnl"])
        return "\n".join([
            f"📈 <b>Статистика</b> ({self.mode_label()}, последние {len(tr)} сделок)",
            f"Винрейт: <b>{len(wins)/len(tr)*100:.0f}%</b> ({len(wins)} плюс / {len(losses)} минус/ноль)",
            f"Суммарный PnL: <b>{money(total)} USDT</b> | за 7 дней: {money(week)} | сегодня: {money(self.acct()['pnl'])}",
            f"Средняя сделка: {money(total/len(tr))} | Profit factor: {'∞' if pf == float('inf') else f'{pf:.2f}'}",
            f"Лучшая: {best['symbol']} {money(best['pnl'])} | худшая: {worst['symbol']} {money(worst['pnl'])}",
            "Причины закрытия: " + ", ".join(f"{k} — {v}" for k, v in by.items()),
        ])

    async def cmd_trades(self):
        lines = ["🧾 <b>Мои сделки</b>", self.positions_text()]
        for sym, p in self.pending.items():
            left = max(0, int(config.ORDER_TTL - (time.time() - p.created)))
            lines.append(f"⏳ {p.side} {sym}: лимитка @ {fp(p.res['limit'])} (ещё ~{left}с)")
        tr = [t for t in self.state["trades"] if t.get("mode") == self.mode][-10:][::-1]
        if tr:
            lines.append("\nПоследние закрытые:")
            for t in tr:
                dt = datetime.fromtimestamp(t["ts"], timezone.utc).strftime("%d.%m %H:%M")
                lines.append(f"{'✅' if t['pnl'] > 0 else '❌'} {t['symbol']} {t['side']} {money(t['pnl'])} USDT — {t['reason']} ({dt} UTC)")
        rows = [[{"text": f"🛑 {s}", "callback_data": f"x:{s}"}] for s in list(self.positions) + list(self.pending)]
        return "\n".join(lines), ({"inline_keyboard": rows} if rows else None)

    async def cmd_backtest(self):
        if self.bt_running:
            return "⏳ Бэктест уже выполняется."
        self.bt_running = True
        self.spawn(self._backtest_task())
        return (f"⏳ Бэктест запущен: топ-{config.BACKTEST_SYMBOLS} монет, ~{config.BACKTEST_PAGES*1000/60:.0f} ч минутных свечей. "
                f"Результат придёт через 1–2 минуты.")

    async def _backtest_task(self):
        try:
            r = await backtest.run_backtest(self.api, self.symbols)
            pf = "∞" if r["pf"] == float("inf") else f"{r['pf']:.2f}"
            k = r["kinds"]
            await self.tg.send("\n".join([
                "🧪 <b>Бэктест (приближённый)</b>",
                f"Монет: {r['symbols']} | период ≈ {r['hours']:.0f} ч | сделок: <b>{r['trades']}</b>",
                f"Винрейт: <b>{r['winrate']:.0f}%</b> | PnL: <b>{money(r['total'])} USDT</b> | в среднем {money(r['avg'])} | PF {pf}",
                f"TP: {k['tp']} · SL: {k['sl']} · безубыток: {k['be']} · по времени: {k['time']}",
                "<i>Минутные свечи вместо тиков, без стакана/фандинга/24ч-фильтра, комиссии учтены (0.02% + 0.055%). "
                "Выборка короткая — это ориентир, а не прогноз.</i>"]))
        except Exception as e:  # noqa: BLE001
            log.exception("backtest")
            await self.tg.send(f"⚠️ Бэктест не удался: {str(e)[:150]}")
        finally:
            self.bt_running = False

    async def cmd_auto_on(self):
        if not self.api.key:
            return f"❌ Нет API-ключей для режима {self.mode_label()} — авто-торговля не включена."
        self.state["auto"] = True
        self.save_state()
        warn = "\n⚠️ <b>РЕАЛЬНЫЕ ДЕНЬГИ</b>" if self.mode == "MAINNET" else ""
        return (f"🤖 Авто-торговля <b>ВКЛ</b> ({self.mode_label()}): скоринг ≥ {config.MIN_AUTO_SCORE}, "
                f"маржа {config.MARGIN_USDT:g} USDT, плечо x{config.LEVERAGE}.{warn}")

    async def cmd_auto_off(self):
        self.state["auto"] = False
        self.save_state()
        return "🤖 Авто-торговля <b>ВЫКЛ</b>. Сигналы приходят карточками с кнопкой «ВОЙТИ»."

    async def cmd_live_on(self):
        if self.mode == "MAINNET":
            return "Уже включён LIVE (MAINNET)."
        if not config.creds_for("MAINNET")[0]:
            return "❌ Не заданы live-ключи: добавьте BYBIT_LIVE_API_KEY и BYBIT_LIVE_API_SECRET в переменные Railway."
        if self.positions or self.pending:
            return "❌ Сначала закройте позиции и снимите ордера."
        return ("⚠️ <b>Включить LIVE trading?</b>\nБот начнёт работать с реальным счётом Bybit (MAINNET). "
                "Авто-торговля при переключении выключается — включите её отдельно.",
                {"inline_keyboard": [[{"text": "✅ Да, включить LIVE", "callback_data": "live_yes"}],
                                     [{"text": "Отмена", "callback_data": "live_no"}]]})

    async def cmd_live_off(self):
        if self.mode == "DEMO":
            return "Уже режим DEMO."
        if self.positions or self.pending:
            return "❌ Сначала закройте позиции и снимите ордера."
        return await self.switch_mode("DEMO")

    async def switch_mode(self, mode):
        if mode == self.mode:
            return "Режим не изменился."
        if self.positions or self.pending:
            return "❌ Есть открытые позиции или ордера — переключение отменено."
        self.mode = mode
        self.api.set_mode(mode)
        self.state["auto"] = False
        self.save_state()
        await self.api.ensure_margin_mode()
        if self.private_task:
            self.private_task.cancel()
        self.private_ok = False
        self.private_task = self.spawn(self.private_ws())
        return (f"🔁 Режим: <b>{self.mode_label()}</b>. Авто-торговля выключена — включите кнопкой «Подключить авто-торговлю».\n"
                f"Режим сбросится к USE_DEMO из переменных окружения после перезапуска.")

    async def cmd_exited(self):
        """«Я вышел» — позиция закрыта вручную на бирже: синхронизируем бота с реальностью (ничего не торгуя)."""
        lines = []
        for sym, p in list(self.pending.items()):
            p.cancel_requested, p.cancel_reason = True, "пользователь вышел вручную"
            lines.append(f"⏳ {sym}: снимаю ожидающую лимитку")
        for sym in list(self.positions):
            try:
                if await self.api.positions(sym):
                    lines.append(f"⚠️ {sym}: на бирже позиция ещё открыта — закройте её кнопкой «🛑 СНЯТЬ / ЗАКРЫТЬ» из «Мои сделки»")
                else:
                    self.positions[sym]["manual_close"] = True
                    await self.handle_close(sym)
                    lines.append(f"✅ {sym}: учтена как закрытая вручную")
            except Exception as e:  # noqa: BLE001
                lines.append(f"⚠️ {sym}: не удалось проверить ({str(e)[:60]})")
        return "\n".join(lines) if lines else "Нет отслеживаемых сделок — синхронизировать нечего."

    async def cmd_reset(self):
        a = self.acct()
        a.update({"pnl": 0.0, "stops": 0, "kill": False, "reason": ""})
        self.save_state()
        return "♻️ Сброс выполнен: дневной PnL = 0.00, стопов подряд = 0, Kill-Switch снят."

    async def cmd_unlock(self):
        a = self.acct()
        a.update({"kill": False, "reason": "", "stops": 0})
        self.save_state()
        return "🔓 Kill-Switch снят (счётчик стопов обнулён, дневной PnL сохранён)."


async def main():
    logging.basicConfig(level=logging.INFO, stream=sys.stdout,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    if not config.TG_TOKEN:
        log.error("Не задан TELEGRAM_BOT_TOKEN")
        sys.exit(1)
    await Bot().run()


if __name__ == "__main__":
    asyncio.run(main())
