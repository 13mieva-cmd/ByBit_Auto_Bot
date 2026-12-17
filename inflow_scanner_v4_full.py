"""inflow_scanner_v4_full — главный оркестратор.

WebSocket-потоки Bybit, детектор импульсов, карточки в Telegram,
кнопки ВОЙТИ / ЗАКРЫТЬ, авто-безубыток и Kill-Switch.
"""
import asyncio
import hashlib
import hmac
import html
import json
import logging
import time
import uuid
from collections import deque
from datetime import datetime, timezone
from typing import Any, Deque, Dict, List, Optional

import aiohttp
import websockets

import config
import context_analyzer as ctx
from ai_reviewer import AIReviewer, build_summary
from bybit_api import BybitClient, BybitError
from chart_builder import build_chart

log = logging.getLogger("bot")


# ═════════════════════════ Буфер сделок по символу ═════════════════════════
class SymbolBuf:
    __slots__ = ("dq", "total", "first_seen", "last_price")

    def __init__(self) -> None:
        self.dq: Deque = deque()  # (t, price, notional, is_buy)
        self.total = 0.0
        self.first_seen = time.time()
        self.last_price = 0.0

    def reset(self) -> None:
        self.dq.clear()
        self.total = 0.0
        self.first_seen = time.time()

    def add(self, t: float, price: float, notional: float, is_buy: bool) -> None:
        self.dq.append((t, price, notional, is_buy))
        self.total += notional
        self.last_price = price

    def trim(self, now: float) -> None:
        cutoff = now - config.BASE_WINDOW_SEC
        dq = self.dq
        while dq and dq[0][0] < cutoff:
            self.total -= dq.popleft()[2]
        if not dq:
            self.total = 0.0
        elif self.total < 0:
            self.total = 0.0

    def window(self, now: float, sec: float) -> List[tuple]:
        cutoff = now - sec
        out = []
        for tr in reversed(self.dq):
            if tr[0] < cutoff:
                break
            out.append(tr)
        out.reverse()
        return out


# ═════════════════════════ Telegram ═════════════════════════
class Telegram:
    def __init__(self) -> None:
        self.base = f"https://api.telegram.org/bot{config.TELEGRAM_BOT_TOKEN}"
        self.chat = config.TELEGRAM_CHAT_ID
        self.session: Optional[aiohttp.ClientSession] = None
        self.offset = 0

    async def start(self) -> None:
        self.session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=45))

    async def close(self) -> None:
        if self.session and not self.session.closed:
            await self.session.close()

    async def call(self, method: str, **params: Any) -> Dict[str, Any]:
        assert self.session is not None
        async with self.session.post(f"{self.base}/{method}", json=params) as resp:
            data = await resp.json(content_type=None)
        if not data.get("ok"):
            raise RuntimeError(f"Telegram {method}: {data.get('description')}")
        return data

    async def send_message(self, text: str, reply_markup: Optional[dict] = None) -> Optional[dict]:
        params: Dict[str, Any] = {
            "chat_id": self.chat, "text": text[:4000], "parse_mode": "HTML",
            "disable_web_page_preview": True,
        }
        if reply_markup:
            params["reply_markup"] = reply_markup
        try:
            return (await self.call("sendMessage", **params)).get("result")
        except Exception as e:
            log.error("Telegram sendMessage: %s", e)
            return None

    async def send_photo(self, img: bytes, caption: str, reply_markup: Optional[dict] = None) -> Optional[dict]:
        assert self.session is not None
        form = aiohttp.FormData()
        form.add_field("chat_id", str(self.chat))
        form.add_field("photo", img, filename="chart.png", content_type="image/png")
        form.add_field("caption", caption[:1024])
        form.add_field("parse_mode", "HTML")
        if reply_markup:
            form.add_field("reply_markup", json.dumps(reply_markup))
        try:
            async with self.session.post(f"{self.base}/sendPhoto", data=form) as resp:
                data = await resp.json(content_type=None)
            if not data.get("ok"):
                raise RuntimeError(data.get("description"))
            return data.get("result")
        except Exception as e:
            log.error("Telegram sendPhoto: %s", e)
            return None

    async def answer_callback(self, cb_id: str, text: str = "", alert: bool = False) -> None:
        try:
            await self.call("answerCallbackQuery", callback_query_id=cb_id, text=text[:190], show_alert=alert)
        except Exception as e:
            log.debug("answerCallbackQuery: %s", e)

    async def edit_markup(self, chat_id: Any, message_id: int, reply_markup: dict) -> None:
        try:
            await self.call("editMessageReplyMarkup", chat_id=chat_id, message_id=message_id, reply_markup=reply_markup)
        except Exception as e:
            log.debug("editMessageReplyMarkup: %s", e)

    async def get_updates(self) -> List[dict]:
        data = await self.call(
            "getUpdates", offset=self.offset, timeout=25, allowed_updates=["message", "callback_query"]
        )
        updates = data.get("result", [])
        if updates:
            self.offset = updates[-1]["update_id"] + 1
        return updates


# ═════════════════════════ Бот ═════════════════════════
class Bot:
    def __init__(self) -> None:
        self.api = BybitClient()
        self.tg = Telegram()
        self.ai = AIReviewer()
        self.running = True

        self.symbols: List[str] = []
        self.bufs: Dict[str, SymbolBuf] = {}
        self.funding: Dict[str, float] = {}
        self.turnover: Dict[str, float] = {}
        self.cooldowns: Dict[str, float] = {}
        self.processing: set = set()

        self.btc_samples: Deque = deque()  # (t, price), не чаще 1/с
        self.btc_last = 0.0

        self.signals: Dict[str, Dict[str, Any]] = {}
        self.positions: Dict[str, Dict[str, Any]] = {}
        self.close_info: Dict[str, Dict[str, Any]] = {}

        self.entry_lock = asyncio.Lock()
        self.chart_lock = asyncio.Lock()
        self.state = self._load_state()

    # ───────────── состояние / Kill-Switch ─────────────
    @staticmethod
    def _today() -> str:
        return datetime.now(timezone.utc).strftime("%Y-%m-%d")

    def _load_state(self) -> Dict[str, Any]:
        default = {"date": self._today(), "pnl": 0.0, "consec": 0, "killed": False, "reason": ""}
        try:
            with open(config.STATE_FILE, "r", encoding="utf-8") as f:
                st = json.load(f)
            if st.get("date") == self._today():
                default.update(st)
        except (OSError, json.JSONDecodeError):
            pass
        return default

    def _save_state(self) -> None:
        try:
            with open(config.STATE_FILE, "w", encoding="utf-8") as f:
                json.dump(self.state, f)
        except OSError as e:
            log.warning("Не удалось сохранить state: %s", e)

    def _roll_day(self) -> None:
        if self.state.get("date") != self._today():
            log.info("Новый день (UTC): сброс дневного PnL и Kill-Switch")
            self.state = {"date": self._today(), "pnl": 0.0, "consec": 0, "killed": False, "reason": ""}
            self._save_state()

    def kill_active(self) -> bool:
        self._roll_day()
        return bool(self.state["killed"])

    # ───────────── запуск ─────────────
    async def start(self) -> None:
        await self.api.start()
        await self.tg.start()

        log.info("Загрузка instruments-info...")
        await self.api.load_instruments()
        tickers = await self.api.get_tickers()
        self._apply_tickers(tickers)

        selected = []
        for tk in tickers:
            sym = tk["symbol"]
            inst = self.api.instruments.get(sym)
            if not inst or inst["base"].upper() in config.STABLE_BASES:
                continue
            if self.turnover.get(sym, 0.0) >= config.MIN_TURNOVER_24H:
                selected.append(sym)
        if config.BTC_SYMBOL not in selected:
            selected.append(config.BTC_SYMBOL)
        self.symbols = sorted(set(selected))
        for s in self.symbols:
            self.bufs[s] = SymbolBuf()
        log.info("Отобрано пар: %d (turnover24h >= $%s)", len(self.symbols), f"{config.MIN_TURNOVER_24H:,.0f}")

        if self.api.has_keys:
            try:
                for p in await self.api.get_positions():
                    self._register_position(p["symbol"], p["side"], float(p["avgPrice"]), float(p["size"]))
                if self.positions:
                    log.info("Найдены открытые позиции: %s", list(self.positions))
            except BybitError as e:
                log.warning("Не удалось получить позиции: %s", e)
        else:
            log.warning("BYBIT_API_KEY/SECRET не заданы — торговля кнопками недоступна")

        mode = "DEMO" if config.USE_DEMO else "MAINNET ⚠️"
        ai_txt = f"AI: {'on (' + config.GEMINI_MODELS[0] + ')' if self.ai.enabled else 'off'}"
        await self.tg.send_message(
            f"🚀 <b>inflow_scanner_v4_full</b> запущен\n"
            f"Режим: <b>{mode}</b> | пар: {len(self.symbols)} | {ai_txt}\n"
            f"Плечо {config.LEVERAGE}x, маржа {config.MARGIN_USDT:g} USDT, TP +{config.TP_PCT}% / SL -{config.SL_PCT}%\n"
            f"Kill-Switch: {'🛑 АКТИВЕН — ' + self.state['reason'] if self.state['killed'] else 'ок'}\n"
            f"Команды: /status, /unlock"
        )

    async def run(self) -> None:
        await self.start()
        tasks = [
            asyncio.create_task(self.public_ws_loop(), name="public_ws"),
            asyncio.create_task(self.housekeeping_loop(), name="housekeeping"),
            asyncio.create_task(self.telegram_loop(), name="telegram"),
        ]
        if self.api.has_keys:
            tasks.append(asyncio.create_task(self.private_ws_loop(), name="private_ws"))
        try:
            await asyncio.gather(*tasks)
        finally:
            self.running = False
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            await self.api.close()
            await self.tg.close()

    # ───────────── тикеры / фоновые задачи ─────────────
    def _apply_tickers(self, tickers: List[dict]) -> None:
        for tk in tickers:
            sym = tk.get("symbol")
            try:
                self.turnover[sym] = float(tk.get("turnover24h") or 0)
                fr = tk.get("fundingRate")
                self.funding[sym] = float(fr) if fr not in (None, "") else 0.0
            except (TypeError, ValueError):
                continue

    async def housekeeping_loop(self) -> None:
        last_tickers = time.time()
        while self.running:
            await asyncio.sleep(10)
            now = time.time()
            try:
                if now - last_tickers >= config.REFRESH_TICKERS_SEC:
                    self._apply_tickers(await self.api.get_tickers())
                    last_tickers = now
                self._roll_day()
                for sid in [k for k, v in self.signals.items() if now - v["ts"] > 900]:
                    self.signals.pop(sid, None)
                for buf in self.bufs.values():
                    buf.trim(now)
            except Exception as e:
                log.warning("housekeeping: %s", e)

    # ───────────── публичный WebSocket ─────────────
    async def public_ws_loop(self) -> None:
        topics = [f"publicTrade.{s}" for s in self.symbols]
        backoff = 1
        while self.running:
            try:
                async with websockets.connect(
                    config.WS_PUBLIC_URL, ping_interval=None, max_size=2 ** 23, open_timeout=15
                ) as ws:
                    log.info("Public WS подключён (%d топиков)", len(topics))
                    for b in self.bufs.values():
                        b.reset()  # после разрыва данные неполные — греем заново
                    for i in range(0, len(topics), 100):
                        await ws.send(json.dumps({"op": "subscribe", "args": topics[i:i + 100]}))
                    pinger = asyncio.create_task(self._pinger(ws))
                    backoff = 1
                    try:
                        async for raw in ws:
                            try:
                                self.on_public(raw)
                            except Exception:
                                log.exception("on_public")
                    finally:
                        pinger.cancel()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning("Public WS: %s (реконнект через %dс)", e, backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 30)

    @staticmethod
    async def _pinger(ws) -> None:
        try:
            while True:
                await asyncio.sleep(20)
                await ws.send(json.dumps({"op": "ping"}))
        except Exception:
            pass

    def on_public(self, raw: str) -> None:
        d = json.loads(raw)
        topic = d.get("topic")
        if not topic or not topic.startswith("publicTrade."):
            return
        sym = topic.split(".", 1)[1]
        buf = self.bufs.get(sym)
        if buf is None:
            return
        now = time.time()
        for tr in d.get("data", []):
            try:
                price = float(tr["p"])
                qty = float(tr["v"])
            except (KeyError, ValueError):
                continue
            buf.add(now, price, price * qty, tr.get("S") == "Buy")
        buf.trim(now)

        if sym == config.BTC_SYMBOL:
            self.btc_last = buf.last_price
            if not self.btc_samples or now - self.btc_samples[-1][0] >= 1.0:
                self.btc_samples.append((now, buf.last_price))
            while self.btc_samples and now - self.btc_samples[0][0] > config.BTC_GUARD_WINDOW_SEC + 30:
                self.btc_samples.popleft()
            return  # по самому BTC сигналы не шлём

        pos = self.positions.get(sym)
        if pos and not pos["be_done"] and not pos["be_busy"]:
            self._check_breakeven(sym, pos, buf.last_price)

        sig = self.evaluate(sym, buf, now)
        if sig:
            self.cooldowns[sym] = now + config.SIGNAL_COOLDOWN_SEC
            log.info(
                "СИГНАЛ %s %s: %+.2f%% | x%.1f | $%.0f | дельта %.0f%%",
                sym, sig["side"], sig["chg"], sig["ratio"], sig["vol"], sig["dir_share"] * 100,
            )
            asyncio.create_task(self.process_signal(sig))

    # ───────────── детектор импульса ─────────────
    def btc_change(self, now: float, sec: float) -> Optional[float]:
        """Изменение BTC в % за sec секунд (None, если истории мало)."""
        if len(self.btc_samples) < 2 or self.btc_last <= 0:
            return None
        if now - self.btc_samples[0][0] < sec * 0.8:
            return None
        ref = None
        for t, p in reversed(self.btc_samples):
            if t <= now - sec:
                ref = p
                break
        if ref is None:
            ref = self.btc_samples[0][1]
        return (self.btc_last - ref) / ref * 100

    def evaluate(self, sym: str, buf: SymbolBuf, now: float) -> Optional[Dict[str, Any]]:
        if now < self.cooldowns.get(sym, 0.0) or sym in self.processing:
            return None
        if now - buf.first_seen < config.MIN_WARMUP_SEC:
            return None

        trades = buf.window(now, config.IMPULSE_WINDOW_SEC)
        if len(trades) < config.MIN_TRADES_IN_WINDOW:
            return None
        vol = sum(t[2] for t in trades)
        if vol < config.MIN_VOLUME_USD:
            return None

        # 1) всплеск объёма относительно базового окна
        span = min(config.BASE_WINDOW_SEC, now - buf.first_seen)
        base_windows = max((span - config.IMPULSE_WINDOW_SEC) / config.IMPULSE_WINDOW_SEC, 1.0)
        base_avg = max(buf.total - vol, 0.0) / base_windows
        ratio = vol / base_avg if base_avg > 0 else float("inf")
        if ratio < config.VOL_SPIKE_MULT:
            return None

        # 2) агрессивная дельта + 3) импульс цены
        buy_vol = sum(t[2] for t in trades if t[3])
        buy_share = buy_vol / vol
        first, last = trades[0][1], trades[-1][1]
        if first <= 0:
            return None
        chg = (last - first) / first * 100

        if buy_share >= config.MIN_DELTA_SHARE and config.MIN_PRICE_MOVE_PCT <= chg <= config.MAX_PRICE_MOVE_PCT:
            side, dir_share = "Buy", buy_share
        elif (1 - buy_share) >= config.MIN_DELTA_SHARE and config.MIN_PRICE_MOVE_PCT <= -chg <= config.MAX_PRICE_MOVE_PCT:
            side, dir_share = "Sell", 1 - buy_share
        else:
            return None

        # 4) BTC Guard + Relative Strength
        btc_2m = self.btc_change(now, config.BTC_GUARD_WINDOW_SEC)
        btc_4s = self.btc_change(now, config.IMPULSE_WINDOW_SEC)
        if btc_2m is None or btc_4s is None:
            return None
        if side == "Buy":
            if btc_2m <= -config.BTC_GUARD_PCT:
                return None
            if chg - btc_4s < config.REL_STRENGTH_PCT:
                return None
        else:
            if btc_2m >= config.BTC_GUARD_PCT:
                return None
            if btc_4s - chg < config.REL_STRENGTH_PCT:
                return None

        # 5) фандинг
        fr = self.funding.get(sym, 0.0)
        if side == "Buy" and fr > config.MAX_FUNDING_ABS:
            return None
        if side == "Sell" and fr < -config.MAX_FUNDING_ABS:
            return None

        return {
            "symbol": sym, "side": side, "price": last, "chg": chg, "ratio": ratio, "vol": vol,
            "dir_share": dir_share, "btc_2m": btc_2m, "btc_4s": btc_4s, "funding": fr,
            "trades": trades, "ts": now,
        }

    # ───────────── Уровень 2 + 3 + карточка ─────────────
    async def process_signal(self, sig: Dict[str, Any]) -> None:
        sym, side = sig["symbol"], sig["side"]
        self.processing.add(sym)
        try:
            if self.kill_active():
                log.info("Сигнал %s пропущен: Kill-Switch активен", sym)
                return

            wick = ctx.anti_wick(sig["trades"], side)
            if not wick["ok"] and config.BLOCK_ON_WICK:
                log.info("%s отсеян Anti-Wick: откат %.0f%%", sym, wick["pullback_ratio"] * 100)
                return

            candles, ob = await asyncio.gather(
                self.api.get_klines(sym, "1", config.LEVELS_LOOKBACK_MIN),
                self.api.get_orderbook(sym, config.ORDERBOOK_LIMIT),
            )
            price = sig["price"]
            levels = ctx.liquidity_levels(candles, price, side)
            wall = ctx.orderbook_wall(ob, price, side)

            if wall["has_wall"] and config.BLOCK_ON_WALL:
                log.info("%s отсеян: встречная плита x%.1f на %.2f%%", sym, wall["ratio"], wall["dist_pct"])
                return
            if not levels["room_ok"] and config.BLOCK_ON_LEVEL_ROOM:
                log.info("%s отсеян: до %s всего %.2f%%", sym, levels["target_name"], levels["target_dist_pct"])
                return

            sign = 1 if side == "Buy" else -1
            tp_price = price * (1 + sign * config.TP_PCT / 100)
            sl_price = price * (1 - sign * config.SL_PCT / 100)
            plan = {
                "entry": self.api.fmt_price(sym, price),
                "tp": self.api.fmt_price(sym, tp_price),
                "sl": self.api.fmt_price(sym, sl_price),
            }

            async with self.chart_lock:
                img = await asyncio.to_thread(
                    build_chart, sym, side, candles, price, tp_price, sl_price, levels["high"], levels["low"]
                )

            ai_res = None
            if self.ai.enabled:
                ai_res = await self.ai.review(img, build_summary(sig, wick, levels, wall, plan))
                if ai_res and ai_res["action"] == "REJECT" and config.AI_BLOCK_ON_REJECT:
                    log.info("%s отсеян AI: %s", sym, ai_res["verdict"])
                    return

            sid = uuid.uuid4().hex[:8]
            self.signals[sid] = {"symbol": sym, "side": side, "price": price, "ts": time.time(), "entered": False}

            caption = self._caption(sig, wick, levels, wall, ai_res, plan)
            side_txt = "LONG" if side == "Buy" else "SHORT"
            notional = int(config.MARGIN_USDT * config.LEVERAGE)
            markup = {
                "inline_keyboard": [
                    [{"text": f"✅ ВОЙТИ {side_txt} (${notional})", "callback_data": f"enter:{sid}"}],
                    [{"text": "🛑 ЗАКРЫТЬ СДЕЛКУ", "callback_data": f"close:{sid}"}],
                ]
            }
            await self.tg.send_photo(img, caption, markup)
        except Exception:
            log.exception("process_signal %s", sym)
        finally:
            self.processing.discard(sym)

    def _caption(self, sig, wick, levels, wall, ai_res, plan) -> str:
        e = html.escape
        side = sig["side"]
        icon, side_txt = ("🟢", "LONG") if side == "Buy" else ("🔴", "SHORT")
        sym = sig["symbol"]
        lines = [
            f"{icon} <b>{side_txt} #{sym}</b>",
            f"⚡ {sig['chg']:+.2f}% за {config.IMPULSE_WINDOW_SEC}с | объём x{sig['ratio']:.1f} (${sig['vol'] / 1000:.0f}k) | "
            f"дельта {sig['dir_share'] * 100:.0f}%",
            f"₿ BTC 2м {sig['btc_2m']:+.2f}% / 4с {sig['btc_4s']:+.2f}% | фандинг {sig['funding'] * 100:+.4f}%",
        ]
        if levels.get("high") is not None:
            if levels["broke_out"]:
                lv = f"📏 пробой {levels['target_name']}"
            else:
                ok = "✅" if levels["room_ok"] else "⚠️ мало места"
                lv = f"📏 до {levels['target_name']}: {levels['target_dist_pct']:.2f}% {ok}"
            lines.append(lv + f" | откат {wick['pullback_ratio'] * 100:.0f}%")
        if wall["has_wall"]:
            lines.append(f"🧱 плита ${wall['notional'] / 1000:.0f}k на {wall['dist_pct']:.2f}% (x{wall['ratio']:.1f})")
        else:
            lines.append(f"🧱 стакан чист (макс x{wall['ratio']:.1f})")

        plan_line = (
            f"🎯 Вход {plan['entry']} | TP {plan['tp']} (+{config.TP_PCT}%) | SL {plan['sl']} (-{config.SL_PCT}%)"
        )
        if ai_res:
            mark = {"APPROVE": "✅", "CAUTION": "⚠️", "REJECT": "⛔"}[ai_res["action"]]
            head = f"🤖 AI {ai_res['score']}/10 {mark} {ai_res['action']}: "
            base_len = len("\n".join(lines + [plan_line])) + len(head) + 40
            room = max(1000 - base_len, 60)
            verdict = ai_res["verdict"]
            if len(verdict) > room:
                verdict = verdict[: room - 1].rstrip() + "…"
            lines.append(head + e(verdict))
        lines.append(plan_line)
        return "\n".join(lines)

    # ───────────── Telegram: polling ─────────────
    async def telegram_loop(self) -> None:
        while self.running:
            try:
                for u in await self.tg.get_updates():
                    if "callback_query" in u:
                        asyncio.create_task(self.handle_callback(u["callback_query"]))
                    elif "message" in u:
                        asyncio.create_task(self.handle_message(u["message"]))
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning("Telegram polling: %s", e)
                await asyncio.sleep(3)

    def _authorized(self, chat_id: Any) -> bool:
        return str(chat_id) == str(config.TELEGRAM_CHAT_ID)

    async def handle_message(self, msg: Dict[str, Any]) -> None:
        if not self._authorized(msg.get("chat", {}).get("id")):
            return
        text = (msg.get("text") or "").strip().lower()
        if text.startswith("/status"):
            self._roll_day()
            st = self.state
            pos_txt = "\n".join(
                f"• {s} {'LONG' if p['side'] == 'Buy' else 'SHORT'} @ {p['entry']:g} "
                f"{'(БУ)' if p['be_done'] else ''}" for s, p in self.positions.items()
            ) or "нет"
            await self.tg.send_message(
                f"📊 <b>Статус</b> ({'DEMO' if config.USE_DEMO else 'MAINNET'})\n"
                f"PnL за день: {st['pnl']:+.2f} USDT (лимит -{config.KILL_DAILY_LOSS_USDT:g})\n"
                f"Стопов подряд: {st['consec']}/{config.KILL_CONSEC_STOPS}\n"
                f"Kill-Switch: {'🛑 ' + st['reason'] if st['killed'] else 'выключен'}\n"
                f"Позиции:\n{pos_txt}"
            )
        elif text.startswith("/unlock"):
            self.state.update({"killed": False, "reason": "", "consec": 0})
            self._save_state()
            await self.tg.send_message("🔓 Kill-Switch снят вручную (дневной PnL сохранён).")
        elif text.startswith("/start"):
            await self.tg.send_message("Бот работает. Команды: /status, /unlock")

    async def handle_callback(self, cb: Dict[str, Any]) -> None:
        cb_id = cb["id"]
        message = cb.get("message") or {}
        chat_id = message.get("chat", {}).get("id")
        if not self._authorized(chat_id):
            await self.tg.answer_callback(cb_id, "Нет доступа", True)
            return
        action, _, sid = (cb.get("data") or "").partition(":")
        sig = self.signals.get(sid)
        if not sig:
            await self.tg.answer_callback(cb_id, "Сигнал устарел", True)
            return
        await self.tg.answer_callback(cb_id, "Выполняю...")
        try:
            if action == "enter":
                await self.enter_trade(sid, sig, chat_id, message.get("message_id"))
            elif action == "close":
                await self.close_trade(sig)
        except BybitError as e:
            await self.tg.send_message(f"❌ <b>{html.escape(sig['symbol'])}</b>: {html.escape(str(e))}")
        except Exception as e:
            log.exception("callback %s", action)
            await self.tg.send_message(f"❌ Ошибка: {html.escape(str(e))}")

    # ───────────── вход / выход ─────────────
    async def enter_trade(self, sid: str, sig: Dict[str, Any], chat_id: Any, message_id: Optional[int]) -> None:
        sym, side = sig["symbol"], sig["side"]
        send = self.tg.send_message

        if self.kill_active():
            await send(f"🛑 Kill-Switch активен ({html.escape(self.state['reason'])}). Вход запрещён. /unlock — снять.")
            return
        if time.time() - sig["ts"] > config.SIGNAL_TTL_SEC:
            await send(f"⌛ Сигнал {html.escape(sym)} старше {config.SIGNAL_TTL_SEC}с — вход отменён.")
            return

        async with self.entry_lock:
            if sig["entered"]:
                await send("Уже входили по этому сигналу.")
                return
            open_pos = await self.api.get_positions()
            if any(p["symbol"] == sym for p in open_pos):
                await send(f"По {html.escape(sym)} уже есть открытая позиция.")
                return
            if len(open_pos) >= config.MAX_POSITIONS:
                await send(f"Лимит позиций: {len(open_pos)}/{config.MAX_POSITIONS}. Вход отменён.")
                return

            tk = await self.api.get_ticker(sym)
            ref = float(tk["ask1Price"] if side == "Buy" else tk["bid1Price"])
            drift = (ref - sig["price"]) / sig["price"] * 100
            if (side == "Buy" and drift > config.MAX_ENTRY_DRIFT_PCT) or (
                side == "Sell" and -drift > config.MAX_ENTRY_DRIFT_PCT
            ):
                await send(f"⚠️ Цена ушла на {drift:+.2f}% от сигнала — вход отменён.")
                return

            await self.api.setup_margin(sym, config.LEVERAGE)
            res = await self.api.place_entry(
                sym, side, ref, config.LEVERAGE, config.MARGIN_USDT,
                config.SLIPPAGE_PCT, config.SL_PCT, config.TP_PCT,
            )
            if res["filled_qty"] <= 0:
                await send(
                    f"⚪ {html.escape(sym)}: IOC не исполнился (статус {res['status']}), цена ушла за допуск "
                    f"{config.SLIPPAGE_PCT}%. Позиции нет."
                )
                return
            sig["entered"] = True

        entry = res["avg_price"] or ref
        self._register_position(sym, side, entry, res["filled_qty"], sig_id=sid)
        side_txt = "LONG" if side == "Buy" else "SHORT"
        await send(
            f"✅ <b>{side_txt} {html.escape(sym)}</b> открыт\n"
            f"Qty {res['filled_qty']:g} @ {entry:g} | {config.LEVERAGE}x isolated\n"
            f"SL {self.api.fmt_price(sym, res['sl'])} | TP {self.api.fmt_price(sym, res['tp'])}\n"
            f"Статус ордера: {res['status']}"
        )
        if message_id is not None:
            await self.tg.edit_markup(
                chat_id, message_id,
                {"inline_keyboard": [[{"text": "🛑 ЗАКРЫТЬ СДЕЛКУ", "callback_data": f"close:{sid}"}]]},
            )

    async def close_trade(self, sig: Dict[str, Any]) -> None:
        sym = sig["symbol"]
        await self.api.close_position_market(sym)
        await self.tg.send_message(f"🛑 {html.escape(sym)}: отправлен рыночный reduceOnly-ордер на закрытие.")

    def _register_position(self, sym: str, side: str, entry: float, qty: float, sig_id: str = "") -> None:
        cur = self.positions.get(sym)
        if cur:
            if not cur["be_done"]:
                cur["entry"], cur["qty"] = entry, qty
            return
        self.positions[sym] = {
            "side": side, "entry": entry, "qty": qty, "opened": time.time(),
            "be_done": False, "be_busy": False, "sig": sig_id,
        }

    # ───────────── авто-безубыток ─────────────
    def _check_breakeven(self, sym: str, pos: Dict[str, Any], price: float) -> None:
        entry = pos["entry"]
        if entry <= 0 or price <= 0 or time.time() < pos.get("be_retry_after", 0.0):
            return
        pnl = (price - entry) / entry * 100 if pos["side"] == "Buy" else (entry - price) / entry * 100
        if pnl >= config.BE_TRIGGER_PCT:
            pos["be_busy"] = True
            asyncio.create_task(self.move_to_breakeven(sym, pos))

    async def move_to_breakeven(self, sym: str, pos: Dict[str, Any]) -> None:
        sign = 1 if pos["side"] == "Buy" else -1
        new_sl = pos["entry"] * (1 + sign * config.BE_LOCK_PCT / 100)
        for attempt in range(3):
            if sym not in self.positions:
                return
            try:
                await self.api.set_trading_stop(sym, stop_loss=new_sl)
                pos["be_done"] = True
                await self.tg.send_message(
                    f"🔒 <b>{html.escape(sym)}</b>: профит ≥ +{config.BE_TRIGGER_PCT}% — "
                    f"SL перенесён на {self.api.fmt_price(sym, new_sl)} (+{config.BE_LOCK_PCT}% от входа)."
                )
                return
            except BybitError as e:
                log.warning("БУ %s попытка %d: %s", sym, attempt + 1, e)
                if e.code in (34040,):  # «не изменено» — SL уже стоит
                    pos["be_done"] = True
                    return
                await asyncio.sleep(1.0)
        pos["be_busy"] = False  # попробуем снова при следующей сделке в потоке
        pos["be_retry_after"] = time.time() + 5

    # ───────────── приватный WebSocket ─────────────
    async def private_ws_loop(self) -> None:
        backoff = 1
        while self.running:
            try:
                async with websockets.connect(
                    config.WS_PRIVATE_URL, ping_interval=None, open_timeout=15
                ) as ws:
                    expires = self.api.now_ms() + 10_000
                    sign = hmac.new(
                        config.BYBIT_API_SECRET.encode(), f"GET/realtime{expires}".encode(), hashlib.sha256
                    ).hexdigest()
                    await ws.send(json.dumps({"op": "auth", "args": [config.BYBIT_API_KEY, expires, sign]}))
                    pinger = asyncio.create_task(self._pinger(ws))
                    backoff = 1
                    try:
                        async for raw in ws:
                            try:
                                await self.on_private(ws, json.loads(raw))
                            except Exception:
                                log.exception("on_private")
                    finally:
                        pinger.cancel()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning("Private WS: %s (реконнект через %dс)", e, backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 30)

    async def on_private(self, ws, msg: Dict[str, Any]) -> None:
        op = msg.get("op")
        if op == "auth":
            if msg.get("success"):
                log.info("Private WS: авторизован")
                await ws.send(json.dumps({"op": "subscribe", "args": ["position", "execution"]}))
            else:
                log.error("Private WS: ошибка авторизации: %s", msg.get("ret_msg"))
            return

        topic = msg.get("topic", "")
        data = msg.get("data") or []
        if topic.startswith("execution"):
            for ex in data:
                if ex.get("category") not in (None, config.CATEGORY):
                    continue
                try:
                    closed = float(ex.get("closedSize") or 0)
                except ValueError:
                    closed = 0.0
                if closed > 0:
                    sym = ex["symbol"]
                    info = self.close_info.setdefault(sym, {})
                    info["stop_type"] = ex.get("stopOrderType") or ""
                    info["link"] = ex.get("orderLinkId") or ""
                    info["t"] = time.time()
        elif topic.startswith("position"):
            for p in data:
                sym = p.get("symbol")
                try:
                    size = float(p.get("size") or 0)
                except ValueError:
                    continue
                if size > 0:
                    avg = float(p.get("avgPrice") or 0)
                    if avg > 0:
                        self._register_position(sym, p.get("side", "Buy"), avg, size)
                elif sym in self.positions:
                    asyncio.create_task(self.on_position_closed(sym))

    async def on_position_closed(self, sym: str) -> None:
        pos = self.positions.pop(sym, None)
        if not pos:
            return
        info = self.close_info.pop(sym, {})
        stop_type = info.get("stop_type", "")
        pnl = 0.0
        pnl_known = False
        for _ in range(3):  # запись closed-pnl появляется с небольшой задержкой
            await asyncio.sleep(1.2)
            try:
                rows = await self.api.get_closed_pnl(sym, 3)
            except BybitError as e:
                log.warning("closed-pnl %s: %s", sym, e)
                continue
            if rows and int(rows[0].get("updatedTime") or 0) >= int(pos["opened"] * 1000) - 5000:
                pnl = float(rows[0].get("closedPnl") or 0)
                pnl_known = True
                break

        if "TakeProfit" in stop_type:
            reason = "Take-Profit"
        elif "StopLoss" in stop_type:
            reason = "Stop-Loss" + (" (безубыток)" if pos["be_done"] else "")
        elif info.get("link", "").startswith("close_"):
            reason = "ручное закрытие"
        else:
            reason = stop_type or "закрыта"

        self._roll_day()
        st = self.state
        st["pnl"] = round(st["pnl"] + pnl, 4)
        if "StopLoss" in stop_type and pnl < 0:
            st["consec"] += 1
        elif pnl > 0:
            st["consec"] = 0

        kill_msg = ""
        if not st["killed"]:
            if st["pnl"] <= -config.KILL_DAILY_LOSS_USDT:
                st.update({"killed": True, "reason": f"дневной убыток {st['pnl']:.2f} USDT"})
            elif st["consec"] >= config.KILL_CONSEC_STOPS:
                st.update({"killed": True, "reason": f"{st['consec']} стопа подряд"})
            if st["killed"]:
                kill_msg = f"\n\n🛑 <b>KILL-SWITCH</b>: {html.escape(st['reason'])}. Торговля заблокирована до нового дня (UTC) или /unlock."
        self._save_state()

        icon = "💰" if pnl > 0 else ("🩸" if pnl < 0 else "⚪")
        pnl_txt = f"{pnl:+.2f} USDT" if pnl_known else "н/д"
        await self.tg.send_message(
            f"{icon} <b>{html.escape(sym)}</b> закрыта: {reason}\n"
            f"PnL сделки: {pnl_txt} | за день: {st['pnl']:+.2f} USDT | стопов подряд: {st['consec']}"
            f"{kill_msg}"
        )


# ═════════════════════════ Запуск ═════════════════════════
def setup_logging() -> None:
    fmt = "%(asctime)s %(levelname)s %(name)s: %(message)s"
    logging.basicConfig(
        level=logging.INFO,
        format=fmt,
        handlers=[logging.StreamHandler(), logging.FileHandler(config.LOG_FILE, encoding="utf-8")],
    )
    logging.getLogger("websockets").setLevel(logging.WARNING)


async def main() -> None:
    setup_logging()
    if not config.TELEGRAM_BOT_TOKEN or not config.TELEGRAM_CHAT_ID:
        raise SystemExit("Заполни TELEGRAM_BOT_TOKEN и TELEGRAM_CHAT_ID в .env")
    if not config.USE_DEMO:
        log.warning("⚠️ MAINNET: используются реальные деньги")
    bot = Bot()
    await bot.run()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
