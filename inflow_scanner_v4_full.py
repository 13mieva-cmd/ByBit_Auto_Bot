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

import backtest
import config
import context_analyzer as ctx
from bybit_api import BybitClient, BybitError
from chart_builder import build_chart

log = logging.getLogger("bot")

# Постоянная клавиатура внизу чата (тексты кнопок = команды)
BTN = {
    "status": "Статус", "stats": "Статистика", "trades": "Мои сделки", "backtest": "Бэктест",
    "auto_on": "Подключить авто-торговлю", "auto_off": "Отключить авто-торговлю",
    "live_on": "Включить live trading", "live_off": "Выключить live trading",
    "exited": "Я вышел", "reset": "Сброс",
}
MAIN_KEYBOARD = {
    "keyboard": [
        [{"text": BTN["status"]}, {"text": BTN["stats"]}],
        [{"text": BTN["trades"]}, {"text": BTN["backtest"]}],
        [{"text": BTN["auto_on"]}, {"text": BTN["auto_off"]}],
        [{"text": BTN["live_on"]}, {"text": BTN["live_off"]}],
        [{"text": BTN["exited"]}, {"text": BTN["reset"]}],
    ],
    "resize_keyboard": True,
    "is_persistent": True,
}
KIND_LABEL = {"TP": "TP", "SL": "SL", "MANUAL": "вручную", "OTHER": "закрыта"}


def confirm_markup(action: str) -> dict:
    return {"inline_keyboard": [[
        {"text": "✅ Да, подтверждаю", "callback_data": f"do:{action}"},
        {"text": "❌ Отмена", "callback_data": "no:"},
    ]]}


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

    async def edit_caption(self, chat_id: Any, message_id: int, caption: str, reply_markup: Optional[dict]) -> None:
        params: Dict[str, Any] = {
            "chat_id": chat_id, "message_id": message_id, "caption": caption[:1024], "parse_mode": "HTML",
        }
        if reply_markup:  # без reply_markup Telegram убрал бы кнопки
            params["reply_markup"] = reply_markup
        try:
            await self.call("editMessageCaption", **params)
        except Exception as e:
            log.debug("editMessageCaption: %s", e)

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
        self._ws_restart = asyncio.Event()
        self._bt_running = False
        self.pending: Dict[str, Dict[str, Any]] = {}   # лимитные входы на откате: symbol -> данные ордера

        self.live = not config.USE_DEMO
        self.api.set_mode(self.live)
        self.store = self._load_store()
        self.state = self._load_state()

        routes = {
            self.cmd_status: ("/status", BTN["status"]),
            self.cmd_stats: ("/stats", BTN["stats"]),
            self.cmd_trades: ("/trades", BTN["trades"]),
            self.cmd_backtest: ("/backtest", BTN["backtest"]),
            self.cmd_auto_on: ("/auto_on", BTN["auto_on"]),
            self.cmd_auto_off: ("/auto_off", BTN["auto_off"]),
            self.cmd_live_on: ("/live_on", BTN["live_on"]),
            self.cmd_live_off: ("/live_off", BTN["live_off"]),
            self.cmd_exited: ("/exited", BTN["exited"]),
            self.cmd_reset: ("/reset", BTN["reset"]),
            self.cmd_unlock: ("/unlock",),
            self.cmd_menu: ("/start", "/menu"),
        }
        self.commands = {name.lower(): fn for fn, names in routes.items() for name in names}

    # ───────────── состояние / Kill-Switch ─────────────
    @staticmethod
    def _today() -> str:
        return datetime.now(timezone.utc).strftime("%Y-%m-%d")

    @property
    def mode_key(self) -> str:
        return "live" if self.live else "demo"

    @property
    def auto(self) -> bool:
        return bool(self.store["auto"].get(self.mode_key))

    def _state_path(self) -> str:
        return config.STATE_FILE + (".live" if self.live else "")

    def _load_state(self) -> Dict[str, Any]:
        default = {"date": self._today(), "pnl": 0.0, "consec": 0, "killed": False, "reason": ""}
        try:
            with open(self._state_path(), "r", encoding="utf-8") as f:
                st = json.load(f)
            if st.get("date") == self._today():
                default.update(st)
        except (OSError, json.JSONDecodeError):
            pass
        return default

    def _save_state(self) -> None:
        try:
            with open(self._state_path(), "w", encoding="utf-8") as f:
                json.dump(self.state, f)
        except OSError as e:
            log.warning("Не удалось сохранить state: %s", e)

    def _load_store(self) -> Dict[str, Any]:
        store: Dict[str, Any] = {"auto": {"demo": False, "live": False}, "trades": [], "signals": []}
        try:
            with open(config.DATA_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict):
                store["auto"].update(data.get("auto") or {})
                store["trades"] = list(data.get("trades") or [])
                store["signals"] = list(data.get("signals") or [])
        except (OSError, json.JSONDecodeError):
            pass
        return store

    def _save_store(self) -> None:
        try:
            with open(config.DATA_FILE, "w", encoding="utf-8") as f:
                json.dump(self.store, f, ensure_ascii=False)
        except OSError as e:
            log.warning("Не удалось сохранить data: %s", e)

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

        mode = "MAINNET ⚠️" if self.live else "DEMO"
        await self.tg.send_message(
            f"🚀 <b>inflow_scanner_v4_full</b> запущен\n"
            f"Режим: <b>{mode}</b> | пар: {len(self.symbols)} | скоринг: авто от {config.MIN_AUTO_SCORE}/100\n"
            f"Авто-торговля: {'🤖 ВКЛ' if self.auto else 'выкл'}\n"
            f"Тренд: EMA{config.EMA_FAST_PERIOD}/EMA{config.EMA_SLOW_PERIOD} (1m) | вход лимиткой на откате "
            f"{config.PULLBACK_RETRACE_PCT * 100:.0f}% (ждём {config.LIMIT_ORDER_TTL_SEC} с)\n"
            f"Плечо {config.LEVERAGE}x, маржа {config.MARGIN_USDT:g} USDT, TP +{config.TP_PCT:g}% / SL за основание импульса "
            f"({config.SL_MIN_PCT:g}–{config.SL_MAX_PCT:g}%)\n"
            f"Kill-Switch: {'🛑 АКТИВЕН — ' + html.escape(self.state['reason']) if self.state['killed'] else 'ок'}\n"
            f"Управление — кнопками внизу.",
            reply_markup=MAIN_KEYBOARD,
        )

    async def run(self) -> None:
        await self.start()
        tasks = [
            asyncio.create_task(self.public_ws_loop(), name="public_ws"),
            asyncio.create_task(self.housekeeping_loop(), name="housekeeping"),
            asyncio.create_task(self.telegram_loop(), name="telegram"),
            asyncio.create_task(self.private_ws_loop(), name="private_ws"),
        ]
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

            # 1) старший тренд: без подтверждения сигнал отсеивается полностью
            trend = ctx.trend_filter(candles, price, side)
            if not trend["confirmed"]:
                log.info("%s отсеян трендом: %s", sym, trend["reason"])
                return

            levels = ctx.liquidity_levels(candles, price, side)
            wall = ctx.orderbook_wall(ob, price, side)
            if wall["has_wall"] and config.BLOCK_ON_WALL:
                log.info("%s отсеян: встречная плита x%.1f на %.2f%%", sym, wall["ratio"], wall["dist_pct"])
                return
            if not levels["room_ok"] and config.BLOCK_ON_LEVEL_ROOM:
                log.info(
                    "%s отсеян: до %s %.2f%% < нужных %.2f%%",
                    sym, levels["target_name"], levels["target_dist_pct"], levels["room_need"],
                )
                return

            # 2) лимитка на откате от пика импульса; SL за основание импульса
            sign = 1 if side == "Buy" else -1
            impulse_start = float(sig["trades"][0][1])
            impulse_peak = float(wick["peak"])
            limit_px = self._pullback_limit(sym, side, impulse_start, impulse_peak)
            sl_pct = ctx.stop_pct(side, limit_px, impulse_start)
            tp_price = limit_px * (1 + sign * config.TP_PCT / 100)
            sl_price = limit_px * (1 - sign * sl_pct / 100)
            plan = {
                "peak": self.api.fmt_price(sym, impulse_peak),
                "entry": self.api.fmt_price(sym, limit_px),
                "tp": self.api.fmt_price(sym, tp_price),
                "sl": self.api.fmt_price(sym, sl_price),
                "sl_pct": sl_pct,
            }

            async with self.chart_lock:
                img = await asyncio.to_thread(
                    build_chart, sym, side, candles, price, tp_price, sl_price, levels["high"], levels["low"],
                    90, limit_px,
                )

            # 3) скоринг 0–100
            score = ctx.score_signal(sig, levels, wall, trend)

            sid = uuid.uuid4().hex[:8]
            self.signals[sid] = {
                "symbol": sym, "side": side, "price": price, "ts": time.time(), "entered": False,
                "mode": self.mode_key, "impulse_start": impulse_start, "impulse_peak": impulse_peak,
                "score": score["score"],
            }
            self._log_signal(sid, sig, score, impulse_start, impulse_peak, trend)

            caption = self._caption(sig, wick, levels, wall, score, plan, trend)
            side_txt = "LONG" if side == "Buy" else "SHORT"
            notional = int(config.MARGIN_USDT * config.LEVERAGE)
            markup = {
                "inline_keyboard": [
                    [{"text": f"✅ ВОЙТИ {side_txt} (${notional})", "callback_data": f"enter:{sid}"}],
                    [{"text": "🛑 ЗАКРЫТЬ СДЕЛКУ", "callback_data": f"close:{sid}"}],
                ]
            }
            sent = await self.tg.send_photo(img, caption, markup)
            self.signals[sid]["markup"] = markup

            if self.auto and self.api.has_keys:
                await self._auto_enter(sid, score, sent)
        except Exception:
            log.exception("process_signal %s", sym)
        finally:
            self.processing.discard(sym)

    def _caption(self, sig, wick, levels, wall, score, plan, trend) -> str:
        e = html.escape
        side = sig["side"]
        icon, side_txt = ("🟢", "LONG") if side == "Buy" else ("🔴", "SHORT")
        sym = sig["symbol"]
        auto_ok = score["score"] >= config.MIN_AUTO_SCORE
        arrow = "▲ UP" if trend["direction"] == "UP" else ("▼ DOWN" if trend["direction"] == "DOWN" else "—")
        lines = [
            f"{icon} <b>{side_txt} #{sym}</b>",
            f"🏆 Скоринг: <b>{score['score']}/100</b> "
            + ("✅ авто-вход" if auto_ok else f"⚠️ ниже порога авто-входа ({config.MIN_AUTO_SCORE})"),
            f"⚡ {sig['chg']:+.2f}% за {config.IMPULSE_WINDOW_SEC}с | объём x{sig['ratio']:.1f} (${sig['vol'] / 1000:.0f}k) | "
            f"дельта {sig['dir_share'] * 100:.0f}%",
            f"₿ BTC 2м {sig['btc_2m']:+.2f}% / 4с {sig['btc_4s']:+.2f}% | фандинг {sig['funding'] * 100:+.4f}%",
            f"📈 Тренд EMA {arrow}: EMA50 {trend['ema50']:g} · EMA200 {trend['ema200']:g} | 15м {trend['run15']:+.1f}%",
        ]
        if levels.get("high") is not None:
            if levels["broke_out"]:
                lines.append(f"📏 пробой {levels['target_name']} | откат {wick['pullback_ratio'] * 100:.0f}%")
            else:
                lines.append(f"📏 до {levels['target_name']}: {levels['target_dist_pct']:.2f}% ✅ | откат {wick['pullback_ratio'] * 100:.0f}%")
        lines.append(
            f"🧱 стакан чист (макс x{wall['ratio']:.1f})" if not wall["has_wall"]
            else f"🧱 плита ${wall['notional'] / 1000:.0f}k на {wall['dist_pct']:.2f}% (x{wall['ratio']:.1f})"
        )
        lines.append(f"<i>{e(score['breakdown'])}</i>")
        lines.append(
            f"🔺 Пик импульса: <b>{plan['peak']}</b>\n"
            f"🎯 Лимитка на откат (-{config.PULLBACK_RETRACE_PCT * 100:.0f}%): <b>{plan['entry']}</b> "
            f"(ждём {config.LIMIT_ORDER_TTL_SEC}с)\n"
            f"TP {plan['tp']} (+{config.TP_PCT:g}%) | SL {plan['sl']} (-{plan['sl_pct']:.2f}%, за основание импульса)"
        )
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
        raw = (msg.get("text") or "").strip().lower()
        if not raw:
            return
        cmd = raw.split()[0].split("@")[0] if raw.startswith("/") else raw
        handler = self.commands.get(cmd)
        if not handler:
            return
        try:
            await handler()
        except BybitError as e:
            await self.tg.send_message(f"❌ {html.escape(str(e))}")
        except Exception as e:
            log.exception("команда %s", cmd)
            await self.tg.send_message(f"❌ Ошибка: {html.escape(str(e))}")

    async def handle_callback(self, cb: Dict[str, Any]) -> None:
        cb_id = cb["id"]
        message = cb.get("message") or {}
        chat_id = message.get("chat", {}).get("id")
        message_id = message.get("message_id")
        if not self._authorized(chat_id):
            await self.tg.answer_callback(cb_id, "Нет доступа", True)
            return
        action, _, arg = (cb.get("data") or "").partition(":")
        try:
            if action == "no":
                await self.tg.answer_callback(cb_id, "Отменено")
                if message_id is not None:
                    await self.tg.edit_markup(chat_id, message_id, {"inline_keyboard": []})
                return
            if action == "do":
                await self.tg.answer_callback(cb_id, "Выполняю...")
                if message_id is not None:
                    await self.tg.edit_markup(chat_id, message_id, {"inline_keyboard": []})
                await self.run_confirmed(arg)
                return
            if action == "closepos":
                await self.tg.answer_callback(cb_id, "Закрываю...")
                await self._close_symbol(arg)
                return

            sig = self.signals.get(arg)
            if not sig:
                await self.tg.answer_callback(cb_id, "Сигнал устарел", True)
                return
            await self.tg.answer_callback(cb_id, "Выполняю...")
            if action == "enter":
                await self.enter_trade(arg, sig, chat_id, message_id)
            elif action == "close":
                await self.close_trade(sig)
        except BybitError as e:
            await self.tg.send_message(f"❌ {html.escape(str(e))}")
        except Exception as e:
            log.exception("callback %s", action)
            await self.tg.send_message(f"❌ Ошибка: {html.escape(str(e))}")

    async def run_confirmed(self, what: str) -> None:
        if what == "live_on":
            await self._switch_mode(True)
        elif what == "auto_on":
            await self._set_auto(True)
        elif what == "reset":
            await self._do_reset()

    # ───────────── кнопки меню ─────────────
    async def cmd_menu(self) -> None:
        await self.tg.send_message("Меню управления — кнопки внизу.", reply_markup=MAIN_KEYBOARD)

    async def cmd_status(self) -> None:
        self._roll_day()
        st = self.state
        pos_txt = "\n".join(
            f"• {s} {'LONG' if p['side'] == 'Buy' else 'SHORT'} @ {p['entry']:g} "
            f"{'(БУ)' if p['be_done'] else ''}{' 🤖' if p.get('auto') else ''}" for s, p in self.positions.items()
        ) or "нет"
        await self.tg.send_message(
            f"📊 <b>Статус</b> ({'MAINNET ⚠️' if self.live else 'DEMO'})\n"
            f"Авто-торговля: {'🤖 ВКЛ' if self.auto else 'выкл'}\n"
            f"PnL за день: {st['pnl']:+.2f} USDT (лимит -{config.KILL_DAILY_LOSS_USDT:g})\n"
            f"Стопов подряд: {st['consec']}/{config.KILL_CONSEC_STOPS}\n"
            f"Kill-Switch: {'🛑 ' + html.escape(st['reason']) if st['killed'] else 'выключен'}\n"
            f"Позиции:\n{pos_txt}"
        )

    @staticmethod
    def _agg(trades: List[Dict[str, Any]]) -> Dict[str, Any]:
        wins = [t["pnl"] for t in trades if t["pnl"] > 0]
        losses = [t["pnl"] for t in trades if t["pnl"] < 0]
        n = len(trades)
        gl = -sum(losses)
        return {
            "n": n, "w": len(wins), "pnl": sum(t["pnl"] for t in trades),
            "wr": len(wins) / n * 100 if n else 0.0,
            "avg_w": sum(wins) / len(wins) if wins else 0.0,
            "avg_l": sum(losses) / len(losses) if losses else 0.0,
            "pf": sum(wins) / gl if gl > 0 else None,
        }

    async def cmd_stats(self) -> None:
        trades = [t for t in self.store["trades"] if t.get("mode") == self.mode_key and t.get("pnl_known", True)]
        mode = "MAINNET ⚠️" if self.live else "DEMO"
        if not trades:
            await self.tg.send_message(f"📈 <b>Статистика</b> ({mode})\nЗакрытых сделок пока нет.")
            return
        today = self._today()
        day = [t for t in trades if datetime.fromtimestamp(t["ts"], timezone.utc).strftime("%Y-%m-%d") == today]
        a, d = self._agg(trades), self._agg(day)
        kinds = {k: sum(1 for t in trades if t["kind"] == k) for k in KIND_LABEL}
        auto_t = [t for t in trades if t.get("auto")]
        hand_t = [t for t in trades if not t.get("auto")]
        best = max(trades, key=lambda t: t["pnl"])
        worst = min(trades, key=lambda t: t["pnl"])
        pf = f"{a['pf']:.2f}" if a["pf"] is not None else "∞"
        await self.tg.send_message(
            f"📈 <b>Статистика</b> ({mode})\n"
            f"Сегодня: {d['n']} сд. | WR {d['wr']:.0f}% | PnL {d['pnl']:+.2f} USDT\n"
            f"Всего: {a['n']} сд. | WR {a['wr']:.0f}% | PnL <b>{a['pnl']:+.2f} USDT</b>\n"
            f"Профит-фактор {pf} | ср. плюс {a['avg_w']:+.2f} / ср. минус {a['avg_l']:+.2f}\n"
            f"Выходы: TP {kinds['TP']} · SL {kinds['SL']} · вручную {kinds['MANUAL']} · прочее {kinds['OTHER']}\n"
            f"🤖 Авто: {len(auto_t)} сд., {self._agg(auto_t)['pnl']:+.2f} USDT | "
            f"✋ Вручную: {len(hand_t)} сд., {self._agg(hand_t)['pnl']:+.2f} USDT\n"
            f"Лучшая: {html.escape(best['symbol'])} {best['pnl']:+.2f} | худшая: {html.escape(worst['symbol'])} {worst['pnl']:+.2f}"
        )

    async def cmd_trades(self) -> None:
        lines: List[str] = []
        rows: List[List[dict]] = []
        if self.api.has_keys:
            try:
                positions = await self.api.get_positions()
            except BybitError as e:
                positions = None
                lines.append(f"⚠️ Не удалось получить позиции: {html.escape(str(e))}")
            if positions is not None:
                if positions:
                    lines.append("<b>Открытые позиции</b>")
                else:
                    lines.append("Открытых позиций нет.")
                for p in positions:
                    sym = p["symbol"]
                    side = "LONG" if p["side"] == "Buy" else "SHORT"
                    upnl = float(p.get("unrealisedPnl") or 0)
                    lines.append(
                        f"• <b>{html.escape(sym)}</b> {side} {p['size']} @ {float(p['avgPrice']):g} | "
                        f"uPnL {upnl:+.2f} | SL {p.get('stopLoss') or '—'} / TP {p.get('takeProfit') or '—'}"
                    )
                    rows.append([{"text": f"🛑 Закрыть {sym}", "callback_data": f"closepos:{sym}"}])
        else:
            lines.append("Ключи Bybit для этого режима не заданы — позиции недоступны.")

        for sym, p in self.pending.items():
            lines.append(
                f"⏳ <b>{html.escape(sym)}</b> ждёт откат: лимит {p['limit']:g} "
                f"(ещё {max(int(p['deadline'] - time.time()), 0)}с)"
            )
            rows.append([{"text": f"❎ Снять {sym}", "callback_data": f"closepos:{sym}"}])

        hist = [t for t in self.store["trades"] if t.get("mode") == self.mode_key][-10:]
        if hist:
            lines.append("\n<b>Последние закрытые</b>")
            for t in reversed(hist):
                when = datetime.fromtimestamp(t["ts"], timezone.utc).strftime("%d.%m %H:%M")
                icon = "💰" if t["pnl"] > 0 else ("🩸" if t["pnl"] < 0 else "⚪")
                lines.append(
                    f"{icon} {when} {html.escape(t['symbol'])} {'L' if t['side'] == 'Buy' else 'S'} "
                    f"{t['pnl']:+.2f} USDT · {KIND_LABEL.get(t['kind'], '')}{' 🤖' if t.get('auto') else ''}"
                )
        else:
            lines.append("\nИстория закрытых сделок пока пуста.")
        await self.tg.send_message("\n".join(lines), reply_markup={"inline_keyboard": rows} if rows else None)

    async def cmd_backtest(self) -> None:
        if self._bt_running:
            await self.tg.send_message("⏳ Бэктест уже считается, подождите.")
            return
        sigs = self.store["signals"][-config.BACKTEST_MAX_SIGNALS:]
        if not sigs:
            await self.tg.send_message(
                "🧪 Бэктест: записанных сигналов пока нет. Каждый отправленный сигнал сохраняется — "
                "когда накопятся, нажмите кнопку снова."
            )
            return
        await self.tg.send_message(f"⏳ Бэктест по {len(sigs)} последним сигналам... Это займёт до минуты.")
        self._bt_running = True
        try:
            now_ms = int(time.time() * 1000)
            horizon = config.BACKTEST_HORIZON_MIN
            results = []
            for s in sigs:
                start = (int(s["ts"] // 60) + 1) * 60_000      # со следующей минуты после сигнала
                end = start + horizon * 60_000
                candles = []
                if start < now_ms:
                    try:
                        candles = await self.api.get_klines(
                            s["symbol"], "1", horizon + 3, start=start, end=min(end, now_ms)
                        )
                    except BybitError as e:
                        log.warning("бэктест %s: %s", s["symbol"], e)
                        continue
                    await asyncio.sleep(0.12)
                cl = [c for c in candles if c["t"] >= start]
                s_start = s.get("impulse_start")
                s_peak = s.get("impulse_peak")
                res = {"outcome": "OPEN", "pnl_pct": 0.0}
                pb = None
                if s_start and s_peak:
                    stop_fn = lambda entry, _s=s, _st=s_start: ctx.stop_pct(_s["side"], entry, _st)
                    res = backtest.simulate(
                        s["side"], s["price"], cl, config.TP_PCT, stop_fn(s["price"]), horizon,
                        complete=end <= now_ms,
                    )
                    pb = backtest.simulate_pullback(
                        s["side"], s_start, s_peak, cl, config.PULLBACK_RETRACE_PCT,
                        max(1, -(-config.LIMIT_ORDER_TTL_SEC // 60)), config.TP_PCT, stop_fn, horizon, now_ms,
                    )
                results.append({**s, **res, "pb": pb})
        finally:
            self._bt_running = False
        notional = config.MARGIN_USDT * config.LEVERAGE
        await self.tg.send_message(backtest.format_report(
            results, config.TP_PCT, f"{config.SL_MIN_PCT:g}–{config.SL_MAX_PCT:g}% (за основание импульса)", horizon,
            config.BACKTEST_FEE_PCT, notional,
            {"ratio": config.PULLBACK_RETRACE_PCT, "wait": config.LIMIT_ORDER_TTL_SEC}, config.MIN_AUTO_SCORE,
        ))

    async def cmd_auto_on(self) -> None:
        if self.auto:
            await self.tg.send_message("🤖 Авто-торговля уже включена.")
            return
        if not self.api.has_keys:
            await self.tg.send_message(
                f"❌ Нет API-ключей Bybit для режима {'LIVE' if self.live else 'DEMO'} — авто-торговля недоступна."
            )
            return
        if self.live:
            await self.tg.send_message(
                f"⚠️ <b>MAINNET:</b> бот будет сам открывать сделки на РЕАЛЬНЫЕ деньги "
                f"(${config.MARGIN_USDT * config.LEVERAGE:,.0f} на сделку). Включить авто-торговлю?",
                reply_markup=confirm_markup("auto_on"),
            )
            return
        await self._set_auto(True)

    async def _set_auto(self, value: bool) -> None:
        if value and not self.api.has_keys:
            await self.tg.send_message("❌ Нет API-ключей для текущего режима.")
            return
        self.store["auto"][self.mode_key] = value
        self._save_store()
        if not value:
            await self.tg.send_message("⏸ Авто-торговля <b>выключена</b>. Сигналы приходят с кнопкой «ВОЙТИ».")
            return
        kill = f"\n🛑 Kill-Switch сейчас активен — входы заблокированы до «Сброс»/нового дня." if self.kill_active() else ""
        await self.tg.send_message(
            f"🤖 Авто-торговля <b>включена</b> ({'MAINNET ⚠️' if self.live else 'DEMO'})\n"
            f"Сигнал, прошедший фильтры тренда и контекста, со скорингом ≥ {config.MIN_AUTO_SCORE}/100 "
            f"выставляется лимиткой на откате {config.PULLBACK_RETRACE_PCT * 100:.0f}% (ждём {config.LIMIT_ORDER_TTL_SEC}с).\n"
            f"Номинал ${config.MARGIN_USDT * config.LEVERAGE:,.0f} ({config.LEVERAGE}x), макс. позиций {config.MAX_POSITIONS}, "
            f"TP +{config.TP_PCT:g}% / SL за основание импульса ({config.SL_MIN_PCT:g}–{config.SL_MAX_PCT:g}%), "
            f"безубыток при +{config.BE_TRIGGER_PCT}%.\n"
            f"Kill-Switch: -{config.KILL_DAILY_LOSS_USDT:g} USDT за день или {config.KILL_CONSEC_STOPS} стопа подряд."
            f"{kill}"
        )

    async def cmd_auto_off(self) -> None:
        if not self.auto:
            await self.tg.send_message("Авто-торговля и так выключена.")
            return
        await self._set_auto(False)

    async def _auto_enter(self, sid: str, score: Dict[str, Any], sent: Optional[dict]) -> None:
        sig = self.signals[sid]
        if score["score"] < config.MIN_AUTO_SCORE:
            await self.tg.send_message(
                f"🤖 Авто-вход {html.escape(sig['symbol'])} пропущен: скоринг {score['score']}/100 "
                f"< {config.MIN_AUTO_SCORE}. Можно войти вручную кнопкой «ВОЙТИ»."
            )
            return
        chat_id = (sent or {}).get("chat", {}).get("id", self.tg.chat)
        message_id = (sent or {}).get("message_id")
        try:
            await self.enter_trade(sid, sig, chat_id, message_id, auto=True)
        except BybitError as e:
            await self.tg.send_message(f"❌ Авто-вход <b>{html.escape(sig['symbol'])}</b>: {html.escape(str(e))}")

    async def cmd_live_on(self) -> None:
        if self.live:
            await self.tg.send_message("🔴 LIVE (MAINNET) уже включён.")
            return
        if not (config.LIVE_API_KEY and config.LIVE_API_SECRET):
            await self.tg.send_message(
                "❌ Нет ключей Mainnet. Задайте переменные <code>BYBIT_LIVE_API_KEY</code> и "
                "<code>BYBIT_LIVE_API_SECRET</code> (ключи Demo на Mainnet не подходят)."
            )
            return
        await self.tg.send_message(
            f"⚠️ <b>Включить LIVE trading?</b>\nСделки пойдут на РЕАЛЬНЫЙ счёт Bybit: "
            f"${config.MARGIN_USDT * config.LEVERAGE:,.0f} номинал, {config.LEVERAGE}x. "
            f"Авто-торговля при переключении будет выключена.",
            reply_markup=confirm_markup("live_on"),
        )

    async def cmd_live_off(self) -> None:
        if not self.live:
            await self.tg.send_message("Уже работаем в DEMO.")
            return
        await self._switch_mode(False)

    async def _switch_mode(self, live: bool) -> None:
        async with self.entry_lock:
            if self.live == live:
                return
            if self.positions or self.pending or (self.api.has_keys and await self.api.get_positions()):
                await self.tg.send_message("❌ Есть открытые позиции — сначала закройте их, затем переключайте режим.")
                return
            prev = self.live
            self.api.set_mode(live)
            if not self.api.has_keys:
                self.api.set_mode(prev)
                await self.tg.send_message("❌ Нет API-ключей для выбранного режима.")
                return
            try:
                await self.api.get_positions()  # проверка, что ключи рабочие
            except BybitError as e:
                self.api.set_mode(prev)
                await self.tg.send_message(f"❌ Ключи не прошли проверку, режим не изменён: {html.escape(str(e))}")
                return

            self.live = live
            if live:
                self.store["auto"]["live"] = False  # в LIVE авто-торговлю всегда включают осознанно
            self._save_store()
            self.state = self._load_state()
            self.positions.clear()
            self.close_info.clear()
            self.signals.clear()
            self._ws_restart.set()                  # приватный WS переподключится с новыми ключами
        if live:
            await self.tg.send_message(
                "🔴 <b>LIVE (MAINNET) включён.</b> Авто-торговля выключена; позиции — кнопкой «ВОЙТИ». "
                "Режим не сохраняется: после рестарта бот вернётся в режим из USE_DEMO."
            )
        else:
            await self.tg.send_message(
                f"🟢 Режим <b>DEMO</b>. Авто-торговля: {'ВКЛ' if self.auto else 'выкл'}."
            )

    async def cmd_exited(self) -> None:
        """«Я вышел»: вы закрыли позицию вручную на бирже — синхронизируем состояние бота."""
        if not self.api.has_keys:
            await self.tg.send_message("❌ Нет API-ключей — синхронизировать нечего.")
            return
        open_pos = await self.api.get_positions()
        open_syms = {p["symbol"] for p in open_pos}
        gone = [s for s in list(self.positions) if s not in open_syms]
        for s in gone:
            await self.on_position_closed(s)   # запишет PnL и обновит Kill-Switch
        for p in open_pos:
            self._register_position(p["symbol"], p["side"], float(p["avgPrice"]), float(p["size"]))
        if open_pos:
            rows = [[{"text": f"🛑 Закрыть {p['symbol']}", "callback_data": f"closepos:{p['symbol']}"}] for p in open_pos]
            names = ", ".join(html.escape(p["symbol"]) for p in open_pos)
            await self.tg.send_message(
                f"🔄 Синхронизировано. На бирже всё ещё открыто: <b>{names}</b>.",
                reply_markup={"inline_keyboard": rows},
            )
        else:
            await self.tg.send_message(
                f"🔄 Синхронизировано: открытых позиций нет"
                f"{', снято с учёта: ' + ', '.join(html.escape(s) for s in gone) if gone else ''}."
            )

    async def cmd_reset(self) -> None:
        await self.tg.send_message(
            "♻️ <b>Сброс</b>: обнулить дневной PnL и счётчик стопов, снять Kill-Switch, очистить кулдауны и "
            "старые сигналы. История сделок, режим и авто-торговля не затрагиваются. Продолжить?",
            reply_markup=confirm_markup("reset"),
        )

    async def _do_reset(self) -> None:
        self.state.update({"date": self._today(), "pnl": 0.0, "consec": 0, "killed": False, "reason": ""})
        self._save_state()
        self.cooldowns.clear()
        self.signals.clear()
        await self.tg.send_message("♻️ Сброс выполнен: PnL за день 0, стопов 0, Kill-Switch снят, кулдауны очищены.")

    async def cmd_unlock(self) -> None:
        self.state.update({"killed": False, "reason": "", "consec": 0})
        self._save_state()
        await self.tg.send_message("🔓 Kill-Switch снят вручную (дневной PnL сохранён).")

    # ───────────── журнал сигналов (для бэктеста) ─────────────
    def _log_signal(
        self, sid: str, sig: Dict[str, Any], score: Dict[str, Any],
        impulse_start: float, impulse_peak: float, trend: Dict[str, Any],
    ) -> None:
        self.store["signals"].append({
            "id": sid, "ts": sig["ts"], "symbol": sig["symbol"], "side": sig["side"], "price": sig["price"],
            "impulse_start": impulse_start, "impulse_peak": impulse_peak,
            "score": score["score"], "run15": round(trend["run15"], 2), "ema_gap": round(trend["gap_pct"], 3),
            "entered": False, "mode": self.mode_key,
        })
        del self.store["signals"][:-500]
        self._save_store()

    def _mark_signal_entered(self, sid: str) -> None:
        for s in reversed(self.store["signals"]):
            if s["id"] == sid:
                s["entered"] = True
                self._save_store()
                return

    # ───────────── вход / выход ─────────────
    async def enter_trade(
        self, sid: str, sig: Dict[str, Any], chat_id: Any, message_id: Optional[int], auto: bool = False
    ) -> None:
        sym, side = sig["symbol"], sig["side"]
        send = self.tg.send_message

        if sig.get("mode") != self.mode_key:
            await send("⚠️ Сигнал создан в другом режиме (DEMO/LIVE) — вход отменён.")
            return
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
            if any(p["symbol"] == sym for p in open_pos) or sym in self.pending:
                await send(f"По {html.escape(sym)} уже есть позиция или ожидающий вход.")
                return
            if len(open_pos) + len(self.pending) >= config.MAX_POSITIONS:
                await send(f"Лимит позиций: {len(open_pos) + len(self.pending)}/{config.MAX_POSITIONS}. Вход отменён.")
                return

            await self._place_pullback(sid, sig, chat_id, message_id, auto)

    async def close_trade(self, sig: Dict[str, Any]) -> None:
        await self._close_symbol(sig["symbol"])

    async def _close_symbol(self, sym: str) -> None:
        """Закрывает позицию; если по монете ждёт лимитка на откате — снимает её."""
        p = self.pending.pop(sym, None)
        if p:
            try:
                await self.api.cancel_order(sym, p["order_id"])
            except BybitError as e:
                log.warning("cancel %s: %s", sym, e)
            info = await self.api.get_order(sym, p["order_id"])
            if not (info and float(info.get("cumExecQty") or 0) > 0):
                await self.tg.send_message(f"❎ {html.escape(sym)}: ордер на откате снят, позиции нет.")
                return
        await self.api.close_position_market(sym)
        await self.tg.send_message(f"🛑 {html.escape(sym)}: отправлен рыночный reduceOnly-ордер на закрытие.")

    # ───────────── вход лимиткой на откате ─────────────
    def _pullback_limit(self, sym: str, side: str, start: float, peak: float) -> float:
        raw = backtest.pullback_limit(side, start, peak, config.PULLBACK_RETRACE_PCT)
        return float(self.api.round_price(sym, raw))

    async def _place_pullback(
        self, sid: str, sig: Dict[str, Any], chat_id: Any, message_id: Optional[int], auto: bool
    ) -> None:
        sym, side = sig["symbol"], sig["side"]
        send = self.tg.send_message
        tk = await self.api.get_ticker(sym)
        ask, bid = float(tk["ask1Price"]), float(tk["bid1Price"])
        start, peak = float(sig["impulse_start"]), float(sig["impulse_peak"])
        cur = ask if side == "Buy" else bid
        # импульс уже полностью отыгран назад — входить в него незачем
        if (side == "Buy" and cur < start) or (side == "Sell" and cur > start):
            await send(f"⚪ {html.escape(sym)}: цена вернулась к началу импульса — вход на откате не нужен.")
            return
        limit = self._pullback_limit(sym, side, start, peak)
        sl_pct = ctx.stop_pct(side, limit, start)
        await self.api.setup_margin(sym, config.LEVERAGE)
        res = await self.api.place_limit_entry(
            sym, side, limit, config.LEVERAGE, config.MARGIN_USDT, sl_pct, config.TP_PCT
        )
        sig["entered"] = True
        self._mark_signal_entered(sid)
        p = {
            "order_id": res["order_id"], "side": side, "limit": res["limit_price"], "sid": sid, "qty": res["qty"],
            "auto": auto, "sl_pct": sl_pct, "deadline": time.time() + config.LIMIT_ORDER_TTL_SEC,
        }
        self.pending[sym] = p
        asyncio.create_task(self._watch_pending(sym, sig, res))
        side_txt = "LONG" if side == "Buy" else "SHORT"
        await send(
            f"{'🤖 АВТО: ' if auto else ''}⏳ <b>{side_txt} {html.escape(sym)}</b>: лимитка на откате "
            f"@ {self.api.fmt_price(sym, res['limit_price'])} (-{config.PULLBACK_RETRACE_PCT * 100:.0f}% от пика импульса)\n"
            f"Сейчас {self.api.fmt_price(sym, cur)} | ждём {config.LIMIT_ORDER_TTL_SEC}с, затем отмена\n"
            f"SL {self.api.fmt_price(sym, res['sl'])} (-{sl_pct:.2f}%) | TP {self.api.fmt_price(sym, res['tp'])} (+{config.TP_PCT:g}%)"
        )
        if message_id is not None:
            close_only = {"inline_keyboard": [[{"text": "🛑 СНЯТЬ / ЗАКРЫТЬ", "callback_data": f"close:{sid}"}]]}
            sig["markup"] = close_only
            await self.tg.edit_markup(chat_id, message_id, close_only)

    async def _watch_pending(self, sym: str, sig: Dict[str, Any], res: Dict[str, Any]) -> None:
        """Ждёт исполнения лимитки LIMIT_ORDER_TTL_SEC; не исполнилась — cancel; частично — отменяет остаток."""
        p = self.pending.get(sym)
        if not p:
            return
        oid, final = p["order_id"], None
        try:
            while time.time() < p["deadline"]:
                await asyncio.sleep(1.0)
                if self.pending.get(sym) is not p:      # снято кнопкой / режим сменили
                    return
                info = await self.api.get_order(sym, oid)
                if info and info.get("orderStatus") in ("Filled", "Cancelled", "Rejected", "Deactivated"):
                    final = info
                    break
            if final is None:                           # TTL вышел — снимаем (в т.ч. остаток частичного)
                try:
                    await self.api.cancel_order(sym, oid)
                except BybitError as e:
                    log.info("cancel %s: %s", sym, e)   # мог исполниться в последнюю секунду
                await asyncio.sleep(0.6)
                final = await self.api.get_order(sym, oid)
        except Exception:
            log.exception("watch_pending %s", sym)
        if self.pending.get(sym) is not p:
            return
        self.pending.pop(sym, None)

        filled = float((final or {}).get("cumExecQty") or 0)
        avg = float((final or {}).get("avgPrice") or 0) or res["limit_price"]
        if filled > 0:
            # позиция (полная или частичная) берётся на сопровождение: серверные SL/TP + авто-безубыток
            self._register_position(sym, p["side"], avg, filled, sig_id=p["sid"], auto=p["auto"], sl_pct=p["sl_pct"])
            partial = filled < p["qty"] * 0.999
            better = (sig["price"] - avg) / sig["price"] * 100 * (1 if p["side"] == "Buy" else -1)
            await self.tg.send_message(
                f"{'🤖 АВТО: ' if p['auto'] else ''}✅ <b>{html.escape(sym)}</b>: вход на откате исполнен"
                f"{' ЧАСТИЧНО (остаток отменён)' if partial else ''}\n"
                f"Qty {filled:g}{f' из {p['qty']:g}' if partial else ''} @ {avg:g} — на {better:.2f}% выгоднее цены сигнала\n"
                f"SL {self.api.fmt_price(sym, res['sl'])} | TP {self.api.fmt_price(sym, res['tp'])} | "
                f"безубыток при +{config.BE_TRIGGER_PCT}%"
            )
        else:
            await self.tg.send_message(
                f"⌛ <b>{html.escape(sym)}</b>: откат до {self.api.fmt_price(sym, res['limit_price'])} не случился "
                f"за {config.LIMIT_ORDER_TTL_SEC}с — ордер отменён, входа нет."
            )

    def _register_position(
        self, sym: str, side: str, entry: float, qty: float, sig_id: str = "", auto: bool = False,
        sl_pct: float = 0.0,
    ) -> None:
        cur = self.positions.get(sym)
        if cur:
            if not cur["be_done"]:
                cur["entry"], cur["qty"] = entry, qty
            if auto:
                cur["auto"] = True
            if sig_id:
                cur["sig"] = sig_id
            if sl_pct:
                cur["sl_pct"] = sl_pct
            return
        self.positions[sym] = {
            "side": side, "entry": entry, "qty": qty, "opened": time.time(),
            "be_done": False, "be_busy": False, "sig": sig_id, "auto": auto, "sl_pct": sl_pct,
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
            self._ws_restart.clear()
            if not self.api.has_keys:  # нет ключей текущего режима — ждём переключения
                try:
                    await asyncio.wait_for(self._ws_restart.wait(), 5)
                except asyncio.TimeoutError:
                    pass
                continue
            key, secret, url = self.api.key, self.api.secret, self.api.ws_private_url
            try:
                async with websockets.connect(url, ping_interval=None, open_timeout=15) as ws:
                    expires = self.api.now_ms() + 10_000
                    sign = hmac.new(secret.encode(), f"GET/realtime{expires}".encode(), hashlib.sha256).hexdigest()
                    await ws.send(json.dumps({"op": "auth", "args": [key, expires, sign]}))
                    pinger = asyncio.create_task(self._pinger(ws))
                    watcher = asyncio.create_task(self._close_on_restart(ws))
                    backoff = 1
                    try:
                        async for raw in ws:
                            try:
                                await self.on_private(ws, json.loads(raw))
                            except Exception:
                                log.exception("on_private")
                    finally:
                        pinger.cancel()
                        watcher.cancel()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning("Private WS: %s (реконнект через %dс)", e, backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 30)

    async def _close_on_restart(self, ws) -> None:
        """Закрывает приватный WS при смене режима, чтобы он переподключился с другими ключами."""
        await self._ws_restart.wait()
        await ws.close()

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
        if stop_type.upper() == "UNKNOWN":  # так Bybit помечает обычные ордера
            stop_type = ""
        pnl = 0.0
        pnl_known = False
        exit_px = 0.0
        for _ in range(3):  # запись closed-pnl появляется с небольшой задержкой
            await asyncio.sleep(1.2)
            try:
                rows = await self.api.get_closed_pnl(sym, 3)
            except BybitError as e:
                log.warning("closed-pnl %s: %s", sym, e)
                continue
            if rows and int(rows[0].get("updatedTime") or 0) >= int(pos["opened"] * 1000) - 5000:
                pnl = float(rows[0].get("closedPnl") or 0)
                exit_px = float(rows[0].get("avgExitPrice") or 0)
                pnl_known = True
                break

        # причина закрытия: по типу ордера, а если Bybit его не указал — по цене выхода
        sign = 1 if pos["side"] == "Buy" else -1
        move = (exit_px - pos["entry"]) / pos["entry"] * 100 * sign if exit_px > 0 and pos["entry"] > 0 else None
        if "TakeProfit" in stop_type:
            kind = "TP"
        elif "StopLoss" in stop_type:
            kind = "SL"
        elif info.get("link", "").startswith("close_"):
            kind = "MANUAL"
        elif move is not None and move >= config.TP_PCT * 0.85:
            kind = "TP"
        elif move is not None and move <= -(pos.get("sl_pct") or config.SL_MAX_PCT) * 0.85:
            kind = "SL"
        elif move is not None and pos["be_done"] and abs(move - config.BE_LOCK_PCT) <= 0.12:
            kind = "SL"
        else:
            kind = "OTHER"
        reason = {"TP": "Take-Profit", "MANUAL": "ручное закрытие", "OTHER": "закрыта"}.get(kind) or (
            "Stop-Loss" + (" (безубыток)" if pos["be_done"] else "")
        )

        self._roll_day()
        st = self.state
        st["pnl"] = round(st["pnl"] + pnl, 4)
        if kind == "SL" and pnl < 0:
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
                kill_msg = (
                    f"\n\n🛑 <b>KILL-SWITCH</b>: {html.escape(st['reason'])}. "
                    f"Торговля заблокирована до нового дня (UTC) или кнопки «Сброс» (/unlock)."
                )
        self._save_state()

        self.store["trades"].append({
            "ts": time.time(), "symbol": sym, "side": pos["side"], "entry": pos["entry"], "exit": exit_px,
            "pnl": pnl, "pnl_known": pnl_known, "kind": kind, "auto": bool(pos.get("auto")),
            "mode": self.mode_key, "dur": int(time.time() - pos["opened"]),
        })
        del self.store["trades"][:-1000]
        self._save_store()

        icon = "💰" if pnl > 0 else ("🩸" if pnl < 0 else "⚪")
        pnl_txt = f"{pnl:+.2f} USDT" if pnl_known else "н/д"
        await self.tg.send_message(
            f"{icon} <b>{html.escape(sym)}</b> закрыта: {reason}{' 🤖' if pos.get('auto') else ''}\n"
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
