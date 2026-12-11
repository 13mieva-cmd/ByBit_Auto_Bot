"""
inflow_scanner_v4_full.py
Telegram-сканер сигналов по правилам:
  Тренд H1 → Откат к EMA20 на M15 → Подтверждение → Вход.

Правила (зафиксированы):
  • Вселенная: Bybit USDT-перпетуалы — объём ≥ MIN_VOLUME, |Δ24ч| ≥ MIN_CHANGE_PCT, ATR% ≥ MIN_ATR_PCT
  • Направление: H1
      Лонг  — закрытие H1 выше EMA200 и EMA50 выше своего значения 5 свечей назад
      Шорт  — зеркально
  • Откат: на M15 цена касается EMA20 или уходит ниже/выше неё
  • Подтверждение: M15-свеча закрывается выше EMA20 и выше high предыдущей свечи (лонг)
  • Откат длится не более 8 свечей M15
  • Вход: на открытии следующей свечи (сигнал приходит после закрытия подтверждающей)
  • Стоп: минимум/максимум отката −/+ 0.15 × ATR(14) M15
  • Цель: фиксированные 2R
  • Риск: 0.25% депозита на сделку
  • Одновременно не больше одной «активной» идеи (по любому инструменту)
  • После дневного гипотетического убытка 1% — новые сигналы до конца дня не отправляются
  • Нет мартингейла, усреднения, частичных закрытий

Бот отслеживает активный сигнал по цене и закрывает его по TP/SL (гипотетически),
чтобы корректно считать дневной лимит.

Это инструмент для проверки гипотезы, а не торговый совет и не гарантия прибыли.
"""

import json
import os
import threading
import time
import traceback
from datetime import datetime, timezone, date
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import ccxt
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch
import numpy as np
import pandas as pd
import requests

CHART_DIR = Path("/tmp/inflow_charts")
CHART_DIR.mkdir(parents=True, exist_ok=True)

# ----------------------------- настройки -----------------------------
TG_TOKEN = os.getenv("TG_TOKEN", "").strip()
TG_CHAT = os.getenv("TG_CHAT", "").strip()
EXCHANGE = os.getenv("EXCHANGE", "bybit").strip()
BALANCE = float(os.getenv("BALANCE", "1000"))
RISK_PCT = float(os.getenv("RISK_PCT", "0.25"))
DAILY_LOSS_LIMIT_PCT = float(os.getenv("DAILY_LOSS_LIMIT_PCT", "1.0"))
HEARTBEAT_HOURS = float(os.getenv("HEARTBEAT_HOURS", "6"))
PORT = int(os.getenv("PORT", "10000"))

# Вселенная: ликвидные + активные (ходят) USDT-перпетуалы
MIN_VOLUME = float(os.getenv("MIN_VOLUME", "10000000"))    # 10 млн USDT суточный объём
TOP_N = int(os.getenv("TOP_N", "300"))                     # до 300 пар
MIN_CHANGE_PCT = float(os.getenv("MIN_CHANGE_PCT", "1.5")) # мин. |Δ| за 24ч, % — монета «в игре»
MIN_ATR_PCT = float(os.getenv("MIN_ATR_PCT", "0.35"))      # мин. ATR%/close на M15
# Дневной контекст: не лонгуем сливы, не шортим сильный памп против дня
LONG_MIN_DAY_PCT = float(os.getenv("LONG_MIN_DAY_PCT", "0.0"))   # лонг только если день ≥ 0%
SHORT_MAX_DAY_PCT = float(os.getenv("SHORT_MAX_DAY_PCT", "0.0")) # шорт только если день ≤ 0%
UNIVERSE_REFRESH_HOURS = 4

MAX_PULLBACK_BARS = 8
ATR_STOP_MULT = 0.15
RR_TARGET = 2.0
ACTIVE_HOURS = 18
PRICE_CHECK_SEC = 90
PENDING_TTL_SEC = 45 * 60   # сигнал без «Открыть» живёт 45 мин

# Фильтры ложных пробоев (false breakout)
FB_MAX_SWEEP_ATR = float(os.getenv("FB_MAX_SWEEP_ATR", "1.8"))     # прокол не глубже N×ATR
FB_MIN_WICK_ATR = float(os.getenv("FB_MIN_WICK_ATR", "0.40"))      # мин. фитиль sweep
FB_MIN_RECLAIM_ATR = float(os.getenv("FB_MIN_RECLAIM_ATR", "0.25")) # мин. возврат внутрь
FB_MAX_BARS_AFTER = int(os.getenv("FB_MAX_BARS_AFTER", "4"))       # reclaim не позже N свечей
FB_REQUIRE_VOL = os.getenv("FB_REQUIRE_VOL", "1").strip() == "1"   # объём на reclaim ≥ avg
FB_VOL_MULT = float(os.getenv("FB_VOL_MULT", "1.15"))
FB_REQUIRE_CLOSE_INSIDE = os.getenv("FB_REQUIRE_CLOSE_INSIDE", "1").strip() == "1"
FB_CONF_BODY_MIN = float(os.getenv("FB_CONF_BODY_MIN", "0.25"))    # тело conf ≥ N×ATR

# Радар зон стопов (кластеры) — выключается LIQ_ENABLED=0
LIQ_ENABLED = os.getenv("LIQ_ENABLED", "0").strip() == "1"
LIQ_MIN_TOUCHES = int(os.getenv("LIQ_MIN_TOUCHES", "3"))
LIQ_APPROACH_ATR = float(os.getenv("LIQ_APPROACH_ATR", "1.2"))
LIQ_CLUSTER_ATR = float(os.getenv("LIQ_CLUSTER_ATR", "0.35"))
LIQ_COOLDOWN_HOURS = float(os.getenv("LIQ_COOLDOWN_HOURS", "6"))
LIQ_MAX_ALERTS_PER_SCAN = int(os.getenv("LIQ_MAX_ALERTS_PER_SCAN", "2"))

# Ранний алерт «цена подходит» (до основного сигнала)
EARLY_ENABLED = os.getenv("EARLY_ENABLED", "1").strip() == "1"
EARLY_COOLDOWN_HOURS = float(os.getenv("EARLY_COOLDOWN_HOURS", "3"))
EARLY_MAX_PER_SCAN = int(os.getenv("EARLY_MAX_PER_SCAN", "3"))

# Order Book Imbalance (стакан)
OBI_ENABLED = os.getenv("OBI_ENABLED", "1").strip() == "1"
OBI_LEVELS = int(os.getenv("OBI_LEVELS", "15"))
OBI_MIN_LONG = float(os.getenv("OBI_MIN_LONG", "0.12"))     # лонг: биды сильнее
OBI_MAX_SHORT = float(os.getenv("OBI_MAX_SHORT", "-0.12"))  # шорт: аски сильнее
OBI_SOFT = os.getenv("OBI_SOFT", "0").strip() == "1"        # 1 = только в карточку

# Bybit Demo / исполнение (можно переключать кнопками в Telegram)
BYBIT_API_KEY = os.getenv("BYBIT_API_KEY", "").strip()
BYBIT_API_SECRET = os.getenv("BYBIT_API_SECRET", "").strip()
TRADE_ENABLED = os.getenv("TRADE_ENABLED", "0").strip() == "1"
AUTO_TRADE = os.getenv("AUTO_TRADE", "0").strip() == "1"
BYBIT_DEMO = os.getenv("BYBIT_DEMO", "1").strip() == "1"
LEVERAGE = int(float(os.getenv("LEVERAGE", "5")))
MARGIN_MODE = os.getenv("MARGIN_MODE", "isolated").strip()

# История закрытых сделок за сессию (для «Мои сделки»)
TRADE_HISTORY: list[dict] = []

# symbol -> day change % (обновляется с вселенной)
DAY_CHANGE: dict[str, float] = {}
# (symbol, side) -> last alert time
LIQ_SEEN: dict[tuple, float] = {}
EARLY_SEEN: dict[tuple, float] = {}

STATE = {
    "started": time.time(),
    "last_scan": None,
    "scans": 0,
    "signals_sent": 0,
    "liq_alerts": 0,
    "last_error": "",
    "active_signal": None,    # открытая пользователем сделка
    "pending_signal": None,   # сигнал ждёт кнопки «Открыть»
    "daily_pnl_r": 0.0,
    "daily_date": None,
    "closed_today": 0,
    "pairs": 0,
}


# ----------------------------- утилиты -----------------------------
def log(*a):
    print(datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"), *a, flush=True)


def send_telegram(text: str, reply_markup: dict | None = None) -> dict | None:
    """Отправляет сообщение. Возвращает result Telegram или None."""
    if not TG_TOKEN or not TG_CHAT:
        log("TG_TOKEN/TG_CHAT не заданы:\n" + text)
        return None
    payload = {"chat_id": TG_CHAT, "text": text[:4000]}
    if reply_markup is not None:
        payload["reply_markup"] = reply_markup
    for attempt in range(3):
        try:
            r = requests.post(
                f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage",
                json=payload,
                timeout=15,
            )
            if r.status_code == 200:
                return r.json().get("result")
            log("Telegram:", r.status_code, r.text[:200])
        except Exception as e:
            log("Telegram ошибка:", e)
        time.sleep(2 * (attempt + 1))
    return None


def send_telegram_photo(image_path: str, caption: str, reply_markup: dict | None = None) -> dict | None:
    """Отправляет фото с подписью (карточка + график)."""
    if not TG_TOKEN or not TG_CHAT:
        log("TG не задан, фото не отправлено")
        return None
    data = {"chat_id": TG_CHAT, "caption": caption[:1024]}
    if reply_markup is not None:
        data["reply_markup"] = json.dumps(reply_markup)
    for attempt in range(3):
        try:
            with open(image_path, "rb") as f:
                r = requests.post(
                    f"https://api.telegram.org/bot{TG_TOKEN}/sendPhoto",
                    data=data,
                    files={"photo": f},
                    timeout=30,
                )
            if r.status_code == 200:
                return r.json().get("result")
            log("Telegram photo:", r.status_code, r.text[:200])
        except Exception as e:
            log("Telegram photo ошибка:", e)
        time.sleep(2 * (attempt + 1))
    return None


def answer_callback(callback_id: str, text: str = "") -> None:
    if not TG_TOKEN:
        return
    try:
        requests.post(
            f"https://api.telegram.org/bot{TG_TOKEN}/answerCallbackQuery",
            json={"callback_query_id": callback_id, "text": text[:200], "show_alert": False},
            timeout=10,
        )
    except Exception as e:
        log("answerCallback:", e)


def signal_keyboard(kind: str = "pending") -> dict:
    """kind: pending → Открыть/Пропустить; active → Закрыть."""
    if kind == "active":
        return {
            "inline_keyboard": [[
                {"text": "🛑 Закрыть сделку", "callback_data": "trade_close"},
            ]]
        }
    return {
        "inline_keyboard": [[
            {"text": "✅ Открыть сделку", "callback_data": "trade_open"},
            {"text": "⏭ Пропустить", "callback_data": "trade_skip"},
        ]]
    }


def main_menu_keyboard() -> dict:
    """Постоянные кнопки управления ботом (как на скрине)."""
    return {
        "keyboard": [
            [{"text": "Статус"}, {"text": "Помощь"}],
            [{"text": "Мои сделки"}, {"text": "Я вышел"}],
            [{"text": "Подключить авто-торговлю"}, {"text": "Отключить авто-торговлю"}],
            [{"text": "Включить live trading"}, {"text": "Выключить live trading"}],
            [{"text": "Сброс"}],
        ],
        "resize_keyboard": True,
        "is_persistent": True,
    }


def reset_trade_exchange():
    """Сброс кэша trade-клиента (после смены DEMO/LIVE)."""
    global _TRADE_EX
    _TRADE_EX = None


# ----------------------------- индикаторы -----------------------------
def ema(series: pd.Series, n: int) -> pd.Series:
    return series.ewm(span=n, adjust=False).mean()


def true_range(df: pd.DataFrame) -> pd.Series:
    pc = df["close"].shift()
    return pd.concat(
        [df["high"] - df["low"], (df["high"] - pc).abs(), (df["low"] - pc).abs()],
        axis=1,
    ).max(axis=1)


def atr(df: pd.DataFrame, n: int = 14) -> pd.Series:
    return true_range(df).ewm(alpha=1 / n, adjust=False).mean()


def add_indicators(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df["ema20"] = ema(df["close"], 20)
    df["ema50"] = ema(df["close"], 50)
    df["ema200"] = ema(df["close"], 200)
    df["atr"] = atr(df, 14)
    df["vol_ma"] = df["volume"].rolling(20).mean()
    return df


# ----------------------------- данные -----------------------------
def fetch_df(ex, symbol: str, timeframe: str, limit: int = 300) -> pd.DataFrame:
    raw = ex.fetch_ohlcv(symbol, timeframe=timeframe, limit=limit)
    df = pd.DataFrame(raw, columns=["ts", "open", "high", "low", "close", "volume"])
    df = df.iloc[:-1]  # убираем незакрытую свечу
    return add_indicators(df).dropna().reset_index(drop=True)


def fetch_last_price(ex, symbol: str) -> float | None:
    try:
        t = ex.fetch_ticker(symbol)
        price = t.get("last") or t.get("close") or t.get("mark")
        return float(price) if price is not None else None
    except Exception as e:
        log(f"Цена {symbol} недоступна: {e}")
        return None


def _book_wall(levels: list, side: str, mult: float = 3.0) -> dict | None:
    """Крупная стенка: объём уровня >> медианы по стороне."""
    if len(levels) < 5:
        return None
    vols = [float(x[1]) for x in levels]
    med = float(np.median(vols))
    if med <= 0:
        return None
    best_i, best_v = -1, 0.0
    for i, (px, vol) in enumerate(levels):
        v = float(vol)
        if v > best_v and v >= med * mult:
            best_i, best_v = i, v
    if best_i < 0:
        return None
    return {
        "side": side,
        "price": float(levels[best_i][0]),
        "vol": best_v,
        "vs_median": best_v / med,
        "level_idx": best_i,
    }


def trade_flow_imbalance(ex, symbol: str, limit: int = 80) -> dict | None:
    """
    Поток сделок: доля агрессивных покупок/продаж (taker).
    TFI = (buy_vol - sell_vol) / (buy_vol + sell_vol)
    """
    try:
        trades = ex.fetch_trades(symbol, limit=limit)
        if not trades:
            return None
        buy_v = sell_v = 0.0
        for t in trades:
            amt = float(t.get("amount") or 0)
            side = (t.get("side") or "").lower()
            # ccxt: side = taker side
            if side == "buy":
                buy_v += amt
            elif side == "sell":
                sell_v += amt
        total = buy_v + sell_v
        if total <= 0:
            return None
        return {
            "tfi": (buy_v - sell_v) / total,
            "buy_vol": buy_v,
            "sell_vol": sell_v,
            "n": len(trades),
        }
    except Exception as e:
        log(f"Сделки {symbol}: {str(e)[:80]}")
        return None


def analyze_microstructure(ex, symbol: str, levels: int = OBI_LEVELS) -> dict | None:
    """
    Микроструктура рынка:
      • OBI — перекос стакана
      • spread — ширина спреда
      • microprice — цена с весом объёмов best bid/ask
      • walls — крупные стенки в стакане
      • TFI — перекос потока сделок (taker)
      • score −1..+1 — сводный микро-bias
    """
    try:
        ob = ex.fetch_order_book(symbol, limit=max(levels, 10))
        bids = ob.get("bids") or []
        asks = ob.get("asks") or []
        if not bids or not asks:
            return None

        bid_vol = sum(float(x[1]) for x in bids[:levels])
        ask_vol = sum(float(x[1]) for x in asks[:levels])
        total = bid_vol + ask_vol
        if total <= 0:
            return None

        obi = (bid_vol - ask_vol) / total
        best_bid = float(bids[0][0])
        best_ask = float(asks[0][0])
        bb_vol = float(bids[0][1])
        ba_vol = float(asks[0][1])
        mid = (best_bid + best_ask) / 2
        spread_bps = (best_ask - best_bid) / mid * 10000 if mid > 0 else 0.0
        # microprice: ближе к стороне с меньшим объёмом (давление)
        micro = (best_ask * bb_vol + best_bid * ba_vol) / (bb_vol + ba_vol) if (bb_vol + ba_vol) > 0 else mid
        micro_bias = (micro - mid) / mid * 10000 if mid > 0 else 0.0  # bps к mid

        wall_bid = _book_wall(bids[:levels], "bid")
        wall_ask = _book_wall(asks[:levels], "ask")

        flow = trade_flow_imbalance(ex, symbol)
        tfi = flow["tfi"] if flow else None

        # Сводный score: 60% OBI + 40% TFI (если есть)
        if tfi is not None:
            score = 0.6 * obi + 0.4 * tfi
        else:
            score = obi

        return {
            "obi": obi,
            "tfi": tfi,
            "score": score,
            "bid_vol": bid_vol,
            "ask_vol": ask_vol,
            "best_bid": best_bid,
            "best_ask": best_ask,
            "spread_bps": spread_bps,
            "microprice": micro,
            "micro_bias_bps": micro_bias,
            "wall_bid": wall_bid,
            "wall_ask": wall_ask,
            "levels": levels,
            "flow_n": flow["n"] if flow else 0,
        }
    except Exception as e:
        log(f"Микроструктура {symbol}: {str(e)[:100]}")
        return None


def order_book_imbalance(ex, symbol: str, levels: int = OBI_LEVELS) -> dict | None:
    """Обратная совместимость: обёртка над analyze_microstructure."""
    return analyze_microstructure(ex, symbol, levels)


def obi_allows(side_dir: int, obi: float | None) -> bool:
    """Фильтр направления по перекосу стакана. None = данных нет → не режем."""
    if not OBI_ENABLED or OBI_SOFT or obi is None:
        return True
    if side_dir == 1:
        return obi >= OBI_MIN_LONG
    if side_dir == -1:
        return obi <= OBI_MAX_SHORT
    return True


def micro_allows(side_dir: int, ms: dict | None) -> bool:
    """Фильтр по сводному micro-score (OBI+TFI)."""
    if not OBI_ENABLED or OBI_SOFT or not ms:
        return True
    score = ms.get("score")
    if score is None:
        return True
    if side_dir == 1:
        return score >= OBI_MIN_LONG * 0.85
    if side_dir == -1:
        return score <= OBI_MAX_SHORT * 0.85
    return True


def obi_label(obi: float | None) -> str:
    if obi is None:
        return "стакан: н/д"
    if obi >= 0.25:
        return f"стакан: сильные биды ({obi:+.2f})"
    if obi >= 0.12:
        return f"стакан: биды чуть сильнее ({obi:+.2f})"
    if obi <= -0.25:
        return f"стакан: сильные аски ({obi:+.2f})"
    if obi <= -0.12:
        return f"стакан: аски чуть сильнее ({obi:+.2f})"
    return f"стакан: баланс ({obi:+.2f})"


def fmt_microstructure(ms: dict | None) -> str:
    """Короткий блок микроструктуры для карточки."""
    if not ms:
        return "Микроструктура: н/д"
    lines = []
    lines.append(obi_label(ms.get("obi")))
    tfi = ms.get("tfi")
    if tfi is not None:
        if tfi >= 0.15:
            lines.append(f"поток: агрессивные покупки ({tfi:+.2f})")
        elif tfi <= -0.15:
            lines.append(f"поток: агрессивные продажи ({tfi:+.2f})")
        else:
            lines.append(f"поток: смешанный ({tfi:+.2f})")
    sp = ms.get("spread_bps")
    if sp is not None:
        lines.append(f"спред {sp:.1f} bps")
    mb = ms.get("micro_bias_bps")
    if mb is not None and abs(mb) >= 0.5:
        direction = "вверх" if mb > 0 else "вниз"
        lines.append(f"microprice тянет {direction} ({mb:+.1f} bps)")
    wb, wa = ms.get("wall_bid"), ms.get("wall_ask")
    if wb:
        lines.append(f"стена бидов ×{wb['vs_median']:.1f} около {wb['price']:.6g}")
    if wa:
        lines.append(f"стена асков ×{wa['vs_median']:.1f} около {wa['price']:.6g}")
    sc = ms.get("score")
    if sc is not None:
        lines.append(f"micro-score {sc:+.2f}")
    return " | ".join(lines)


def _ticker_day_change(t: dict) -> float:
    ch = t.get("percentage")
    if ch is not None:
        return float(ch)
    last = t.get("last") or t.get("close")
    open_ = t.get("open")
    if last and open_ and open_ > 0:
        return (float(last) - float(open_)) / float(open_) * 100
    return 0.0


def get_universe(
    ex,
    min_volume: float = MIN_VOLUME,
    top_n: int = TOP_N,
    min_change_pct: float = MIN_CHANGE_PCT,
) -> list[str]:
    """
    Активные USDT-перпетуалы:
      • quoteVolume >= min_volume
      • |Δ24ч| >= min_change_pct  (монета в игре, не стоит)
    Заполняет DAY_CHANGE[symbol] = изменение за 24ч в %.
    """
    global DAY_CHANGE
    ex.load_markets()
    tickers = ex.fetch_tickers()
    rows = []
    day_map: dict[str, float] = {}
    for sym, t in tickers.items():
        m = ex.markets.get(sym)
        if not m or not m.get("swap") or m.get("quote") != "USDT" or not m.get("active", True):
            continue
        vol = t.get("quoteVolume") or 0
        if vol < min_volume:
            continue
        ch = _ticker_day_change(t)
        if abs(ch) < min_change_pct:
            continue
        day_map[sym] = ch
        rows.append((sym, vol, ch))

    rows.sort(key=lambda x: x[1], reverse=True)
    selected = rows[:top_n]
    DAY_CHANGE = {s: ch for s, _, ch in selected}
    return [s for s, _, _ in selected]


def day_bias_ok(side_dir: int, day_pct: float | None) -> bool:
    """
    Лонг — только если монета сегодня не в сливе (день >= LONG_MIN_DAY_PCT).
    Шорт — только если монета сегодня не в сильном пампе (день <= SHORT_MAX_DAY_PCT).
    Локальный сетап на M15 не перебивает дневной контекст.
    """
    if day_pct is None:
        return False
    if side_dir == 1:
        return day_pct >= LONG_MIN_DAY_PCT
    if side_dir == -1:
        return day_pct <= SHORT_MAX_DAY_PCT
    return False


# ----------------------------- логика стратегии -----------------------------
def h1_trend(df_h1: pd.DataFrame) -> int:
    """+1 лонг, -1 шорт, 0 — нет тренда."""
    if len(df_h1) < 10:
        return 0
    r = df_h1.iloc[-1]
    ema50_5ago = df_h1["ema50"].iloc[-6]

    if r.close > r.ema200 and r.ema50 > ema50_5ago:
        return 1
    if r.close < r.ema200 and r.ema50 < ema50_5ago:
        return -1
    return 0


def _vol_ok(row) -> bool:
    if not FB_REQUIRE_VOL:
        return True
    vm = float(row.vol_ma) if row.vol_ma and not (row.vol_ma != row.vol_ma) else 0
    if vm <= 0:
        return True
    return float(row.volume) >= FB_VOL_MULT * vm


def find_pullback_signal(df_m15: pd.DataFrame, trend: int) -> dict | None:
    """
    Liquidity sweep + фильтры ложного пробоя:
      1) Прокол локального экстремума с фитилём (снятие стопов)
      2) Глубина прокола ограничена (не «настоящий» трендовый пробой)
      3) Быстрый reclaim внутрь (1..FB_MAX_BARS_AFTER свечей)
      4) Подтверждение: close обратно за EMA20 и за prev high/low
      5) Тело подтверждающей свечи не микроскопическое
      6) Опционально: объём на reclaim ≥ средний
      7) Close conf не продолжает пробой (остаётся «внутри» структуры)
    """
    if trend == 0 or len(df_m15) < MAX_PULLBACK_BARS + 12:
        return None

    conf = df_m15.iloc[-1]
    prev = df_m15.iloc[-2]
    atr_val = float(conf.atr)
    if atr_val <= 0:
        return None

    atr_pct = atr_val / float(conf.close) * 100
    if atr_pct < MIN_ATR_PCT:
        return None

    conf_body = abs(float(conf.close) - float(conf.open))
    if conf_body < FB_CONF_BODY_MIN * atr_val:
        return None  # слабое подтверждение

    # окно: sweep + reclaim, conf — отдельно
    window = df_m15.iloc[-(MAX_PULLBACK_BARS + 2):-1]
    if len(window) < 3:
        return None

    if trend == 1:  # LONG
        if not (float(conf.close) > float(conf.ema20) and float(conf.close) > float(prev.high)):
            return None
        if float(conf.close) < float(conf.open):
            return None  # conf должна быть бычьей

        best = None  # (j, sweep_low, level, depth_atr)
        for j in range(1, len(window)):
            row = window.iloc[j]
            prior = window.iloc[max(0, j - 6):j]
            if len(prior) < 2:
                continue
            level = float(prior["low"].min())
            sweep_low = float(row.low)
            if sweep_low >= level:
                continue
            if sweep_low > float(row.ema20) and sweep_low > level:
                continue

            depth = level - sweep_low
            depth_atr = depth / atr_val
            if depth_atr < 0.15 or depth_atr > FB_MAX_SWEEP_ATR:
                continue  # слишком мелкий шум или слишком глубокий = не false break

            wick = float(min(row.open, row.close) - row.low)
            if wick < FB_MIN_WICK_ATR * atr_val:
                continue

            # reclaim: close вернулся выше level в пределах N свечей (включая sweep-бар)
            reclaimed = False
            reclaim_i = None
            for k in range(j, min(j + 1 + FB_MAX_BARS_AFTER, len(window))):
                rr = window.iloc[k]
                if float(rr.close) >= level + FB_MIN_RECLAIM_ATR * atr_val * 0.5:
                    if float(rr.close) > float(rr.low) + FB_MIN_RECLAIM_ATR * atr_val * 0.3:
                        reclaimed = True
                        reclaim_i = k
                        break
            if not reclaimed:
                continue

            # close sweep-бара не должен закрыться сильно ниже level (настоящий пробой)
            if FB_REQUIRE_CLOSE_INSIDE and float(row.close) < level - 0.35 * atr_val:
                # допустимо, если следующая сразу вернула
                if reclaim_i == j:
                    continue

            if best is None or depth_atr < best[3]:
                best = (j, sweep_low, level, depth_atr, reclaim_i)

        if best is None:
            return None
        j, sweep_low, level, depth_atr, reclaim_i = best

        # объём на reclaim / conf
        rec_row = window.iloc[reclaim_i] if reclaim_i is not None else conf
        if not _vol_ok(rec_row) and not _vol_ok(conf):
            return None

        # conf не проваливается снова под level
        if float(conf.low) < sweep_low:
            return None
        if float(conf.close) < level:
            return None

        stop = sweep_low - ATR_STOP_MULT * atr_val
        entry = float(conf.close)
        risk = entry - stop
        if risk <= 0 or risk / entry > 0.04:
            return None
        tp = entry + RR_TARGET * risk
        bars = len(window) - j

        return {
            "side": "LONG",
            "dir": 1,
            "entry": entry,
            "stop": stop,
            "tp": tp,
            "risk": risk,
            "pullback_extreme": sweep_low,
            "sweep_level": sweep_low,
            "break_level": level,
            "sweep_depth_atr": depth_atr,
            "bars": max(1, bars),
            "atr": atr_val,
            "ts": int(conf.ts),
            "setup": "liquidity_sweep_fb",
        }

    # SHORT
    if not (float(conf.close) < float(conf.ema20) and float(conf.close) < float(prev.low)):
        return None
    if float(conf.close) > float(conf.open):
        return None

    best = None
    for j in range(1, len(window)):
        row = window.iloc[j]
        prior = window.iloc[max(0, j - 6):j]
        if len(prior) < 2:
            continue
        level = float(prior["high"].max())
        sweep_high = float(row.high)
        if sweep_high <= level:
            continue

        depth = sweep_high - level
        depth_atr = depth / atr_val
        if depth_atr < 0.15 or depth_atr > FB_MAX_SWEEP_ATR:
            continue

        wick = float(row.high - max(row.open, row.close))
        if wick < FB_MIN_WICK_ATR * atr_val:
            continue

        reclaimed = False
        reclaim_i = None
        for k in range(j, min(j + 1 + FB_MAX_BARS_AFTER, len(window))):
            rr = window.iloc[k]
            if float(rr.close) <= level - FB_MIN_RECLAIM_ATR * atr_val * 0.5:
                if float(rr.high) - float(rr.close) >= FB_MIN_RECLAIM_ATR * atr_val * 0.3 or float(rr.close) < level:
                    reclaimed = True
                    reclaim_i = k
                    break
        if not reclaimed:
            continue

        if FB_REQUIRE_CLOSE_INSIDE and float(row.close) > level + 0.35 * atr_val:
            if reclaim_i == j:
                continue

        if best is None or depth_atr < best[3]:
            best = (j, sweep_high, level, depth_atr, reclaim_i)

    if best is None:
        return None
    j, sweep_high, level, depth_atr, reclaim_i = best
    rec_row = window.iloc[reclaim_i] if reclaim_i is not None else conf
    if not _vol_ok(rec_row) and not _vol_ok(conf):
        return None
    if float(conf.high) > sweep_high:
        return None
    if float(conf.close) > level:
        return None

    stop = sweep_high + ATR_STOP_MULT * atr_val
    entry = float(conf.close)
    risk = stop - entry
    if risk <= 0 or risk / entry > 0.04:
        return None
    tp = entry - RR_TARGET * risk
    bars = len(window) - j

    return {
        "side": "SHORT",
        "dir": -1,
        "entry": entry,
        "stop": stop,
        "tp": tp,
        "risk": risk,
        "pullback_extreme": sweep_high,
        "sweep_level": sweep_high,
        "break_level": level,
        "sweep_depth_atr": depth_atr,
        "bars": max(1, bars),
        "atr": atr_val,
        "ts": int(conf.ts),
        "setup": "liquidity_sweep_fb",
    }


def find_early_approach(df_m15: pd.DataFrame, trend: int) -> dict | None:
    """
    Раннее предупреждение: тренд есть, цена подходит к EMA20 / зоне возможного sweep,
    но полного подтверждения ещё нет.
    """
    if trend == 0 or len(df_m15) < 30:
        return None
    r = df_m15.iloc[-1]
    prev = df_m15.iloc[-2]
    atr_val = float(r.atr)
    if atr_val <= 0:
        return None
    atr_pct = atr_val / float(r.close) * 100
    if atr_pct < MIN_ATR_PCT * 0.8:
        return None

    price = float(r.close)
    ema20 = float(r.ema20)
    dist = abs(price - ema20)

    # уже полный сигнал — early не нужен (его поймает find_pullback)
    if trend == 1 and price > ema20 and price > float(prev.high) and float(r.low) <= ema20 * 1.002:
        return None
    if trend == -1 and price < ema20 and price < float(prev.low) and float(r.high) >= ema20 * 0.998:
        return None

    if trend == 1:
        # цена над EMA50-ish трендом, подходит к EMA20 сверху или касается
        if price < ema20 - 0.15 * atr_val:
            return None  # уже глубоко под — не «подход»
        if dist > 1.1 * atr_val:
            return None  # ещё далеко
        if float(r.ema20) < float(r.ema50):
            return None
        # намёк на давление вниз к зоне
        recent_low = float(df_m15["low"].iloc[-6:].min())
        return {
            "side": "LONG",
            "dir": 1,
            "price": price,
            "ema20": ema20,
            "dist_atr": dist / atr_val,
            "zone": recent_low,
            "atr": atr_val,
            "ts": int(r.ts),
            "note": "цена подходит к EMA20 / зоне стопов снизу",
        }

    # SHORT
    if price > ema20 + 0.15 * atr_val:
        return None
    if dist > 1.1 * atr_val:
        return None
    if float(r.ema20) > float(r.ema50):
        return None
    recent_high = float(df_m15["high"].iloc[-6:].max())
    return {
        "side": "SHORT",
        "dir": -1,
        "price": price,
        "ema20": ema20,
        "dist_atr": dist / atr_val,
        "zone": recent_high,
        "atr": atr_val,
        "ts": int(r.ts),
        "note": "цена подходит к EMA20 / зоне стопов сверху",
    }


def fmt_early_warning(symbol: str, early: dict, day_pct: float | None) -> str:
    base = symbol.split("/")[0]
    side = early["side"]
    emoji = "👀🟢" if side == "LONG" else "👀🔴"
    day_s = f"{day_pct:+.2f}%" if day_pct is not None else "н/д"
    return (
        f"{emoji}  ВНИМАНИЕ · ЦЕНА ПОДХОДИТ\n"
        f"{'━' * 28}\n"
        f"{base}USDT  ·  возможен {side}\n"
        f"День: {day_s}\n"
        f"\n"
        f"• {early['note']}\n"
        f"• Цена ≈ {_fmt_price(early['price'])}\n"
        f"• EMA20 ≈ {_fmt_price(early['ema20'])}\n"
        f"• До зоны: {early['dist_atr']:.2f} ATR\n"
        f"• Ориентир зоны: {_fmt_price(early['zone'])}\n"
        f"\n"
        f"Это ещё НЕ вход. Ждите снятие ликвидности\n"
        f"и основную карточку с кнопками Открыть/Пропустить.\n"
        f"⚠️ Наблюдение, не сигнал."
    )


def render_early_chart(df_m15: pd.DataFrame, symbol: str, early: dict) -> str | None:
    """График подхода: свечи, EMA, зона."""
    try:
        n = min(40, len(df_m15))
        d = df_m15.iloc[-n:].reset_index(drop=True)
        base = symbol.split("/")[0]
        fig, ax = plt.subplots(figsize=(10, 4.8), dpi=120)
        fig.patch.set_facecolor("#0e1117")
        ax.set_facecolor("#0e1117")
        for i, r in d.iterrows():
            o, h, l, c = float(r.open), float(r.high), float(r.low), float(r.close)
            color = "#26a69a" if c >= o else "#ef5350"
            ax.plot([i, i], [l, h], color=color, linewidth=1.0)
            lo, hi = min(o, c), max(o, c)
            if hi - lo < 1e-12:
                hi = lo + 1e-12
            ax.add_patch(plt.Rectangle((i - 0.3, lo), 0.6, hi - lo, facecolor=color, edgecolor=color))
        x = range(len(d))
        ax.plot(x, d["ema20"], color="#42a5f5", linewidth=1.2, label="EMA20")
        ax.plot(x, d["ema50"], color="#ab47bc", linewidth=1.0, label="EMA50")
        ax.axhline(early["price"], color="#ffee58", linestyle="--", linewidth=1.2, label="Цена")
        ax.axhline(early["ema20"], color="#42a5f5", linestyle=":", linewidth=1.0)
        ax.axhline(early["zone"], color="#ffa726", linestyle="-", linewidth=1.1, label="Зона")
        ax.set_title(f"{base}USDT · ПОДХОД · {early['side']}", color="white", fontsize=12)
        ax.tick_params(colors="#aaa", labelsize=8)
        for sp in ax.spines.values():
            sp.set_color("#333")
        ax.legend(loc="upper left", fontsize=7, facecolor="#1a1d24", labelcolor="white", edgecolor="#333")
        ax.grid(True, color="#222", linewidth=0.5)
        path = str(CHART_DIR / f"early_{base}_{early['side']}_{early['ts']}.png")
        fig.tight_layout()
        fig.savefig(path, facecolor=fig.get_facecolor())
        plt.close(fig)
        return path
    except Exception as e:
        log("early chart:", e)
        try:
            plt.close("all")
        except Exception:
            pass
        return None


def scan_early_warnings(ex, symbols: list[str]) -> list[tuple]:
    """Ищет подходы до основного сигнала. Не блокирует pending/active."""
    if not EARLY_ENABLED:
        return []
    now = time.time()
    out = []
    for symbol in symbols:
        key_check = None
        try:
            df_h1 = fetch_df(ex, symbol, "1h", limit=80)
            df_m15 = fetch_df(ex, symbol, "15m", limit=80)
        except Exception:
            continue
        trend = h1_trend(df_h1)
        if trend == 0:
            continue
        day_pct = DAY_CHANGE.get(symbol)
        if not day_bias_ok(trend, day_pct):
            continue
        # если уже полный сетап — early не шлём
        if find_pullback_signal(df_m15, trend) is not None:
            continue
        early = find_early_approach(df_m15, trend)
        if not early:
            continue
        key = (symbol, early["side"])
        if now - EARLY_SEEN.get(key, 0) < EARLY_COOLDOWN_HOURS * 3600:
            continue
        early["day_pct"] = day_pct
        early["chart_path"] = render_early_chart(df_m15, symbol, early)
        out.append((symbol, early))
    out.sort(key=lambda x: x[1]["dist_atr"])
    return out[:EARLY_MAX_PER_SCAN]


def position_size(entry: float, stop: float) -> float:
    risk_usdt = BALANCE * (RISK_PCT / 100.0)
    stop_dist = abs(entry - stop)
    if stop_dist <= 0:
        return 0.0
    return risk_usdt / stop_dist


# ----------------------------- управление активным сигналом -----------------------------
def reset_daily_if_needed():
    today = date.today()
    if STATE["daily_date"] != today:
        STATE["daily_date"] = today
        STATE["daily_pnl_r"] = 0.0
        STATE["closed_today"] = 0
        log("Новый торговый день UTC — дневной PnL сброшен")


def is_daily_limit_hit() -> bool:
    reset_daily_if_needed()
    # Лимит в R: 1% депозита при риске 0.25% = 4R
    max_loss_r = DAILY_LOSS_LIMIT_PCT / RISK_PCT
    return STATE["daily_pnl_r"] <= -max_loss_r


def is_signal_active() -> bool:
    return STATE["active_signal"] is not None


def is_pending() -> bool:
    p = STATE.get("pending_signal")
    if not p:
        return False
    if time.time() - p.get("sent_at", 0) > PENDING_TTL_SEC:
        STATE["pending_signal"] = None
        return False
    return True


def clear_pending():
    STATE["pending_signal"] = None


def mark_signal_pending(sig: dict):
    STATE["pending_signal"] = {
        **sig,
        "sent_at": time.time(),
    }


# ----------------------------- Bybit Demo / торговля -----------------------------
_TRADE_EX = None


def get_trade_exchange():
    """
    Биржа для ордеров. Public-скан — mainnet без ключей.
    Demo: api-demo.bybit.com + ключ, созданный В Demo Trading.
    """
    global _TRADE_EX
    if _TRADE_EX is not None:
        return _TRADE_EX
    if not BYBIT_API_KEY or not BYBIT_API_SECRET:
        return None
    ex = ccxt.bybit({
        "apiKey": BYBIT_API_KEY,
        "secret": BYBIT_API_SECRET,
        "enableRateLimit": True,
        "options": {
            "defaultType": "swap",
            "defaultSubType": "linear",
            "accountType": "unified",
        },
    })
    if BYBIT_DEMO:
        try:
            if hasattr(ex, "enable_demo_trading"):
                ex.enable_demo_trading(True)
            # жёстко фиксируем demo host (на случай старого ccxt)
            api = dict(ex.urls.get("api") or {})
            for k, v in list(api.items()):
                if isinstance(v, str) and "bybit.com" in v:
                    api[k] = v.replace("api.bybit.com", "api-demo.bybit.com").replace(
                        "api-testnet.bybit.com", "api-demo.bybit.com"
                    )
            ex.urls["api"] = api
            log("Trade API host: DEMO (api-demo.bybit.com)")
        except Exception as e:
            log("enable_demo_trading:", e)
    else:
        log("Trade API host: LIVE")
    _TRADE_EX = ex
    return _TRADE_EX


def _bybit_err_hint(err: str) -> str:
    e = err.lower()
    if "10005" in err or "permission denied" in e:
        return (
            "10005: нет права на ордер. Ключ должен быть создан В Demo Trading, "
            "режим «Чтение и запись», галочки Контракт→Ордера и Позиции. "
            "Пересоздай ключ, заново вставь KEY/SECRET в Railway, Redeploy."
        )
    if "10003" in err or "invalid" in e and "key" in e:
        return "10003: ключ не подходит к домену (mainnet-ключ на demo или наоборот)."
    if "10001" in err or "too small" in e or "min" in e:
        return "Слишком маленький объём — увеличь BALANCE или RISK_PCT."
    return err[:220]


def _resolve_symbol(ex, symbol: str) -> str:
    """Приводит символ к тому, что есть на trade-бирже."""
    try:
        ex.load_markets()
        if symbol in ex.markets:
            return symbol
        # LINK/USDT → LINK/USDT:USDT
        if ":USDT" not in symbol and symbol.endswith("/USDT"):
            alt = symbol + ":USDT"
            if alt in ex.markets:
                return alt
        if symbol.endswith(":USDT"):
            alt = symbol.replace(":USDT", "")
            if alt in ex.markets:
                return alt
    except Exception as e:
        log("resolve symbol:", e)
    return symbol


def _amount_for_signal(ex, symbol: str, sig: dict) -> float:
    qty = position_size(sig["entry"], sig["stop"])
    try:
        m = ex.market(symbol)
        min_amt = float((m.get("limits") or {}).get("amount", {}).get("min") or 0)
        qty = float(ex.amount_to_precision(symbol, qty))
        if min_amt and qty < min_amt:
            qty = float(ex.amount_to_precision(symbol, min_amt))
    except Exception:
        qty = float(f"{qty:.6f}")
    return max(qty, 0.0)


def open_exchange_trade(sig: dict) -> dict:
    """Market-вход на Bybit Demo/Live + SL/TP (best effort)."""
    if not TRADE_ENABLED:
        return {"ok": False, "msg": "TRADE_ENABLED=0 — только сигнал, без ордера"}
    ex = get_trade_exchange()
    if ex is None:
        return {"ok": False, "msg": "Нет BYBIT_API_KEY / BYBIT_API_SECRET"}

    symbol = _resolve_symbol(ex, sig["symbol"])
    side = "buy" if sig["dir"] == 1 else "sell"
    amount = _amount_for_signal(ex, symbol, sig)
    if amount <= 0:
        return {"ok": False, "msg": "Объём = 0 после округления"}

    # префлайт: баланс (сразу видно 10003/10005)
    try:
        bal = ex.fetch_balance()
        usdt = (bal.get("USDT") or {}).get("free")
        log(f"Demo balance USDT free={usdt}")
    except Exception as e:
        return {"ok": False, "msg": _bybit_err_hint(str(e))}

    base_params = {
        "category": "linear",
        "positionIdx": 0,  # one-way mode
    }

    try:
        try:
            ex.set_leverage(LEVERAGE, symbol, {"category": "linear"})
        except Exception as e:
            log("set_leverage:", str(e)[:140])

        order = None
        last_err = None
        # 1) market + SL/TP в одном запросе
        try:
            params = {
                **base_params,
                "stopLoss": str(sig["stop"]),
                "takeProfit": str(sig["tp"]),
            }
            order = ex.create_order(symbol, "market", side, amount, None, params)
        except Exception as e1:
            last_err = e1
            log("order+SL/TP:", str(e1)[:180])
            # 2) простой market
            try:
                order = ex.create_order(symbol, "market", side, amount, None, base_params)
            except Exception as e2:
                last_err = e2
                log("plain market:", str(e2)[:180])
                return {"ok": False, "msg": _bybit_err_hint(str(e2))}

        # SL/TP отдельными ордерами, если не вшились
        try:
            close_side = "sell" if side == "buy" else "buy"
            ex.create_order(
                symbol, "market", close_side, amount, None,
                {**base_params, "stopLossPrice": float(sig["stop"]), "reduceOnly": True},
            )
        except Exception as e:
            log("extra SL:", str(e)[:120])
        try:
            close_side = "sell" if side == "buy" else "buy"
            ex.create_order(
                symbol, "limit", close_side, amount, float(sig["tp"]),
                {**base_params, "reduceOnly": True},
            )
        except Exception as e:
            log("extra TP:", str(e)[:120])

        oid = None
        if order:
            oid = order.get("id") or (order.get("info") or {}).get("orderId")
        mode = "DEMO" if BYBIT_DEMO else "LIVE"
        return {
            "ok": True,
            "msg": f"{mode} market {side} {amount} {symbol}",
            "order_id": oid,
            "amount": amount,
        }
    except Exception as e:
        return {"ok": False, "msg": _bybit_err_hint(str(e))}


def _find_open_position(ex, symbol: str) -> dict | None:
    """Ищет открытую linear-позицию по символу (и без фильтра символа — fallback)."""
    try:
        positions = ex.fetch_positions(None, {"category": "linear"})
    except Exception:
        try:
            positions = ex.fetch_positions([symbol], {"category": "linear"})
        except Exception as e:
            log("fetch_positions:", str(e)[:140])
            return None

    sym_base = symbol.split(":")[0].replace("/USDT", "").replace("USDT", "")
    candidates = []
    for p in positions or []:
        contracts = abs(float(p.get("contracts") or p.get("contractSize") or 0))
        if contracts <= 0:
            continue
        ps = (p.get("symbol") or "")
        info = p.get("info") or {}
        raw_sym = str(info.get("symbol") or ps)
        if (
            symbol in ps
            or ps in symbol
            or sym_base in raw_sym
            or sym_base in ps.replace("/USDT:USDT", "").replace("/USDT", "")
        ):
            candidates.append(p)
    if candidates:
        return candidates[0]
    # если одна позиция на аккаунте — берём её
    opened = [p for p in (positions or []) if abs(float(p.get("contracts") or 0)) > 0]
    if len(opened) == 1:
        return opened[0]
    return None


def close_exchange_trade(act: dict) -> dict:
    """
    Принудительно закрывает позицию на Bybit:
      1) ищет реальный размер через fetch_positions
      2) market reduceOnly
      3) fallback: close_position / противоположный market
    """
    if not TRADE_ENABLED:
        return {"ok": False, "msg": "TRADE_ENABLED=0 — закрыто только в боте"}
    ex = get_trade_exchange()
    if ex is None:
        return {"ok": False, "msg": "Нет API ключей — закрыто только в боте"}

    symbol = _resolve_symbol(ex, act["symbol"])
    errors = []

    # отменить висящие ордера по символу
    try:
        ex.cancel_all_orders(symbol, params={"category": "linear"})
    except Exception as e:
        log("cancel_all_orders:", str(e)[:120])

    pos = _find_open_position(ex, symbol)
    amount = None
    side = None
    pos_symbol = symbol

    if pos:
        amount = abs(float(pos.get("contracts") or 0))
        pos_symbol = pos.get("symbol") or symbol
        # side: если long → sell, short → buy
        side_str = (pos.get("side") or "").lower()
        if side_str in ("long", "buy"):
            side = "sell"
        elif side_str in ("short", "sell"):
            side = "buy"
        else:
            # signed contracts / info
            info = pos.get("info") or {}
            size = float(info.get("size") or info.get("positionAmt") or pos.get("contracts") or 0)
            if size < 0:
                side = "buy"
            else:
                side = "sell" if act.get("dir", 1) == 1 else "buy"
        try:
            amount = float(ex.amount_to_precision(pos_symbol, amount))
        except Exception:
            pass

    if not amount or amount <= 0:
        amount = act.get("trade_amount")
        side = "sell" if act.get("dir", 1) == 1 else "buy"
        if amount:
            try:
                amount = float(ex.amount_to_precision(symbol, float(amount)))
            except Exception:
                amount = float(amount)

    if not amount or float(amount) <= 0:
        return {
            "ok": False,
            "msg": "На бирже нет открытой позиции по этому символу (уже закрыта или не открывалась)",
        }

    side = side or ("sell" if act.get("dir", 1) == 1 else "buy")
    close_sym = pos_symbol if pos else symbol

    # 1) reduceOnly market
    try:
        order = ex.create_order(
            close_sym, "market", side, float(amount), None,
            {"category": "linear", "positionIdx": 0, "reduceOnly": True},
        )
        oid = order.get("id") if order else None
        return {"ok": True, "msg": f"Биржа: закрыто {amount} {close_sym} ({side})", "order_id": oid}
    except Exception as e1:
        errors.append(str(e1)[:120])
        log("close reduceOnly:", str(e1)[:160])

    # 2) ccxt close_position
    try:
        if hasattr(ex, "close_position"):
            order = ex.close_position(close_sym, side=None, params={"category": "linear"})
            return {"ok": True, "msg": f"Биржа: close_position {close_sym}", "order_id": None}
    except Exception as e2:
        errors.append(str(e2)[:120])
        log("close_position:", str(e2)[:160])

    # 3) market без reduceOnly (на demo иногда так)
    try:
        order = ex.create_order(
            close_sym, "market", side, float(amount), None,
            {"category": "linear", "positionIdx": 0},
        )
        oid = order.get("id") if order else None
        return {"ok": True, "msg": f"Биржа: market close {amount} {close_sym}", "order_id": oid}
    except Exception as e3:
        errors.append(str(e3)[:120])
        return {"ok": False, "msg": _bybit_err_hint(" | ".join(errors))}


def mark_signal_active(sig: dict):
    STATE["active_signal"] = {
        "symbol": sig["symbol"],
        "side": sig["side"],
        "dir": sig["dir"],
        "entry": sig["entry"],
        "stop": sig["stop"],
        "tp": sig["tp"],
        "risk": sig["risk"],
        "day_pct": sig.get("day_pct"),
        "sent_at": time.time(),
        "ts": sig["ts"],
        "last_alert": None,
        "last_alert_at": 0.0,
        "max_favorable_r": 0.0,
        "status": "open",
        "trade_amount": sig.get("trade_amount"),
        "order_id": sig.get("order_id"),
        "traded": bool(sig.get("traded")),
    }
    STATE["pending_signal"] = None


def _fmt_price(x: float) -> str:
    if x >= 1000:
        return f"{x:,.2f}".replace(",", " ")
    if x >= 1:
        return f"{x:.4f}".rstrip("0").rstrip(".")
    return f"{x:.6g}"


def close_active_signal(reason: str, pnl_r: float, price: float, skip_exchange: bool = False):
    """Закрывает активный сигнал и обновляет дневной PnL."""
    act = STATE["active_signal"]
    if act is None:
        return

    exch_line = ""
    if not skip_exchange and TRADE_ENABLED and reason not in ("стоп", "цель 2R"):
        # всегда пробуем закрыть на бирже при ручном/таймауте
        cres = close_exchange_trade(act)
        mark = "✅" if cres.get("ok") else "⚠️"
        exch_line = f"\n{mark} {cres.get('msg')}"
    elif reason in ("стоп", "цель 2R") and TRADE_ENABLED:
        # на всякий случай дожимаем, если SL/TP на бирже не стояли
        cres = close_exchange_trade(act)
        if cres.get("ok"):
            exch_line = f"\n✅ {cres.get('msg')}"
        else:
            exch_line = f"\nℹ️ Биржа: {cres.get('msg')}"

    STATE["daily_pnl_r"] += pnl_r
    STATE["closed_today"] += 1
    STATE["active_signal"] = None

    TRADE_HISTORY.append({
        "symbol": act["symbol"],
        "side": act["side"],
        "entry": act["entry"],
        "pnl_r": pnl_r,
        "reason": reason,
        "ts": time.time(),
        "traded": act.get("traded"),
    })
    if len(TRADE_HISTORY) > 30:
        del TRADE_HISTORY[:-30]

    base = act["symbol"].split("/")[0]
    side_ru = "ЛОНГ" if act["side"] == "LONG" else "ШОРТ"
    if pnl_r > 0:
        emoji, title = "✅", "Цель достигнута"
    elif pnl_r < 0:
        emoji, title = "❌", "Стоп сработал"
    else:
        emoji, title = "⏱", "Сигнал снят"

    send_telegram(
        f"{emoji}  {title}\n"
        f"{'━' * 28}\n"
        f"{base}USDT  ·  {side_ru}\n"
        f"\n"
        f"Причина:  {reason}\n"
        f"Цена:     {_fmt_price(price)}\n"
        f"Результат: {pnl_r:+.1f}R"
        f"{exch_line}\n"
        f"\n"
        f"Дневной PnL: {STATE['daily_pnl_r']:+.2f}R\n"
        f"Лимит дня:   −{DAILY_LOSS_LIMIT_PCT / RISK_PCT:.0f}R\n"
        f"Закрыто сегодня: {STATE['closed_today']}"
    )
    log(f"Сигнал закрыт ({reason}): {act['symbol']} {act['side']} → {pnl_r:+.1f}R")


def evaluate_position_health(ex, act: dict, price: float) -> dict:
    """
    Оценивает состояние открытой идеи.
    Возвращает:
      action: "hold" | "danger" | "close_suggest"
      reasons: list[str]
      current_r: float
      h1_trend: int
    """
    reasons = []
    action = "hold"
    current_r = 0.0
    h1_trend_now = 0

    risk = act["risk"] or abs(act["entry"] - act["stop"])
    if risk <= 0:
        return {"action": "hold", "reasons": [], "current_r": 0.0, "h1_trend": 0}

    if act["dir"] == 1:
        current_r = (price - act["entry"]) / risk
    else:
        current_r = (act["entry"] - price) / risk

    # Обновляем максимум в плюс
    if current_r > act.get("max_favorable_r", 0):
        act["max_favorable_r"] = current_r

    try:
        df_h1 = fetch_df(ex, act["symbol"], "1h", limit=50)
        df_m15 = fetch_df(ex, act["symbol"], "15m", limit=30)
        h1_trend_now = h1_trend(df_h1)
        r15 = df_m15.iloc[-1]
        prev15 = df_m15.iloc[-2]
    except Exception as e:
        log(f"Ошибка оценки позиции: {e}")
        return {"action": "hold", "reasons": ["нет данных"], "current_r": current_r, "h1_trend": 0}

    # --- 1. Разворот тренда H1 против позиции ---
    if h1_trend_now != 0 and h1_trend_now != act["dir"]:
        reasons.append("H1 тренд развернулся против позиции")
        action = "close_suggest"

    # --- 2. Структура M15 сломана ---
    if act["dir"] == 1:
        # Лонг: закрытие ниже EMA20 + ниже low предыдущей = слом
        if r15.close < r15.ema20 and r15.close < prev15.low:
            reasons.append("M15: слом структуры (close < EMA20 и < low пред.)")
            if action != "close_suggest":
                action = "danger"
        # Сильный уход под EMA20
        elif r15.close < r15.ema20 * 0.998:
            reasons.append("M15: цена заметно ниже EMA20")
            if action == "hold":
                action = "danger"
    else:
        if r15.close > r15.ema20 and r15.close > prev15.high:
            reasons.append("M15: слом структуры (close > EMA20 и > high пред.)")
            if action != "close_suggest":
                action = "danger"
        elif r15.close > r15.ema20 * 1.002:
            reasons.append("M15: цена заметно выше EMA20")
            if action == "hold":
                action = "danger"

    # --- 3. Сильная просадка после плюса (откат от MFE) ---
    mfe = act.get("max_favorable_r", 0.0)
    if mfe >= 0.8 and current_r <= mfe - 1.0:
        reasons.append(f"Сильный откат от максимума (+{mfe:.1f}R → {current_r:+.1f}R)")
        if action == "hold":
            action = "danger"

    # --- 4. Цена близко к стопу (< 0.25R запаса) ---
    if current_r <= -0.75:
        reasons.append(f"Близко к стопу ({current_r:+.2f}R)")
        if action == "hold":
            action = "danger"

    # --- 5. Всё спокойно ---
    if not reasons:
        if current_r >= 0.5:
            reasons.append(f"В плюсе {current_r:+.2f}R, структура держится")
        else:
            reasons.append(f"Структура в порядке ({current_r:+.2f}R)")

    return {
        "action": action,
        "reasons": reasons,
        "current_r": current_r,
        "h1_trend": h1_trend_now,
    }


def send_management_alert(act: dict, health: dict, price: float):
    """Отправляет предупреждение по управлению позицией (с антиспамом)."""
    action = health["action"]
    if action == "hold":
        return

    # Антиспам: не чаще раза в 20 минут для одного типа
    now = time.time()
    if act.get("last_alert") == action and now - act.get("last_alert_at", 0) < 20 * 60:
        return

    act["last_alert"] = action
    act["last_alert_at"] = now

    base = act["symbol"].split("/")[0]
    side_ru = "ЛОНГ" if act["side"] == "LONG" else "ШОРТ"
    current_r = health["current_r"]
    reasons = "\n".join(f"• {r}" for r in health["reasons"])

    if action == "close_suggest":
        emoji = "🚨"
        title = "РЕКОМЕНДАЦИЯ: ЗАКРЫТЬ"
        advice = "Тренд H1 развернулся. Лучше закрыть позицию вручную."
    else:  # danger
        emoji = "⚠️"
        title = "ОПАСНОСТЬ"
        advice = "Появились признаки слабости. Следите за стопом или сократите позицию."

    send_telegram(
        f"{emoji}  {title}\n"
        f"{'━' * 28}\n"
        f"{base}USDT  ·  {side_ru}\n"
        f"\n"
        f"Цена сейчас:  {_fmt_price(price)}\n"
        f"Текущий R:    {current_r:+.2f}R\n"
        f"Макс. плюс:   +{act.get('max_favorable_r', 0):.2f}R\n"
        f"\n"
        f"Что видит бот:\n"
        f"{reasons}\n"
        f"\n"
        f"👉 {advice}\n"
        f"\n"
        f"Стоп: {_fmt_price(act['stop'])} | Цель: {_fmt_price(act['tp'])}"
    )
    log(f"Алерт управления: {act['symbol']} {act['side']} → {action} ({current_r:+.2f}R)")


def check_active_signal(ex):
    """
    1) Проверяет TP / SL / таймаут
    2) Оценивает здоровье позиции (разворот / опасность)
    3) При необходимости шлёт рекомендацию держать / закрыть
    """
    act = STATE["active_signal"]
    if act is None:
        return

    # Таймаут
    age_h = (time.time() - act["sent_at"]) / 3600
    if age_h > ACTIVE_HOURS:
        price = fetch_last_price(ex, act["symbol"]) or act["entry"]
        close_active_signal(f"таймаут {ACTIVE_HOURS}ч", 0.0, price)
        return

    price = fetch_last_price(ex, act["symbol"])
    if price is None:
        return

    # Жёсткое закрытие по TP / SL
    if act["dir"] == 1:  # LONG
        if price <= act["stop"]:
            close_active_signal("стоп", -1.0, price)
            return
        if price >= act["tp"]:
            close_active_signal("цель 2R", +RR_TARGET, price)
            return
    else:  # SHORT
        if price >= act["stop"]:
            close_active_signal("стоп", -1.0, price)
            return
        if price <= act["tp"]:
            close_active_signal("цель 2R", +RR_TARGET, price)
            return

    # Мягкое управление: оценка опасности / разворота
    health = evaluate_position_health(ex, act, price)
    act["status"] = health["action"]

    if health["action"] in ("danger", "close_suggest"):
        send_management_alert(act, health, price)


# ----------------------------- график сигнала -----------------------------
def render_signal_chart(df_m15: pd.DataFrame, sig: dict) -> str | None:
    """
    Рисует M15 график: свечи, EMA20/50, уровни entry/stop/tp, зона sweep.
    Возвращает путь к PNG или None.
    """
    try:
        n = min(48, len(df_m15))
        d = df_m15.iloc[-n:].reset_index(drop=True)
        base = sig["symbol"].split("/")[0]
        side = sig["side"]

        fig, ax = plt.subplots(figsize=(10, 5.2), dpi=120)
        fig.patch.set_facecolor("#0e1117")
        ax.set_facecolor("#0e1117")

        # свечи
        for i, r in d.iterrows():
            o, h, l, c = float(r.open), float(r.high), float(r.low), float(r.close)
            color = "#26a69a" if c >= o else "#ef5350"
            ax.plot([i, i], [l, h], color=color, linewidth=1.0, solid_capstyle="round")
            body_lo, body_hi = min(o, c), max(o, c)
            if body_hi - body_lo < 1e-12:
                body_hi = body_lo + (h - l) * 0.02 + 1e-12
            ax.add_patch(
                plt.Rectangle(
                    (i - 0.3, body_lo),
                    0.6,
                    body_hi - body_lo,
                    facecolor=color,
                    edgecolor=color,
                    linewidth=0,
                )
            )

        x = range(len(d))
        ax.plot(x, d["ema20"], color="#42a5f5", linewidth=1.2, label="EMA20", alpha=0.95)
        ax.plot(x, d["ema50"], color="#ab47bc", linewidth=1.0, label="EMA50", alpha=0.85)

        entry, stop, tp = sig["entry"], sig["stop"], sig["tp"]
        sweep = sig.get("sweep_level") or sig.get("pullback_extreme")

        ax.axhline(entry, color="#ffee58", linewidth=1.3, linestyle="--", label=f"Вход {entry:.6g}")
        ax.axhline(stop, color="#ef5350", linewidth=1.3, linestyle="-", label=f"Стоп {stop:.6g}")
        ax.axhline(tp, color="#66bb6a", linewidth=1.3, linestyle="-", label=f"TP 2R {tp:.6g}")
        if sweep:
            ax.axhline(sweep, color="#ffa726", linewidth=1.0, linestyle=":", alpha=0.9, label=f"Sweep {sweep:.6g}")

        # подсветка зоны между entry и stop
        ax.axhspan(min(entry, stop), max(entry, stop), color="#ef5350", alpha=0.08)
        ax.axhspan(min(entry, tp), max(entry, tp), color="#66bb6a", alpha=0.07)

        title_side = "LONG" if side == "LONG" else "SHORT"
        ax.set_title(
            f"{base}USDT  ·  {title_side}  ·  M15  ·  Liquidity Sweep",
            color="white",
            fontsize=12,
            pad=10,
        )
        ax.tick_params(colors="#aaa", labelsize=8)
        for spine in ax.spines.values():
            spine.set_color("#333")
        ax.legend(loc="upper left", fontsize=7, facecolor="#1a1d24", edgecolor="#333", labelcolor="white")
        ax.grid(True, color="#222", linewidth=0.5)
        ax.set_xlim(-1, len(d) + 1)

        path = str(CHART_DIR / f"{base}_{side}_{sig['ts']}.png")
        fig.tight_layout()
        fig.savefig(path, facecolor=fig.get_facecolor(), edgecolor="none")
        plt.close(fig)
        return path
    except Exception as e:
        log("Ошибка графика:", e)
        try:
            plt.close("all")
        except Exception:
            pass
        return None


# ----------------------------- форматирование -----------------------------
def fmt_signal(sig: dict) -> str:
    base = sig["symbol"].split("/")[0]
    is_long = sig["side"] == "LONG"
    side_emoji = "🟢" if is_long else "🔴"
    side_ru = "ЛОНГ" if is_long else "ШОРТ"
    risk_usdt = BALANCE * (RISK_PCT / 100.0)
    qty = position_size(sig["entry"], sig["stop"])

    entry = sig["entry"]
    stop = sig["stop"]
    tp = sig["tp"]
    risk_dist = abs(entry - stop)
    stop_pct = risk_dist / entry * 100
    tp_pct = abs(tp - entry) / entry * 100
    day_pct = sig.get("day_pct")
    if day_pct is None:
        day_txt = "н/д"
    else:
        day_emoji = "📈" if day_pct >= 0 else "📉"
        day_txt = f"{day_emoji} {day_pct:+.2f}% за 24ч"

    micro_txt = fmt_microstructure(sig.get("micro"))
    obi_txt = micro_txt  # для совместимости с блоком логики

    if is_long:
        scheme = (
            "   TP 2R ──────── ●\n"
            "                  │\n"
            "   Вход  ──────── ●  ← подтверждение\n"
            "                  │\n"
            "   EMA20 · · · · · ·  ← зона отката\n"
            "                  │\n"
            "   Стоп  ──────── ●"
        )
        trend_txt = "H1: цена выше EMA200, EMA50 растёт"
        pull_txt = f"M15: откат к EMA20 ({sig['bars']} свеч.)"
        conf_txt = "M15: закрытие выше EMA20 и выше high пред."
        day_rule = "День в плюсе / не слив — лонг разрешён"
    else:
        scheme = (
            "   Стоп  ──────── ●\n"
            "                  │\n"
            "   EMA20 · · · · · ·  ← зона отката\n"
            "                  │\n"
            "   Вход  ──────── ●  ← подтверждение\n"
            "                  │\n"
            "   TP 2R ──────── ●"
        )
        trend_txt = "H1: цена ниже EMA200, EMA50 падает"
        pull_txt = f"M15: откат к EMA20 ({sig['bars']} свеч.)"
        conf_txt = "M15: закрытие ниже EMA20 и ниже low пред."
        day_rule = "День в минусе / не памп — шорт разрешён"

    def p(x):
        if x >= 1000:
            return f"{x:,.2f}".replace(",", " ")
        if x >= 1:
            return f"{x:.4f}".rstrip("0").rstrip(".")
        return f"{x:.6g}"

    return (
        f"{side_emoji}  {base}USDT   ·   {side_ru}\n"
        f"{'━' * 28}\n"
        f"Тренд H1 → Снятие стопов → Подтверждение\n"
        f"Сетап: Sweep + фильтр ложного пробоя\n"
        f"Глубина прокола: {sig.get('sweep_depth_atr', 0):.2f} ATR\n"
        f"День: {day_txt}\n"
        f"\n"
        f"🔬 Микроструктура\n"
        f"{micro_txt}\n"
        f"\n"
        f"📐  Логика входа\n"
        f"• {trend_txt}\n"
        f"• {pull_txt}\n"
        f"• {conf_txt}\n"
        f"• {day_rule}\n"
        f"\n"
        f"📊  Схема\n"
        f"{scheme}\n"
        f"\n"
        f"🎯  Уровни\n"
        f"Вход     ≈  {p(entry)}\n"
        f"Стоп     →  {p(stop)}   (−{stop_pct:.2f}%  ·  1R)\n"
        f"Цель 2R  →  {p(tp)}   (+{tp_pct:.2f}%  ·  2R)\n"
        f"\n"
        f"💰  Риск и объём\n"
        f"Риск: {RISK_PCT}% от {BALANCE:g} USDT  =  {risk_usdt:.2f} USDT\n"
        f"Объём (без плеча): {qty:.5g} {base}\n"
        f"Расст. до стопа: {p(risk_dist)}  ({stop_pct:.2f}%)\n"
        f"\n"
        f"Нажми «Открыть» — бот начнёт сопровождение.\n"
        f"«Пропустить» — сигнал сбросится, поиск продолжится.\n"
        f"\n"
        f"⚠️ Идея для проверки. Ставьте стоп.\n"
        f"Не финансовый совет."
    )


# ----------------------------- радар стоп-ликвидности -----------------------------
def _swing_points(df: pd.DataFrame, left: int = 3, right: int = 3):
    """Локальные максимумы и минимумы (индекс, цена, 'high'|'low')."""
    highs, lows = [], []
    h = df["high"].values
    l = df["low"].values
    n = len(df)
    for i in range(left, n - right):
        window_h = h[i - left : i + right + 1]
        window_l = l[i - left : i + right + 1]
        if h[i] >= window_h.max() and h[i] == window_h.max():
            highs.append((i, float(h[i])))
        if l[i] <= window_l.min() and l[i] == window_l.min():
            lows.append((i, float(l[i])))
    return highs, lows


def _cluster_levels(points: list, atr_val: float, width_mult: float) -> list[dict]:
    """Группирует близкие уровни в кластеры. points: list of (idx, price)."""
    if not points or atr_val <= 0:
        return []
    width = atr_val * width_mult
    sorted_pts = sorted(points, key=lambda x: x[1])
    clusters = []
    cur = [sorted_pts[0]]
    for p in sorted_pts[1:]:
        if p[1] - cur[0][1] <= width:
            cur.append(p)
        else:
            prices = [x[1] for x in cur]
            clusters.append({
                "level": float(np.mean(prices)),
                "touches": len(cur),
                "lo": min(prices),
                "hi": max(prices),
            })
            cur = [p]
    prices = [x[1] for x in cur]
    clusters.append({
        "level": float(np.mean(prices)),
        "touches": len(cur),
        "lo": min(prices),
        "hi": max(prices),
    })
    return clusters


def find_liquidity_approach(df: pd.DataFrame) -> list[dict]:
    """
    Ищет зоны, где много свинг-хай/лоу (прокси стоп-скоплений)
    и цена подходит к зоне снизу (к сопротивлениям) или сверху (к поддержкам).
    Биржа не отдаёт реальные стоп-ордера — используем кластеры структуры.
    """
    if len(df) < 40:
        return []
    r = df.iloc[-1]
    atr_val = float(r.atr)
    price = float(r.close)
    if atr_val <= 0 or price <= 0:
        return []

    highs, lows = _swing_points(df, left=3, right=3)
    # недавние точки важнее — берём хвост истории
    highs = [(i, p) for i, p in highs if i >= len(df) - 80]
    lows = [(i, p) for i, p in lows if i >= len(df) - 80]

    res_clusters = _cluster_levels(highs, atr_val, LIQ_CLUSTER_ATR)
    sup_clusters = _cluster_levels(lows, atr_val, LIQ_CLUSTER_ATR)

    out = []
    approach = atr_val * LIQ_APPROACH_ATR

    for c in res_clusters:
        if c["touches"] < LIQ_MIN_TOUCHES:
            continue
        # сопротивление выше цены, цена подходит снизу
        dist = c["lo"] - price
        if 0 < dist <= approach:
            out.append({
                "kind": "resistance",  # стопы лонгистов / шорт-ликвидации выше
                "side_hint": "SHORT_LIQ",  # зона над ценой — часто стопы лонгов
                "level": c["level"],
                "touches": c["touches"],
                "dist": dist,
                "dist_atr": dist / atr_val,
                "zone_lo": c["lo"],
                "zone_hi": c["hi"],
                "price": price,
                "atr": atr_val,
            })

    for c in sup_clusters:
        if c["touches"] < LIQ_MIN_TOUCHES:
            continue
        # поддержка ниже цены, цена подходит сверху
        dist = price - c["hi"]
        if 0 < dist <= approach:
            out.append({
                "kind": "support",
                "side_hint": "LONG_LIQ",  # зона под ценой — часто стопы шортов
                "level": c["level"],
                "touches": c["touches"],
                "dist": dist,
                "dist_atr": dist / atr_val,
                "zone_lo": c["lo"],
                "zone_hi": c["hi"],
                "price": price,
                "atr": atr_val,
            })

    out.sort(key=lambda x: (-x["touches"], x["dist_atr"]))
    return out


def fmt_liquidity_alert(symbol: str, z: dict, day_pct: float | None) -> str:
    base = symbol.split("/")[0]
    if z["kind"] == "resistance":
        title = "🔴 ЗОНА СТОПОВ СВЕРХУ"
        meaning = (
            "Кластер максимумов — здесь часто стоят стопы лонгов.\n"
            "При подходе возможен вынос ликвидности вверх или отбой вниз."
        )
        arrow = "цена ↓ подходит к зоне стопов ↑"
    else:
        title = "🟢 ЗОНА СТОПОВ СНИЗУ"
        meaning = (
            "Кластер минимумов — здесь часто стоят стопы шортов.\n"
            "При подходе возможен вынос ликвидности вниз или отбой вверх."
        )
        arrow = "цена ↑ подходит к зоне стопов ↓"

    day_s = f"{day_pct:+.2f}%" if day_pct is not None else "н/д"

    def p(x):
        if x >= 1000:
            return f"{x:,.2f}".replace(",", " ")
        if x >= 1:
            return f"{x:.4f}".rstrip("0").rstrip(".")
        return f"{x:.6g}"

    return (
        f"🧲  {title}\n"
        f"{'━' * 28}\n"
        f"{base}USDT\n"
        f"День: {day_s}\n"
        f"\n"
        f"{arrow}\n"
        f"\n"
        f"📍 Зона:  {p(z['zone_lo'])} — {p(z['zone_hi'])}\n"
        f"Центр:    {p(z['level'])}\n"
        f"Касаний:  {z['touches']} (свинг-уровни H1)\n"
        f"Цена:     {p(z['price'])}\n"
        f"До зоны:  {p(z['dist'])}  ({z['dist_atr']:.2f} ATR)\n"
        f"\n"
        f"{meaning}\n"
        f"\n"
        f"⚠️ Это не сигнал входа. Наблюдение за ликвидностью.\n"
        f"Реальные стоп-ордера биржа не публикует — оценка по структуре."
    )


def scan_liquidity(ex, symbols: list[str]) -> list[tuple]:
    """Возвращает список (symbol, zone_dict) для алертов."""
    if not LIQ_ENABLED:
        return []
    now = time.time()
    alerts = []
    for symbol in symbols:
        try:
            df_h1 = fetch_df(ex, symbol, "1h", limit=120)
        except Exception:
            continue
        zones = find_liquidity_approach(df_h1)
        if not zones:
            continue
        z = zones[0]  # самый плотный и близкий
        key = (symbol, z["kind"])
        last = LIQ_SEEN.get(key, 0)
        if now - last < LIQ_COOLDOWN_HOURS * 3600:
            continue
        alerts.append((symbol, z))

    # сортируем: больше касаний, ближе к цене
    alerts.sort(key=lambda x: (-x[1]["touches"], x[1]["dist_atr"]))
    return alerts[:LIQ_MAX_ALERTS_PER_SCAN]


# ----------------------------- сканирование -----------------------------
def scan_once(ex, symbols: list[str]) -> list[dict]:
    reset_daily_if_needed()

    if is_daily_limit_hit():
        log("Дневной лимит убытка достигнут — сигналы не ищем")
        return []

    # Новые сигналы только если нет открытой сделки и нет ожидающего решения
    if is_signal_active():
        log("Есть открытая сделка — новые сигналы не ищем")
        return []
    if is_pending():
        log("Есть сигнал на подтверждении — ждём кнопку")
        return []

    found = []
    errors = 0
    skipped_day = 0
    skipped_obi = 0
    for symbol in symbols:
        try:
            df_h1 = fetch_df(ex, symbol, "1h", limit=100)
            df_m15 = fetch_df(ex, symbol, "15m", limit=100)
        except Exception as e:
            errors += 1
            STATE["last_error"] = f"{symbol}: {str(e)[:200]}"
            continue

        trend = h1_trend(df_h1)
        if trend == 0:
            continue

        day_pct = DAY_CHANGE.get(symbol)
        if not day_bias_ok(trend, day_pct):
            skipped_day += 1
            continue  # слив → не лонг; памп → не шорт

        sig = find_pullback_signal(df_m15, trend)
        if sig is None:
            continue

        # Микроструктура (стакан + поток сделок) — только кандидаты
        ms = None
        if OBI_ENABLED:
            ms = analyze_microstructure(ex, symbol)
            if not micro_allows(trend, ms):
                skipped_obi += 1
                continue

        sig["symbol"] = symbol
        sig["trend"] = trend
        sig["day_pct"] = day_pct
        sig["obi"] = ms["obi"] if ms else None
        sig["obi_spread_bps"] = ms["spread_bps"] if ms else None
        sig["tfi"] = ms["tfi"] if ms else None
        sig["micro_score"] = ms["score"] if ms else None
        sig["micro"] = ms
        # график с уровнями для карточки
        try:
            sig["chart_path"] = render_signal_chart(df_m15, sig)
        except Exception:
            sig["chart_path"] = None
        found.append(sig)

    if errors and errors > len(symbols) * 0.4:
        log(f"Много ошибок данных: {errors}/{len(symbols)}")
    if skipped_day:
        log(f"Отсеяно по дневному контексту: {skipped_day}")
    if skipped_obi:
        log(f"Отсеяно по Order Book Imbalance: {skipped_obi}")

    if found:
        def rank(s):
            # приоритет: BTC/ETH, затем более сильный день в сторону сигнала
            base = 0 if "BTC" in s["symbol"] else (1 if "ETH" in s["symbol"] else 2)
            day = s.get("day_pct") or 0
            align = day * s["dir"]  # чем больше в сторону сделки — тем лучше
            return (base, -align)
        found.sort(key=rank)
        return [found[0]]
    return []


def seconds_to_next_close(period: int = 900, delay: int = 12) -> float:
    return period - (time.time() % period) + delay


def scanner_loop():
    ex = getattr(ccxt, EXCHANGE)({
        "enableRateLimit": True,
        "options": {"defaultType": "swap"},
    })

    symbols: list[str] = []
    universe_ts = 0.0
    last_heartbeat = time.time()
    last_price_check = 0.0
    seen_ts = set()

    send_telegram(
        f"✅ inflow_scanner_v4_full запущен\n"
        f"Скан: до {TOP_N} пар | объём ≥ {MIN_VOLUME/1e6:.0f}M\n"
        f"В игре: |Δ24ч| ≥ {MIN_CHANGE_PCT}% | ATR ≥ {MIN_ATR_PCT}%\n"
        f"День: лонг только если ≥ {LONG_MIN_DAY_PCT:+g}% | "
        f"шорт только если ≤ {SHORT_MAX_DAY_PCT:+g}%\n"
        f"Вход: H1 тренд → снятие стопов (sweep) → подтверждение M15\n"
        f"Риск {RISK_PCT}% | 2R | 1 сделка\n"
        f"\n"
        f"Кнопки: Открыть / Пропустить / Закрыть\n"
        f"Ранние алерты: {'ВКЛ' if EARLY_ENABLED else 'выкл'} | "
        f"Зоны стопов: {'ВКЛ' if LIQ_ENABLED else 'выкл'} | "
        f"OBI: {'ВКЛ' if OBI_ENABLED else 'выкл'}\n"
        f"Торговля: {'ВКЛ' if TRADE_ENABLED else 'выкл'} | "
        f"Авто: {'ВКЛ' if AUTO_TRADE else 'выкл'} | "
        f"{'DEMO' if BYBIT_DEMO else 'LIVE'} | "
        f"ключи: {'есть' if BYBIT_API_KEY and BYBIT_API_SECRET else 'нет'}\n"
        f"\n"
        f"Кнопки меню в Telegram активны\n"
        f"/status /reset /help",
        reply_markup=main_menu_keyboard(),
    )

    while True:
        try:
            now = time.time()

            # --- обновление списка пар ---
            if not symbols or now - universe_ts > UNIVERSE_REFRESH_HOURS * 3600:
                try:
                    symbols = get_universe(ex, MIN_VOLUME, TOP_N)
                    universe_ts = now
                    STATE["pairs"] = len(symbols)
                    log(f"Вселенная обновлена: {len(symbols)} пар")
                    if not symbols:
                        raise RuntimeError("Список пар пуст")
                except Exception as e:
                    log("Не удалось обновить вселенную:", e)
                    STATE["last_error"] = str(e)[:200]
                    if not symbols:
                        time.sleep(60)
                        continue

            # протухший pending без нажатия
            if STATE.get("pending_signal") and not is_pending():
                log("Pending-сигнал истёк без решения")

            # --- проверка только открытой пользователем сделки ---
            if is_signal_active() and now - last_price_check >= PRICE_CHECK_SEC:
                check_active_signal(ex)
                last_price_check = now

            # --- основной скан ---
            signals = scan_once(ex, symbols)
            STATE["scans"] += 1
            STATE["last_scan"] = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")
            log(f"Скан #{STATE['scans']}: пар {len(symbols)}, найдено {len(signals)}")

            for s in signals:
                key = (s["symbol"], s["side"], s["ts"])
                if key in seen_ts:
                    continue
                seen_ts.add(key)

                text = fmt_signal(s)
                chart = s.get("chart_path")
                base = s["symbol"].split("/")[0]
                short_cap = (
                    f"{'🟢' if s['side'] == 'LONG' else '🔴'} {base}USDT {s['side']}\n"
                    f"Liquidity Sweep · вход {_fmt_price(s['entry'])}\n"
                    f"Стоп {_fmt_price(s['stop'])} · TP {_fmt_price(s['tp'])}"
                )
                if chart and os.path.isfile(chart):
                    send_telegram_photo(chart, short_cap)

                # --- автоторговля или ожидание кнопки ---
                do_auto = AUTO_TRADE and TRADE_ENABLED and not is_signal_active()
                if do_auto:
                    res = send_telegram(text)  # без pending-кнопок
                    STATE["signals_sent"] += 1
                    trade_info = open_exchange_trade(s)
                    if trade_info.get("ok"):
                        s["traded"] = True
                        s["trade_amount"] = trade_info.get("amount")
                        s["order_id"] = trade_info.get("order_id")
                        trade_line = f"✅ Авто-вход: {trade_info.get('msg')}\nOrder: {trade_info.get('order_id')}"
                    else:
                        s["traded"] = False
                        trade_line = f"⚠️ Авто-вход не удался: {trade_info.get('msg')}\nСигнал в сопровождении без позиции на бирже."
                    mark_signal_active(s)
                    mode = "DEMO" if BYBIT_DEMO else "LIVE"
                    send_telegram(
                        f"🤖 АВТОСДЕЛКА [{mode}]\n"
                        f"{base}USDT {s['side']}\n"
                        f"Вход ≈ {_fmt_price(s['entry'])} | SL {_fmt_price(s['stop'])} | "
                        f"TP {_fmt_price(s['tp'])}\n"
                        f"{trade_line}\n"
                        f"Закрыть — кнопкой или /reset",
                        reply_markup=signal_keyboard("active"),
                    )
                    log(f"AUTO: {s['symbol']} {s['side']} ok={trade_info.get('ok')} {trade_info.get('msg')}")
                else:
                    res = send_telegram(text, reply_markup=signal_keyboard("pending"))
                    if res:
                        STATE["signals_sent"] += 1
                        mark_signal_pending(s)
                        log(f"Сигнал отправлен (ждёт кнопку): {s['symbol']} {s['side']}")

            # --- ранние алерты: цена подходит (с графиком) ---
            if EARLY_ENABLED and not is_signal_active():
                try:
                    for sym, early in scan_early_warnings(ex, symbols):
                        text = fmt_early_warning(sym, early, early.get("day_pct"))
                        chart = early.get("chart_path")
                        base = sym.split("/")[0]
                        cap = f"👀 {base}USDT · цена подходит · {early['side']}"
                        if chart and os.path.isfile(chart):
                            send_telegram_photo(chart, cap)
                        if send_telegram(text):
                            EARLY_SEEN[(sym, early["side"])] = time.time()
                            log(f"Early: {sym} {early['side']} dist={early['dist_atr']:.2f}ATR")
                except Exception as e:
                    log("Ошибка early-алертов:", e)

            # --- радар зон стопов (выключается LIQ_ENABLED=0) ---
            if LIQ_ENABLED and STATE["scans"] % 2 == 0:
                try:
                    liq = scan_liquidity(ex, symbols)
                    for sym, z in liq:
                        text = fmt_liquidity_alert(sym, z, DAY_CHANGE.get(sym))
                        if send_telegram(text):
                            LIQ_SEEN[(sym, z["kind"])] = time.time()
                            STATE["liq_alerts"] = STATE.get("liq_alerts", 0) + 1
                            log(f"Ликвидность: {sym} {z['kind']} touches={z['touches']}")
                except Exception as e:
                    log("Ошибка радара ликвидности:", e)

            # heartbeat
            if HEARTBEAT_HOURS > 0 and now - last_heartbeat > HEARTBEAT_HOURS * 3600:
                act = STATE["active_signal"]
                pend = STATE.get("pending_signal")
                if act:
                    act_txt = f"открыта {act['symbol']} {act['side']}"
                elif pend:
                    act_txt = f"ждёт кнопки {pend.get('symbol')} {pend.get('side')}"
                else:
                    act_txt = "нет"
                send_telegram(
                    f"💓 Бот работает\n"
                    f"Пар: {STATE['pairs']} | Сканов: {STATE['scans']} | Сигналов: {STATE['signals_sent']}\n"
                    f"Сделка: {act_txt}\n"
                    f"Дневной PnL: {STATE['daily_pnl_r']:+.2f}R | Закрыто сегодня: {STATE['closed_today']}\n"
                    f"Последний скан: {STATE['last_scan']}"
                )
                last_heartbeat = now

            if len(seen_ts) > 500:
                seen_ts.clear()

        except Exception as e:
            STATE["last_error"] = str(e)[:300]
            log("Ошибка цикла:", e)
            traceback.print_exc()
            try:
                send_telegram(f"⚠️ Ошибка бота: {str(e)[:250]}")
            except Exception:
                pass
            symbols = []  # принудительно обновим список на следующем круге

        sleep_sec = min(seconds_to_next_close(), PRICE_CHECK_SEC)
        time.sleep(max(5, sleep_sec))


# ----------------------------- команды Telegram -----------------------------
HELP_TEXT = (
    "Команды:\n"
    "/status — состояние бота\n"
    "/reset  — снять сделку / pending\n"
    "/help   — справка\n\n"
    "Вход:\n"
    "• 👀 Сначала: «цена подходит» + график\n"
    "• Затем: sweep + фильтр ложного пробоя + кнопки\n"
    "• Ложный пробой: глубина, фитиль, быстрый reclaim, объём\n"
    "• Лонг если день ≥ 0% | шорт если день ≤ 0%\n"
    "• Стоп ±0.15×ATR | Цель 2R | Риск 0.25%\n\n"
    "Кнопки (только на основном сигнале):\n"
    "• ✅ Открыть · ⏭ Пропустить · 🛑 Закрыть\n\n"
    "Переменные:\n"
    "• EARLY_ENABLED / LIQ_ENABLED / OBI_ENABLED\n"
    "• TRADE_ENABLED=1 + BYBIT_API_KEY/SECRET — ордера\n"
    "• AUTO_TRADE=1 — вход без кнопки «Открыть»\n"
    "• BYBIT_DEMO=1 — demo, 0 — live"
)


def handle_callback(cq: dict):
    """Обработка inline-кнопок."""
    data = (cq.get("data") or "").strip()
    cq_id = cq.get("id")
    chat = cq.get("message", {}).get("chat", {})
    if str(chat.get("id")) != TG_CHAT:
        return

    if data == "trade_open":
        pend = STATE.get("pending_signal")
        if not pend:
            answer_callback(cq_id, "Сигнал уже неактуален")
            send_telegram("Нет сигнала, ожидающего открытия.")
            return
        if is_signal_active():
            answer_callback(cq_id, "Уже есть открытая сделка")
            return
        answer_callback(cq_id, "Открываю…")
        base = pend["symbol"].split("/")[0]
        trade_info = open_exchange_trade(pend)
        if trade_info.get("ok"):
            pend["traded"] = True
            pend["trade_amount"] = trade_info.get("amount")
            pend["order_id"] = trade_info.get("order_id")
            trade_line = f"🏛 Биржа: {trade_info.get('msg')}\nOrder: {trade_info.get('order_id')}"
        else:
            pend["traded"] = False
            trade_line = f"ℹ️ Ордер не отправлен: {trade_info.get('msg')}\n(сопровождение сигнала всё равно активно)"
        mark_signal_active(pend)
        mode = "DEMO" if BYBIT_DEMO else "LIVE"
        send_telegram(
            f"✅ Сделка принята: {base}USDT {pend['side']} [{mode}]\n"
            f"Вход ≈ {_fmt_price(pend['entry'])} | Стоп {_fmt_price(pend['stop'])} | "
            f"TP {_fmt_price(pend['tp'])}\n"
            f"{trade_line}\n"
            f"Бот следит за TP/SL и опасностью.\n"
            f"Закрыть — кнопкой или /reset",
            reply_markup=signal_keyboard("active"),
        )
        log(f"Open: {pend['symbol']} {pend['side']} traded={pend.get('traded')} {trade_info.get('msg')}")

    elif data == "trade_skip":
        pend = STATE.get("pending_signal")
        clear_pending()
        answer_callback(cq_id, "Пропущено")
        if pend:
            base = pend["symbol"].split("/")[0]
            send_telegram(f"⏭ Пропущено: {base}USDT {pend.get('side')}. Ищем дальше.")
        else:
            send_telegram("Нечего пропускать.")
        log("Сигнал пропущен пользователем")

    elif data == "trade_close":
        act = STATE.get("active_signal")
        if not act:
            answer_callback(cq_id, "Нет открытой сделки")
            return
        answer_callback(cq_id, "Закрываю на бирже…")
        # сначала биржа, потом снятие сигнала в боте
        cres = close_exchange_trade(act)
        send_telegram(
            f"{'✅' if cres.get('ok') else '⚠️'} Закрытие на бирже:\n{cres.get('msg')}"
        )
        price = act.get("entry") or 0
        try:
            px = fetch_last_price(get_trade_exchange() or getattr(ccxt, EXCHANGE)({"enableRateLimit": True, "options": {"defaultType": "swap"}}), act["symbol"])
            if px:
                price = px
        except Exception:
            pass
        close_active_signal("закрыто кнопкой", 0.0, price, skip_exchange=True)

    else:
        answer_callback(cq_id, "Неизвестная кнопка")


def _status_text() -> str:
    up = int((time.time() - STATE["started"]) / 60)
    act = STATE["active_signal"]
    pend = STATE.get("pending_signal")
    if act:
        age = (time.time() - act["sent_at"]) / 60
        st = act.get("status", "open")
        st_ru = {
            "open": "в рынке",
            "hold": "держим",
            "danger": "⚠️ опасность",
            "close_suggest": "🚨 закрыть",
        }.get(st, st)
        day = act.get("day_pct")
        day_s = f"{day:+.2f}%" if day is not None else "н/д"
        act_txt = (
            f"ОТКРЫТА {act['symbol']} {act['side']}\n"
            f"  день: {day_s} | {age:.0f} мин | {st_ru}\n"
            f"  макс. плюс: +{act.get('max_favorable_r', 0):.2f}R\n"
            f"  биржа: {'да' if act.get('traded') else 'нет'}"
        )
    elif pend and is_pending():
        act_txt = f"ЖДЁТ КНОПКИ {pend.get('symbol')} {pend.get('side')}"
    else:
        act_txt = "нет"
    max_loss_r = DAILY_LOSS_LIMIT_PCT / RISK_PCT
    return (
        f"Статус inflow_scanner_v4_full\n"
        f"{'━' * 28}\n"
        f"Аптайм: {up} мин\n"
        f"Пар: {STATE['pairs']} / {TOP_N}\n"
        f"Сканов: {STATE['scans']} | Сигналов: {STATE['signals_sent']}\n"
        f"\n"
        f"Торговля: {'ВКЛ' if TRADE_ENABLED else 'ВЫКЛ'}\n"
        f"Авто-торговля: {'ВКЛ' if AUTO_TRADE else 'ВЫКЛ'}\n"
        f"Режим: {'LIVE ⚠️' if not BYBIT_DEMO else 'DEMO'}\n"
        f"Ключи: {'есть' if BYBIT_API_KEY and BYBIT_API_SECRET else 'нет'}\n"
        f"\n"
        f"Сделка:\n{act_txt}\n"
        f"\n"
        f"Дневной PnL: {STATE['daily_pnl_r']:+.2f}R (лимит −{max_loss_r:.0f}R)\n"
        f"Закрыто сегодня: {STATE['closed_today']}\n"
        f"Последний скан: {STATE['last_scan']}"
    )


def _history_text() -> str:
    if not TRADE_HISTORY:
        act = STATE.get("active_signal")
        if act:
            return (
                f"Мои сделки\n{'━' * 28}\n"
                f"Сейчас открыта: {act['symbol']} {act['side']}\n"
                f"Закрытых за сессию: 0"
            )
        return "Мои сделки\nПока пусто за эту сессию."
    lines = [f"Мои сделки (последние {min(10, len(TRADE_HISTORY))})", "━" * 28]
    for h in TRADE_HISTORY[-10:][::-1]:
        base = h["symbol"].split("/")[0]
        lines.append(
            f"{base} {h['side']} → {h['pnl_r']:+.1f}R · {h['reason']}"
            f"{' · биржа' if h.get('traded') else ''}"
        )
    act = STATE.get("active_signal")
    if act:
        lines.append(f"\nСейчас: {act['symbol']} {act['side']}")
    return "\n".join(lines)


def handle_command(text: str):
    global TRADE_ENABLED, AUTO_TRADE, BYBIT_DEMO

    raw = text.strip()
    cmd = raw.split()[0].split("@")[0].lower() if raw.startswith("/") else raw

    # --- постоянные кнопки меню ---
    if cmd in ("/start",):
        send_telegram(
            "Меню управления ботом.\nВыберите действие кнопками ниже.",
            reply_markup=main_menu_keyboard(),
        )
        send_telegram(HELP_TEXT, reply_markup=main_menu_keyboard())
        return

    if cmd in ("/help", "помощь", "Помощь"):
        send_telegram(HELP_TEXT, reply_markup=main_menu_keyboard())
        return

    if cmd in ("/status", "статус", "Статус"):
        send_telegram(_status_text(), reply_markup=main_menu_keyboard())
        return

    if cmd in ("мои сделки", "Мои сделки"):
        send_telegram(_history_text(), reply_markup=main_menu_keyboard())
        return

    if cmd in ("я вышел", "Я вышел"):
        act = STATE.get("active_signal")
        if not act:
            clear_pending()
            send_telegram("Открытых сделок нет. Pending сброшен.", reply_markup=main_menu_keyboard())
            return
        cres = close_exchange_trade(act)
        send_telegram(
            f"{'✅' if cres.get('ok') else '⚠️'} {cres.get('msg')}",
            reply_markup=main_menu_keyboard(),
        )
        close_active_signal("я вышел", 0.0, act.get("entry") or 0, skip_exchange=True)
        return

    if cmd in ("подключить авто-торговлю", "Подключить авто-торговлю"):
        AUTO_TRADE = True
        TRADE_ENABLED = True
        send_telegram(
            "🤖 Авто-торговля ВКЛ\n"
            "Новые сигналы будут открываться на бирже без кнопки «Открыть».\n"
            f"Режим: {'DEMO' if BYBIT_DEMO else 'LIVE ⚠️'}\n"
            "Нужны BYBIT_API_KEY / SECRET в Railway.",
            reply_markup=main_menu_keyboard(),
        )
        return

    if cmd in ("отключить авто-торговлю", "Отключить авто-торговлю"):
        AUTO_TRADE = False
        send_telegram(
            "Авто-торговля ВЫКЛ\nСигналы снова ждут кнопку «Открыть».",
            reply_markup=main_menu_keyboard(),
        )
        return

    if cmd in ("включить live trading", "Включить live trading"):
        BYBIT_DEMO = False
        TRADE_ENABLED = True
        reset_trade_exchange()
        send_telegram(
            "⚠️ LIVE TRADING ВКЛ\n"
            "Ордера пойдут на РЕАЛЬНЫЙ счёт Bybit.\n"
            "Ключ должен быть с mainnet (не Demo).\n"
            "Авто: " + ("ВКЛ" if AUTO_TRADE else "ВЫКЛ"),
            reply_markup=main_menu_keyboard(),
        )
        return

    if cmd in ("выключить live trading", "Выключить live trading"):
        BYBIT_DEMO = True
        reset_trade_exchange()
        send_telegram(
            "Вернулись на DEMO\nОрдера → api-demo.bybit.com\nКлюч нужен из Demo Trading.",
            reply_markup=main_menu_keyboard(),
        )
        return

    if cmd in ("/reset", "сброс", "Сброс"):
        if STATE.get("pending_signal"):
            clear_pending()
            send_telegram("Pending-сигнал сброшен.", reply_markup=main_menu_keyboard())
        act = STATE["active_signal"]
        if act is None:
            send_telegram("Нечего сбрасывать.", reply_markup=main_menu_keyboard())
        else:
            cres = close_exchange_trade(act)
            send_telegram(
                f"{'✅' if cres.get('ok') else '⚠️'} {cres.get('msg')}",
                reply_markup=main_menu_keyboard(),
            )
            close_active_signal("ручной сброс", 0.0, act["entry"], skip_exchange=True)
        return

    if cmd.startswith("/"):
        send_telegram("Неизвестная команда.\n" + HELP_TEXT, reply_markup=main_menu_keyboard())
    else:
        send_telegram(
            "Нажмите кнопку меню или /help",
            reply_markup=main_menu_keyboard(),
        )


def telegram_commands_loop():
    if not TG_TOKEN or not TG_CHAT:
        return
    base = f"https://api.telegram.org/bot{TG_TOKEN}"
    try:
        requests.post(
            f"{base}/setMyCommands",
            json={"commands": [
                {"command": "status", "description": "Состояние бота"},
                {"command": "reset", "description": "Сбросить сделку"},
                {"command": "help", "description": "Справка"},
            ]},
            timeout=15,
        )
    except Exception as e:
        log("setMyCommands:", e)

    offset = None
    try:
        r = requests.get(f"{base}/getUpdates", params={"offset": -1}, timeout=15).json()
        if r.get("result"):
            offset = r["result"][-1]["update_id"] + 1
    except Exception as e:
        log("getUpdates init:", e)

    while True:
        try:
            params = {"timeout": 30}
            if offset is not None:
                params["offset"] = offset
            resp = requests.get(f"{base}/getUpdates", params=params, timeout=45)
            if resp.status_code == 409:
                log("getUpdates 409 — другой экземпляр бота уже опрашивает")
                time.sleep(30)
                continue
            for upd in resp.json().get("result", []):
                offset = upd["update_id"] + 1
                if "callback_query" in upd:
                    handle_callback(upd["callback_query"])
                    continue
                msg = upd.get("message") or {}
                if str(msg.get("chat", {}).get("id")) != TG_CHAT:
                    continue
                if msg.get("text"):
                    handle_command(msg["text"])
        except Exception as e:
            log("Ошибка опроса Telegram:", str(e)[:120])
            time.sleep(5)


# ----------------------------- HTTP (Railway / Render) -----------------------------
class Health(BaseHTTPRequestHandler):
    def _reply(self, head_only=False):
        up = int((time.time() - STATE["started"]) / 60)
        act = STATE["active_signal"]
        act_str = f"{act['symbol']} {act['side']}" if act else "none"
        body = (
            f"inflow_scanner_v4_full OK\n"
            f"uptime_min={up}\n"
            f"pairs={STATE['pairs']}\n"
            f"scans={STATE['scans']}\n"
            f"signals_sent={STATE['signals_sent']}\n"
            f"active={act_str}\n"
            f"daily_pnl_r={STATE['daily_pnl_r']:+.2f}\n"
            f"last_scan={STATE['last_scan']}\n"
            f"last_error={STATE['last_error']}\n"
        ).encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if not head_only:
            self.wfile.write(body)

    def do_GET(self):
        self._reply()

    def do_HEAD(self):
        self._reply(head_only=True)

    def log_message(self, *args):
        pass


def start_http():
    srv = HTTPServer(("0.0.0.0", PORT), Health)
    log(f"HTTP сервер на порту {PORT}")
    srv.serve_forever()


# ----------------------------- main -----------------------------
if __name__ == "__main__":
    if not TG_TOKEN or not TG_CHAT:
        log("ВНИМАНИЕ: TG_TOKEN / TG_CHAT не заданы — уведомления не будут уходить")
    threading.Thread(target=scanner_loop, daemon=True).start()
    threading.Thread(target=telegram_commands_loop, daemon=True).start()
    start_http()
