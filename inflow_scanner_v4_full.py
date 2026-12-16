"""
inflow_scanner_v4_full.py (исправленная версия)
Telegram-сканер + автовход на Bybit по правилам:
  Тренд H1 -> снятие ликвидности (sweep) на M15 -> подтверждение -> вход.

Фактические правила (как в коде):
  * Вселенная: Bybit USDT-перпетуалы, объём >= MIN_VOLUME, |d24ч| в [MIN_CHANGE_PCT, MAX_CHANGE_PCT]
  * Тренд H1: close vs EMA200, наклон EMA50, ADX >= ADX_MIN (EMA считаются по 400 свечам)
  * Сетап M15: sweep локального экстремума с фитилём + быстрый reclaim + подтверждающая свеча
  * Стоп: за экстремум sweep +/- 0.15*ATR; цель 2R; сделки с издержками > MAX_COST_R отбрасываются
  * Риск RISK_PCT от equity; одна позиция; дневной лимит и автопауза проверяются перед входом
  * Управление: partial на PARTIAL_R, безубыток и трейлинг (стоп двигается и на бирже)
Инструмент для проверки гипотезы, не гарантия прибыли.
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
TOP_N = int(os.getenv("TOP_N", "100"))                     # до 300 пар
MIN_CHANGE_PCT = float(os.getenv("MIN_CHANGE_PCT", "0.8")) # мин. |Δ| за 24ч, % — монета «в игре»
MIN_ATR_PCT = float(os.getenv("MIN_ATR_PCT", "0.20"))      # мин. ATR%/close на M15
ADX_MIN = float(os.getenv("ADX_MIN", "18"))  # не торговать боковик
FUNDING_EXTREME = float(os.getenv("FUNDING_EXTREME", "0.0010"))  # 0.10% за 8ч — толпа перегрета
FUNDING_SCAN_ONLY = os.getenv("FUNDING_SCAN_ONLY", "0").lower() in ("1", "true", "yes", "on")
FUNDING_EXIT = float(os.getenv("FUNDING_EXIT", "0.0003"))  # выход когда |funding| < 0.03%

# Дневной контекст: не лонгуем сливы, не шортим сильный памп против дня
LONG_MIN_DAY_PCT = float(os.getenv("LONG_MIN_DAY_PCT", "0.0"))   # лонг только если день ≥ 0%
SHORT_MAX_DAY_PCT = float(os.getenv("SHORT_MAX_DAY_PCT", "0.0")) # шорт только если день ≤ 0%
UNIVERSE_REFRESH_HOURS = 1

MAX_PULLBACK_BARS = 8
ATR_STOP_MULT = 0.15
RR_TARGET = 2.0
MAX_COST_R = float(os.getenv("MAX_COST_R", "0.30"))  # макс. издержки (комиссии+проскальзывание) в R; 0 = выкл

# Фильтр активности: берём только монеты, которые ДВИЖУТСЯ сейчас, стоящие отсекаем
ACT_ENABLED = os.getenv("ACT_ENABLED", "1").strip() == "1"
MIN_RANGE24_PCT = float(os.getenv("MIN_RANGE24_PCT", "4.0"))          # диапазон high-low за 24ч, % (отбор пар)
ACT_MIN_RANGE4H_PCT = float(os.getenv("ACT_MIN_RANGE4H_PCT", "1.2"))  # диапазон за последние 4ч (16 свечей M15), %
ACT_MIN_ATR_H1_PCT = float(os.getenv("ACT_MIN_ATR_H1_PCT", "0.6"))    # ATR(14) на H1 в % от цены
ACT_MIN_VOL_RATIO = float(os.getenv("ACT_MIN_VOL_RATIO", "0.8"))      # объём последних 2ч / средний за сутки
ACT_MIN_ER = float(os.getenv("ACT_MIN_ER", "0.20"))                   # efficiency ratio H1 за 24ч: 0 = пила, 1 = прямая
ACT_ATR_RATIO_MIN = float(os.getenv("ACT_ATR_RATIO_MIN", "0.85"))     # ATR M15 сейчас / средний за сутки (волатильность не затухает)
ACTIVE_HOURS = 18
PRICE_CHECK_SEC = 90
SCAN_EVERY_SEC = int(os.getenv("SCAN_EVERY_SEC", "120"))  # скан каждые 2 минуты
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
EARLY_ENABLED = os.getenv("EARLY_ENABLED", "0").strip() == "1"
EARLY_COOLDOWN_HOURS = float(os.getenv("EARLY_COOLDOWN_HOURS", "3"))
EARLY_MAX_PER_SCAN = int(os.getenv("EARLY_MAX_PER_SCAN", "3"))

# Order Book Imbalance (стакан)
OBI_ENABLED = os.getenv("OBI_ENABLED", "0").strip() == "1"
OBI_LEVELS = int(os.getenv("OBI_LEVELS", "15"))
OBI_MIN_LONG = float(os.getenv("OBI_MIN_LONG", "0.12"))     # лонг: биды сильнее
OBI_MAX_SHORT = float(os.getenv("OBI_MAX_SHORT", "-0.12"))  # шорт: аски сильнее
OBI_SOFT = os.getenv("OBI_SOFT", "0").strip() == "1"        # 1 = только в карточку

# Funding + Open Interest filter (crowding)
FUNDING_OI_ENABLED = os.getenv("FUNDING_OI_ENABLED", "0").strip() == "1"
FUNDING_MAX_ABS = float(os.getenv("FUNDING_MAX_ABS", "0.0008"))   # ~0.08% — не входить в перегрев
OI_DELTA_MIN_PCT = float(os.getenv("OI_DELTA_MIN_PCT", "-2.0"))  # OI не должен сильно падать
OI_DELTA_LOOKBACK = int(os.getenv("OI_DELTA_LOOKBACK", "3"))      # последние N часовых свечей

# Hard Taker / CVD gate
TAKER_GATE_ENABLED = os.getenv("TAKER_GATE_ENABLED", "0").strip() == "1"
TAKER_MIN_LONG = float(os.getenv("TAKER_MIN_LONG", "0.52"))       # доля taker-buy для лонга
TAKER_MAX_SHORT = float(os.getenv("TAKER_MAX_SHORT", "0.48"))     # для шорта
TAKER_LOOKBACK_MIN = int(os.getenv("TAKER_LOOKBACK_MIN", "30"))   # минут истории сделок

# L2 Execution Engine — стакан перед ордером
L2_ENABLED = os.getenv("L2_ENABLED", "1").strip() == "1"
L2_MAX_SPREAD_BPS = float(os.getenv("L2_MAX_SPREAD_BPS", "8"))
L2_MIN_DEPTH_USDT = float(os.getenv("L2_MIN_DEPTH_USDT", "20000"))
L2_MAX_WALL_MULT = float(os.getenv("L2_MAX_WALL_MULT", "4.0"))
L2_MIN_OBI = float(os.getenv("L2_MIN_OBI", "0.25"))
L2_USE_LIMIT = os.getenv("L2_USE_LIMIT", "1").strip() == "1"
L2_LIMIT_OFFSET_BPS = float(os.getenv("L2_LIMIT_OFFSET_BPS", "1.5"))
L2_LIMIT_TIMEOUT_SEC = float(os.getenv("L2_LIMIT_TIMEOUT_SEC", "12"))

# Market structure / SMC-слой
SMC_ENABLED = os.getenv("SMC_ENABLED", "1").strip() == "1"
SMC_SWING_LEFT = int(os.getenv("SMC_SWING_LEFT", "5"))      # окно свинга влево
SMC_SWING_RIGHT = int(os.getenv("SMC_SWING_RIGHT", "5"))    # вправо (длиннее «3 свечи»)
SMC_REQUIRE_BOS = os.getenv("SMC_REQUIRE_BOS", "0").strip() == "1"
SMC_REQUIRE_ZONE = os.getenv("SMC_REQUIRE_ZONE", "0").strip() == "1"  # OB или FVG или OTE
SMC_OTE_LO = float(os.getenv("SMC_OTE_LO", "0.62"))
SMC_OTE_HI = float(os.getenv("SMC_OTE_HI", "0.79"))

# BTC-фильтр
BTC_FILTER = os.getenv("BTC_FILTER", "1").strip() == "1"
BTC_STORM_PCT = float(os.getenv("BTC_STORM_PCT", "1.2"))
BTC_STORM_BARS = int(os.getenv("BTC_STORM_BARS", "3"))
BTC_BLOCK_LONG_ON_DUMP = os.getenv("BTC_BLOCK_LONG_ON_DUMP", "1").strip() == "1"
BTC_BLOCK_SHORT_ON_PUMP = os.getenv("BTC_BLOCK_SHORT_ON_PUMP", "1").strip() == "1"

# Backtest
BT_BARS_H1 = int(os.getenv("BT_BARS_H1", "500"))
BT_BARS_M15 = int(os.getenv("BT_BARS_M15", "2000"))
BT_DEFAULT_SYMBOL = os.getenv("BT_DEFAULT_SYMBOL", "BTC/USDT:USDT")
BT_WARMUP = int(os.getenv("BT_WARMUP", "60"))
BT_MAX_HOLD_BARS = int(os.getenv("BT_MAX_HOLD_BARS", "96"))
BT_RR = float(os.getenv("BT_RR", "2.0"))
BT_FEE_BPS = float(os.getenv("BT_FEE_BPS", "11"))
BT_SLIP_BPS = float(os.getenv("BT_SLIP_BPS", "4"))
BT_USE_SMC = os.getenv("BT_USE_SMC", "1").strip() == "1"
BT_USE_BTC = os.getenv("BT_USE_BTC", "1").strip() == "1"
BT_USE_DAY = os.getenv("BT_USE_DAY", "1").strip() == "1"
BT_ONE_POSITION = os.getenv("BT_ONE_POSITION", "1").strip() == "1"

# Pro management
PARTIAL_TP = os.getenv("PARTIAL_TP", "1").strip() == "1"
PARTIAL_R = float(os.getenv("PARTIAL_R", "1.0"))           # фиксация части на 1R
PARTIAL_FRACTION = float(os.getenv("PARTIAL_FRACTION", "0.5"))  # 50% объёма
BE_AFTER_PARTIAL = os.getenv("BE_AFTER_PARTIAL", "1").strip() == "1"  # стоп в безубыток
AUTO_CLOSE_H1 = os.getenv("AUTO_CLOSE_H1", "1").strip() == "1"  # закрыть при развороте H1
TRAIL_AFTER_PARTIAL = os.getenv("TRAIL_AFTER_PARTIAL", "1").strip() == "1"
TRAIL_ATR_MULT = float(os.getenv("TRAIL_ATR_MULT", "1.0"))
SYMBOL_COOLDOWN_MIN = float(os.getenv("SYMBOL_COOLDOWN_MIN", "45"))  # пауза после стопа

# Самообучение (безопасное)
LEARN_ENABLED = os.getenv("LEARN_ENABLED", "1").strip() == "1"
LEARN_WINDOW = int(os.getenv("LEARN_WINDOW", "12"))               # последние N сделок
LEARN_MIN_TRADES = int(os.getenv("LEARN_MIN_TRADES", "4"))        # минимум для решения
LEARN_BAD_EXPECTANCY = float(os.getenv("LEARN_BAD_EXPECTANCY", "-0.15"))  # ниже этого — ужесточаем
LEARN_SYMBOL_COOLDOWN_MULT = float(os.getenv("LEARN_SYMBOL_COOLDOWN_MULT", "2.5"))  # множитель кулдауна плохим монетам

# Режим качества (меньше сделок, выше уверенность)
QUALITY_MODE = os.getenv("QUALITY_MODE", "0").strip() == "1"
QUALITY_MIN_SCORE = float(os.getenv("QUALITY_MIN_SCORE", "2"))   # минимум баллов из 5
QUALITY_REQUIRE_TAKER = os.getenv("QUALITY_REQUIRE_TAKER", "1").strip() == "1"
QUALITY_REQUIRE_FUNDING = os.getenv("QUALITY_REQUIRE_FUNDING", "1").strip() == "1"
QUALITY_REQUIRE_SMC = os.getenv("QUALITY_REQUIRE_SMC", "1").strip() == "1"

# Полная автономия
AUTO_MODE = os.getenv("AUTO_MODE", "1").strip() == "1"          # 1 = полностью автономно
AUTO_MIN_QUALITY = float(os.getenv("AUTO_MIN_QUALITY", "2"))    # минимум качества для авто-входа
AUTO_PAUSE_WINDOW = int(os.getenv("AUTO_PAUSE_WINDOW", "8"))    # смотреть последние N сделок
AUTO_PAUSE_EXPECTANCY = float(os.getenv("AUTO_PAUSE_EXPECTANCY", "-0.10"))
AUTO_RESUME_EXPECTANCY = float(os.getenv("AUTO_RESUME_EXPECTANCY", "0.0"))
AUTO_PAUSED = False  # runtime flag
LIVE_CONFIRM_TS = 0.0  # подтверждение переключения на LIVE

# Hyperliquid whale filter
WHALE_FILTER = os.getenv("WHALE_FILTER", "0").strip() == "1"
WHALE_WALLETS = [w.strip() for w in os.getenv("WHALE_WALLETS", "").split(",") if w.strip()]  # свои адреса через запятую
WHALE_MIN_SIZE_USD = float(os.getenv("WHALE_MIN_SIZE_USD", "500000"))

# Liquidation magnet
LIQ_MAGNET = os.getenv("LIQ_MAGNET", "0").strip() == "1"
LIQ_MAGNET_DIST_ATR = float(os.getenv("LIQ_MAGNET_DIST_ATR", "1.2"))  # если кластер ближе — осторожно

# Spot vs Perps CVD
SPOT_CVD_FILTER = os.getenv("SPOT_CVD_FILTER", "0").strip() == "1"

# Time of day
TOD_FILTER = os.getenv("TOD_FILTER", "1").strip() == "1"
TOD_BOOST_HOUR = int(os.getenv("TOD_BOOST_HOUR", "15"))  # UTC, US open window
TOD_BOOST_WINDOW = int(os.getenv("TOD_BOOST_WINDOW", "2"))  # ± часов

# OI delta stricter
OI_DELTA_STRICT = os.getenv("OI_DELTA_STRICT", "0").strip() == "1"
FUNDING_FILTER = os.getenv("FUNDING_FILTER", "1").strip() == "1"
FUNDING_BLOCK_MIN = int(os.getenv("FUNDING_BLOCK_MIN", "10"))  # ±минут вокруг :00 UTC 8h
SYNC_POSITION = os.getenv("SYNC_POSITION", "1").strip() == "1"

# Bybit Demo / исполнение (можно переключать кнопками в Telegram)
BYBIT_API_KEY = os.getenv("BYBIT_API_KEY", "").strip()
BYBIT_API_SECRET = os.getenv("BYBIT_API_SECRET", "").strip()
TRADE_ENABLED = os.getenv("TRADE_ENABLED", "1").strip() == "1"
AUTO_TRADE = os.getenv("AUTO_TRADE", "1").strip() == "1"
BYBIT_DEMO = os.getenv("BYBIT_DEMO", "1").strip() == "1"
LEVERAGE = int(float(os.getenv("LEVERAGE", "5")))
MARGIN_MODE = os.getenv("MARGIN_MODE", "isolated").strip()

# История закрытых сделок за сессию (для «Мои сделки»)
TRADE_HISTORY: list[dict] = []
SYMBOL_COOLDOWN: dict[str, float] = {}  # symbol -> unix ts until blocked

# symbol -> day change % (обновляется с вселенной)
DAY_CHANGE: dict[str, float] = {}
# (symbol, side) -> last alert time
LIQ_SEEN: dict[tuple, float] = {}
EARLY_SEEN: dict[tuple, float] = {}

STATE_LOCK = threading.RLock()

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
    """Постоянные кнопки управления ботом."""
    return {
        "keyboard": [
            [{"text": "Статус"}, {"text": "Статистика"}],
            [{"text": "Мои сделки"}, {"text": "Бэктест"}],
            [{"text": "Подключить авто-торговлю"}, {"text": "Отключить авто-торговлю"}],
            [{"text": "Включить live trading"}, {"text": "Выключить live trading"}],
            [{"text": "Я вышел"}, {"text": "Сброс"}],
            [{"text": "Помощь"}],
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


def adx(df: pd.DataFrame, n: int = 14) -> pd.Series:
    # Wilder ADX
    high, low = df["high"], df["low"]
    up = high.diff()
    down = -low.diff()
    plus_dm = up.where((up > down) & (up > 0), 0.0)
    minus_dm = down.where((down > up) & (down > 0), 0.0)
    atr_ = true_range(df).ewm(alpha=1 / n, adjust=False).mean()
    plus_di = 100 * plus_dm.ewm(alpha=1 / n, adjust=False).mean() / atr_
    minus_di = 100 * minus_dm.ewm(alpha=1 / n, adjust=False).mean() / atr_
    dx = 100 * (plus_di - minus_di).abs() / (plus_di + minus_di).replace(0, 1e-9)
    return dx.ewm(alpha=1 / n, adjust=False).mean()


def add_indicators(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df["ema20"] = ema(df["close"], 20)
    df["ema50"] = ema(df["close"], 50)
    df["ema200"] = ema(df["close"], 200)
    df["atr"] = atr(df, 14)
    df["adx"] = adx(df, 14)
    df["vol_ma"] = df["volume"].rolling(20).mean()
    return df


# ----------------------------- данные -----------------------------
_H1_CACHE: dict = {}
H1_CACHE_TTL = 300


def fetch_df(ex, symbol: str, timeframe: str, limit: int = 300, fresh: bool = False) -> pd.DataFrame:
    key = (symbol, timeframe, limit)
    use_cache = timeframe == "1h" and not fresh
    if use_cache:
        hit = _H1_CACHE.get(key)
        if hit and time.time() - hit[0] < H1_CACHE_TTL:
            return hit[1]
    raw = ex.fetch_ohlcv(symbol, timeframe=timeframe, limit=limit)
    df = pd.DataFrame(raw, columns=["ts", "open", "high", "low", "close", "volume"])
    df = df.iloc[:-1]  # убираем незакрытую свечу
    df = add_indicators(df).dropna().reset_index(drop=True)
    if use_cache:
        if len(_H1_CACHE) > 600:
            _H1_CACHE.clear()
        _H1_CACHE[key] = (time.time(), df)
    return df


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
        "side": side.upper(),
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
        if is_symbol_used(sym):
            continue  # ONE_SHOT: монета уже была в работе
        if SYMBOL_COOLDOWN.get(sym, 0) > time.time():
            continue  # пауза после отказа / стопа
        bid_, ask_ = t.get("bid"), t.get("ask")
        if bid_ and ask_ and float(bid_) > 0 and float(ask_) > 0:
            _mid = (float(bid_) + float(ask_)) / 2.0
            if (float(ask_) - float(bid_)) / _mid * 10000.0 > UNIVERSE_MAX_SPREAD_BPS:
                continue  # спред шире допустимого: вход всё равно отменится на L2
        hi_, lo_, last_ = t.get("high"), t.get("low"), (t.get("last") or t.get("close"))
        rng = None
        if hi_ and lo_ and last_ and float(last_) > 0:
            rng = (float(hi_) - float(lo_)) / float(last_) * 100.0
            if ACT_ENABLED and rng < MIN_RANGE24_PCT:
                continue  # за сутки почти не двигалась — «стоит»
        day_map[sym] = ch
        # активность (диапазон 24ч) важнее всего, затем ликвидность и |d24ч|
        vol_score = min(vol / 5e8, 1.0) * 10.0
        range_score = min(rng if rng is not None else abs(ch) * 2, 20.0) / 20.0 * 10.0
        move_score = min(abs(ch), 8.0) / 8.0 * 10.0
        score = range_score * 0.5 + vol_score * 0.3 + move_score * 0.2
        rows.append((sym, vol, ch, score))

    rows.sort(key=lambda x: x[3], reverse=True)
    selected = rows[:top_n]
    DAY_CHANGE = {s: ch for s, _, ch, _ in selected}
    return [s for s, _, _, _ in selected]


# ----------------------------- BTC filter -----------------------------
_BTC_CACHE = {"ts": 0.0, "change": 0.0, "dir": 0, "ok": False}


def fetch_btc_context(ex) -> dict:
    """
    Контекст BTC на H1: изменение за BTC_STORM_BARS свечей.
    change% > 0 рост, < 0 падение.
    """
    now = time.time()
    if now - _BTC_CACHE["ts"] < 60 and _BTC_CACHE["ok"]:
        return dict(_BTC_CACHE)
    out = {"ts": now, "change": 0.0, "dir": 0, "ok": False, "storm": False}
    try:
        for sym in ("BTC/USDT:USDT", "BTC/USDT"):
            try:
                df = fetch_df(ex, sym, "1h", limit=max(BTC_STORM_BARS + 5, 30))
                if len(df) < BTC_STORM_BARS + 1:
                    continue
                c0 = float(df["close"].iloc[-(BTC_STORM_BARS + 1)])
                c1 = float(df["close"].iloc[-1])
                if c0 <= 0:
                    continue
                ch = (c1 - c0) / c0 * 100.0
                out["change"] = ch
                out["dir"] = 1 if ch > 0 else (-1 if ch < 0 else 0)
                out["storm"] = abs(ch) >= BTC_STORM_PCT
                out["ok"] = True
                break
            except Exception:
                continue
    except Exception as e:
        log("BTC context:", str(e)[:100])
    _BTC_CACHE.update(out)
    return out


def btc_filter_allows(side_dir: int, symbol: str, btc: dict | None) -> bool:
    """Альты: не лонг при дампе BTC, не шорт при пампе BTC."""
    if not BTC_FILTER or not btc or not btc.get("ok"):
        return True
    # BTC сам себе не фильтруем жёстко
    if "BTC" in symbol.upper():
        return True
    if not btc.get("storm"):
        return True
    ch = float(btc.get("change") or 0)
    if side_dir == 1 and BTC_BLOCK_LONG_ON_DUMP and ch <= -BTC_STORM_PCT:
        return False
    if side_dir == -1 and BTC_BLOCK_SHORT_ON_PUMP and ch >= BTC_STORM_PCT:
        return False
    return True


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
    """Тренд H1: цена vs EMA200 + EMA50 растёт/падает + ADX > порога."""
    if df_h1 is None or len(df_h1) < 60:
        return 0
    last = df_h1.iloc[-1]
    adx = last.get("adx")
    if adx is not None and float(adx) < ADX_MIN:
        return 0
    close = last["close"]
    ema200 = last.get("ema200")
    ema50 = last.get("ema50")
    if ema200 is None or ema50 is None or pd.isna(ema200) or pd.isna(ema50):
        return 0
    if len(df_h1) < 6:
        return 0
    ema50_prev = df_h1["ema50"].iloc[-6]
    if close > ema200 and ema50 > ema50_prev:
        return 1
    if close < ema200 and ema50 < ema50_prev:
        return -1
    return 0


def find_swings(df: pd.DataFrame, left: int = 5, right: int = 5) -> tuple[list, list]:
    """
    Свинги с окном left/right (не 3 свечи).
    swing high: high[i] == max(high[i-left : i+right+1])
    """
    highs, lows = [], []
    n = len(df)
    if n < left + right + 3:
        return highs, lows
    for i in range(left, n - right):
        h = float(df["high"].iloc[i])
        l = float(df["low"].iloc[i])
        window_h = df["high"].iloc[i - left: i + right + 1]
        window_l = df["low"].iloc[i - left: i + right + 1]
        if h >= float(window_h.max()) and h > float(df["high"].iloc[i - 1]) and h >= float(df["high"].iloc[i + 1]):
            highs.append({"i": i, "price": h, "ts": int(df["ts"].iloc[i]) if "ts" in df.columns else i})
        if l <= float(window_l.min()) and l < float(df["low"].iloc[i - 1]) and l <= float(df["low"].iloc[i + 1]):
            lows.append({"i": i, "price": l, "ts": int(df["ts"].iloc[i]) if "ts" in df.columns else i})
    return highs, lows


def detect_bos_choch(df: pd.DataFrame, swings_h: list, swings_l: list) -> dict:
    """
    Упрощённая структура:
      bias +1/−1 по последовательности HH-HL / LH-LL
      BOS — закрытие за последний swing в сторону bias
      CHoCH — закрытие за swing против bias (смена характера)
    """
    out = {
        "bias": 0,
        "last_event": None,  # BOS / CHoCH
        "event_dir": 0,
        "level": None,
        "swing_high": swings_h[-1]["price"] if swings_h else None,
        "swing_low": swings_l[-1]["price"] if swings_l else None,
    }
    if len(swings_h) < 2 or len(swings_l) < 2:
        return out

    # bias по последним свингам
    sh1, sh2 = swings_h[-2], swings_h[-1]
    sl1, sl2 = swings_l[-2], swings_l[-1]
    bullish = sh2["price"] > sh1["price"] and sl2["price"] > sl1["price"]
    bearish = sh2["price"] < sh1["price"] and sl2["price"] < sl1["price"]
    if bullish:
        out["bias"] = 1
    elif bearish:
        out["bias"] = -1
    else:
        # смешанно — по последнему импульсу close vs mid swings
        mid = (sh2["price"] + sl2["price"]) / 2
        out["bias"] = 1 if float(df["close"].iloc[-1]) > mid else -1

    # события на последних закрытых свечах
    look = min(8, len(df) - 1)
    for j in range(len(df) - look, len(df)):
        c = float(df["close"].iloc[j])
        # bullish break of last swing high
        if swings_h and c > swings_h[-1]["price"]:
            if out["bias"] >= 0:
                out["last_event"] = "BOS"
                out["event_dir"] = 1
            else:
                out["last_event"] = "CHoCH"
                out["event_dir"] = 1
            out["level"] = swings_h[-1]["price"]
            out["bias"] = 1
        # bearish break of last swing low
        if swings_l and c < swings_l[-1]["price"]:
            if out["bias"] <= 0:
                out["last_event"] = "BOS"
                out["event_dir"] = -1
            else:
                out["last_event"] = "CHoCH"
                out["event_dir"] = -1
            out["level"] = swings_l[-1]["price"]
            out["bias"] = -1
    return out


def find_order_blocks(df: pd.DataFrame, direction: int, lookback: int = 40) -> list:
    """
    Order Block: последняя противоположная свеча перед импульсом ≥ 1.2 ATR.
    direction +1 → bullish OB (медвежья свеча перед ростом)
    """
    if len(df) < 15:
        return []
    d = df.iloc[-lookback:].reset_index(drop=True)
    blocks = []
    for i in range(2, len(d) - 2):
        atr_i = float(d["atr"].iloc[i]) if "atr" in d.columns else 0
        if atr_i <= 0:
            continue
        body = abs(float(d["close"].iloc[i]) - float(d["open"].iloc[i]))
        # импульс после свечи
        move = float(d["close"].iloc[i + 2]) - float(d["close"].iloc[i])
        if direction == 1:
            # медвежья свеча + сильный рост после
            if float(d["close"].iloc[i]) < float(d["open"].iloc[i]) and move >= 1.2 * atr_i:
                blocks.append({
                    "side": "bullish",
                    "top": float(d["high"].iloc[i]),
                    "bottom": float(d["low"].iloc[i]),
                    "mid": (float(d["high"].iloc[i]) + float(d["low"].iloc[i])) / 2,
                    "i": i,
                })
        else:
            if float(d["close"].iloc[i]) > float(d["open"].iloc[i]) and move <= -1.2 * atr_i:
                blocks.append({
                    "side": "bearish",
                    "top": float(d["high"].iloc[i]),
                    "bottom": float(d["low"].iloc[i]),
                    "mid": (float(d["high"].iloc[i]) + float(d["low"].iloc[i])) / 2,
                    "i": i,
                })
    return blocks[-5:]  # последние


def find_fvgs(df: pd.DataFrame, lookback: int = 40) -> list:
    """Fair Value Gap / ценовой разрыв: gap между high[i-2] и low[i] (bull) и наоборот."""
    if len(df) < 10:
        return []
    d = df.iloc[-lookback:].reset_index(drop=True)
    gaps = []
    for i in range(2, len(d)):
        # bullish FVG: low[i] > high[i-2]
        hi_prev = float(d["high"].iloc[i - 2])
        lo = float(d["low"].iloc[i])
        if lo > hi_prev:
            gaps.append({
                "side": "bullish",
                "top": lo,
                "bottom": hi_prev,
                "mid": (lo + hi_prev) / 2,
                "i": i,
            })
        # bearish FVG: high[i] < low[i-2]
        lo_prev = float(d["low"].iloc[i - 2])
        hi = float(d["high"].iloc[i])
        if hi < lo_prev:
            gaps.append({
                "side": "bearish",
                "top": lo_prev,
                "bottom": hi,
                "mid": (lo_prev + hi) / 2,
                "i": i,
            })
    return gaps[-8:]


def calc_ote_zone(impulse_low: float, impulse_high: float, direction: int) -> dict | None:
    """OTE 62–79% откат от импульса."""
    if impulse_high <= impulse_low:
        return None
    rng = impulse_high - impulse_low
    if direction == 1:
        # лонг: откат вниз в зону
        return {
            "side": "bullish",
            "top": impulse_high - SMC_OTE_LO * rng,
            "bottom": impulse_high - SMC_OTE_HI * rng,
        }
    return {
        "side": "bearish",
        "top": impulse_low + SMC_OTE_HI * rng,
        "bottom": impulse_low + SMC_OTE_LO * rng,
    }


def price_in_zone(price: float, zone: dict, pad: float = 0.0) -> bool:
    if not zone:
        return False
    lo = min(zone["bottom"], zone["top"]) - pad
    hi = max(zone["bottom"], zone["top"]) + pad
    return lo <= price <= hi


def analyze_smc(df: pd.DataFrame) -> dict:
    """Полный SMC-снимок по ТФ (обычно H1 или M15)."""
    empty = {
        "bias": 0, "last_event": None, "event_dir": 0,
        "bos_ok_long": False, "bos_ok_short": False,
        "obs": [], "fvgs": [], "ote": None,
        "swing_high": None, "swing_low": None,
        "near_ob": False, "near_fvg": False, "near_ote": False,
        "zone_ok_long": False, "zone_ok_short": False,
        "summary": "smc: off",
    }
    if not SMC_ENABLED or len(df) < SMC_SWING_LEFT + SMC_SWING_RIGHT + 20:
        return empty

    sh, sl = find_swings(df, SMC_SWING_LEFT, SMC_SWING_RIGHT)
    st = detect_bos_choch(df, sh, sl)
    price = float(df["close"].iloc[-1])
    atr = float(df["atr"].iloc[-1]) if "atr" in df.columns else price * 0.01

    obs_b = find_order_blocks(df, 1)
    obs_s = find_order_blocks(df, -1)
    fvgs = find_fvgs(df)

    ote = None
    if sh and sl:
        # импульс = последний swing low → high (bull) или high → low (bear)
        if st["bias"] >= 0 and sl and sh:
            # найти low before last high
            last_h = sh[-1]
            lows_before = [x for x in sl if x["i"] < last_h["i"]]
            if lows_before:
                ote = calc_ote_zone(lows_before[-1]["price"], last_h["price"], 1)
        if st["bias"] <= 0 and sh and sl:
            last_l = sl[-1]
            highs_before = [x for x in sh if x["i"] < last_l["i"]]
            if highs_before:
                ote = calc_ote_zone(last_l["price"], highs_before[-1]["price"], -1)

    pad = 0.15 * atr
    near_ob_l = any(price_in_zone(price, b, pad) for b in obs_b)
    near_ob_s = any(price_in_zone(price, b, pad) for b in obs_s)
    near_fvg_l = any(price_in_zone(price, g, pad) for g in fvgs if g["side"] == "bullish")
    near_fvg_s = any(price_in_zone(price, g, pad) for g in fvgs if g["side"] == "bearish")
    near_ote_l = bool(ote and ote["side"] == "bullish" and price_in_zone(price, ote, pad))
    near_ote_s = bool(ote and ote["side"] == "bearish" and price_in_zone(price, ote, pad))

    # BOS в нашу сторону: event BOS того же направления или bias совпал
    bos_ok_long = st["bias"] == 1 and (
        st["last_event"] in ("BOS", "CHoCH") and st["event_dir"] == 1 or st["bias"] == 1
    )
    bos_ok_short = st["bias"] == -1 and (
        st["last_event"] in ("BOS", "CHoCH") and st["event_dir"] == -1 or st["bias"] == -1
    )
    # чуть строже если REQUIRE_BOS
    if SMC_REQUIRE_BOS:
        bos_ok_long = st["bias"] == 1 and st["event_dir"] == 1 and st["last_event"] in ("BOS", "CHoCH")
        bos_ok_short = st["bias"] == -1 and st["event_dir"] == -1 and st["last_event"] in ("BOS", "CHoCH")
        # если события давно нет — разрешаем по чистому bias HH/HL
        if st["last_event"] is None:
            bos_ok_long = st["bias"] == 1
            bos_ok_short = st["bias"] == -1

    zone_ok_long = near_ob_l or near_fvg_l or near_ote_l
    zone_ok_short = near_ob_s or near_fvg_s or near_ote_s
    if not SMC_REQUIRE_ZONE:
        zone_ok_long = zone_ok_short = True

    parts = [f"bias={'↑' if st['bias']==1 else ('↓' if st['bias']==-1 else '—')}"]
    if st["last_event"]:
        parts.append(f"{st['last_event']}{'↑' if st['event_dir']==1 else '↓'}")
    if near_ob_l or near_ob_s:
        parts.append("OB")
    if near_fvg_l or near_fvg_s:
        parts.append("FVG")
    if near_ote_l or near_ote_s:
        parts.append("OTE")

    return {
        "bias": st["bias"],
        "last_event": st["last_event"],
        "event_dir": st["event_dir"],
        "bos_ok_long": bos_ok_long,
        "bos_ok_short": bos_ok_short,
        "obs": obs_b + obs_s,
        "fvgs": fvgs,
        "ote": ote,
        "swing_high": st["swing_high"],
        "swing_low": st["swing_low"],
        "near_ob": near_ob_l or near_ob_s,
        "near_fvg": near_fvg_l or near_fvg_s,
        "near_ote": near_ote_l or near_ote_s,
        "zone_ok_long": zone_ok_long,
        "zone_ok_short": zone_ok_short,
        "summary": " · ".join(parts),
    }


def smc_allows(side_dir: int, smc: dict) -> bool:
    if not SMC_ENABLED or not smc:
        return True
    if side_dir == 1:
        if SMC_REQUIRE_BOS and not smc.get("bos_ok_long"):
            return False
        if SMC_REQUIRE_ZONE and not smc.get("zone_ok_long"):
            return False
        return True
    if side_dir == -1:
        if SMC_REQUIRE_BOS and not smc.get("bos_ok_short"):
            return False
        if SMC_REQUIRE_ZONE and not smc.get("zone_ok_short"):
            return False
        return True
    return False


def activity_check(df_h1: pd.DataFrame, df_m15: pd.DataFrame) -> tuple[bool, dict]:
    # Монета должна ДВИГАТЬСЯ сейчас: диапазон, ATR, объём, «чистота» движения. Иначе сетапы - шум.
    if not ACT_ENABLED:
        return True, {}
    if df_h1 is None or df_m15 is None or len(df_h1) < 30 or len(df_m15) < 100:
        return False, {"why": "мало данных"}
    try:
        c15 = float(df_m15["close"].iloc[-1])
        c1 = float(df_h1["close"].iloc[-1])
        if c15 <= 0 or c1 <= 0:
            return False, {"why": "нет цены"}
        atr_h1_pct = float(df_h1["atr"].iloc[-1]) / c1 * 100.0
        last16 = df_m15.iloc[-16:]
        range4h = (float(last16["high"].max()) - float(last16["low"].min())) / c15 * 100.0
        vol_base = float(df_m15["volume"].iloc[-96:].mean())
        vol_ratio = float(df_m15["volume"].iloc[-8:].mean()) / vol_base if vol_base > 0 else 0.0
        closes = df_h1["close"].iloc[-25:]
        path = float(closes.diff().abs().sum())
        er = abs(float(closes.iloc[-1]) - float(closes.iloc[0])) / path if path > 0 else 0.0
        atr_base = float(df_m15["atr"].iloc[-96:].mean())
        atr_ratio = float(df_m15["atr"].iloc[-1]) / atr_base if atr_base > 0 else 0.0
    except Exception as e:
        return False, {"why": f"ошибка: {str(e)[:40]}"}

    m = {"atr_h1_pct": atr_h1_pct, "range4h": range4h, "vol_ratio": vol_ratio, "er": er, "atr_ratio": atr_ratio}
    if atr_h1_pct < ACT_MIN_ATR_H1_PCT:
        m["why"] = f"ATR H1 {atr_h1_pct:.2f}% < {ACT_MIN_ATR_H1_PCT:g}%"
    elif range4h < ACT_MIN_RANGE4H_PCT:
        m["why"] = f"диапазон 4ч {range4h:.2f}% < {ACT_MIN_RANGE4H_PCT:g}%"
    elif vol_ratio < ACT_MIN_VOL_RATIO:
        m["why"] = f"объём {vol_ratio:.2f}× < {ACT_MIN_VOL_RATIO:g}×"
    elif er < ACT_MIN_ER:
        m["why"] = f"пила: ER {er:.2f} < {ACT_MIN_ER:g}"
    elif atr_ratio < ACT_ATR_RATIO_MIN:
        m["why"] = f"волатильность затухает {atr_ratio:.2f}"
    else:
        return True, m
    return False, m


# --- Строгий фильтр ложных сигналов (проверяется ПОСЛЕ того, как сетап найден) ---
SIGNAL_STRICT = os.getenv("SIGNAL_STRICT", "1").strip() == "1"
ST_ROOM_MIN_R = float(os.getenv("ST_ROOM_MIN_R", "2.0"))              # свободное место до ближайшего уровня H1, в R
ST_ROOM_LOOKBACK_H1 = int(os.getenv("ST_ROOM_LOOKBACK_H1", "72"))     # сколько H1-свечей искать уровни
ST_MIN_RISK_ATR = float(os.getenv("ST_MIN_RISK_ATR", "0.6"))          # стоп не ближе N ATR (выносит шумом)
ST_MAX_RISK_ATR = float(os.getenv("ST_MAX_RISK_ATR", "3.0"))          # стоп не дальше N ATR (поздний вход)
ST_MAX_EXT_ATR = float(os.getenv("ST_MAX_EXT_ATR", "2.0"))            # вход не дальше N ATR от EMA20 (погоня)
ST_CONF_CLOSE_POS = float(os.getenv("ST_CONF_CLOSE_POS", "0.65"))     # закрытие подтверждающей свечи в верхних/нижних 35% (длинный фитиль против входа = отказ)
ST_MAX_BARS = int(os.getenv("ST_MAX_BARS", "4"))                      # подтверждение не позднее N свечей после sweep
ST_CONF_VOL_MIN = float(os.getenv("ST_CONF_VOL_MIN", "0.9"))          # объём подтверждения ≥ доли среднего
STRICT_SCAN: dict = {}  # причина -> сколько сигналов отсёк за текущий скан


def _nearest_opposing_level(df_h1: pd.DataFrame, entry: float, dir_: int, lookback: int) -> float | None:
    # Ближайший H1-экстремум против сделки: для лонга - сопротивление выше входа, для шорта - поддержка ниже.
    n = min(len(df_h1), lookback)
    if n < 7:
        return None
    col = "high" if dir_ == 1 else "low"
    arr = df_h1[col].iloc[-n:].to_numpy(dtype=float)
    best = None
    for i in range(2, n - 2):
        w = arr[i - 2:i + 3]
        if dir_ == 1 and arr[i] == w.max() and arr[i] > entry:
            best = arr[i] if best is None else min(best, arr[i])
        elif dir_ == -1 and arr[i] == w.min() and arr[i] < entry:
            best = arr[i] if best is None else max(best, arr[i])
    tail = float(arr[-2:].max() if dir_ == 1 else arr[-2:].min())  # свежий экстремум ещё не подтверждён пивотом
    if dir_ == 1 and tail > entry:
        best = tail if best is None else min(best, tail)
    if dir_ == -1 and tail < entry:
        best = tail if best is None else max(best, tail)
    return best


def strict_signal_gate(sig: dict, df_h1: pd.DataFrame, df_m15: pd.DataFrame) -> tuple[bool, str]:
    # (ok, причина отказа). При сбое расчёта не режем сигнал.
    if not SIGNAL_STRICT:
        return True, ""
    try:
        d = int(sig["dir"])
        entry, risk, atr_v = float(sig["entry"]), float(sig["risk"]), float(sig["atr"])
        if atr_v <= 0 or risk <= 0:
            return False, "нет данных"
        conf = df_m15.iloc[-1]
        r_atr = risk / atr_v
        if r_atr < ST_MIN_RISK_ATR:
            return False, "стоп слишком близко"
        if r_atr > ST_MAX_RISK_ATR:
            return False, "стоп слишком далеко (поздний вход)"
        if int(sig.get("bars", 1)) > ST_MAX_BARS:
            return False, "подтверждение поздно после sweep"
        ema = float(conf["ema20"])
        ext = (entry - ema) / atr_v if d == 1 else (ema - entry) / atr_v
        if ext > ST_MAX_EXT_ATR:
            return False, "погоня: вход далеко от EMA20"
        o, c, h, l = float(conf["open"]), float(conf["close"]), float(conf["high"]), float(conf["low"])
        rng = h - l
        if rng <= 0:
            return False, "нет данных"
        close_pos = (c - l) / rng if d == 1 else (h - c) / rng
        if close_pos < ST_CONF_CLOSE_POS:
            return False, "слабое закрытие подтверждающей свечи"
        vm = float(conf["vol_ma"])
        if vm > 0 and float(conf["volume"]) < ST_CONF_VOL_MIN * vm:
            return False, "нет объёма на подтверждении"
        lvl = _nearest_opposing_level(df_h1, entry, d, ST_ROOM_LOOKBACK_H1)
        if lvl is not None and abs(lvl - entry) < ST_ROOM_MIN_R * risk:
            return False, "упор в уровень H1 раньше цели"
    except Exception as e:
        log("strict gate:", str(e)[:80])
        return True, ""
    return True, ""


def _cost_too_high(entry: float, risk: float) -> bool:
    # издержки (комиссии + проскальзывание) в долях R; при крошечном стопе съедают всю прибыль
    if MAX_COST_R <= 0 or risk <= 0:
        return False
    cost_r = (BT_FEE_BPS + BT_SLIP_BPS) / 10000.0 * entry / risk
    return cost_r > MAX_COST_R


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
                if float(rr.close) >= level + FB_MIN_RECLAIM_ATR * atr_val:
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
        if risk <= 0 or risk / entry > 0.04 or _cost_too_high(entry, risk):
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
            if float(rr.close) <= level - FB_MIN_RECLAIM_ATR * atr_val:
                if float(rr.high) - float(rr.close) > FB_MIN_RECLAIM_ATR * atr_val * 0.3:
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
    if risk <= 0 or risk / entry > 0.04 or _cost_too_high(entry, risk):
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
            df_h1 = fetch_df(ex, symbol, "1h", limit=400)
            df_m15 = fetch_df(ex, symbol, "15m", limit=160)
        except Exception:
            continue
        trend = h1_trend(df_h1)
        if trend == 0:
            continue
        if not activity_check(df_h1, df_m15)[0]:
            continue
        day_pct = _day_pct_from_df(df_h1, len(df_h1) - 1)
        if day_pct is None:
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


# Макс. уход цены от сигнального entry (в ATR), иначе вход отменяется
REVALIDATE_ATR = float(os.getenv("REVALIDATE_ATR", "0.45"))
USE_EXCHANGE_BALANCE = os.getenv("USE_EXCHANGE_BALANCE", "1").strip() == "1"
STATS_FILE = os.getenv("STATS_FILE", "/tmp/inflow_trade_journal.json")


def get_equity_usdt(ex=None) -> float:
    """Реальный USDT equity с биржи; fallback на BALANCE из env."""
    if not USE_EXCHANGE_BALANCE:
        return float(BALANCE)
    try:
        ex = ex or get_trade_exchange()
        if ex is None:
            return float(BALANCE)
        bal = ex.fetch_balance({"type": "swap"})
        # unified: total/free USDT
        usdt = bal.get("USDT") or {}
        for k in ("total", "free", "used"):
            if usdt.get(k) is not None:
                try:
                    v = float(usdt[k])
                    if k == "total" and v > 0:
                        return v
                except Exception:
                    pass
        total = usdt.get("total")
        if total is not None and float(total) > 0:
            return float(total)
        free = usdt.get("free")
        if free is not None and float(free) > 0:
            return float(free)
        # иногда ccxt кладёт в total["USDT"]
        if isinstance(bal.get("total"), dict) and bal["total"].get("USDT"):
            return float(bal["total"]["USDT"])
    except Exception as e:
        log("get_equity_usdt:", str(e)[:120])
    return float(BALANCE)


def position_size(entry: float, stop: float, equity: float | None = None) -> float:
    eq = float(equity) if equity is not None else float(BALANCE)
    risk_usdt = eq * (RISK_PCT / 100.0)
    stop_dist = abs(entry - stop)
    if stop_dist <= 0:
        return 0.0
    return risk_usdt / stop_dist


def l2_snapshot(ex, symbol: str, levels: int = 15) -> dict | None:
    """Снимок L2: спред, глубина, OBI, ближайшие стены."""
    try:
        ob = ex.fetch_order_book(symbol, limit=max(levels, 10))
        bids = ob.get("bids") or []
        asks = ob.get("asks") or []
        if not bids or not asks:
            return None
        best_bid = float(bids[0][0])
        best_ask = float(asks[0][0])
        mid = (best_bid + best_ask) / 2
        if mid <= 0:
            return None
        spread_bps = (best_ask - best_bid) / mid * 10000

        bid_vol = sum(float(x[1]) for x in bids[:levels])
        ask_vol = sum(float(x[1]) for x in asks[:levels])
        bid_usdt = sum(float(x[0]) * float(x[1]) for x in bids[:levels])
        ask_usdt = sum(float(x[0]) * float(x[1]) for x in asks[:levels])
        total = bid_vol + ask_vol
        obi = (bid_vol - ask_vol) / total if total > 0 else 0.0

        def _wall(side_levels, side):
            if len(side_levels) < 5:
                return None
            vols = [float(x[1]) for x in side_levels[:levels]]
            med = float(np.median(vols)) if vols else 0
            if med <= 0:
                return None
            best = max(side_levels[:levels], key=lambda x: float(x[1]))
            v = float(best[1])
            if v < med * L2_MAX_WALL_MULT:
                return None
            return {"side": side, "price": float(best[0]), "vol": v, "mult": v / med}

        return {
            "best_bid": best_bid,
            "best_ask": best_ask,
            "mid": mid,
            "spread_bps": spread_bps,
            "obi": obi,
            "bid_usdt": bid_usdt,
            "ask_usdt": ask_usdt,
            "depth_usdt": bid_usdt + ask_usdt,
            "wall_bid": _wall(bids, "bid"),
            "wall_ask": _wall(asks, "ask"),
            "bids": bids[:levels],
            "asks": asks[:levels],
        }
    except Exception as e:
        log("l2_snapshot:", str(e)[:120])
        return None


def l2_execution_gate(ex, symbol: str, side_dir: int, amount: float) -> dict:
    """
    Движок исполнения по L2.
    Возвращает:
      ok, mode ('market'|'limit'|'abort'), price, reason, snap
    """
    if not L2_ENABLED:
        return {"ok": True, "mode": "market", "price": None, "reason": "L2 выкл", "snap": None}

    snap = l2_snapshot(ex, symbol, levels=OBI_LEVELS)
    if not snap:
        # нет стакана — не блокируем полностью, но market с пометкой
        return {"ok": True, "mode": "market", "price": None, "reason": "стакан н/д → market", "snap": None}

    # 1) спред
    if snap["spread_bps"] > L2_MAX_SPREAD_BPS:
        return {
            "ok": False, "mode": "abort", "price": None,
            "reason": f"L2: спред {snap['spread_bps']:.1f} bps > {L2_MAX_SPREAD_BPS}",
            "snap": snap,
        }

    # 2) глубина
    our_depth = snap["bid_usdt"] if side_dir == -1 else snap["ask_usdt"]
    # для покупки важна глубина асков; для продажи — бидов
    depth_side = snap["ask_usdt"] if side_dir == 1 else snap["bid_usdt"]
    if snap["depth_usdt"] < L2_MIN_DEPTH_USDT:
        return {
            "ok": False, "mode": "abort", "price": None,
            "reason": f"L2: тонкий стакан {snap['depth_usdt']:.0f} USDT < {L2_MIN_DEPTH_USDT:.0f}",
            "snap": snap,
        }

    # 3) OBI в нашу сторону
    if side_dir == 1 and snap["obi"] < -abs(L2_MIN_OBI):
        return {
            "ok": False, "mode": "abort", "price": None,
            "reason": f"L2: OBI {snap['obi']:+.2f} против лонга",
            "snap": snap,
        }
    if side_dir == -1 and snap["obi"] > abs(L2_MIN_OBI):
        return {
            "ok": False, "mode": "abort", "price": None,
            "reason": f"L2: OBI {snap['obi']:+.2f} против шорта",
            "snap": snap,
        }

    # 4) стена против входа близко к mid
    mid = snap["mid"]
    if side_dir == 1 and snap.get("wall_ask"):
        w = snap["wall_ask"]
        dist_bps = abs(w["price"] - mid) / mid * 10000
        if dist_bps < 15:  # стена в первых ~15 bps
            return {
                "ok": False, "mode": "abort", "price": None,
                "reason": f"L2: стена асков ×{w['mult']:.1f} у {w['price']:.6g}",
                "snap": snap,
            }
    if side_dir == -1 and snap.get("wall_bid"):
        w = snap["wall_bid"]
        dist_bps = abs(w["price"] - mid) / mid * 10000
        if dist_bps < 15:
            return {
                "ok": False, "mode": "abort", "price": None,
                "reason": f"L2: стена бидов ×{w['mult']:.1f} у {w['price']:.6g}",
                "snap": snap,
            }

    # 5) оценка проскальзывания: хватает ли объёма на top levels
    need = float(amount)
    levels = snap["asks"] if side_dir == 1 else snap["bids"]
    book_total = sum(float(v) for _, v in levels)
    amount_cap = None
    if book_total > 0 and need > book_total * L2_MAX_BOOK_FRAC:
        cap = book_total * L2_MAX_BOOK_FRAC
        if cap < need * L2_MIN_SIZE_FRAC:
            return {
                "ok": False, "mode": "abort", "price": None,
                "reason": f"L2: мало ликвидности — нужно {need:.4g}, безопасно {cap:.4g} (в стакане {book_total:.4g})",
                "snap": snap,
            }
        amount_cap = cap
        need = cap  # оценка проскальзывания для урезанного размера
    filled = 0.0
    cost = 0.0
    for px, vol in levels:
        v = float(vol)
        take = min(v, need - filled)
        cost += take * float(px)
        filled += take
        if filled >= need * 0.999:
            break
    if filled < need * 0.85:
        return {
            "ok": False, "mode": "abort", "price": None,
            "reason": f"L2: в стакане только {filled:.4g} из {need:.4g} — мало ликвидности",
            "snap": snap,
        }
    avg_px = cost / filled if filled else mid
    slip_bps = abs(avg_px - mid) / mid * 10000

    # 6) выбор market vs limit
    mode = "market"
    limit_price = None
    if L2_USE_LIMIT and snap["spread_bps"] <= 4 and slip_bps < 3:
        # пассивный вход у лучшей цены
        if side_dir == 1:
            limit_price = snap["best_bid"] * (1 + L2_LIMIT_OFFSET_BPS / 10000)
            limit_price = min(limit_price, snap["best_ask"])
        else:
            limit_price = snap["best_ask"] * (1 - L2_LIMIT_OFFSET_BPS / 10000)
            limit_price = max(limit_price, snap["best_bid"])
        mode = "limit"

    return {
        "ok": True,
        "mode": mode,
        "price": limit_price,
        "reason": f"L2 ok · spread {snap['spread_bps']:.1f}bps · OBI {snap['obi']:+.2f} · slip≈{slip_bps:.1f}bps · {mode}",
        "snap": snap,
        "avg_px": avg_px,
        "slip_bps": slip_bps,
        "amount_cap": amount_cap,
    }


def place_with_l2(ex, symbol: str, side: str, amount: float, gate: dict, base_params: dict) -> dict:
    # Исполняет market или limit(+таймаут). Не удваивает позицию при частичном заполнении лимитки.
    mode = gate.get("mode") or "market"
    if mode == "limit" and gate.get("price"):
        oid = None
        try:
            limit_price = float(ex.price_to_precision(symbol, gate["price"]))
            order = ex.create_order(symbol, "limit", side, amount, limit_price, base_params)
            oid = order.get("id") if order else None
            t0 = time.time()
            while time.time() - t0 < L2_LIMIT_TIMEOUT_SEC:
                time.sleep(1.2)
                try:
                    o = ex.fetch_order(oid, symbol) if oid else None
                except Exception:
                    continue
                st = (o or {}).get("status") or ""
                if st in ("closed", "filled"):
                    return {"order": o, "mode": "limit", "note": "limit filled"}
                if st in ("canceled", "cancelled", "rejected"):
                    break
            try:
                if oid:
                    ex.cancel_order(oid, symbol)
            except Exception as e:
                log("cancel limit:", str(e)[:100])
            # сколько реально заполнилось
            filled = 0.0
            last_o = order
            try:
                last_o = ex.fetch_order(oid, symbol)
                filled = float(last_o.get("filled") or 0)
            except Exception:
                pos = _find_open_position(ex, symbol)  # при ошибке поднимет исключение
                filled = abs(float(pos.get("contracts") or 0)) if pos else 0.0
            remaining = amount - filled
            if remaining <= amount * 0.02:
                return {"order": last_o, "mode": "limit", "note": f"limit filled {filled}"}
            remaining = float(ex.amount_to_precision(symbol, remaining))
            if remaining <= 0:
                return {"order": last_o, "mode": "limit", "note": f"limit filled {filled}"}
            order2 = ex.create_order(symbol, "market", side, remaining, None, base_params)
            return {"order": order2, "mode": "limit→market", "note": "limit timeout, market на остаток"}
        except Exception as e:
            log("limit path:", str(e)[:140])
            if oid:
                try:
                    ex.cancel_order(oid, symbol)
                except Exception:
                    pass
                try:
                    if _find_open_position(ex, symbol) is not None:
                        return {"order": {"id": oid}, "mode": "limit", "note": "limit filled (recovered)"}
                except Exception:
                    pass
                raise
            # лимитка не создавалась — безопасно идти market
    order = ex.create_order(symbol, "market", side, amount, None, base_params)
    return {"order": order, "mode": "market", "note": gate.get("reason") or "market"}


def revalidate_entry(ex, sig: dict) -> tuple[bool, str, float | None]:
    """
    Перед ордером: цена не должна уйти слишком далеко от сигнального entry.
    Возвращает (ok, reason, last_price).
    """
    try:
        price = fetch_last_price(ex, sig["symbol"])
        if price is None:
            # public ticker fallback
            t_ex = getattr(ccxt, EXCHANGE)({"enableRateLimit": True, "options": {"defaultType": "swap"}})
            price = fetch_last_price(t_ex, sig["symbol"])
        if price is None:
            return False, "нет цены для ре-валидации", None
        entry = float(sig["entry"])
        atr = float(sig.get("atr") or 0)
        dist = abs(price - entry)
        if atr > 0:
            if dist > REVALIDATE_ATR * atr:
                return (
                    False,
                    f"цена ушла {dist/atr:.2f} ATR от входа (лимит {REVALIDATE_ATR})",
                    price,
                )
        else:
            if dist / entry > 0.004:  # 0.4% без ATR
                return False, f"цена ушла {dist/entry*100:.2f}% от входа", price
        # направление: для лонга не входить сильно выше; для шорта — сильно ниже
        if sig.get("dir") == 1 and price > entry + (0.35 * atr if atr else entry * 0.003):
            return False, "лонг: цена уже ушла вверх, опоздание", price
        if sig.get("dir") == -1 and price < entry - (0.35 * atr if atr else entry * 0.003):
            return False, "шорт: цена уже ушла вниз, опоздание", price
        if sig.get("dir") == 1 and (price <= float(sig["stop"]) or price >= float(sig["tp"])):
            return False, "цена вне диапазона стоп–цель", price
        if sig.get("dir") == -1 and (price >= float(sig["stop"]) or price <= float(sig["tp"])):
            return False, "цена вне диапазона стоп–цель", price
        return True, "ok", price
    except Exception as e:
        return False, f"ре-валидация: {e}", None


def _trading_stop_fn(ex):
    return getattr(ex, "private_post_v5_position_trading_stop", None) or getattr(
        ex, "privatePostV5PositionTradingStop", None
    )


def ensure_sl_tp(ex, symbol: str, amount: float, dir_: int, stop: float, tp: float) -> tuple[bool, str]:
    # После входа выставляет SL/TP. Возвращает (sl_ok, текст).
    notes = []
    sl_s = ex.price_to_precision(symbol, stop)
    tp_s = ex.price_to_precision(symbol, tp)
    fn = _trading_stop_fn(ex)
    if fn is not None:
        try:
            fn({
                "category": "linear",
                "symbol": ex.market(symbol)["id"],
                "stopLoss": str(sl_s),
                "takeProfit": str(tp_s),
                "tpslMode": "Full",
                "tpTriggerBy": "LastPrice",
                "slTriggerBy": "LastPrice",
                "positionIdx": 0,
            })
            return True, "SL/TP выставлены (trading-stop)"
        except Exception as e:
            notes.append(f"trading-stop: {str(e)[:80]}")
    close_side = "sell" if dir_ == 1 else "buy"
    base = {"category": "linear", "positionIdx": 0, "reduceOnly": True}
    sl_ok = False
    try:
        ex.create_order(symbol, "market", close_side, amount, None, {**base, "stopLossPrice": float(sl_s)})
        sl_ok = True
        notes.append("SL ok")
    except Exception as e:
        notes.append(f"SL fail: {str(e)[:80]}")
    try:
        ex.create_order(symbol, "limit", close_side, amount, float(tp_s), base)
        notes.append("TP ok")
    except Exception as e:
        notes.append(f"TP fail: {str(e)[:80]}")
    return sl_ok, "; ".join(notes) if notes else "SL/TP не подтверждены"


def move_exchange_sl(act: dict, new_stop: float) -> bool:
    # Двигает стоп на бирже (безубыток / трейлинг), чтобы он не жил только в памяти бота.
    save_journal()  # стоп в состоянии уже изменён вызывающим кодом
    if not TRADE_ENABLED or not act.get("traded"):
        return False
    ex = get_trade_exchange()
    if ex is None:
        return False
    try:
        symbol = _resolve_symbol(ex, act["symbol"])
        fn = _trading_stop_fn(ex)
        if fn is None:
            return False
        fn({
            "category": "linear",
            "symbol": ex.market(symbol)["id"],
            "stopLoss": str(ex.price_to_precision(symbol, new_stop)),
            "slTriggerBy": "LastPrice",
            "tpslMode": "Full",
            "positionIdx": 0,
        })
        return True
    except Exception as e:
        log("move_exchange_sl:", str(e)[:120])
        return False


# --- Одна монета - один раз ---
ONE_SHOT_SYMBOLS = os.getenv("ONE_SHOT_SYMBOLS", "1").strip() == "1"
ONE_SHOT_DAYS = int(os.getenv("ONE_SHOT_DAYS", "0"))  # 0 = навсегда; N = монета может вернуться через N дней
USED_SYMBOLS: dict = {}  # symbol -> {ts, side, entry, status, pnl_r, reason}


def is_symbol_used(symbol: str) -> bool:
    if not ONE_SHOT_SYMBOLS:
        return False
    rec = USED_SYMBOLS.get(symbol)
    if not rec:
        return False
    if ONE_SHOT_DAYS > 0 and time.time() - float(rec.get("ts") or 0) > ONE_SHOT_DAYS * 86400:
        return False
    return True


def register_symbol_used(sig: dict):
    USED_SYMBOLS[sig["symbol"]] = {
        "ts": time.time(),
        "side": sig.get("side"),
        "entry": sig.get("entry"),
        "status": "в работе",
    }


def _used_symbols_text() -> str:
    if not USED_SYMBOLS:
        return "Монет, бывших в работе, пока нет."
    rows = sorted(USED_SYMBOLS.items(), key=lambda kv: kv[1].get("ts") or 0, reverse=True)
    lines = [f"📋 Монеты, уже бывшие в работе ({len(rows)}):"]
    for sym, r in rows[:40]:
        base = sym.split("/")[0]
        res = f" · {r.get('pnl_r'):+.2f}R ({r.get('reason')})" if r.get("pnl_r") is not None else ""
        lines.append(f"• {base} {r.get('side')} — {r.get('status')}{res}")
    if len(rows) > 40:
        lines.append(f"… и ещё {len(rows) - 40}")
    lines.append("Вернуть: /resetcoins BTC или /resetcoins (все)")
    return "\n".join(lines)


# --- Отказы входа: паузы по монете, без спама в Telegram ---
NOTIFY_FAILS = os.getenv("NOTIFY_FAILS", "0").strip() == "1"          # 1 = писать каждый отказ в Telegram
FAIL_DIGEST_MIN = float(os.getenv("FAIL_DIGEST_MIN", "180"))          # сводка отказов раз в N минут (0 = нет)
UNIVERSE_MAX_SPREAD_BPS = float(os.getenv("UNIVERSE_MAX_SPREAD_BPS", str(L2_MAX_SPREAD_BPS)))
L2_MAX_BOOK_FRAC = float(os.getenv("L2_MAX_BOOK_FRAC", "0.25"))      # макс. доля видимого стакана в одном входе
L2_MIN_SIZE_FRAC = float(os.getenv("L2_MIN_SIZE_FRAC", "0.4"))       # если после урезания < 40% плана - пропуск

_FAIL_STATS: dict = {"since": time.time(), "n": 0, "by": {}, "coins": set()}
_ORPHAN_ALERTED: dict = {}
_LAST_OTHER_ALERT = [0.0]
# (подстрока причины, ключ, подпись, пауза по монете в минутах)
_FAIL_RULES = [
    ("Слишком маленький объём", "minlot", "мелкий лот", 1440),
    ("Объём = 0", "minlot", "мелкий лот", 1440),
    ("уже есть позиция", "exists", "позиция уже есть на бирже", 360),
    ("спред", "spread", "широкий спред", 180),
    ("тонкий стакан", "thin", "тонкий стакан", 720),
    ("мало ликвидности", "thin", "тонкий стакан", 720),
    ("стена", "wall", "стена в стакане", 60),
    ("OBI", "obi", "перекос стакана", 30),
    ("Ре-валидация", "reval", "цена ушла от входа", 15),
    ("Не хватает маржи", "margin", "не хватает маржи", 720),
    ("вне диапазона", "reval", "цена ушла от входа", 15),
    ("Монета уже была", "used", "монета уже была в работе", 0),
]


def register_entry_failure(sig: dict, msg: str) -> None:
    key, label, cd = "other", "прочее", 30
    for sub, k, lbl, c in _FAIL_RULES:
        if sub in msg:
            key, label, cd = k, lbl, c
            break
    sym = sig["symbol"]
    base = sym.split("/")[0]
    if cd > 0:
        SYMBOL_COOLDOWN[sym] = max(SYMBOL_COOLDOWN.get(sym, 0.0), time.time() + cd * 60)
    _FAIL_STATS["n"] += 1
    _FAIL_STATS["by"][label] = _FAIL_STATS["by"].get(label, 0) + 1
    _FAIL_STATS["coins"].add(base)
    log(f"Вход не выполнен {sym}: {msg[:140]} (пауза по монете {cd} мин)")
    now = time.time()
    if key == "exists":
        # позиция есть, а бот её не ведёт: предупреждаем один раз в 12 часов на монету
        if now - _ORPHAN_ALERTED.get(sym, 0) > 12 * 3600 and not is_signal_active():
            _ORPHAN_ALERTED[sym] = now
            send_telegram(
                f"🚨 {base}: на бирже открыта позиция, которую бот не ведёт (SL/TP и сопровождения нет).\n"
                f"Проверь счёт и закрой её вручную. Дальше по этой монете бот молчит."
            )
    elif "🚨" in msg or "SL не встал" in msg:
        send_telegram(f"🚨 {base}: {msg[:300]}")
    elif key == "other" and now - _LAST_OTHER_ALERT[0] > 1800:
        _LAST_OTHER_ALERT[0] = now
        send_telegram(f"⚠️ Автовход {base}: неожиданная ошибка\n{msg[:300]}")
    elif NOTIFY_FAILS:
        send_telegram(f"⚠️ Автовход не выполнен: {base}\n{msg[:300]}")
    save_journal()  # паузы по монетам переживают рестарт


def maybe_send_fail_digest() -> None:
    try:
        if FAIL_DIGEST_MIN <= 0 or not _FAIL_STATS["n"]:
            return
        if time.time() - _FAIL_STATS["since"] < FAIL_DIGEST_MIN * 60:
            return
        by = ", ".join(f"{k} {v}" for k, v in sorted(_FAIL_STATS["by"].items(), key=lambda kv: -kv[1]))
        coins = ", ".join(sorted(_FAIL_STATS["coins"])[:12])
        send_telegram(
            f"ℹ️ За {FAIL_DIGEST_MIN / 60:g} ч сигналов без входа: {_FAIL_STATS['n']}\n"
            f"Причины: {by}\nМонеты: {coins}\n(по каждой действует пауза, повторов не будет)"
        )
        _FAIL_STATS.update(since=time.time(), n=0, by={}, coins=set())
    except Exception as e:
        log("fail digest:", str(e)[:80])


def save_journal():
    try:
        import json as _json
        with open(STATS_FILE, "w", encoding="utf-8") as f:
            _json.dump({
                "history": TRADE_HISTORY[-200:],
                "daily_pnl_r": STATE.get("daily_pnl_r"),
                "closed_today": STATE.get("closed_today"),
                "daily_date": str(STATE.get("daily_date")),
                "used_symbols": USED_SYMBOLS,
                "cooldowns": {k: v for k, v in SYMBOL_COOLDOWN.items() if v > time.time()},
                "active_signal": STATE.get("active_signal"),
            }, f, ensure_ascii=False, indent=2)
    except Exception as e:
        log("save_journal:", e)


def load_journal():
    global TRADE_HISTORY
    try:
        import json as _json
        if not os.path.isfile(STATS_FILE):
            return
        with open(STATS_FILE, "r", encoding="utf-8") as f:
            data = _json.load(f)
        hist = data.get("history") or []
        if isinstance(hist, list):
            TRADE_HISTORY = hist[-200:]
            log(f"Журнал загружен: {len(TRADE_HISTORY)} сделок")
        # восстанавливаем дневной лимит
        today_utc = datetime.now(timezone.utc).date()
        if data.get("daily_date") == str(today_utc):
            STATE["daily_date"] = today_utc
            if "daily_pnl_r" in data:
                STATE["daily_pnl_r"] = float(data["daily_pnl_r"])
            if "closed_today" in data:
                STATE["closed_today"] = int(data["closed_today"])
        us = data.get("used_symbols")
        if isinstance(us, dict):
            USED_SYMBOLS.update(us)
            log(f"Монет уже в работе (ONE_SHOT): {len(USED_SYMBOLS)}")
        cds = data.get("cooldowns")
        if isinstance(cds, dict):
            _now = time.time()
            for _k, _v in cds.items():
                try:
                    if float(_v) > _now:
                        SYMBOL_COOLDOWN[_k] = float(_v)
                except Exception:
                    pass
        # активная позиция (если была)
        if data.get("active_signal"):
            STATE["active_signal"] = data["active_signal"]
            log(f"Восстановлена активная позиция: {STATE['active_signal'].get('symbol')}")
    except Exception as e:
        log("load_journal:", e)


def calc_stats(history: list | None = None) -> dict:
    h = history if history is not None else TRADE_HISTORY
    if not h:
        return {
            "n": 0, "wins": 0, "losses": 0, "be": 0,
            "winrate": 0.0, "sum_r": 0.0, "avg_r": 0.0,
            "expectancy": 0.0, "max_dd_r": 0.0, "pf": 0.0,
        }
    wins = [x for x in h if float(x.get("pnl_r") or 0) > 0]
    losses = [x for x in h if float(x.get("pnl_r") or 0) < 0]
    be = [x for x in h if float(x.get("pnl_r") or 0) == 0]
    sum_r = sum(float(x.get("pnl_r") or 0) for x in h)
    gross_win = sum(float(x["pnl_r"]) for x in wins) if wins else 0.0
    gross_loss = abs(sum(float(x["pnl_r"]) for x in losses)) if losses else 0.0
    pf = (gross_win / gross_loss) if gross_loss > 0 else (999.0 if gross_win > 0 else 0.0)
    # equity curve in R
    eq = peak = 0.0
    max_dd = 0.0
    for x in h:
        eq += float(x.get("pnl_r") or 0)
        peak = max(peak, eq)
        max_dd = min(max_dd, eq - peak)
    n = len(h)
    wr = len(wins) / n * 100 if n else 0.0
    return {
        "n": n,
        "wins": len(wins),
        "losses": len(losses),
        "be": len(be),
        "winrate": wr,
        "sum_r": sum_r,
        "avg_r": sum_r / n if n else 0.0,
        "expectancy": sum_r / n if n else 0.0,
        "max_dd_r": max_dd,
        "pf": pf,
    }


# ----------------------------- управление активным сигналом -----------------------------
def reset_daily_if_needed():
    today = datetime.now(timezone.utc).date()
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


def _amount_for_signal(ex, symbol: str, sig: dict, equity: float | None = None) -> float:
    qty = position_size(sig["entry"], sig["stop"], equity=equity)
    try:
        m = ex.market(symbol)
        min_amt = float((m.get("limits") or {}).get("amount", {}).get("min") or 0)
        qty = float(ex.amount_to_precision(symbol, qty))
        if min_amt and qty < min_amt:
            # не раздуваем риск выше 2x от плана
            planned = position_size(sig["entry"], sig["stop"], equity=equity)
            if min_amt > planned * 1.5:
                return 0.0
            qty = float(ex.amount_to_precision(symbol, min_amt))
    except Exception:
        qty = float(f"{qty:.6f}")
    return max(qty, 0.0)


def open_exchange_trade(sig: dict) -> dict:
    """
    Вход на Bybit:
      1) ре-валидация цены
      2) размер от equity
      3) L2 gate (спред / глубина / стены / OBI)
      4) limit или market
      5) дожим SL/TP
    """
    if not TRADE_ENABLED:
        return {"ok": False, "msg": "TRADE_ENABLED=0 — только сигнал, без ордера"}
    ex = get_trade_exchange()
    if ex is None:
        return {"ok": False, "msg": "Нет BYBIT_API_KEY / BYBIT_API_SECRET"}

    symbol = _resolve_symbol(ex, sig["symbol"])

    ok, reason, last_px = revalidate_entry(ex, sig)
    if not ok:
        return {"ok": False, "msg": f"Ре-валидация: {reason}"}

    if is_symbol_used(sig["symbol"]):
        return {"ok": False, "msg": "Монета уже была в работе (ONE_SHOT_SYMBOLS)"}
    try:
        if _find_open_position(ex, symbol) is not None:
            return {"ok": False, "msg": "На бирже уже есть позиция по этому символу"}
    except Exception as e:
        return {"ok": False, "msg": f"Не удалось проверить позиции: {str(e)[:100]}"}

    equity = get_equity_usdt(ex)
    # размер считаем от реальной цены, а не от цены сигнала (иначе риск плывёт)
    sized = {**sig, "entry": float(last_px or sig["entry"])}
    amount = _amount_for_signal(ex, symbol, sized, equity=equity)
    if amount <= 0:
        return {"ok": False, "msg": f"Объём = 0 (equity={equity:.2f} USDT)"}
    if last_px and amount * float(last_px) / max(LEVERAGE, 1) > equity * 0.9:
        return {"ok": False, "msg": "Не хватает маржи под плечо для такого размера"}

    side = "buy" if sig["dir"] == 1 else "sell"
    base_params = {"category": "linear", "positionIdx": 0}

    # L2 execution gate
    gate = l2_execution_gate(ex, symbol, sig["dir"], amount)
    if not gate.get("ok"):
        return {"ok": False, "msg": gate.get("reason", "L2 abort")}
    cap = gate.get("amount_cap")
    if cap and cap < amount:
        try:
            new_amt = float(ex.amount_to_precision(symbol, cap))
        except Exception:
            new_amt = float(cap)
        try:
            min_amt = float((ex.market(symbol).get("limits") or {}).get("amount", {}).get("min") or 0)
        except Exception:
            min_amt = 0.0
        if new_amt <= 0 or new_amt < min_amt:
            return {"ok": False, "msg": "L2: мало ликвидности — размер после урезания меньше минимального лота"}
        log(f"Размер урезан по стакану: {amount:g} → {new_amt:g} ({symbol})")
        amount = new_amt

    try:
        try:
            ex.set_margin_mode(MARGIN_MODE, symbol, {"category": "linear", "leverage": LEVERAGE})
        except Exception as e:
            log("set_margin_mode:", str(e)[:140])
        try:
            ex.set_leverage(LEVERAGE, symbol, {"category": "linear"})
        except Exception as e:
            log("set_leverage:", str(e)[:140])

        placed = place_with_l2(ex, symbol, side, amount, gate, base_params)
        order = placed.get("order")
        if not order:
            return {"ok": False, "msg": "Ордер не создан после L2"}

        sl_ok, sltp = ensure_sl_tp(ex, symbol, amount, sig["dir"], float(sig["stop"]), float(sig["tp"]))

        # реальная проверка: SL/TP действительно стоят на позиции
        if sl_ok and VERIFY_SLTP:
            prot = None
            for _try in range(2):
                try:
                    prot = _position_protection(ex, symbol)
                except Exception:
                    prot = None
                if prot is None or (prot["sl"] > 0 and prot["tp"] > 0):
                    break  # None = биржа ещё не отдала позицию, не трогаем
                time.sleep(1.0)
                _ok2, _s2 = ensure_sl_tp(ex, symbol, amount, sig["dir"], float(sig["stop"]), float(sig["tp"]))
                sltp = f"{sltp} | повтор: {_s2}"
            if prot is not None and prot["sl"] <= 0:
                sl_ok = False
                sltp += " | SL не обнаружен на позиции"
            elif prot is not None and prot["tp"] <= 0:
                sltp += " | ВНИМАНИЕ: TP не обнаружен (SL стоит)"
            elif prot is not None:
                sltp += f" | на бирже подтверждено: SL {prot['sl']:g} / TP {prot['tp']:g}"

        # Если SL не встал — экстренно закрываем
        if not sl_ok:
            log(f"SL failed {symbol}, emergency close")
            close_side = "sell" if side == "buy" else "buy"
            try:
                _p = _find_open_position(ex, symbol)
                qty = abs(float(_p.get("contracts") or 0)) if _p else amount
                ex.create_order(
                    symbol, "market", close_side, qty, None,
                    {"category": "linear", "positionIdx": 0, "reduceOnly": True},
                )
            except Exception as e:
                log("emergency close:", str(e)[:100])
            still = None
            try:
                still = _find_open_position(ex, symbol)
            except Exception:
                pass
            if still is not None:
                send_telegram(f"🚨 {symbol}: SL не встал и позиция НЕ закрылась автоматически. Закрой вручную на бирже!")
                return {"ok": False, "msg": f"🚨 SL не встал, позиция осталась открытой — закрой вручную! {sltp}"}
            return {"ok": False, "msg": f"SL не встал. Позиция закрыта. {sltp}"}

        oid = order.get("id") or (order.get("info") or {}).get("orderId")
        mode = "DEMO" if BYBIT_DEMO else "LIVE"
        risk_usdt = amount * abs(float(sized["entry"]) - float(sig["stop"]))  # фактический риск при урезанном размере
        exec_mode = placed.get("mode", "market")
        return {
            "ok": True,
            "msg": (
                f"{mode} {exec_mode} {side} {amount} {symbol} | "
                f"equity {equity:.2f} | risk≈{risk_usdt:.2f} | "
                f"{gate.get('reason')} | {sltp}"
            ),
            "order_id": oid,
            "amount": amount,
            "equity": equity,
            "fill_price": last_px,
            "sltp": sltp,
            "l2": gate.get("reason"),
            "exec_mode": exec_mode,
        }
    except Exception as e:
        return {"ok": False, "msg": _bybit_err_hint(str(e))}


def _find_open_position(ex, symbol: str) -> dict | None:
    # Точный поиск позиции по символу. При ошибке API ПОДНИМАЕТ исключение
    # (чтобы «не получилось узнать» не путали с «позиции нет»).
    positions = ex.fetch_positions([symbol], {"category": "linear"})
    try:
        mid = ex.market(symbol)["id"]
    except Exception:
        mid = None
    for p in positions or []:
        contracts = abs(float(p.get("contracts") or 0))
        if contracts <= 0:
            continue
        info = p.get("info") or {}
        if p.get("symbol") == symbol or (mid and str(info.get("symbol")) == mid):
            return p
    return None


PROTECT_CHECK_SEC = int(os.getenv("PROTECT_CHECK_SEC", "300"))
VERIFY_SLTP = os.getenv("VERIFY_SLTP", "1").strip() == "1"  # проверять SL/TP на позиции (при входе и сторожем)


def _position_protection(ex, symbol: str) -> dict | None:
    # Реальные SL/TP на позиции (по данным биржи). None = позиции нет. При ошибке API поднимает исключение.
    pos = _find_open_position(ex, symbol)
    if pos is None:
        return None
    info = pos.get("info") or {}

    def f(x):
        try:
            return float(x)
        except Exception:
            return 0.0

    return {
        "sl": f(info.get("stopLoss")) or f(pos.get("stopLossPrice")),
        "tp": f(info.get("takeProfit")) or f(pos.get("takeProfitPrice")),
        "size": abs(float(pos.get("contracts") or 0)),
    }


def _set_exchange_tp(act: dict) -> bool:
    ex = get_trade_exchange()
    fn = _trading_stop_fn(ex) if ex is not None else None
    if fn is None:
        return False
    try:
        symbol = _resolve_symbol(ex, act["symbol"])
        fn({
            "category": "linear",
            "symbol": ex.market(symbol)["id"],
            "takeProfit": str(ex.price_to_precision(symbol, act["tp"])),
            "tpTriggerBy": "LastPrice",
            "tpslMode": "Full",
            "positionIdx": 0,
        })
        return True
    except Exception as e:
        log("set_exchange_tp:", str(e)[:120])
        return False


def _closed_exit_price(ex, act: dict) -> float | None:
    # Реальная цена выхода из истории закрытых позиций Bybit (если доступна).
    try:
        fn = getattr(ex, "private_get_v5_position_closed_pnl", None) or getattr(ex, "privateGetV5PositionClosedPnl", None)
        if fn is None:
            return None
        symbol = _resolve_symbol(ex, act["symbol"])
        res = fn({"category": "linear", "symbol": ex.market(symbol)["id"], "limit": 5})
        for rec in ((res.get("result") or {}).get("list") or []):
            t = int(rec.get("updatedTime") or rec.get("createdTime") or 0)
            if t >= int(float(act.get("sent_at") or 0) * 1000) - 120000:
                px = float(rec.get("avgExitPrice") or 0)
                if px > 0:
                    return px
    except Exception as e:
        log("closed_exit_price:", str(e)[:100])
    return None


def _protection_watchdog(act: dict) -> None:
    # Периодически проверяет, что SL/TP реально стоят на бирже; чинит, а если SL не удаётся - закрывает позицию.
    if not VERIFY_SLTP or not TRADE_ENABLED or not act.get("traded"):
        return
    now = time.time()
    if now - float(act.get("prot_checked_at") or 0) < PROTECT_CHECK_SEC:
        return
    act["prot_checked_at"] = now
    ex = get_trade_exchange()
    if ex is None:
        return
    symbol = _resolve_symbol(ex, act["symbol"])
    try:
        prot = _position_protection(ex, symbol)
    except Exception as e:
        log("watchdog:", str(e)[:100])
        return
    if prot is None:
        return  # позиции нет - это разберёт sync
    risk0 = abs(float(act["entry"]) - float(act.get("stop_initial") or act["stop"])) or 1e-12
    sl_bad = prot["sl"] <= 0 or abs(prot["sl"] - float(act["stop"])) > 0.25 * risk0
    tp_bad = prot["tp"] <= 0
    if not (sl_bad or tp_bad):
        return
    base = act["symbol"].split("/")[0]
    if sl_bad:
        move_exchange_sl(act, float(act["stop"]))
    if tp_bad:
        _set_exchange_tp(act)
    time.sleep(1.0)
    try:
        prot2 = _position_protection(ex, symbol)
    except Exception:
        prot2 = None
    if prot2 is None:
        return
    sl_still_bad = prot2["sl"] <= 0 or abs(prot2["sl"] - float(act["stop"])) > 0.25 * risk0
    if sl_still_bad:
        send_telegram(f"🚨 {base}: стоп на бирже не восстановился, закрываю позицию.")
        cres = close_exchange_trade(act)
        send_telegram(f"{'✅' if cres.get('ok') else '🚨'} {cres.get('msg')}")
        if cres.get("ok"):
            px = fetch_last_price(ex, act["symbol"]) or act["entry"]
            close_active_signal("нет SL на бирже", 0.0, float(px), skip_exchange=True)
        return
    send_telegram(
        f"🛠 {base}: защита позиции восстановлена "
        f"(SL {_fmt_price(prot2['sl'])}{', TP ' + _fmt_price(prot2['tp']) if prot2['tp'] > 0 else ', TP не встал'})"
    )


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

    try:
        pos = _find_open_position(ex, symbol)
    except Exception as e:
        return {"ok": False, "msg": f"Не удалось получить позиции: {str(e)[:100]}"}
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

    # Опасный fallback без reduceOnly убран — он мог открыть обратную позицию
    return {"ok": False, "msg": _bybit_err_hint(" | ".join(errors))}


def mark_signal_active(sig: dict):
    STATE["active_signal"] = {
        "symbol": sig["symbol"],
        "side": sig["side"],
        "dir": sig["dir"],
        "entry": sig["entry"],
        "stop": sig["stop"],
        "stop_initial": sig["stop"],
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
        "partial_taken": False,
    }
    STATE["pending_signal"] = None
    register_symbol_used(sig)
    save_journal()  # открытая сделка и список монет переживают перезапуск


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
    if not skip_exchange and TRADE_ENABLED and act.get("traded") and reason not in ("стоп", "цель 2R"):
        # всегда пробуем закрыть на бирже при ручном/таймауте
        cres = close_exchange_trade(act)
        mark = "✅" if cres.get("ok") else "⚠️"
        exch_line = f"\n{mark} {cres.get('msg')}"
    elif reason in ("стоп", "цель 2R") and TRADE_ENABLED and act.get("traded") and not skip_exchange:
        # на всякий случай дожимаем, если SL/TP на бирже не стояли
        cres = close_exchange_trade(act)
        if cres.get("ok"):
            exch_line = f"\n✅ {cres.get('msg')}"
        else:
            exch_line = f"\nℹ️ Биржа: {cres.get('msg')}"

    # Сначала считаем реальный R, потом обновляем дневной лимит
    risk = abs(float(act.get("risk") or 0)) or abs(float(act["entry"]) - float(act.get("stop_initial") or act["stop"]))
    if risk > 0 and price:
        if act.get("dir") == 1:
            real_r = (float(price) - float(act["entry"])) / risk
        else:
            real_r = (float(act["entry"]) - float(price)) / risk
        # R с учётом реального partial: доля PARTIAL_FRACTION закрыта на PARTIAL_R, остаток - по факту
        part = bool(act.get("partial_taken"))
        pf, pr = float(PARTIAL_FRACTION), float(PARTIAL_R)
        if "цель" in reason:
            tail = float(RR_TARGET)
        elif reason.startswith("стоп") and not part:
            tail = -1.0
        else:
            tail = real_r
        pnl_r = round(pf * pr + (1 - pf) * tail, 2) if part else round(tail, 2)

    STATE["daily_pnl_r"] += pnl_r
    STATE["closed_today"] += 1
    STATE["active_signal"] = None
    _rec = USED_SYMBOLS.get(act["symbol"])
    if _rec is not None:
        _rec.update(status="закрыта", pnl_r=round(pnl_r, 2), reason=reason, closed_ts=time.time())

    TRADE_HISTORY.append({
        "symbol": act["symbol"],
        "side": act["side"],
        "entry": act["entry"],
        "exit": price,
        "stop": act.get("stop"),
        "tp": act.get("tp"),
        "pnl_r": pnl_r,
        "reason": reason,
        "ts": time.time(),
        "traded": act.get("traded"),
        "amount": act.get("trade_amount"),
    })
    if len(TRADE_HISTORY) > 200:
        del TRADE_HISTORY[:-200]
    save_journal()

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


def _exit_price(act: dict) -> float:
    try:
        ex = get_trade_exchange() or getattr(ccxt, EXCHANGE)({"enableRateLimit": True, "options": {"defaultType": "swap"}})
        px = fetch_last_price(ex, act["symbol"])
        if px:
            return float(px)
    except Exception:
        pass
    return float(act.get("entry") or 0)


def manual_close(act: dict, label: str) -> bool:
    # Ручное закрытие: сделку в боте снимаем, только если позиция реально закрыта (или её нет).
    cres = close_exchange_trade(act)
    msg = str(cres.get("msg") or "")
    ok = bool(cres.get("ok")) or "только в боте" in msg or "нет открытой позиции" in msg
    send_telegram(f"{'✅' if ok else '⚠️'} {msg}", reply_markup=main_menu_keyboard())
    if not ok:
        send_telegram("Сделка остаётся в сопровождении. Закрой позицию вручную на бирже или повтори.")
        return False
    close_active_signal(label, 0.0, _exit_price(act), skip_exchange=True)
    return True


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
        df_h1 = fetch_df(ex, act["symbol"], "1h", limit=400)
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


def _current_r(act: dict, price: float) -> float:
    risk = abs(float(act["entry"]) - float(act["stop_initial"])) if act.get("stop_initial") else abs(float(act["entry"]) - float(act["stop"]))
    # risk from original stop for R calc
    risk0 = abs(float(act["entry"]) - float(act.get("stop_initial") or act["stop"]))
    if risk0 <= 0:
        risk0 = abs(float(act.get("risk") or 0)) or 1e-12
    if act["dir"] == 1:
        return (price - float(act["entry"])) / risk0
    return (float(act["entry"]) - price) / risk0


def partial_close_exchange(act: dict, fraction: float) -> dict:
    """Закрыть долю позиции на бирже."""
    if not TRADE_ENABLED or not act.get("traded"):
        return {"ok": False, "msg": "нет биржевой позиции"}
    ex = get_trade_exchange()
    if ex is None:
        return {"ok": False, "msg": "нет ключей"}
    symbol = _resolve_symbol(ex, act["symbol"])
    amount = float(act.get("trade_amount") or 0) * fraction
    if amount <= 0:
        try:
            pos = _find_open_position(ex, symbol)
        except Exception:
            pos = None
        if pos:
            amount = abs(float(pos.get("contracts") or 0)) * fraction
    if amount <= 0:
        return {"ok": False, "msg": "объём partial=0"}
    try:
        amount = float(ex.amount_to_precision(symbol, amount))
        side = "sell" if act["dir"] == 1 else "buy"
        order = ex.create_order(
            symbol, "market", side, amount, None,
            {"category": "linear", "positionIdx": 0, "reduceOnly": True},
        )
        # обновить оставшийся объём
        left = float(act.get("trade_amount") or 0) * (1 - fraction)
        act["trade_amount"] = left
        return {"ok": True, "msg": f"partial {fraction*100:.0f}% закрыт ({amount})", "order": order}
    except Exception as e:
        return {"ok": False, "msg": _bybit_err_hint(str(e))}


def sync_position_with_exchange(act: dict) -> None:
    """Если на бирже позиции нет — снять сигнал в боте."""
    if not SYNC_POSITION or not TRADE_ENABLED or not act.get("traded"):
        return
    ex = get_trade_exchange()
    if ex is None:
        return
    try:
        pos = _find_open_position(ex, act["symbol"])
        if pos is None:
            # уже закрыта на бирже (SL/TP)
            price = float(_closed_exit_price(ex, act) or fetch_last_price(ex, act["symbol"]) or act["entry"])
            r = _current_r(act, price)
            risk0 = abs(float(act["entry"]) - float(act.get("stop_initial") or act["stop"])) or 1e-12
            reason = "закрыто на бирже"
            if abs(price - float(act["tp"])) <= 0.25 * risk0 or r >= RR_TARGET * 0.8:
                reason = "цель (биржа)"
            elif abs(price - float(act["stop"])) <= 0.25 * risk0 or r <= -0.7:
                reason = "стоп (биржа)"
                SYMBOL_COOLDOWN[act["symbol"]] = time.time() + SYMBOL_COOLDOWN_MIN * 60
            close_active_signal(reason, r, price, skip_exchange=True)
            log(f"Sync: позиции нет на бирже → сигнал снят {act['symbol']}")
    except Exception as e:
        log("sync_position:", str(e)[:120])


def funding_blocked_now() -> bool:
    """Окно вокруг UTC funding 00:00/08:00/16:00."""
    if not FUNDING_FILTER:
        return False
    utc = datetime.now(timezone.utc)
    minutes = utc.hour * 60 + utc.minute
    for mark in (0, 8 * 60, 16 * 60):
        # расстояние по кругу суток
        d = abs(minutes - mark)
        d = min(d, 24 * 60 - d)
        if d <= FUNDING_BLOCK_MIN:
            return True
    return False


def check_funding_exit(ex, sig: dict) -> str | None:
    """Закрыть, если funding нормализовался."""
    try:
        fr = ex.fetch_funding_rate(sig["symbol"])
        rate = float(fr.get("fundingRate") or fr.get("funding_rate") or 0)
        if abs(rate) < FUNDING_EXIT:
            return f"Funding нормализовался ({rate*100:+.3f}%)"
    except Exception:
        pass
    return None

def check_active_signal(ex):
    sig = STATE.get("active_signal") or {}
    if sig and FUNDING_SCAN_ONLY:
        reason = check_funding_exit(ex, sig)
        if reason:
            px = fetch_last_price(ex, sig["symbol"]) or sig.get("entry") or 0
            close_active_signal(reason, 0.0, float(px))
            return

    """
    Pro management:
      1) sync с биржей
      2) SL / partial TP / full TP
      3) BE + trail после partial
      4) auto-close при развороте H1
      5) таймаут и soft-алерты
    """
    act = STATE["active_signal"]
    if act is None:
        return

    # инициализация pro-полей
    if "stop_initial" not in act:
        act["stop_initial"] = act["stop"]
    if "partial_taken" not in act:
        act["partial_taken"] = False

    # 0) сверка с биржей
    sync_position_with_exchange(act)
    if STATE["active_signal"] is None:
        return
    act = STATE["active_signal"]
    _protection_watchdog(act)  # SL/TP реально стоят на бирже?
    if STATE["active_signal"] is None:
        return
    act = STATE["active_signal"]

    age_h = (time.time() - act["sent_at"]) / 3600
    if age_h > ACTIVE_HOURS:
        price = fetch_last_price(ex, act["symbol"]) or act["entry"]
        close_active_signal(f"таймаут {ACTIVE_HOURS}ч", 0.0, price)
        return

    price = fetch_last_price(ex, act["symbol"])
    if price is None:
        return
    price = float(price)
    cur_r = _current_r(act, price)
    if cur_r > act.get("max_favorable_r", 0):
        act["max_favorable_r"] = cur_r

    # 1) жёсткий стоп (текущий stop, мог быть BE)
    if act["dir"] == 1 and price <= float(act["stop"]):
        close_active_signal("стоп", -1.0 if not act.get("partial_taken") else max(-0.2, cur_r), price)
        # кулдаун с учётом обучения
        mult = LEARN_SYMBOL_COOLDOWN_MULT if learn_symbol_stats(act["symbol"])["bad"] else 1.0
        SYMBOL_COOLDOWN[act["symbol"]] = time.time() + SYMBOL_COOLDOWN_MIN * 60 * mult
        return
    if act["dir"] == -1 and price >= float(act["stop"]):
        close_active_signal("стоп", -1.0 if not act.get("partial_taken") else max(-0.2, cur_r), price)
        # кулдаун с учётом обучения
        mult = LEARN_SYMBOL_COOLDOWN_MULT if learn_symbol_stats(act["symbol"])["bad"] else 1.0
        SYMBOL_COOLDOWN[act["symbol"]] = time.time() + SYMBOL_COOLDOWN_MIN * 60 * mult
        return

    # 2) partial TP (partial_taken ставится только если partial реально прошёл)
    if PARTIAL_TP and not act.get("partial_taken") and cur_r >= PARTIAL_R:
        if act.get("traded"):
            pres = partial_close_exchange(act, PARTIAL_FRACTION)
        else:
            pres = {"ok": True, "msg": "partial (виртуальный)"}
        msg = pres.get("msg", "")
        if pres.get("ok"):
            act["partial_taken"] = True
            if BE_AFTER_PARTIAL:
                be = float(act["entry"])
                buf = abs(float(act["entry"]) - float(act["stop_initial"])) * 0.05
                act["stop"] = be + buf if act["dir"] == 1 else be - buf
                moved = move_exchange_sl(act, act["stop"])
                msg += f" | SL→BE {_fmt_price(act['stop'])}{' (биржа)' if moved else ''}"
            save_journal()
            send_telegram(
                f"🎯 Partial TP {PARTIAL_FRACTION*100:.0f}% на {PARTIAL_R:g}R\n"
                f"{act['symbol'].split('/')[0]} {act['side']}\n"
                f"Цена {_fmt_price(price)} · R {cur_r:+.2f}\n"
                f"{msg}\nОстаток до {RR_TARGET:g}R / трейл"
            )
            log(f"Partial: {act['symbol']} {msg}")
        elif time.time() - act.get("partial_fail_at", 0) > 900:
            act["partial_fail_at"] = time.time()
            send_telegram(f"⚠️ Partial не прошёл ({act['symbol'].split('/')[0]}): {msg}")

    # 3) full TP на остатке
    if act["dir"] == 1 and price >= float(act["tp"]):
        close_active_signal(f"цель {RR_TARGET:g}R", +float(RR_TARGET) if not act.get("partial_taken") else +(PARTIAL_FRACTION * PARTIAL_R + (1 - PARTIAL_FRACTION) * RR_TARGET), price)
        return
    if act["dir"] == -1 and price <= float(act["tp"]):
        close_active_signal(f"цель {RR_TARGET:g}R", +float(RR_TARGET) if not act.get("partial_taken") else +(PARTIAL_FRACTION * PARTIAL_R + (1 - PARTIAL_FRACTION) * RR_TARGET), price)
        return

    # 4) trail после partial
    if TRAIL_AFTER_PARTIAL and act.get("partial_taken"):
        try:
            df = fetch_df(ex, act["symbol"], "15m", limit=30)
            atr = float(df["atr"].iloc[-1]) if len(df) else 0
            if atr > 0:
                step = 0.1 * abs(float(act["entry"]) - float(act["stop_initial"]))
                if act["dir"] == 1:
                    trail = price - TRAIL_ATR_MULT * atr
                    if trail > float(act["stop"]) + step:
                        act["stop"] = trail
                        move_exchange_sl(act, trail)
                else:
                    trail = price + TRAIL_ATR_MULT * atr
                    if trail < float(act["stop"]) - step:
                        act["stop"] = trail
                        move_exchange_sl(act, trail)
        except Exception as e:
            log("trail:", str(e)[:80])

    # 5) auto-close при развороте H1
    if AUTO_CLOSE_H1:
        try:
            df_h1 = fetch_df(ex, act["symbol"], "1h", limit=400)
            tr = h1_trend(df_h1)
            if tr != 0 and tr != act["dir"] and cur_r < 0.3:
                close_active_signal("разворот H1", cur_r, price)
                return
            if tr != 0 and tr != act["dir"] and act.get("partial_taken"):
                # после partial тоже закрываем остаток против тренда
                close_active_signal("разворот H1 (остаток)", max(cur_r, 0.0), price)
                return
        except Exception as e:
            log("H1 auto-close:", str(e)[:80])

    # 6) soft alerts
    health = evaluate_position_health(ex, act, price)
    act["status"] = health["action"]
    if health["action"] in ("danger", "close_suggest"):
        # при AUTO_TRADE + close_suggest — закрываем
        if AUTO_TRADE and TRADE_ENABLED and health["action"] == "close_suggest":
            close_active_signal("auto: опасность", cur_r, price)
            return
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

    fund = sig.get("funding")
    fund_txt = ""
    if fund is not None:
        fund_txt = f"\n💰 Bybit: {fund*100:+.3f}% за 8ч"
        cmp = sig.get("funding_cmp") or {}
        parts = []
        for name in ("binance", "okx", "gate", "bingx"):
            v = cmp.get(name)
            if v is not None:
                parts.append(f"{name.capitalize()}: {v*100:+.3f}%")
        if parts:
            fund_txt += " | " + " | ".join(parts)
        fund_txt += f" | Swing H: {sig.get('swing_high',0):.4f} | L: {sig.get('swing_low',0):.4f}"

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
        f"Тренд H1 → Структура → Sweep → Подтверждение\n"
        f"Сетап: SMC + Sweep + false-break filter\n"
        f"Глубина прокола: {sig.get('sweep_depth_atr', 0):.2f} ATR\n"
        f"День: {day_txt}\n"
        f"\n"
        f"🏗 Структура (BOS/CHoCH · OB · FVG · OTE)\n"
        f"{(sig.get('smc') or {}).get('summary', 'smc: н/д')}\n"
        f"\n"
        f"🔬 Микроструктура\n"
        f"{micro_txt}\n"
        f"Funding: {sig.get('funding') or 'н/д'} | ΔOI: {sig.get('oi_delta') or 'н/д'}% | Taker: {sig.get('taker_ratio') or 'н/д'}\n"
        f"Качество: {sig.get('quality', '—')}/5{fund_txt}\n"
        f"{'⚠️ Киты против' if sig.get('whale_warn') else ''}\n"
        f"{'⚠️ Liq-кластер против' if sig.get('liq_warn') else ''}\n"
        f"{'⚠️ Спот не подтверждает' if sig.get('spot_warn') else ''}\n"
        f"\n"
        f"📐  Логика входа\n"
        f"• {trend_txt}\n"
        f"• {pull_txt}\n"
        f"• {conf_txt}\n"
        f"• {day_rule}\n"
        f"• SMC: {(sig.get('smc') or {}).get('summary', '—')}\n"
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
# ----------------------------- Backtest engine -----------------------------
def _day_pct_from_df(df_h1: pd.DataFrame, i: int) -> float | None:
    """Приблизительный % дня: close vs close ~24h назад (24 H1 bars)."""
    if i < 24:
        return None
    c0 = float(df_h1["close"].iloc[i - 24])
    c1 = float(df_h1["close"].iloc[i])
    if c0 <= 0:
        return None
    return (c1 - c0) / c0 * 100.0


def _btc_change_at(df_btc: pd.DataFrame | None, ts: int) -> dict:
    if df_btc is None or len(df_btc) < BTC_STORM_BARS + 1:
        return {"ok": False, "change": 0.0, "storm": False}
    # ближайший индекс по времени
    times = df_btc["ts"].values
    idx = int(np.searchsorted(times, ts - 2700000, side="right") - 1)
    if idx < BTC_STORM_BARS:
        return {"ok": False, "change": 0.0, "storm": False}
    c0 = float(df_btc["close"].iloc[idx - BTC_STORM_BARS])
    c1 = float(df_btc["close"].iloc[idx])
    if c0 <= 0:
        return {"ok": False, "change": 0.0, "storm": False}
    ch = (c1 - c0) / c0 * 100.0
    return {"ok": True, "change": ch, "storm": abs(ch) >= BTC_STORM_PCT, "dir": 1 if ch > 0 else -1}


def run_backtest(ex, symbol: str, params: dict | None = None) -> dict:
    """
    Бэктест на правилах бота.
    params перекрывает env (для /backtest ETH rr=1.5).
    """
    p = {
        "bars_h1": BT_BARS_H1,
        "bars_m15": BT_BARS_M15,
        "warmup": BT_WARMUP,
        "max_hold": BT_MAX_HOLD_BARS,
        "rr": BT_RR,
        "fee_bps": BT_FEE_BPS,
        "slip_bps": BT_SLIP_BPS,
        "use_smc": BT_USE_SMC and SMC_ENABLED,
        "use_btc": BT_USE_BTC and BTC_FILTER,
        "use_day": BT_USE_DAY,
        "use_act": os.getenv("BT_USE_ACT", "1").strip() == "1" and ACT_ENABLED,
        "use_strict": os.getenv("BT_USE_STRICT", "1").strip() == "1" and SIGNAL_STRICT,
        "one_pos": BT_ONE_POSITION,
    }
    if params:
        p.update({k: v for k, v in params.items() if v is not None})

    try:
        df_h1 = fetch_df(ex, symbol, "1h", limit=int(p["bars_h1"]))
        df_m15 = fetch_df(ex, symbol, "15m", limit=int(p["bars_m15"]))
    except Exception as e:
        return {"ok": False, "msg": f"Данные: {e}"}

    warm = int(p["warmup"])
    if len(df_h1) < 60 or len(df_m15) < warm + 20:
        return {"ok": False, "msg": f"Мало истории (M15={len(df_m15)}, нужно >{warm + 20})"}

    df_btc = None
    if p["use_btc"]:
        try:
            df_btc = fetch_df(ex, "BTC/USDT:USDT", "1h", limit=int(p["bars_h1"]))
        except Exception:
            try:
                df_btc = fetch_df(ex, "BTC/USDT", "1h", limit=int(p["bars_h1"]))
            except Exception:
                pass

    rr = float(p["rr"])
    fee_r_frac = (float(p["fee_bps"]) + float(p["slip_bps"])) / 10000.0  # от notional; переведём в R позже
    trades = []
    rej: dict = {}
    i = warm
    while i < len(df_m15) - 2:
        m15 = df_m15.iloc[: i + 1]
        ts = int(m15["ts"].iloc[-1])
        # H1-бар считаем закрытым, только если его закрытие <= закрытию M15-свечи (без заглядывания вперёд)
        h1_idx = int(np.searchsorted(df_h1["ts"].values, ts - 2700000, side="right") - 1)
        if h1_idx < 55:
            i += 1
            continue
        h1 = df_h1.iloc[: h1_idx + 1]

        trend = h1_trend(h1)
        if trend == 0:
            i += 1
            continue

        if p["use_act"] and not activity_check(h1, m15)[0]:
            i += 1
            continue

        if p["use_day"]:
            day_pct = _day_pct_from_df(h1, h1_idx)
            if not day_bias_ok(trend, day_pct):
                i += 1
                continue

        if p["use_btc"]:
            btc = _btc_change_at(df_btc, ts)
            if not btc_filter_allows(trend, symbol, btc):
                i += 1
                continue

        if p["use_smc"]:
            smc_h1 = analyze_smc(h1)
            smc_m15 = analyze_smc(m15)
            smc = {
                **smc_m15,
                "bias": smc_h1.get("bias", 0),
                "last_event": smc_h1.get("last_event"),
                "event_dir": smc_h1.get("event_dir", 0),
                "bos_ok_long": smc_h1.get("bos_ok_long"),
                "bos_ok_short": smc_h1.get("bos_ok_short"),
                "zone_ok_long": smc_m15.get("zone_ok_long"),
                "zone_ok_short": smc_m15.get("zone_ok_short"),
            }
            if not smc_allows(trend, smc):
                i += 1
                continue

        sig = find_pullback_signal(m15, trend)
        if not sig:
            i += 1
            continue

        if p["use_strict"]:
            ok_s, why_s = strict_signal_gate(sig, h1, m15)
            if not ok_s:
                rej[why_s] = rej.get(why_s, 0) + 1
                i += 1
                continue

        # Вход на открытии следующей свечи (как в правилах)
        if i + 1 >= len(df_m15):
            i += 1
            continue
        entry = float(df_m15["open"].iloc[i + 1])
        stop = float(sig["stop"])
        risk = abs(entry - stop)
        if risk <= 0:
            i += 1
            continue
        # TP по параметру BT_RR (может отличаться от сигнального)
        direction = int(sig["dir"])
        if direction == 1:
            tp = entry + rr * risk
        else:
            tp = entry - rr * risk

        # издержки в долях R: (fee+slip)*entry / risk ≈ bps * entry / risk
        cost_r = (float(p["fee_bps"]) + float(p["slip_bps"])) / 10000.0 * entry / risk

        exit_price = None
        exit_reason = "timeout"
        pnl_r = 0.0
        j_exit = min(i + 1 + int(p["max_hold"]), len(df_m15) - 1)
        for j in range(i + 1, j_exit + 1):
            hi = float(df_m15["high"].iloc[j])
            lo = float(df_m15["low"].iloc[j])
            if direction == 1:
                if lo <= stop:
                    exit_price, exit_reason, pnl_r, j_exit = stop, "стоп", -1.0, j
                    break
                if hi >= tp:
                    exit_price, exit_reason, pnl_r, j_exit = tp, f"цель {rr:g}R", rr, j
                    break
            else:
                if hi >= stop:
                    exit_price, exit_reason, pnl_r, j_exit = stop, "стоп", -1.0, j
                    break
                if lo <= tp:
                    exit_price, exit_reason, pnl_r, j_exit = tp, f"цель {rr:g}R", rr, j
                    break
        if exit_price is None:
            exit_price = float(df_m15["close"].iloc[j_exit])
            if direction == 1:
                pnl_r = (exit_price - entry) / risk
            else:
                pnl_r = (entry - exit_price) / risk
            exit_reason = "timeout"

        pnl_r = float(pnl_r) - cost_r
        trades.append({
            "symbol": symbol,
            "side": sig["side"],
            "entry": entry,
            "exit": exit_price,
            "pnl_r": round(pnl_r, 3),
            "reason": exit_reason,
            "ts": ts,
            "cost_r": round(cost_r, 3),
            "traded": False,
        })
        if p["one_pos"]:
            i = j_exit + 1
        else:
            i += 1

    st = calc_stats(trades)
    return {
        "ok": True,
        "symbol": symbol,
        "trades": trades,
        "stats": st,
        "bars_m15": len(df_m15),
        "bars_h1": len(df_h1),
        "params": p,
        "strict_rejects": rej,
    }


def fmt_backtest(res: dict) -> str:
    if not res.get("ok"):
        return f"Бэктест ошибка: {res.get('msg')}"
    st = res["stats"]
    p = res.get("params") or {}
    sym = res["symbol"].replace(":USDT", "")
    flags = []
    flags.append("day" if p.get("use_day") else "no-day")
    flags.append("BTC" if p.get("use_btc") else "no-BTC")
    flags.append("act" if p.get("use_act") else "no-act")
    flags.append("strict" if p.get("use_strict") else "no-strict")
    flags.append("SMC" if p.get("use_smc") else "no-SMC")
    flags.append(f"RR={p.get('rr', BT_RR):g}")
    flags.append(f"hold≤{p.get('max_hold', BT_MAX_HOLD_BARS)}")
    lines = [
        f"📊 Бэктест · {sym}",
        "━" * 28,
        f"История: H1 {res['bars_h1']} · M15 {res['bars_m15']} баров",
        f"Фильтры: {' · '.join(flags)}",
        f"Издержки: fee {p.get('fee_bps', BT_FEE_BPS):g} + slip {p.get('slip_bps', BT_SLIP_BPS):g} bps",
        f"Сделок: {st['n']}  (W {st['wins']} / L {st['losses']} / BE {st['be']})",
        f"Winrate: {st['winrate']:.1f}%",
        f"Сумма R: {st['sum_r']:+.2f}R",
        f"Avg R: {st['avg_r']:+.3f}R",
        f"Expectancy: {st['expectancy']:+.3f}R",
        f"PF: {st['pf']:.2f}",
        f"Max DD: {st['max_dd_r']:.2f}R",
        "",
        "Без partial/BE/трейла, L2, quality и обучения. Ориентир, не прогноз.",
    ]
    _rj = res.get("strict_rejects") or {}
    if _rj:
        lines.append("")
        lines.append("Строгий фильтр отсёк: " + ", ".join(f"{k} {v}" for k, v in sorted(_rj.items(), key=lambda kv: -kv[1])))
    if st["n"] and res["trades"]:
        lines.append("")
        lines.append("Последние 5:")
        for t in res["trades"][-5:]:
            lines.append(f"  {t['side']} {t['pnl_r']:+.2f}R · {t['reason']}")
    return "\n".join(lines)



def get_funding_and_oi(ex, symbol: str) -> dict | None:
    """Funding rate + грубая оценка ΔOI. Возвращает None при ошибке."""
    try:
        # funding
        fr = ex.fetch_funding_rate(symbol)
        rate = float(fr.get("fundingRate") or fr.get("funding_rate") or 0)
        # OI history (если есть)
        oi_delta = 0.0
        try:
            if hasattr(ex, "fetch_open_interest_history"):
                hist = ex.fetch_open_interest_history(symbol, "1h", limit=OI_DELTA_LOOKBACK + 1)
                if hist and len(hist) >= 2:
                    old = float(hist[0].get("openInterest") or hist[0].get("openInterestAmount") or 0)
                    new = float(hist[-1].get("openInterest") or hist[-1].get("openInterestAmount") or 0)
                    if old > 0:
                        oi_delta = (new - old) / old * 100.0
        except Exception:
            pass
        return {"funding": rate, "oi_delta_pct": oi_delta}
    except Exception as e:
        log(f"funding/oi {symbol}: {str(e)[:80]}")
        return None


def funding_oi_allows(side_dir: int, data: dict | None) -> bool:
    if not FUNDING_OI_ENABLED or not data:
        return True
    fr = float(data.get("funding") or 0)
    oi_d = float(data.get("oi_delta_pct") or 0)
    # перегретый funding против нас
    if side_dir == 1 and fr > FUNDING_MAX_ABS:
        return False
    if side_dir == -1 and fr < -FUNDING_MAX_ABS:
        return False
    # сильное падение OI — не новые деньги
    min_oi = OI_DELTA_MIN_PCT
    if OI_DELTA_STRICT:
        min_oi = max(min_oi, -0.5)  # жёстче
    if oi_d < min_oi:
        return False
    return True


def get_taker_ratio(ex, symbol: str, minutes: int = 30) -> float | None:
    """Доля taker-buy volume за последние N минут. 0.5 = нейтрально."""
    try:
        since = int((time.time() - minutes * 60) * 1000)
        trades = ex.fetch_trades(symbol, since=since, limit=500)
        if not trades:
            return None
        buy_vol = sell_vol = 0.0
        for t in trades:
            vol = float(t.get("amount") or 0) * float(t.get("price") or 0)
            side = (t.get("side") or "").lower()
            if side == "buy":
                buy_vol += vol
            elif side == "sell":
                sell_vol += vol
        total = buy_vol + sell_vol
        if total <= 0:
            return None
        return buy_vol / total
    except Exception as e:
        log(f"taker {symbol}: {str(e)[:80]}")
        return None


def taker_allows(side_dir: int, ratio: float | None) -> bool:
    if not TAKER_GATE_ENABLED or ratio is None:
        return True
    if side_dir == 1:
        return ratio >= TAKER_MIN_LONG
    if side_dir == -1:
        return ratio <= TAKER_MAX_SHORT
    return True



def learn_symbol_stats(symbol: str, window: int = LEARN_WINDOW) -> dict:
    """Статистика по символу за последние сделки."""
    rows = [h for h in TRADE_HISTORY if h.get("symbol") == symbol][-window:]
    if not rows:
        return {"n": 0, "sum_r": 0.0, "expectancy": 0.0, "bad": False}
    s = sum(float(h.get("pnl_r") or 0) for h in rows)
    n = len(rows)
    exp = s / n if n else 0.0
    return {
        "n": n,
        "sum_r": round(s, 2),
        "expectancy": round(exp, 3),
        "bad": n >= LEARN_MIN_TRADES and exp < LEARN_BAD_EXPECTANCY,
    }


def learn_global_stats(window: int = LEARN_WINDOW) -> dict:
    """Общая статистика последних сделок."""
    rows = TRADE_HISTORY[-window:]
    if not rows:
        return {"n": 0, "expectancy": 0.0, "tighten": False}
    s = sum(float(h.get("pnl_r") or 0) for h in rows)
    n = len(rows)
    exp = s / n if n else 0.0
    return {
        "n": n,
        "expectancy": round(exp, 3),
        "tighten": n >= LEARN_MIN_TRADES and exp < LEARN_BAD_EXPECTANCY,
    }




def auto_should_pause() -> bool:
    """Пауза, если последние сделки плохие."""
    global AUTO_PAUSED
    if not AUTO_MODE:
        return False
    rows = TRADE_HISTORY[-AUTO_PAUSE_WINDOW:]
    if len(rows) < AUTO_PAUSE_WINDOW:
        return AUTO_PAUSED
    s = sum(float(h.get("pnl_r") or 0) for h in rows)
    exp = s / len(rows)
    if exp < AUTO_PAUSE_EXPECTANCY:
        AUTO_PAUSED = True
        return True
    if AUTO_PAUSED and exp >= AUTO_RESUME_EXPECTANCY:
        AUTO_PAUSED = False
    return AUTO_PAUSED


def auto_allows_entry(quality: float) -> bool:
    if not AUTO_MODE:
        return True
    if auto_should_pause():
        return False
    return quality >= AUTO_MIN_QUALITY


def quality_score(sig: dict, foi: dict | None, taker_r: float | None, smc: dict | None) -> float:
    # Баллы качества 0-5, нормированные на реально доступные компоненты
    # (иначе выключенные фильтры навсегда занижают оценку).
    score = 0.0
    avail = 2  # день + глубина sweep доступны всегда
    d = sig.get("dir")
    if smc is not None:
        avail += 1
        if (d == 1 and smc.get("bos_ok_long")) or (d == -1 and smc.get("bos_ok_short")):
            score += 1.0
    if foi:
        avail += 1
        if abs(float(foi.get("funding") or 0)) < FUNDING_MAX_ABS * 0.6:
            score += 1.0
    if taker_r is not None:
        avail += 1
        if d == 1 and taker_r >= TAKER_MIN_LONG + 0.03:
            score += 1.0
        elif d == -1 and taker_r <= TAKER_MAX_SHORT - 0.03:
            score += 1.0
    day = sig.get("day_pct")
    if day is not None:
        if d == 1 and day > 0.5:
            score += 1.0
        elif d == -1 and day < -0.5:
            score += 1.0
    depth = float(sig.get("sweep_depth_atr") or 0)
    if 0.4 <= depth <= 1.4:
        score += 1.0
    return round(score / avail * 5.0, 2)


def learn_allows(symbol: str, global_stats: dict) -> tuple[bool, str]:
    """
    Решает, можно ли брать сигнал по символу.
    Возвращает (разрешено, причина).
    """
    if not LEARN_ENABLED:
        return True, ""
    sym = learn_symbol_stats(symbol)
    if sym["bad"]:
        return False, f"learn: {symbol} expectancy {sym['expectancy']:+.2f}R за {sym['n']} сделок"
    # глобально плохой период — не блокируем полностью, но можно ужесточить позже
    return True, ""




def get_liq_magnet_bias(ex, symbol: str, price: float, atr: float) -> int:
    """
    Грубая оценка: если рядом много недавних ликвидаций в одну сторону —
    возвращает 1 (магнит вверх) / -1 (вниз) / 0.
    """
    if not LIQ_MAGNET or atr <= 0:
        return 0
    try:
        # Bybit public liquidations если доступны
        if hasattr(ex, "fetch_liquidations"):
            liqs = ex.fetch_liquidations(symbol, limit=50)
            up = down = 0
            for l in liqs or []:
                lp = float(l.get("price") or 0)
                if abs(lp - price) / atr > LIQ_MAGNET_DIST_ATR:
                    continue
                side = (l.get("side") or "").lower()
                if side == "sell":  # long liq
                    down += 1
                elif side == "buy":
                    up += 1
            if up > down * 1.8:
                return 1
            if down > up * 1.8:
                return -1
    except Exception:
        pass
    return 0


def spot_vs_perps_ok(ex, symbol: str, side_dir: int) -> bool:
    """
    Для BTC/ETH: если перпы сильно в одну сторону, а спот нет — не chase.
    Возвращает True если ок входить.
    """
    if not SPOT_CVD_FILTER:
        return True
    base = symbol.split("/")[0].upper()
    if base not in ("BTC", "ETH"):
        return True
    try:
        # упрощённо: сравниваем последние сделки perp vs spot
        perp_trades = ex.fetch_trades(symbol, limit=100)
        spot_sym = f"{base}/USDT"
        try:
            spot_trades = ex.fetch_trades(spot_sym, limit=100)
        except Exception:
            return True
        def bias(trades):
            b = s = 0
            for t in trades or []:
                side = (t.get("side") or "").lower()
                if side == "buy":
                    b += 1
                elif side == "sell":
                    s += 1
            return b - s
        pb = bias(perp_trades)
        sb = bias(spot_trades)
        # перпы сильно вверх, спот нет — не лонговать
        if side_dir == 1 and pb > 15 and sb < 5:
            return False
        if side_dir == -1 and pb < -15 and sb > -5:
            return False
    except Exception:
        pass
    return True


def tod_quality_boost() -> float:
    """Возвращает бонус к качеству в окне US open."""
    if not TOD_FILTER:
        return 0.0
    from datetime import datetime, timezone
    h = datetime.now(timezone.utc).hour
    if abs(h - TOD_BOOST_HOUR) <= TOD_BOOST_WINDOW or abs(h - TOD_BOOST_HOUR) >= 24 - TOD_BOOST_WINDOW:
        return 0.5
    return 0.0


def get_whale_bias(symbol_base: str) -> dict:
    """
    Смотрит позиции топ-кошельков Hyperliquid по монете.
    Возвращает {'long': usd, 'short': usd, 'bias': 1/-1/0}
    """
    if not WHALE_FILTER:
        return {"long": 0, "short": 0, "bias": 0}
    long_usd = short_usd = 0.0
    try:
        import requests
        for w in WHALE_WALLETS:
            try:
                r = requests.post(
                    "https://api.hyperliquid.xyz/info",
                    json={"type": "clearinghouseState", "user": w},
                    timeout=8,
                )
                if r.status_code != 200:
                    continue
                data = r.json()
                for pos in data.get("assetPositions") or []:
                    p = pos.get("position") or {}
                    coin = str(p.get("coin") or "").upper()
                    if symbol_base.upper() not in coin and coin not in symbol_base.upper():
                        continue
                    sz = float(p.get("szi") or 0)
                    entry = float(p.get("entryPx") or 0)
                    usd = abs(sz * entry)
                    if usd < WHALE_MIN_SIZE_USD:
                        continue
                    if sz > 0:
                        long_usd += usd
                    else:
                        short_usd += usd
            except Exception:
                continue
    except Exception as e:
        log("whale fetch:", str(e)[:80])
    bias = 0
    if long_usd > short_usd * 1.5:
        bias = 1
    elif short_usd > long_usd * 1.5:
        bias = -1
    return {"long": long_usd, "short": short_usd, "bias": bias}



def compare_funding(symbol: str) -> dict:
    """Сравнить funding на Bybit, Binance, OKX, Gate, BingX."""
    result = {"bybit": None, "binance": None, "okx": None, "gate": None, "bingx": None}
    exchanges = {
        "bybit": "bybit",
        "binance": "binanceusdm",
        "okx": "okx",
        "gate": "gate",
        "bingx": "bingx",
    }
    for name, ex_id in exchanges.items():
        try:
            ex = ccxt_create(ex_id)
            fr = ex.fetch_funding_rate(symbol)
            result[name] = float(fr.get("fundingRate") or fr.get("funding_rate") or 0)
        except Exception:
            result[name] = None
    return result

def ccxt_create(ex_id: str):
    import ccxt
    if ex_id == "bybit":
        return ccxt.bybit({"enableRateLimit": True, "options": {"defaultType": "swap"}})
    if ex_id == "binanceusdm":
        return ccxt.binanceusdm({"enableRateLimit": True})
    if ex_id == "okx":
        return ccxt.okx({"enableRateLimit": True, "options": {"defaultType": "swap"}})
    if ex_id == "gate":
        return ccxt.gate({"enableRateLimit": True, "options": {"defaultType": "swap"}})
    if ex_id == "bingx":
        return ccxt.bingx({"enableRateLimit": True, "options": {"defaultType": "swap"}})
    return ccxt.bybit({"enableRateLimit": True})


def best_funding_spreads(symbols: list[str], top: int = 5) -> list[dict]:
    """Топ пар с самым большим спредом funding между биржами."""
    rows = []
    for symbol in symbols[:40]:
        try:
            cmp = compare_funding(symbol)
            rates = {k: v for k, v in cmp.items() if v is not None}
            if len(rates) < 2:
                continue
            hi = max(rates.values())
            lo = min(rates.values())
            spread = hi - lo
            if spread < 0.0003:
                continue
            hi_ex = max(rates, key=rates.get)
            lo_ex = min(rates, key=rates.get)
            rows.append({
                "symbol": symbol,
                "spread": spread,
                "high_ex": hi_ex,
                "high": hi,
                "low_ex": lo_ex,
                "low": lo,
            })
        except Exception:
            continue
    rows.sort(key=lambda x: x["spread"], reverse=True)
    return rows[:top]

def scan_funding_extremes(ex, symbols: list[str]) -> list[dict]:
    """Скан экстремального funding: толпа в лонгах/шортах → сигнал против."""
    out = []
    if is_daily_limit_hit() or (AUTO_MODE and auto_should_pause()) or is_signal_active() or is_pending():
        return out
    for symbol in symbols[:80]:
        if is_symbol_used(symbol) or SYMBOL_COOLDOWN.get(symbol, 0) > time.time():
            continue
        try:
            fr = ex.fetch_funding_rate(symbol)
            rate = float(fr.get("fundingRate") or fr.get("funding_rate") or 0)
            if abs(rate) < FUNDING_EXTREME:
                continue
            cmp = compare_funding(symbol)
            # толпа в лонгах (rate > 0) → ищем шорт; в шортах → лонг
            side = "short" if rate > 0 else "long"
            ticker = ex.fetch_ticker(symbol)
            price = float(ticker.get("last") or ticker.get("close") or 0)
            if price <= 0:
                continue
            # простой ATR-стоп
            df = fetch_df(ex, symbol, "15m", 100)
            if df is None or len(df) < 30:
                continue
            atr = float(df["atr"].iloc[-1]) if "atr" in df.columns and pd.notna(df["atr"].iloc[-1]) else price * 0.012
            # уровни: недавние свинг high/low
            look = df.tail(40)
            swing_high = float(look["high"].max())
            swing_low = float(look["low"].min())
            if side == "long":
                entry = price
                stop = min(price - atr * 1.4, swing_low - atr * 0.2)
                tp = entry + RR_TARGET * (entry - stop)  # цель ровно RR_TARGET·R, как везде в боте
            else:
                entry = price
                stop = max(price + atr * 1.4, swing_high + atr * 0.2)
                tp = entry - RR_TARGET * (stop - entry)
            side_up = side.upper()
            risk = abs(entry - stop)
            if risk <= 0 or _cost_too_high(entry, risk):
                continue
            sig = {
                "symbol": symbol,
                "side": side_up,
                "dir": 1 if side == "long" else -1,
                "entry": entry,
                "stop": stop,
                "tp": tp,
                "risk": risk,
                "funding": rate,
                "funding_cmp": cmp,
                "reason": f"Funding extreme {rate*100:.3f}% → {side_up}",
                "bars": 0,
                "day_pct": None,
                "ts": int(time.time()),
                "score": 6,
                "quality": 6,
                "swing_high": swing_high,
                "swing_low": swing_low,
                "atr": atr,
            }
            try:
                sig["chart_path"] = render_signal_chart(df, sig)
            except Exception:
                sig["chart_path"] = None
            out.append(sig)
        except Exception:
            continue
    return out

def scan_once(ex, symbols: list[str]) -> list[dict]:
    if AUTO_MODE and auto_should_pause():
        log("AUTO: пауза (плохая серия)")
        return []
    reset_daily_if_needed()

    if is_daily_limit_hit():
        log("Дневной лимит убытка достигнут — сигналы не ищем")
        return []
    if funding_blocked_now():
        log("Окно funding — вход пропущен")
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
    skipped_flat = 0
    STRICT_SCAN.clear()
    skipped_obi = 0
    skipped_btc = 0
    btc_ctx = fetch_btc_context(ex) if BTC_FILTER else {"ok": False}
    if btc_ctx.get("ok") and btc_ctx.get("storm"):
        log(f"BTC storm: {btc_ctx['change']:+.2f}% / {BTC_STORM_BARS}H")

    for symbol in symbols:
        if is_symbol_used(symbol) or SYMBOL_COOLDOWN.get(symbol, 0) > time.time():
            continue
        try:
            df_h1 = fetch_df(ex, symbol, "1h", limit=400)
            df_m15 = fetch_df(ex, symbol, "15m", limit=160)
        except Exception as e:
            errors += 1
            STATE["last_error"] = f"{symbol}: {str(e)[:200]}"
            continue

        trend = h1_trend(df_h1)
        if trend == 0:
            continue

        act_ok, act_m = activity_check(df_h1, df_m15)
        if not act_ok:
            skipped_flat += 1  # монета «стоит» / пила — не берём в работу
            continue

        day_pct = _day_pct_from_df(df_h1, len(df_h1) - 1)
        if day_pct is None:
            day_pct = DAY_CHANGE.get(symbol)
        if not day_bias_ok(trend, day_pct):
            skipped_day += 1
            continue  # слив → не лонг; памп → не шорт

        if not btc_filter_allows(trend, symbol, btc_ctx):
            skipped_btc += 1
            continue

        # кулдаун символа после стопа (с учётом обучения)
        cd_until = SYMBOL_COOLDOWN.get(symbol, 0)
        if cd_until and time.time() < cd_until:
            continue

        # самообучение: пропускаем плохие символы
        gstats = learn_global_stats()
        ok_learn, learn_reason = learn_allows(symbol, gstats)
        if not ok_learn:
            log(learn_reason)
            continue

        # Funding rate + ΔOI
        foi = get_funding_and_oi(ex, symbol) if FUNDING_OI_ENABLED else None
        if not funding_oi_allows(trend, foi):
            skipped_obi += 1
            continue

        # Hard taker / CVD gate
        taker_r = get_taker_ratio(ex, symbol, TAKER_LOOKBACK_MIN) if TAKER_GATE_ENABLED else None
        if not taker_allows(trend, taker_r):
            skipped_obi += 1
            continue

        sig = find_pullback_signal(df_m15, trend)
        if sig is None:
            continue

        ok_strict, why_strict = strict_signal_gate(sig, df_h1, df_m15)
        if not ok_strict:
            STRICT_SCAN[why_strict] = STRICT_SCAN.get(why_strict, 0) + 1
            continue

        # Whale bias — только в карточку, не режет
        if WHALE_FILTER:
            base = symbol.split("/")[0]
            wb = get_whale_bias(base)
            sig["whale_bias"] = wb
            if wb["bias"] != 0 and wb["bias"] != trend:
                sig["whale_warn"] = True

        # Liquidation magnet — только инфо
        if LIQ_MAGNET:
            last = float(df_m15["close"].iloc[-1])
            atr_v = float(df_m15["atr"].iloc[-1] or 0)
            lb = get_liq_magnet_bias(ex, symbol, last, atr_v)
            sig["liq_bias"] = lb
            if lb != 0 and lb != trend:
                sig["liq_warn"] = True

        # Spot vs Perps — только предупреждение
        if SPOT_CVD_FILTER and not spot_vs_perps_ok(ex, symbol, trend):
            sig["spot_warn"] = True

        # Time-of-day quality boost
        sig["tod_boost"] = tod_quality_boost()
        if sig is None:
            continue

        # SMC: структура H1 (BOS/CHoCH) + зоны M15 (OB/FVG/OTE)
        smc_h1 = analyze_smc(df_h1)
        smc_m15 = analyze_smc(df_m15)
        # BOS/bias — с H1; зоны входа — с M15 (ближе к точке входа)
        smc = {
            **smc_m15,
            "bias": smc_h1.get("bias", 0),
            "last_event": smc_h1.get("last_event"),
            "event_dir": smc_h1.get("event_dir", 0),
            "bos_ok_long": smc_h1.get("bos_ok_long"),
            "bos_ok_short": smc_h1.get("bos_ok_short"),
            "summary": f"H1:{smc_h1.get('summary')} | M15:{smc_m15.get('summary')}",
            "zone_ok_long": smc_m15.get("zone_ok_long"),
            "zone_ok_short": smc_m15.get("zone_ok_short"),
        }
        if not smc_allows(trend, smc):
            skipped_obi += 1  # считаем в общем «отсеве фильтров»
            continue

        # Quality score (после SMC и дневного контекста, чтобы все компоненты были заполнены)
        sig["day_pct"] = day_pct
        q = quality_score(sig, foi, taker_r, smc)
        sig["quality"] = q
        if QUALITY_MODE and q < QUALITY_MIN_SCORE:
            skipped_obi += 1
            continue
        if AUTO_MODE and not auto_allows_entry(q):
            skipped_obi += 1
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
        sig["smc"] = smc
        sig["funding"] = foi["funding"] if foi else None
        sig["oi_delta"] = foi["oi_delta_pct"] if foi else None
        sig["taker_ratio"] = taker_r
        # график с уровнями для карточки
        try:
            sig["chart_path"] = render_signal_chart(df_m15, sig)
        except Exception:
            sig["chart_path"] = None
        found.append(sig)

    if errors and errors > len(symbols) * 0.4:
        log(f"Много ошибок данных: {errors}/{len(symbols)}")
    if skipped_flat:
        log(f"Отсеяно как «стоят»/пила: {skipped_flat}")
    if STRICT_SCAN:
        log("Строгий фильтр отсёк: " + ", ".join(f"{k} {v}" for k, v in sorted(STRICT_SCAN.items(), key=lambda kv: -kv[1])))
    if skipped_day:
        log(f"Отсеяно по дневному контексту: {skipped_day}")
    if skipped_btc:
        log(f"Отсеяно по BTC-фильтру: {skipped_btc}")
    if skipped_obi:
        log(f"Отсеяно фильтрами: {skipped_obi}")
    log(f"Scan done. Signals: {len(found)} | skipped_filters: {skipped_obi}")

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
    load_journal()

    send_telegram(
        f"✅ inflow_scanner_v4_full запущен\n"
        f"Скан: до {TOP_N} пар | объём ≥ {MIN_VOLUME/1e6:.0f}M\n"
        f"В игре: |Δ24ч| ≥ {MIN_CHANGE_PCT}% | ATR ≥ {MIN_ATR_PCT}%\n"
        f"День: лонг только если ≥ {LONG_MIN_DAY_PCT:+g}% | "
        f"шорт только если ≤ {SHORT_MAX_DAY_PCT:+g}%\n"
        f"Вход: H1 тренд → снятие стопов (sweep) → подтверждение M15\n"
        f"Риск {RISK_PCT}% | 2R | 1 сделка\n"
        f"Одна монета — один раз: {'ВКЛ' if ONE_SHOT_SYMBOLS else 'выкл'}"
        f"{' (навсегда)' if ONE_SHOT_SYMBOLS and ONE_SHOT_DAYS == 0 else ''}\n"
        f"Активность: диапазон 24ч ≥ {MIN_RANGE24_PCT:g}% | 4ч ≥ {ACT_MIN_RANGE4H_PCT:g}% | "
        f"ATR H1 ≥ {ACT_MIN_ATR_H1_PCT:g}% | объём ≥ {ACT_MIN_VOL_RATIO:g}× | ER ≥ {ACT_MIN_ER:g}\n"
        f"Строгий фильтр ложных сигналов: {'ВКЛ' if SIGNAL_STRICT else 'выкл'} "
        f"(место до цели ≥ {ST_ROOM_MIN_R:g}R, подтверждение ≤ {ST_MAX_BARS} св., стоп {ST_MIN_RISK_ATR:g}–{ST_MAX_RISK_ATR:g} ATR)\n"
        f"\n"
        f"Кнопки: Открыть / Пропустить / Закрыть\n"
        f"SMC: {'ВКЛ' if SMC_ENABLED else 'выкл'} (BOS/CHoCH/OB/FVG/OTE) | "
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
            scan_symbols = [x for x in symbols if not is_symbol_used(x)]
            signals = (
                scan_funding_extremes(ex, scan_symbols) if FUNDING_SCAN_ONLY else scan_once(ex, scan_symbols)
            )
            STATE["scans"] += 1
            STATE["last_scan"] = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")
            log(f"Скан #{STATE['scans']}: пар {len(scan_symbols)}, найдено {len(signals)}")

            for s in signals:
                if SYMBOL_COOLDOWN.get(s["symbol"], 0) > time.time() or is_symbol_used(s["symbol"]):
                    continue  # пауза после отказа/стопа или монета уже была в работе
                key = (s["symbol"], s["side"], s["ts"])
                if key in seen_ts:
                    continue
                seen_ts.add(key)

                base = s["symbol"].split("/")[0]
                chart = s.get("chart_path")
                mode_lbl = "DEMO" if BYBIT_DEMO else "LIVE"
                short_cap = (
                    f"{'🟢' if s['side'] == 'LONG' else '🔴'} {base}USDT {s['side']}\n"
                    f"Liquidity Sweep · вход {_fmt_price(s['entry'])}\n"
                    f"Стоп {_fmt_price(s['stop'])} · TP {_fmt_price(s['tp'])}"
                )
                can_trade = (
                    TRADE_ENABLED
                    and not is_signal_active()
                    and not is_pending()
                    and not is_daily_limit_hit()
                    and not auto_should_pause()
                    and not is_symbol_used(s["symbol"])
                )
                if can_trade and AUTO_TRADE:
                    STATE["signals_sent"] += 1
                    trade_info = open_exchange_trade(s)
                    if trade_info.get("ok"):
                        s["traded"] = True
                        s["trade_amount"] = trade_info.get("amount")
                        s["order_id"] = trade_info.get("order_id")
                        mark_signal_active(s)  # монета фиксируется как «в работе», сопровождение включено
                        if chart and os.path.isfile(chart):
                            send_telegram_photo(chart, short_cap)
                        send_telegram(
                            f"🤖 АВТОСДЕЛКА [{mode_lbl}] · качество {s.get('quality', '—')}/5\n"
                            f"{base}USDT {s['side']}\n"
                            f"Вход ≈ {_fmt_price(s['entry'])} | SL {_fmt_price(s['stop'])} | "
                            f"TP {_fmt_price(s['tp'])}\n"
                            f"✅ {trade_info.get('msg')}\nOrder: {trade_info.get('order_id')}\n"
                            f"Монета больше повторяться не будет. Закрыть — кнопкой или /reset",
                            reply_markup=signal_keyboard("active"),
                        )
                    else:
                        register_entry_failure(s, str(trade_info.get("msg") or ""))
                    log(f"AUTO: {s['symbol']} {s['side']} ok={trade_info.get('ok')} {trade_info.get('msg')}")
                elif can_trade:
                    # ручной режим: карточка с кнопкой «Открыть»
                    if chart and os.path.isfile(chart):
                        send_telegram_photo(chart, short_cap)
                    res = send_telegram(fmt_signal(s), reply_markup=signal_keyboard("pending"))
                    if res:
                        STATE["signals_sent"] += 1
                        mark_signal_pending(s)
                        log(f"Сигнал отправлен (ждёт кнопку): {s['symbol']} {s['side']}")
                else:
                    log(f"Signal skipped (нет торговли/лимит/пауза/монета уже была): {s['symbol']} {s['side']}")

            # --- ранние алерты: цена подходит (с графиком) ---
            if EARLY_ENABLED and not FUNDING_SCAN_ONLY and not is_signal_active():
                try:
                    for sym, early in scan_early_warnings(ex, scan_symbols):
                        text = fmt_early_warning(sym, early, early.get("day_pct"))
                        chart = early.get("chart_path")
                        base = sym.split("/")[0]
                        cap = f"👀 {base}USDT · цена подходит · {early['side']}"
                        sent = None
                        if chart and os.path.isfile(chart):
                            sent = send_telegram_photo(chart, text[:1024])
                        if not sent:
                            sent = send_telegram(text)
                        if sent:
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

        # Постоянный скан 24/7
        maybe_send_fail_digest()
        sleep_sec = PRICE_CHECK_SEC if is_signal_active() else SCAN_EVERY_SEC
        time.sleep(max(30, sleep_sec))


# ----------------------------- команды Telegram -----------------------------
HELP_TEXT = (
    "Команды:\n"
    "/status — состояние бота\n"
    "/reset  — снять сделку / pending\n"
    "/coins  — монеты, уже бывшие в работе (повторно не берутся)\n"
    "/resetcoins [BTC] — вернуть монету (или все) в работу\n"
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
        if not trade_info.get("ok"):
            send_telegram(f"⚠️ Сделка не открыта: {trade_info.get('msg')}")
            return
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
        manual_close(act, "закрыто кнопкой")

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
        f"Автономия: {'ВКЛ' if AUTO_MODE else 'ВЫКЛ'}{' (пауза)' if AUTO_MODE and auto_should_pause() else ''}\n"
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
                f"Закрытых: 0"
            )
        return "Мои сделки\nПока пусто."
    lines = [f"Мои сделки (последние {min(10, len(TRADE_HISTORY))})", "━" * 28]
    for h in TRADE_HISTORY[-10:][::-1]:
        base = h["symbol"].split("/")[0]
        lines.append(
            f"{base} {h['side']} → {float(h['pnl_r']):+.2f}R · {h['reason']}"
            f"{' · биржа' if h.get('traded') else ''}"
        )
    act = STATE.get("active_signal")
    if act:
        lines.append(f"\nСейчас: {act['symbol']} {act['side']}")
    return "\n".join(lines)


def _stats_text() -> str:
    st = calc_stats()
    if st["n"] == 0:
        return (
            "Статистика\n"
            f"{'━' * 28}\n"
            "Пока нет закрытых сделок в журнале.\n"
            "После стопов/тейков здесь появятся winrate, PF, DD."
        )
    return (
        f"Статистика\n"
        f"{'━' * 28}\n"
        f"Сделок: {st['n']}  (W {st['wins']} / L {st['losses']} / BE {st['be']})\n"
        f"Winrate: {st['winrate']:.1f}%\n"
        f"Сумма R: {st['sum_r']:+.2f}R\n"
        f"Средний R: {st['avg_r']:+.3f}R\n"
        f"Expectancy: {st['expectancy']:+.3f}R / сделку\n"
        f"Profit Factor: {st['pf']:.2f}\n"
        f"Max DD: {st['max_dd_r']:.2f}R\n"
        f"\n"
        f"Дневной PnL: {STATE['daily_pnl_r']:+.2f}R\n"
        f"Режим: {'DEMO' if BYBIT_DEMO else 'LIVE'} | "
        f"Авто: {'ON' if AUTO_TRADE else 'OFF'} | "
        f"Trade: {'ON' if TRADE_ENABLED else 'OFF'}\n"
        f"\n"
        f"Это журнал бота, не гарантия будущих результатов."
    )


def handle_command(text: str):
    global TRADE_ENABLED, AUTO_TRADE, BYBIT_DEMO, LIVE_CONFIRM_TS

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

    if cmd in ("/stats", "статистика", "Статистика"):
        send_telegram(_stats_text(), reply_markup=main_menu_keyboard())
        return

    if cmd in ("/learn", "обучение", "Обучение"):
        g = learn_global_stats()
        lines = ["🧠 Обучение (последние сделки)", "━" * 28]
        lines.append(f"Глобально: {g['n']} сделок · exp {g['expectancy']:+.3f}R")
        if g.get("tighten"):
            lines.append("⚠️ Режим ужесточения (плохой период)")
        # top bad symbols
        syms = {}
        for h in TRADE_HISTORY[-50:]:
            s = h.get("symbol", "?")
            syms.setdefault(s, []).append(float(h.get("pnl_r") or 0))
        bad = []
        for s, rs in syms.items():
            if len(rs) >= 3:
                exp = sum(rs) / len(rs)
                if exp < 0:
                    bad.append((s, exp, len(rs)))
        bad.sort(key=lambda x: x[1])
        if bad:
            lines.append("Плохие символы:")
            for s, exp, n in bad[:5]:
                lines.append(f"  {s.split('/')[0]} · {exp:+.2f}R · {n} сд.")
        else:
            lines.append("Плохих символов пока нет")
        send_telegram("\n".join(lines), reply_markup=main_menu_keyboard())
        return

    if cmd in ("/backtest", "бэктест", "Бэктест") or raw.lower().startswith("/backtest"):
        # /backtest ETH
        # /backtest SOL rr=1.5 smc=0 btc=1 day=1 hold=64
        parts = raw.split()
        sym = BT_DEFAULT_SYMBOL
        override = {}
        for tok in parts[1:]:
            if "=" in tok:
                k, v = tok.split("=", 1)
                k = k.strip().lower()
                v = v.strip()
                if k in ("rr",):
                    override["rr"] = float(v)
                elif k in ("hold", "max_hold"):
                    override["max_hold"] = int(v)
                elif k in ("smc", "use_smc"):
                    override["use_smc"] = v in ("1", "true", "yes", "on")
                elif k in ("btc", "use_btc"):
                    override["use_btc"] = v in ("1", "true", "yes", "on")
                elif k in ("act", "use_act"):
                    override["use_act"] = v in ("1", "true", "yes", "on")
                elif k in ("strict", "use_strict"):
                    override["use_strict"] = v in ("1", "true", "yes", "on")
                elif k in ("day", "use_day"):
                    override["use_day"] = v in ("1", "true", "yes", "on")
                elif k in ("fee", "fee_bps"):
                    override["fee_bps"] = float(v)
                elif k in ("slip", "slip_bps"):
                    override["slip_bps"] = float(v)
                elif k in ("bars", "m15"):
                    override["bars_m15"] = int(v)
                elif k in ("h1",):
                    override["bars_h1"] = int(v)
            else:
                s = tok.upper().replace("USDT", "").replace("/", "").replace(":", "")
                if s.isalpha() or s.isalnum():
                    sym = f"{s}/USDT:USDT"
        send_telegram(f"⏳ Бэктест {sym}… 30–120 сек", reply_markup=main_menu_keyboard())
        try:
            pub = getattr(ccxt, EXCHANGE)({
                "enableRateLimit": True,
                "options": {"defaultType": "swap"},
            })
            res = run_backtest(pub, sym, params=override or None)
            send_telegram(fmt_backtest(res), reply_markup=main_menu_keyboard())
        except Exception as e:
            send_telegram(f"Бэктест ошибка: {e}", reply_markup=main_menu_keyboard())
        return

    if cmd in ("я вышел", "Я вышел"):
        act = STATE.get("active_signal")
        if not act:
            clear_pending()
            send_telegram("Открытых сделок нет. Pending сброшен.", reply_markup=main_menu_keyboard())
            return
        manual_close(act, "я вышел")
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
        if time.time() - LIVE_CONFIRM_TS > 60:
            LIVE_CONFIRM_TS = time.time()
            send_telegram(
                "⚠️ Переключение на РЕАЛЬНЫЙ счёт.\nНажми «Включить live trading» ещё раз в течение 60 сек для подтверждения.",
                reply_markup=main_menu_keyboard(),
            )
            return
        LIVE_CONFIRM_TS = 0.0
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
            manual_close(act, "ручной сброс")
        return

    if cmd in ("/coins", "монеты", "Монеты"):
        send_telegram(_used_symbols_text(), reply_markup=main_menu_keyboard())
        return

    if cmd == "/resetcoins":
        parts = raw.split()
        if len(parts) > 1:
            removed = []
            for w in parts[1:]:
                b = w.upper().replace("USDT", "").strip()
                for sym in [k for k in USED_SYMBOLS if k.split("/")[0] == b]:
                    USED_SYMBOLS.pop(sym, None)
                    removed.append(b)
            save_journal()
            send_telegram(
                f"Возвращены в работу: {', '.join(removed) if removed else 'ничего не найдено'}",
                reply_markup=main_menu_keyboard(),
            )
        else:
            n = len(USED_SYMBOLS)
            USED_SYMBOLS.clear()
            save_journal()
            send_telegram(f"Список очищен ({n}). Все монеты снова могут идти в работу.", reply_markup=main_menu_keyboard())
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


# ----------------------------- потокобезопасность -----------------------------
def _locked(fn):
    import functools

    @functools.wraps(fn)
    def wrapper(*a, **k):
        with STATE_LOCK:
            return fn(*a, **k)
    return wrapper


close_active_signal = _locked(close_active_signal)
mark_signal_active = _locked(mark_signal_active)
check_active_signal = _locked(check_active_signal)
manual_close = _locked(manual_close)


# ----------------------------- main -----------------------------
if __name__ == "__main__":
    if not TG_TOKEN or not TG_CHAT:
        log("ВНИМАНИЕ: TG_TOKEN / TG_CHAT не заданы — уведомления не будут уходить")
    threading.Thread(target=scanner_loop, daemon=True).start()
    threading.Thread(target=telegram_commands_loop, daemon=True).start()
    start_http()
