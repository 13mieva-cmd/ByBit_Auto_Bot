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

import os
import threading
import time
import traceback
from datetime import datetime, timezone, date
from http.server import BaseHTTPRequestHandler, HTTPServer

import ccxt
import numpy as np
import pandas as pd
import requests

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
MIN_VOLUME = float(os.getenv("MIN_VOLUME", "10000000"))   # 10 млн USDT суточный объём
TOP_N = int(os.getenv("TOP_N", "80"))                     # максимум пар
MIN_CHANGE_PCT = float(os.getenv("MIN_CHANGE_PCT", "1.5"))  # мин. |изменение| за 24ч, %
MIN_ATR_PCT = float(os.getenv("MIN_ATR_PCT", "0.35"))     # мин. ATR(14)/close на M15, %
UNIVERSE_REFRESH_HOURS = 6

MAX_PULLBACK_BARS = 8
ATR_STOP_MULT = 0.15
RR_TARGET = 2.0
ACTIVE_HOURS = 18          # максимум жизни сигнала, если TP/SL не сработали
PRICE_CHECK_SEC = 90       # как часто проверять цену активного сигнала

STATE = {
    "started": time.time(),
    "last_scan": None,
    "scans": 0,
    "signals_sent": 0,
    "last_error": "",
    "active_signal": None,   # dict или None
    "daily_pnl_r": 0.0,      # накопленный R за календарный день UTC
    "daily_date": None,
    "closed_today": 0,
    "pairs": 0,
}


# ----------------------------- утилиты -----------------------------
def log(*a):
    print(datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"), *a, flush=True)


def send_telegram(text: str) -> bool:
    if not TG_TOKEN or not TG_CHAT:
        log("TG_TOKEN/TG_CHAT не заданы:\n" + text)
        return False
    for attempt in range(3):
        try:
            r = requests.post(
                f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage",
                data={"chat_id": TG_CHAT, "text": text[:4000]},
                timeout=15,
            )
            if r.status_code == 200:
                return True
            log("Telegram:", r.status_code, r.text[:200])
        except Exception as e:
            log("Telegram ошибка:", e)
        time.sleep(2 * (attempt + 1))
    return False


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


def get_universe(
    ex,
    min_volume: float = MIN_VOLUME,
    top_n: int = TOP_N,
    min_change_pct: float = MIN_CHANGE_PCT,
) -> list[str]:
    """
    USDT-перпетуалы которые:
      • активны
      • quoteVolume >= min_volume
      • |изменение цены за 24ч| >= min_change_pct  (монета «ходит»)
    Сортировка по объёму.
    """
    ex.load_markets()
    tickers = ex.fetch_tickers()
    rows = []
    for sym, t in tickers.items():
        m = ex.markets.get(sym)
        if not m or not m.get("swap") or m.get("quote") != "USDT" or not m.get("active", True):
            continue
        vol = t.get("quoteVolume") or 0
        if vol < min_volume:
            continue

        # 24h change: ccxt обычно даёт percentage в %
        ch = t.get("percentage")
        if ch is None:
            last = t.get("last") or t.get("close")
            open_ = t.get("open")
            if last and open_ and open_ > 0:
                ch = (last - open_) / open_ * 100
            else:
                ch = 0
        if abs(float(ch or 0)) < min_change_pct:
            continue  # почти не двигалась за сутки — пропускаем

        rows.append((sym, vol))

    rows.sort(key=lambda x: x[1], reverse=True)
    return [s for s, _ in rows[:top_n]]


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


def find_pullback_signal(df_m15: pd.DataFrame, trend: int) -> dict | None:
    """Ищет подтверждённый откат на последней закрытой M15-свече."""
    if trend == 0 or len(df_m15) < MAX_PULLBACK_BARS + 5:
        return None

    conf = df_m15.iloc[-1]
    prev = df_m15.iloc[-2]

    # Монета должна «ходить»: ATR% на M15 не ниже порога
    atr_pct = (float(conf.atr) / float(conf.close) * 100) if conf.close else 0
    if atr_pct < MIN_ATR_PCT:
        return None

    if trend == 1:  # LONG
        if not (conf.close > conf.ema20 and conf.close > prev.high):
            return None

        lookback = df_m15.iloc[-(MAX_PULLBACK_BARS + 1):-1]
        touch_idx = None
        for i in range(len(lookback)):
            row = lookback.iloc[i]
            if row.low <= row.ema20:
                touch_idx = i
                break
        if touch_idx is None:
            return None

        pullback_bars = lookback.iloc[touch_idx:]
        if len(pullback_bars) > MAX_PULLBACK_BARS:
            return None

        pullback_low = float(pullback_bars["low"].min())
        atr_val = float(conf.atr)
        stop = pullback_low - ATR_STOP_MULT * atr_val
        entry = float(conf.close)
        risk = entry - stop
        if risk <= 0:
            return None
        tp = entry + RR_TARGET * risk

        return {
            "side": "LONG",
            "dir": 1,
            "entry": entry,
            "stop": stop,
            "tp": tp,
            "risk": risk,
            "pullback_extreme": pullback_low,
            "bars": len(pullback_bars),
            "atr": atr_val,
            "ts": int(conf.ts),
        }

    else:  # SHORT
        if not (conf.close < conf.ema20 and conf.close < prev.low):
            return None

        lookback = df_m15.iloc[-(MAX_PULLBACK_BARS + 1):-1]
        touch_idx = None
        for i in range(len(lookback)):
            row = lookback.iloc[i]
            if row.high >= row.ema20:
                touch_idx = i
                break
        if touch_idx is None:
            return None

        pullback_bars = lookback.iloc[touch_idx:]
        if len(pullback_bars) > MAX_PULLBACK_BARS:
            return None

        pullback_high = float(pullback_bars["high"].max())
        atr_val = float(conf.atr)
        stop = pullback_high + ATR_STOP_MULT * atr_val
        entry = float(conf.close)
        risk = stop - entry
        if risk <= 0:
            return None
        tp = entry - RR_TARGET * risk

        return {
            "side": "SHORT",
            "dir": -1,
            "entry": entry,
            "stop": stop,
            "tp": tp,
            "risk": risk,
            "pullback_extreme": pullback_high,
            "bars": len(pullback_bars),
            "atr": atr_val,
            "ts": int(conf.ts),
        }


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


def mark_signal_active(sig: dict):
    STATE["active_signal"] = {
        "symbol": sig["symbol"],
        "side": sig["side"],
        "dir": sig["dir"],
        "entry": sig["entry"],
        "stop": sig["stop"],
        "tp": sig["tp"],
        "risk": sig["risk"],
        "sent_at": time.time(),
        "ts": sig["ts"],
        "last_alert": None,       # тип последнего предупреждения
        "last_alert_at": 0.0,     # время последнего предупреждения
        "max_favorable_r": 0.0,   # максимальный благоприятный R
        "status": "open",         # open | danger | hold
    }


def _fmt_price(x: float) -> str:
    if x >= 1000:
        return f"{x:,.2f}".replace(",", " ")
    if x >= 1:
        return f"{x:.4f}".rstrip("0").rstrip(".")
    return f"{x:.6g}"


def close_active_signal(reason: str, pnl_r: float, price: float):
    """Закрывает активный сигнал и обновляет дневной PnL."""
    act = STATE["active_signal"]
    if act is None:
        return

    STATE["daily_pnl_r"] += pnl_r
    STATE["closed_today"] += 1
    STATE["active_signal"] = None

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
        f"Результат: {pnl_r:+.1f}R\n"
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

    # Визуальная схема движения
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

    # Красивое форматирование цен
    def p(x):
        if x >= 1000:
            return f"{x:,.2f}".replace(",", " ")
        if x >= 1:
            return f"{x:.4f}".rstrip("0").rstrip(".")
        return f"{x:.6g}"

    return (
        f"{side_emoji}  {base}USDT   ·   {side_ru}\n"
        f"{'━' * 28}\n"
        f"Тренд H1 → Откат → Подтверждение\n"
        f"\n"
        f"📐  Логика входа\n"
        f"• {trend_txt}\n"
        f"• {pull_txt}\n"
        f"• {conf_txt}\n"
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
        f"⚠️ Идея для проверки. Ставьте стоп.\n"
        f"Не финансовый совет."
    )


# ----------------------------- сканирование -----------------------------
def scan_once(ex, symbols: list[str]) -> list[dict]:
    reset_daily_if_needed()

    if is_daily_limit_hit():
        log("Дневной лимит убытка достигнут — сигналы не ищем")
        return []

    if is_signal_active():
        log("Уже есть активный сигнал — новые не ищем")
        return []

    found = []
    errors = 0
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

        sig = find_pullback_signal(df_m15, trend)
        if sig is None:
            continue

        sig["symbol"] = symbol
        sig["trend"] = trend
        found.append(sig)

    if errors and errors > len(symbols) * 0.4:
        log(f"Много ошибок данных: {errors}/{len(symbols)}")

    if found:
        # Сортируем: сначала более «тяжёлые» монеты (BTC/ETH), потом остальные по алфавиту
        def rank(s):
            if "BTC" in s["symbol"]:
                return (0, s["symbol"])
            if "ETH" in s["symbol"]:
                return (1, s["symbol"])
            return (2, s["symbol"])
        found.sort(key=rank)
        return [found[0]]   # всё равно берём только одну идею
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
        f"Вселенная: объём ≥ {MIN_VOLUME/1e6:.0f}M | |Δ24ч| ≥ {MIN_CHANGE_PCT}% | ATR ≥ {MIN_ATR_PCT}%\n"
        f"До {TOP_N} активных пар\n"
        f"Вход: H1 тренд → откат EMA20 M15 → подтверждение\n"
        f"Риск: {RISK_PCT}% | Цель: {RR_TARGET}R | Стоп: {ATR_STOP_MULT}×ATR\n"
        f"Лимит: 1 идея | Дневной стоп: −{DAILY_LOSS_LIMIT_PCT}% "
        f"({DAILY_LOSS_LIMIT_PCT / RISK_PCT:.0f}R)\n"
        f"\n"
        f"Сопровождение:\n"
        f"• TP/SL · разворот H1 · слом M15\n"
        f"\n"
        f"Команды: /status /reset /help"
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

            # --- проверка активного сигнала по цене ---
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

                if send_telegram(fmt_signal(s)):
                    STATE["signals_sent"] += 1
                    mark_signal_active(s)
                    log(f"Сигнал отправлен: {s['symbol']} {s['side']}")

            # heartbeat
            if HEARTBEAT_HOURS > 0 and now - last_heartbeat > HEARTBEAT_HOURS * 3600:
                act = STATE["active_signal"]
                act_txt = f"{act['symbol']} {act['side']}" if act else "нет"
                send_telegram(
                    f"💓 Бот работает\n"
                    f"Пар: {STATE['pairs']} | Сканов: {STATE['scans']} | Сигналов: {STATE['signals_sent']}\n"
                    f"Активный: {act_txt}\n"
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
    "/status — состояние бота и активной позиции\n"
    "/reset  — снять активный сигнал (0R)\n"
    "/help   — эта справка\n\n"
    "Вход:\n"
    "• H1: close > EMA200 и EMA50 растёт (лонг) / зеркально\n"
    "• M15: откат к EMA20 ≤ 8 свечей\n"
    "• Подтверждение: close > EMA20 и > high предыдущей\n"
    "• Стоп: экстремум отката ± 0.15×ATR | Цель: 2R\n"
    "• Риск 0.25% | 1 идея | дневной лимит −1%\n\n"
    "Сопровождение:\n"
    "• TP/SL — бот фиксирует результат\n"
    "• Разворот H1 → 🚨 рекомендация закрыть\n"
    "• Слом M15 / сильный откат → ⚠️ опасность\n"
    "• Структура в порядке → держим"
)


def handle_command(text: str):
    cmd = text.strip().split()[0].split("@")[0].lower()

    if cmd in ("/start", "/help"):
        send_telegram(HELP_TEXT)

    elif cmd == "/status":
        up = int((time.time() - STATE["started"]) / 60)
        act = STATE["active_signal"]
        if act:
            age = (time.time() - act["sent_at"]) / 60
            st = act.get("status", "open")
            st_ru = {"open": "в рынке", "hold": "держим", "danger": "⚠️ опасность", "close_suggest": "🚨 закрыть"}.get(st, st)
            act_txt = (
                f"{act['symbol']} {act['side']}\n"
                f"  время: {age:.0f} мин | статус: {st_ru}\n"
                f"  макс. плюс: +{act.get('max_favorable_r', 0):.2f}R"
            )
        else:
            act_txt = "нет"
        max_loss_r = DAILY_LOSS_LIMIT_PCT / RISK_PCT
        send_telegram(
            f"Статус inflow_scanner_v4_full\n"
            f"{'━' * 28}\n"
            f"Аптайм: {up} мин\n"
            f"Пар в скане: {STATE['pairs']} "
            f"(≥{MIN_VOLUME/1e6:.0f}M, |Δ|≥{MIN_CHANGE_PCT}%, ATR≥{MIN_ATR_PCT}%)\n"
            f"Сканов: {STATE['scans']}\n"
            f"Сигналов: {STATE['signals_sent']}\n"
            f"\n"
            f"Активный сигнал:\n{act_txt}\n"
            f"\n"
            f"Дневной PnL: {STATE['daily_pnl_r']:+.2f}R (лимит −{max_loss_r:.0f}R)\n"
            f"Закрыто сегодня: {STATE['closed_today']}\n"
            f"Последний скан: {STATE['last_scan']}\n"
            f"Лимит дня: {'ДОСТИГНУТ' if is_daily_limit_hit() else 'ок'}"
        )

    elif cmd == "/reset":
        act = STATE["active_signal"]
        if act is None:
            send_telegram("Активного сигнала нет.")
        else:
            price = act["entry"]
            close_active_signal("ручной сброс /reset", 0.0, price)
            send_telegram("Активный сигнал сброшен (0R).")

    else:
        send_telegram("Неизвестная команда.\n" + HELP_TEXT)


def telegram_commands_loop():
    if not TG_TOKEN or not TG_CHAT:
        return
    base = f"https://api.telegram.org/bot{TG_TOKEN}"
    try:
        requests.post(
            f"{base}/setMyCommands",
            json={"commands": [
                {"command": "status", "description": "Состояние бота"},
                {"command": "reset", "description": "Сбросить активный сигнал"},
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
